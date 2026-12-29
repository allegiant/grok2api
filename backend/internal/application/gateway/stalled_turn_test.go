package gateway

import (
	"context"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/infra/persistence/relational"
	"github.com/chenyme/grok2api/backend/internal/infra/provider"
	"github.com/chenyme/grok2api/backend/internal/pkg/neterror"
	"github.com/chenyme/grok2api/backend/internal/repository"
)

func TestConsoleContinueAfterInterruptedToolTurn(t *testing.T) {
	for _, code := range []string{"upstream_stream_idle_timeout", neterror.ReasoningStallCode} {
		t.Run(code, func(t *testing.T) {
			ctx := t.Context()
			f, ids := newStallRetryFixture(t)
			s := f.service
			f.accounts.SetInvalidationObserver(func(_ context.Context, e repository.InvalidationEvent) { s.selector.ApplyInvalidation(e) })
			const text = "data: {\"type\":\"response.output_text.delta\",\"delta\":\"页面已打开\"}\n\n"
			incomplete := text
			if code == neterror.ReasoningStallCode {
				incomplete = referenceDelta
			}
			for _, id := range ids {
				f.adapter.responses[id] = []scriptedBuildResponse{{status: 200, body: incomplete}, {status: 200, body: text}}
			}
			body := strings.Replace(toolHandoffBody(3), `"ok"`, `"<p>result</p>"`, 1)
			run := func(body, failure string) {
				t.Helper()
				s.pool.ranks = inspectionRanks{ids[0]: inspectionFresh, ids[1]: inspectionValid}
				r, err := s.CreateResponse(ctx, Input{ClientKey: f.key, PublicModel: "Console/grok-4.7", PromptCacheSeed: "same", RequestID: "resume", Streaming: true, Body: []byte(body)})
				if err != nil {
					t.Fatal(err)
				}
				_, _ = io.ReadAll(r.Body)
				r.Finalize(Usage{OutputObserved: true}, "", failure)
				r.Body.Close()
			}
			run(body, code)
			// Make the old account eligible again, like a follow-up sent after cooldown.
			if err := f.accounts.UpdateHealth(ctx, ids[0], account.ProviderConsole, 0, nil, "", true); err != nil {
				t.Fatal(err)
			}
			s.selector.ApplyInvalidation(repository.InvalidationEvent{Kind: repository.InvalidationAccountHealthChanged, Provider: account.ProviderConsole, AccountID: ids[0]})
			suffix := `,{"role":"user","content":[{"type":"input_text","text":"继续"}]}]}`
			if code == "upstream_stream_idle_timeout" {
				suffix = `,{"role":"assistant","content":"页面已打开"}` + suffix
			}
			run(strings.TrimSuffix(body, "]}")+suffix, "")
			if calls := f.adapter.Attempts(); len(calls) != 2 || calls[0] != ids[0] || calls[1] != ids[1] {
				t.Fatalf("wanted one request per client turn on verified alternatives: %v", calls)
			}
		})
	}
}

func TestBareToolResumeScope(t *testing.T) {
	const again = `{"role":"user","content":[{"type":"input_text","text":"继续"}]}`
	const partial = `{"type":"message","role":"assistant","content":[{"type":"output_text","text":"页面已打开"}]}`
	const follow = `{"role":"user","content":" Continue "}`
	body := toolHandoffBody(3)
	add := func(tail string) string { return strings.TrimSuffix(body, "]}") + "," + tail + "]}" }
	for _, tc := range []struct {
		name, body string
		want       bool
	}{
		{"direct", add(again), true},
		{"partial", add(partial + "," + again), true},
		{"second continue", add(partial + "," + again + "," + follow), true},
		{"first tool pass", body, false},
		{"new question", toolFollowupBody(3), false},
		{"different task", add(`{"role":"user","content":"继续做别的"},` + again), false},
		{"attachment", add(`{"role":"user","content":[{"type":"input_text","text":"继续"},{"type":"input_image"}]}`), false},
		{"final", add(`{"role":"assistant","phase":"final_answer","content":"done"},` + again), false},
		{"stored", strings.Replace(add(again), `"store":false`, `"store":true`, 1), false},
		{"previous response", strings.Replace(add(again), `"store":false`, `"previous_response_id":"old"`, 1), false},
		{"missing call", strings.Replace(add(again), `"call_id":"id1"`, `"call_id":"unknown"`, 1), false},
		{"disabled tools", strings.Replace(add(again), `"tool_choice":"auto"`, `"tool_choice":"none"`, 1), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := inspectQualityRequest([]byte(tc.body), 64).bareToolResume; got != tc.want {
				t.Fatalf("resume=%v want %v", got, tc.want)
			}
		})
	}
}

func TestBareToolResumeAfterClientResults(t *testing.T) {
	const again = `{"role":"user","content":"继续"}`
	const resumed = `{"role":"assistant","content":"页面已打开"},` + again + "," + again + "," + again
	const calls = `{"type":"reasoning","encrypted_content":"current"},` +
		`{"type":"function_call","name":"lookup","call_id":"a","arguments":"{}"},` +
		`{"type":"function_call","name":"lookup","call_id":"b","arguments":"{}"},` +
		`{"type":"function_call_output","call_id":"a","output":"ok"},` +
		`{"type":"function_call_output","call_id":"b","output":"ready"}`
	const next = `{"type":"function_call","name":"lookup","call_id":"c","arguments":"{}"},` +
		`{"type":"function_call_output","call_id":"c","output":"ok"}`
	base := strings.TrimSuffix(toolHandoffBody(3), "]}") + ","
	for _, tc := range []struct {
		name, tail string
		want       bool
	}{
		{"parallel results after resume", resumed + "," + calls, true},
		{"further tool round", resumed + "," + calls + "," + next, true},
		{"ordinary tool turn", calls, false},
		{"user changed task", resumed + `,{"role":"user","content":"另外画一个"},` + calls, false},
		{"new message between calls", resumed + "," + calls + `,{"role":"assistant","content":"updated"},` + next, false},
		{"unpaired result", resumed + "," + strings.Replace(calls, `"call_id":"b"`, `"call_id":"unknown"`, 1), false},
		{"undeclared tool", resumed + "," + strings.Replace(calls, `"lookup"`, `"other"`, 1), false},
		{"extra input", resumed + `,{"role":"user","content":[{"type":"input_image"}]},` + calls, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := inspectQualityRequest([]byte(base+tc.tail+"]}"), 64)
			if !q.afterToolResult || q.bareToolResume != tc.want {
				t.Fatalf("after result=%t, resume=%t want %t", q.afterToolResult, q.bareToolResume, tc.want)
			}
		})
	}
}

func TestStallResumeRequiresUnchangedHistory(t *testing.T) {
	body := toolHandoffBody(3)
	digest, ok := stallInput([]byte(body))
	if !ok {
		t.Fatal("expected a self-contained request")
	}
	for _, tail := range []string{
		`{"role":"user","content":"继续做别的"}`,
		`{"role":"user","content":[{"type":"input_text","text":"继续"},{"type":"input_image"}]}`,
		`{"type":"function_call_output","output":"new"},{"role":"user","content":"继续"}`,
		`{"role":"assistant","content":[{"type":"tool_call"}]},{"role":"user","content":"继续"}`,
	} {
		if resumesStalledToolTurn([]byte(strings.TrimSuffix(body, "]}")+","+tail+"]}"), digest) {
			t.Fatalf("incorrect retry match for %s", tail)
		}
	}
}

func TestSameTurnRetryAfterStall(t *testing.T) {
	ok := scriptedBuildResponse{status: 200, body: "data: {}\n\n"}
	f := newQualityAttemptFixture(t, ok, ok)
	s := f.service
	s.ConfigureContinuationCheck("cooldown")
	now := time.Now()
	one, two := f.credentials[0].ID, f.credentials[1].ID
	s.pool = &poolInspector{status: PoolInspectionStatus{Mode: "cooldown", Enabled: true, Fresh: 2, UpdatedAt: &now}, ranks: inspectionRanks{one: inspectionFresh, two: inspectionFresh}}
	in := Input{ClientKey: f.key, PublicModel: thinkingRecoveryModel, RequestID: "same-turn", PromptCacheSeed: "session-1", Streaming: true, Body: []byte(`{"model":"grok-4.7","store":false,"input":"a long task","stream":true,"tools":[{"type":"function","name":"read_file"}]}`)}
	for _, code := range []string{neterror.ReasoningStallCode, "", ""} {
		r, err := s.CreateResponse(t.Context(), in)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.ReadAll(r.Body)
		r.Finalize(Usage{OutputObserved: true}, "", code)
		r.Body.Close()
	}
	ids := f.adapter.Attempts()
	if len(ids) != 3 || ids[0] == ids[1] || ids[1] != ids[2] {
		t.Fatalf("same turn selected %v, post-stall ranks %v", ids, s.pool.ranks)
	}
}

func newStallRetryFixture(t *testing.T) (qualityAttemptFixture, []uint64) {
	t.Helper()
	ctx := t.Context()
	ok := scriptedBuildResponse{status: 200, body: "data: {}\n\n"}
	f := newQualityAttemptFixture(t, ok)
	s := f.service
	models := s.models.(*relational.ModelRepository)
	supported := []string{thinkingRecoveryModel}
	if err := models.UpsertDiscovered(ctx, account.ProviderConsole, supported); err != nil {
		t.Fatal(err)
	}
	var ids []uint64
	for i := 0; i < 3; i++ {
		name := fmt.Sprintf("console-%d", i)
		c, _, err := f.accounts.UpsertByIdentity(ctx, account.Credential{
			Provider: account.ProviderConsole, AuthType: account.AuthTypeSSO, Name: name, SourceKey: name, ConsoleAPIKeyID: name,
			EncryptedAccessToken: "fixture", Enabled: true, AuthStatus: account.AuthStatusActive, MaxConcurrent: 1,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := models.ReplaceAccountCapabilities(ctx, c.ID, supported, time.Now().UTC()); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, c.ID)
	}
	s.providers = provider.NewRegistry(f.adapter, inspectionConsoleAdapter{f.adapter})
	s.ConfigureContinuationCheck("cooldown")
	now := time.Now()
	s.pool = &poolInspector{status: PoolInspectionStatus{Mode: "cooldown", Enabled: true, Fresh: 3, UpdatedAt: &now}}
	return f, ids
}

func TestStallRetryConsole(t *testing.T) {
	ctx := t.Context()
	f, ids := newStallRetryFixture(t)
	s := f.service
	prompt := `{"model":"grok-4.7","store":false,"input":[{"role":"user","content":"work"}],"stream":true}`
	alternatives := true
	run := func(body, code string, want uint64) {
		t.Helper()
		s.pool.ranks = inspectionRanks{ids[0]: inspectionFresh, ids[1]: inspectionValid, ids[2]: inspectionValid}
		if !alternatives {
			s.pool.ranks = inspectionRanks{ids[0]: inspectionFresh, ids[1]: -1}
		}
		r, err := s.CreateResponse(ctx, Input{ClientKey: f.key, PublicModel: thinkingRecoveryModel, RequestID: "shared-id", PromptCacheSeed: "session-1", Streaming: true, Body: []byte(body)})
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.ReadAll(r.Body)
		r.Finalize(Usage{OutputObserved: true}, "", code)
		r.Body.Close()
		got := f.adapter.Attempts()
		if got[len(got)-1] != want {
			t.Fatalf("attempts %v, wanted %d", got, want)
		}
	}
	run(prompt, neterror.ReasoningStallCode, ids[0])
	alternatives = false
	run(prompt, neterror.ReasoningStallCode, ids[0])
	alternatives = true
	run(`{"model":"grok-4.7","input":"different turn","stream":true}`, "", ids[0])
	run(prompt, neterror.ReasoningStallCode, ids[1])
	// Even successful account-level verification must not undo this turn's exclusion.
	run(prompt, neterror.ReasoningStallCode, ids[2])
	// No untried, verified alternative left on this route.
	run(prompt, "", ids[2])
}

func TestStalledConsoleClientRetryRoute(t *testing.T) {
	const plain = `[{"type":"message","role":"developer","content":"rules"},{"type":"message","role":"user","content":[{"type":"input_text","text":"work"}]}]`
	for _, tc := range []struct {
		name, model, input string
		buildRank          int
		toBuild            bool
	}{
		{"verified Build", "grok-4.7", plain, inspectionFresh, true},
		{"busy Build", "grok-4.7", plain, inspectionFresh, false},
		{"stale Build", "grok-4.7", plain, inspectionValid, false},
		{"explicit Console", "Console/grok-4.7", plain, inspectionFresh, false},
		{"tool history", "grok-4.7", `[{"type":"function_call_output","call_id":"c","output":"done"}]`, inspectionFresh, false},
		{"reasoning history", "grok-4.7", `[{"type":"reasoning","encrypted_content":"opaque"},{"role":"user","content":"work"}]`, inspectionFresh, false},
		{"file reference", "grok-4.7", `[{"role":"user","content":[{"type":"input_file","file_id":"f"}]}]`, inspectionFresh, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, ids := newStallRetryFixture(t)
			s := f.service
			b := f.credentials[0].ID
			if tc.name == "busy Build" {
				release, acquired, err := s.selector.concurrency.Acquire(t.Context(), accountConcurrencyKey(b), 1)
				if err != nil || !acquired {
					t.Fatalf("occupy Build: %v", err)
				}
				defer release()
			}
			body := fmt.Sprintf(`{"model":"%s","store":false,"stream":true,"reasoning":{"effort":"xhigh","summary":"concise"},"input":%s,"tools":[{"type":"function","name":"read_file"}]}`, tc.model, tc.input)
			in := Input{ClientKey: f.key, PublicModel: tc.model, RequestID: "same-turn", PromptCacheSeed: "session-1", Streaming: true, Body: []byte(body)}
			// Simulate successful account-level reviews between client retries.
			for i, code := range []string{neterror.ReasoningStallCode, "", ""} {
				s.pool.ranks = inspectionRanks{ids[0]: inspectionFresh, ids[1]: inspectionFresh, b: tc.buildRank}
				r, err := s.CreateResponse(t.Context(), in)
				if err != nil {
					t.Fatal(err)
				}
				_, _ = io.ReadAll(r.Body)
				r.Finalize(Usage{OutputObserved: true}, "", code)
				r.Body.Close()
				got := f.adapter.Attempts()
				want := ids[0]
				if i > 0 {
					want = ids[1]
					if tc.toBuild {
						want = b
					}
				}
				if len(got) != i+1 || got[i] != want {
					t.Fatalf("attempts %v, want account %d at step %d", got, want, i+1)
				}
			}
		})
	}
}

func TestStallRetryExcludesStoredReferences(t *testing.T) {
	for _, body := range []string{`{"input":"x","previous_response_id":"resp_a"}`, `{"input":"x","conversation":"c"}`, `{}`, `bad`} {
		if _, ok := stallInput([]byte(body)); ok {
			t.Fatalf("unsafe input %s", body)
		}
	}
}
