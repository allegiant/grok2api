package gateway

import (
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/infra/persistence/relational"
	"github.com/chenyme/grok2api/backend/internal/infra/provider"
	"github.com/chenyme/grok2api/backend/internal/pkg/neterror"
)

func TestSameTurnRetryAfterStall(t *testing.T) {
	ok := scriptedBuildResponse{status: 200, body: "data: {}\n\n"}
	f := newQualityAttemptFixture(t, ok, ok)
	s := f.service
	s.ConfigureContinuationCheck("cooldown")
	now := time.Now()
	one, two := f.credentials[0].ID, f.credentials[1].ID
	s.pool = &poolInspector{status: PoolInspectionStatus{Mode: "cooldown", Enabled: true, Fresh: 2, UpdatedAt: &now}, ranks: inspectionRanks{one: inspectionConfirmed, two: inspectionFreshExcellent}}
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
		s.pool.ranks = inspectionRanks{ids[0]: inspectionConfirmed, ids[1]: inspectionFreshExcellent, ids[2]: inspectionFresh}
		if !alternatives {
			s.pool.ranks = inspectionRanks{ids[0]: inspectionConfirmed, ids[1]: -1}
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
		{"busy Build", "grok-4.7", plain, inspectionConfirmed, false},
		{"stale Build", "grok-4.7", plain, inspectionValid, false},
		{"explicit Console", "Console/grok-4.7", plain, inspectionConfirmed, false},
		{"tool history", "grok-4.7", `[{"type":"function_call_output","call_id":"c","output":"done"}]`, inspectionConfirmed, false},
		{"reasoning history", "grok-4.7", `[{"type":"reasoning","encrypted_content":"opaque"},{"role":"user","content":"work"}]`, inspectionConfirmed, false},
		{"file reference", "grok-4.7", `[{"role":"user","content":[{"type":"input_file","file_id":"f"}]}]`, inspectionConfirmed, false},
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
				s.pool.ranks = inspectionRanks{ids[0]: inspectionConfirmed, ids[1]: inspectionFreshExcellent, b: tc.buildRank}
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
