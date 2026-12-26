package gateway

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/domain/clientkey"
	"github.com/chenyme/grok2api/backend/internal/repository"
)

func continuationSSE(id, output string, n int) string {
	return fmt.Sprintf(`data: {"type":"response.completed","response":{"id":%q,"model":"grok-4.7","status":"completed","usage":{"input_tokens":32200,"output_tokens":350,"output_tokens_details":{"reasoning_tokens":%d}},"output":[%s]}}`, id, n, output) + "\n\n"
}

const continuationCall = `{"type":"function_call","name":"lookup","call_id":"c","arguments":"{}"}`
const continuationText = `{"type":"message","role":"assistant","content":[{"type":"output_text","text":"done"}]}`

func TestContinuationInventoryCheck(t *testing.T) {
	raw, want := inventoryProbe(601243)
	var req struct {
		Input []map[string]any
		Tools []any
	}
	if json.Unmarshal(raw, &req) != nil || len(req.Input) != 13 || len(req.Tools) != 3 || len(want) != 3 {
		t.Fatal("invalid historical input")
	}
	for i := 1; i <= 3; i++ {
		for _, p := range []int{i, i + 6} {
			if req.Input[p]["call_id"] != req.Input[p+3]["call_id"] {
				t.Fatal("broken call pairing")
			}
		}
	}
	for _, tc := range []struct {
		wrong  int
		result probeOutcome
	}{{0, probePassed}, {1, probeInconclusive}, {2, probeWrongTool}, {3, probeWrongTool}} {
		var output []string
		for name, a := range want {
			if len(output) < tc.wrong {
				a.Units++
			}
			args, _ := json.Marshal(a)
			output = append(output, fmt.Sprintf(`{"type":"function_call","call_id":%q,"name":%q,"arguments":%q}`, name, name, string(args)))
		}
		// Correct calls with neither summary nor reasoning tokens must pass.
		got, _ := checkInventory([]byte(continuationSSE("id", strings.Join(output, ","), 0)), want)
		if got != tc.result {
			t.Errorf("wrong=%d got %s", tc.wrong, got)
		}
	}
	text := continuationSSE("resp", continuationText, 100)
	for _, stream := range []string{text + text, strings.Replace(text, "response.completed", "response.incomplete", 1), strings.Replace(text, "32200", "120", 1), text + "data: bad\n", continuationSSE("resp", continuationCall, 0), strings.Replace(text, "output_text", "refusal", 1)} {
		if got, _ := checkInventory([]byte(stream), want); got != probeInconclusive {
			t.Errorf("unsafe outcome %s", got)
		}
	}
}

func TestContinuationSignals(t *testing.T) {
	var s Service
	s.ConfigureContinuationCheck("off")
	if s.continuationCheck != nil {
		t.Fatal("default enabled")
	}
	s.ConfigureContinuationCheck("verify")
	m := s.continuationCheck
	now := time.Now()
	a := continuationTarget{id: 1, provider: account.ProviderBuild}
	b := continuationTarget{id: 2, provider: account.ProviderConsole}
	if m.observe(now, a, "one", false, false) || m.observe(now, b, "two", false, true) || m.observe(now, a, "one", false, true) {
		t.Fatal("first, duplicate or unrelated observation triggered probe")
	}
	if !m.observe(now, a, "three", false, true) {
		t.Fatal("probe not queued")
	}
	j := <-m.queue
	if !m.current(j, false) || m.observe(now, a, "four", false, true) {
		t.Fatal("lost or duplicate probe")
	}
	m.observe(now, a, "five", true, false)
	if m.current(j, true) {
		t.Fatal("summary did not invalidate result")
	}
	if m.observe(now.Add(continuationWindow+time.Second), b, "later", false, true) {
		t.Fatal("stale evidence reused")
	}
	if !continuationAccount(account.Credential{Provider: account.ProviderConsole, ConsoleAPIKeyID: "key"}) || continuationAccount(account.Credential{Provider: account.ProviderBuild, BuildRouteMode: account.BuildRouteXAI}) {
		t.Fatal("channel eligibility")
	}
}

func TestContinuationStreamBoundaries(t *testing.T) {
	zero := continuationSSE("second", continuationCall, 0)
	for _, tc := range []struct {
		name, data string
		queued     bool
	}{
		{"zero", zero, true},
		{"summary", "data: {\"type\":\"response.reasoning_summary_text.delta\",\"delta\":\"yes\"}\n\n" + zero, false},
		{"snapshot", continuationSSE("second", `{"type":"reasoning","summary":[{"type":"summary_text","text":"yes"}]},`+continuationCall, 0), false},
		{"encrypted", continuationSSE("second", `{"type":"reasoning","encrypted_content":"cipher"},`+continuationCall, 0), false},
		{"no usage field", strings.Replace(zero, "reasoning_tokens", "other", 1), false},
		{"truncated", zero[:len(zero)/2], false},
		{"short input", strings.Replace(zero, "32200", "24999", 1), false},
		{"text only", continuationSSE("second", continuationText, 0), false},
		{"upstream error", strings.Replace(zero, `"status":"completed"`, `"status":"failed"`, 1), false},
		{"malformed event", "data: not-json\n\n" + zero, false},
		{"duplicate terminal", zero + zero, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := NewService(nil, nil, nil, nil, nil, nil, nil, 1)
			s.ConfigureContinuationCheck("verify")
			c := account.Credential{ID: 4, Provider: account.ProviderConsole, ConsoleAPIKeyID: "test"}
			for _, stream := range []string{continuationSSE("first", continuationCall, 50), tc.data} {
				reader := &qualityTail{ReadCloser: io.NopCloser(strings.NewReader(stream)), state: &qualityScanState{protocol: qualityProtocolResponses, continuation: &continuationSample{}}}
				var b [3]byte
				for {
					_, err := reader.Read(b[:])
					if err == io.EOF {
						break
					}
					if err != nil {
						t.Fatal(err)
					}
				}
				s.observeContinuation(reader, c, 1, "", clientkey.AccountScope{})
			}
			if (len(s.continuationCheck.queue) > 0) != tc.queued {
				t.Fatal("unexpected probe decision")
			}
		})
	}
}

func TestContinuationBackground(t *testing.T) {
	for _, mode := range []string{"off", "verify", "cooldown"} {
		t.Run(mode, func(t *testing.T) {
			first, second := continuationSSE("a", continuationCall, 130), continuationSSE("b", continuationCall, 0)
			f := newQualityAttemptFixture(t, scriptedBuildResponse{status: 200, body: first})
			id := f.credentials[0].ID
			f.adapter.responses[id] = append(f.adapter.responses[id], scriptedBuildResponse{status: 200, body: second}, scriptedBuildResponse{status: 200, body: continuationSSE("probe", continuationText, 81)})
			f.service.ConfigureContinuationCheck(mode)
			for i, expected := range []string{first, second} {
				res, err := f.service.CreateResponse(t.Context(), Input{RequestID: fmt.Sprint("test", i), ClientKey: f.key, PublicModel: "grok-4.7", Streaming: true, Body: []byte(`{"model":"grok-4.7","input":[{"type":"function_call_output","call_id":"c","output":"PRIVATE_FIXTURE"}],"stream":true,"reasoning":{"effort":"xhigh","summary":"concise"},"tools":[{"type":"function","name":"lookup"}]}`)})
				if err != nil {
					t.Fatal(err)
				}
				body, err := io.ReadAll(res.Body)
				res.Finalize(Usage{Reported: true, InputTokens: 32200, OutputTokens: 350}, "", "")
				res.Body.Close()
				if err != nil || string(body) != expected {
					t.Fatal("response modified")
				}
			}
			if len(f.adapter.Attempts()) != 2 {
				t.Fatal("inline probe or retry")
			}
			if mode == "off" {
				return
			}
			m := f.service.continuationCheck
			if len(m.queue) != 1 {
				t.Fatalf("no probe queued: %+v", m.history)
			}
			j := <-m.queue
			f.service.runContinuationJob(t.Context(), j)
			pinned := func(model string) error {
				l, err := f.service.selector.AcquirePinned(t.Context(), j.target.provider, id, 0, model, j.target.quota, true)
				if l != nil {
					l.Release()
				}
				return err
			}
			if err := pinned("grok-4.6"); err != nil {
				t.Fatalf("other model blocked: %v", err)
			}
			err := pinned(thinkingRecoveryModel)
			if mode == "verify" {
				if err != nil {
					t.Fatalf("verify changed eligibility: %v", err)
				}
			} else {
				var e *SelectionUnavailableError
				if !errors.As(err, &e) || e.Reason != SelectionModelCooling || e.RetryAfter < 14*time.Minute || e.RetryAfter > 16*time.Minute {
					t.Fatalf("model cooldown: %#v", err)
				}
				if _, err := f.accounts.PruneExpiredModelQuotaBlocks(t.Context(), time.Now().Add(16*time.Minute), 20); err != nil {
					t.Fatal(err)
				}
				f.service.selector.ApplyInvalidation(repository.InvalidationEvent{Kind: repository.InvalidationAccountModelQuotaChanged, Provider: j.target.provider, AccountID: id, UpstreamModel: thinkingRecoveryModel})
				if err := pinned(thinkingRecoveryModel); err != nil {
					t.Fatalf("expiry: %v", err)
				}
			}
			if a := f.adapter.Attempts(); len(a) != 3 || a[2] != id || strings.Contains(string(f.adapter.requestBodies[2]), "PRIVATE_FIXTURE") {
				t.Fatalf("unsafe probe %v", a)
			}
			c, err := f.accounts.Get(t.Context(), id)
			if err != nil || !c.Enabled || c.CooldownUntil != nil || c.FailureCount != 0 {
				t.Fatal("account-wide health changed")
			}
		})
	}
}
