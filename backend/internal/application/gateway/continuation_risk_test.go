package gateway

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/domain/audit"
	"github.com/chenyme/grok2api/backend/internal/domain/clientkey"
	"github.com/chenyme/grok2api/backend/internal/infra/persistence/relational"
	"github.com/chenyme/grok2api/backend/internal/infra/provider"
)

func TestContinuationReviewTimeout(t *testing.T) {
	for _, route := range []string{"Build", "Console"} {
		t.Run(route, func(t *testing.T) {
			ctx := t.Context()
			f, ids, a := deliveryFixture(t, route)
			s := f.service
			p := account.ProviderBuild
			if route == "Console" {
				p = account.ProviderConsole
				models := s.models.(*relational.ModelRepository)
				supported := []string{thinkingRecoveryModel, "grok-4.6"}
				if err := models.UpsertDiscovered(ctx, p, supported); err != nil {
					t.Fatal(err)
				}
				if err := models.ReplaceAccountCapabilities(ctx, ids[0], supported, time.Now().UTC()); err != nil {
					t.Fatal(err)
				}
			}
			target := continuationTarget{provider: p, id: ids[0]}
			now := time.Now().UTC()
			m := s.continuationCheck
			m.observe(now, target, "short-stop", shortFollowupStop)
			a.responses[ids[0]] = []scriptedBuildResponse{{status: 200, stream: io.NopCloser(io.MultiReader(
				strings.NewReader(": keepalive\n\n"), iotest.ErrReader(context.DeadlineExceeded)))}}
			s.runContinuationJob(ctx, <-m.queue)
			if len(a.Attempts()) != 1 {
				t.Fatalf("unexpected inline retry: %v", a.Attempts())
			}
			check := func(model string, held bool) {
				t.Helper()
				l, err := s.selector.AcquirePinned(ctx, p, ids[0], 0, model, "", true)
				if l != nil {
					l.Release()
				}
				var unavailable *SelectionUnavailableError
				if held && (!errors.As(err, &unavailable) || unavailable.Reason != SelectionModelCooling) || !held && err != nil {
					t.Fatalf("model=%s held=%t err=%v", model, held, err)
				}
			}
			check(thinkingRecoveryModel, true)
			check("grok-4.6", false)
			claim := func(at time.Time, failures int) account.ContinuationRecovery {
				t.Helper()
				h, ok, err := f.accounts.ClaimContinuationRecovery(ctx, thinkingRecoveryModel, at, at.Add(time.Minute))
				if err != nil || ok != (failures >= 0) || ok && (h.AccountID != ids[0] || h.Failures != failures || h.PendingReview != (failures == 0)) {
					t.Fatalf("failures=%d claim=%+v ok=%t err=%v", failures, h, ok, err)
				}
				return h
			}
			claim(now.Add(14*time.Minute), -1)
			at := now.Add(16 * time.Minute)
			h := claim(at, 0)
			if route == "Console" {
				s.finishContinuationRecovery(ctx, h, continuationResult{outcome: probePassed}, 1, at)
				check(thinkingRecoveryModel, false)
				claim(at.Add(time.Hour), -1)
				return
			}
			s.finishContinuationRecovery(ctx, h, continuationResult{outcome: probeInconclusive}, 1, at)
			check(thinkingRecoveryModel, true)
			at = at.Add(15 * time.Minute)
			h = claim(at, 0)
			s.finishContinuationRecovery(ctx, h, continuationResult{outcome: probeWrongTool}, 1, at)
			claim(at.Add(time.Hour-time.Second), -1)
			at = at.Add(time.Hour)
			h = claim(at, 1)
			s.finishContinuationRecovery(ctx, h, continuationResult{outcome: probePassed}, 1, at)
			check(thinkingRecoveryModel, false)
		})
	}
}

func TestContinuationTimeoutRequiresCurrentCooldownJob(t *testing.T) {
	for _, mode := range []string{"verify", "superseded", "limited", "shutdown", "terminal"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			f, ids, a := deliveryFixture(t, "Build")
			if mode == "verify" {
				f.service.ConfigureContinuationCheck("verify")
			}
			m := f.service.continuationCheck
			target := continuationTarget{provider: account.ProviderBuild, id: ids[0]}
			m.observe(time.Now(), target, "a", shortFollowupStop)
			reply := scriptedBuildResponse{err: context.DeadlineExceeded}
			switch mode {
			case "shutdown":
				reply = scriptedBuildResponse{status: 200, stream: continuationProbeBody{iotest.ErrReader(context.DeadlineExceeded), cancel}}
			case "terminal":
				reply = scriptedBuildResponse{status: 200, stream: io.NopCloser(io.MultiReader(
					strings.NewReader(continuationSSE("complete", continuationCall, 8)), iotest.ErrReader(context.DeadlineExceeded)))}
			case "limited":
				reply = scriptedBuildResponse{status: 200, stream: io.NopCloser(io.MultiReader(
					strings.NewReader("data: {\"type\":\"error\",\"error\":{\"status\":429}}\n\n"), iotest.ErrReader(context.DeadlineExceeded)))}
			case "superseded":
				reply = scriptedBuildResponse{status: 200, stream: continuationProbeBody{iotest.ErrReader(context.DeadlineExceeded), func() {
					m.observe(time.Now(), target, "b", withSummary)
				}}}
			}
			a.responses[ids[0]] = []scriptedBuildResponse{reply}
			f.service.runContinuationJob(ctx, <-m.queue)
			l, err := f.service.selector.AcquirePinned(t.Context(), target.provider, ids[0], 0, thinkingRecoveryModel, "", true)
			if err != nil {
				t.Fatal(err)
			}
			l.Release()
		})
	}
}

func tinyTextSSE(id string, total, reasoning int) string {
	return strings.Replace(continuationSSE(id, continuationText, reasoning), `"output_tokens":350`, fmt.Sprintf(`"output_tokens":%d`, total), 1)
}

func TestShortReasonedTextScope(t *testing.T) {
	const text = "data: {\"type\":\"response.output_text.delta\",\"delta\":\"done\"}\n\n"
	match := tinyTextSSE("a", 800, 784)
	for _, tc := range []struct {
		name, prefix, end string
		gap               time.Duration
		want              bool
	}{
		{"edge", text, match, 200 * time.Millisecond, true},
		{"slow", text, match, 200*time.Millisecond + 1, false},
		{"small", text, tinyTextSSE("b", 799, 798), 0, false},
		{"larger answer", text, tinyTextSSE("b", 800, 783), 0, false},
		{"invalid usage", text, tinyTextSSE("b", 800, 801), 0, false},
		{"not reported", text, strings.Replace(match, "reasoning_tokens", "unknown", 1), 0, false},
		{"summary", referenceDelta + text, match, 0, false},
		{"tool", "", strings.Replace(match, continuationText, continuationCall, 1), 0, false},
		{"refusal", "", strings.Replace(match, "output_text", "refusal", 1), 0, false},
		{"incomplete", text, strings.ReplaceAll(match, "completed", "incomplete"), 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := new(Service)
				s.ConfigureContinuationCheck("verify")
				tail := &qualityTail{state: &qualityScanState{protocol: qualityProtocolResponses, continuation: &continuationSample{watchShortText: true, firstTurn: true}}}
				ObserveQualityChunk(tail.state, []byte(tc.prefix))
				time.Sleep(tc.gap)
				ObserveQualityChunk(tail.state, []byte(tc.end))
				time.Sleep(time.Second)
				s.observeContinuation(tail, account.Credential{Provider: account.ProviderBuild, ID: 1}, 0, "", clientkey.AccountScope{})
				if got := s.continuationCheck.history[1].shortID != ""; got != tc.want {
					t.Fatalf("recorded=%t want=%t", got, tc.want)
				}
			})
		})
	}
}

func TestShortReasonedTextBackgroundOnly(t *testing.T) {
	for _, route := range []string{"Build", "Console"} {
		for _, op := range []audit.Operation{audit.OperationResponses, audit.OperationChat, audit.OperationMessages} {
			t.Run(route+"/"+string(op), func(t *testing.T) {
				f, ids, a := deliveryFixture(t, route)
				s := f.service
				s.ConfigureZeroReasoningBlock(false)
				s.ConfigureZeroReasoningBurst(route == "Build")
				m := s.continuationCheck
				call, body := s.CreateResponse, `{"model":"grok-4.7","stream":true,"input":"answer","reasoning":{"effort":"low"}}`
				switch op {
				case audit.OperationChat:
					call, body = s.CreateChatCompletion, `{"model":"grok-4.7","stream":true,"messages":[{"role":"user","content":"answer"}],"reasoning_effort":"medium"}`
				case audit.OperationMessages:
					call, body = s.CreateMessage, `{"model":"grok-4.7","stream":true,"messages":[{"role":"user","content":"answer"}],"thinking":{"type":"enabled","budget_tokens":1024},"max_tokens":4096}`
				}
				for i, sample := range []struct {
					id               string
					total, reasoning int
				}{{"a", 836, 827}, {"a", 836, 827}, {"b", 2706, 2705}} {
					wire := "data: {\"type\":\"response.output_text.delta\",\"delta\":\"done\"}\n\n" + tinyTextSSE(sample.id, sample.total, sample.reasoning)
					a.responses[ids[0]] = []scriptedBuildResponse{{status: 200, body: wire}}
					res, err := call(t.Context(), Input{RequestID: fmt.Sprint(i), ClientKey: f.key, PublicModel: route + "/grok-4.7", Streaming: true, Body: []byte(body)})
					if err != nil {
						t.Fatal(err)
					}
					out, err := io.ReadAll(res.Body)
					res.Finalize(Usage{Reported: true, InputTokens: 32200, OutputTokens: int64(sample.total), ReasoningTokens: int64(sample.reasoning)}, "", "")
					res.Body.Close()
					if err != nil || !strings.Contains(string(out), "done") || op == audit.OperationResponses && string(out) != wire || len(a.Attempts()) != i+1 || len(m.queue) != i/2 {
						t.Fatalf("turn %d: err=%v calls=%v queue=%d", i, err, a.Attempts(), len(m.queue))
					}
				}
				if j := <-m.queue; j.signal != shortReasonedText || j.target.id != ids[0] {
					t.Fatalf("wrong check: %+v", j)
				}
			})
		}
	}
}

func TestShortReasonedTextWindow(t *testing.T) {
	s := new(Service)
	s.ConfigureContinuationCheck("verify")
	m := s.continuationCheck
	a := continuationTarget{provider: account.ProviderBuild, id: 1}
	b := continuationTarget{provider: account.ProviderBuild, id: 2}
	now := time.Now()
	m.observe(now, a, "one", shortReasonedText)
	m.observe(now, b, "two", shortReasonedText)
	m.observe(now, a, "other", withoutSummary)
	now = now.Add(continuationWindow + time.Second)
	m.observe(now, a, "three", shortReasonedText)
	m.observe(now, a, "summary", textWithSummary)
	m.observe(now, a, "four", shortReasonedText)
	if len(m.queue) != 0 || !m.observe(now, a, "five", shortReasonedText) {
		t.Fatalf("expected a single review for the last two observations, queue=%d", len(m.queue))
	}
	m.observe(now, b, "required", missingFunction)
	for _, target := range []continuationTarget{a, b} {
		tail := &qualityTail{state: &qualityScanState{protocol: qualityProtocolResponses, continuation: &continuationSample{watchShortText: true, requiredOnly: true}}}
		ObserveQualityChunk(tail.state, []byte(referenceDelta+tinyTextSSE("live", 1061, 1052)))
		s.observeContinuation(tail, account.Credential{Provider: target.provider, ID: target.id}, 0, "", clientkey.AccountScope{})
	}
	if m.history[a.id].pending != nil || m.history[b.id].pending == nil {
		t.Fatal("new summary should cancel only the short text review")
	}
}

func TestShortReasonedTextConsoleFirstKey(t *testing.T) {
	for _, op := range []audit.Operation{audit.OperationResponses, audit.OperationChat, audit.OperationMessages} {
		for _, saved := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/saved=%t", op, saved), func(t *testing.T) {
				f, ids, a := deliveryFixture(t, "Console")
				ctx, s := t.Context(), f.service
				s.ConfigureZeroReasoningBlock(false)
				s.ConfigureZeroReasoningBurst(true)
				if err := f.accounts.UpdateConsoleAPIKeyID(ctx, ids[0], ""); err != nil {
					t.Fatal(err)
				}
				if saved {
					s.providers = provider.NewRegistry(a, burstConsoleAdapter{guardConsoleAdapter{a}, f.accounts.UpdateConsoleAPIKeyID})
				}
				call, field := s.CreateResponse, `"input":"answer"`
				if op != audit.OperationResponses {
					call, field = s.CreateChatCompletion, `"messages":[{"role":"user","content":"answer"}]`
					if op == audit.OperationMessages {
						call = s.CreateMessage
					}
				}
				body := []byte(`{"model":"grok-4.7","stream":true,"reasoning":{"effort":"xhigh","summary":"concise"},` + field + `}`)
				for i, n := range []int{855, 900} {
					id := fmt.Sprintf("first-key-%d", i)
					wire := "data: {\"type\":\"response.output_text.delta\",\"delta\":\"done\"}\n\n" + tinyTextSSE(id, n, n-1)
					a.responses[ids[0]] = []scriptedBuildResponse{{status: 200, body: wire}}
					res, err := call(ctx, Input{ClientKey: f.key, PublicModel: "Console/grok-4.7", RequestID: id, Streaming: true, Body: body, PromptCacheSeed: "first-key"})
					if err != nil {
						t.Fatal(err)
					}
					data, err := io.ReadAll(res.Body)
					res.Finalize(Usage{Reported: true, InputTokens: 32200, OutputTokens: int64(n), ReasoningTokens: int64(n - 1)}, id, "")
					res.Body.Close()
					m := s.continuationCheck
					wantID, wantJobs := "", 0
					if saved {
						wantID, wantJobs = id, i
					}
					if err != nil || !strings.Contains(string(data), "done") || len(a.Attempts()) != i+1 || a.Attempts()[i] != ids[0] ||
						m.history[ids[0]].shortID != wantID || len(m.queue) != wantJobs {
						t.Fatalf("turn %d: err=%v calls=%v recorded=%q queued=%d", i, err, a.Attempts(), m.history[ids[0]].shortID, len(m.queue))
					}
				}
			})
		}
	}
}
