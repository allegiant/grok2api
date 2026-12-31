package gateway

import (
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/domain/clientkey"
)

func TestContinuationRecoveryProgression(t *testing.T) {
	f := newQualityAttemptFixture(t, scriptedBuildResponse{})
	ctx := t.Context()
	s := f.service
	s.ConfigureContinuationCheck("cooldown")
	target := continuationTarget{id: f.credentials[0].ID, provider: account.ProviderBuild}
	start := time.Now().UTC()
	s.holdContinuation(ctx, target, probeWrongTool)
	claim := func(now time.Time, want int) account.ContinuationRecovery {
		t.Helper()
		h, got, err := f.accounts.ClaimContinuationRecovery(ctx, thinkingRecoveryModel, now, now.Add(2*time.Minute))
		if err != nil || got != (want > 0) || got && (h.Failures != want || h.Provider != target.provider || h.AccountID != target.id || h.ClaimID == "") {
			t.Fatalf("want stage %d, got %+v, claimed=%t err=%v", want, h, got, err)
		}
		return h
	}
	checkRoute := func(block bool) {
		t.Helper()
		lease, err := s.selector.Acquire(ctx, target.provider, 0, thinkingRecoveryModel, "", "sticky", nil, false)
		if lease != nil {
			lease.Release()
		}
		var unavailable *SelectionUnavailableError
		if block && (!errors.As(err, &unavailable) || unavailable.Reason != SelectionModelCooling) || !block && err != nil {
			t.Fatalf("blocked=%t, selection: %v", block, err)
		}
	}
	checkRoute(true)
	claim(start.Add(59*time.Minute), 0)
	now := start.Add(61 * time.Minute)
	old := claim(now, 1)
	claim(now.Add(time.Minute), 0)
	now = now.Add(3 * time.Minute)
	h := claim(now, 1)
	if ok, err := f.accounts.FinishContinuationRecovery(ctx, old, 0, time.Time{}); err != nil || ok {
		t.Fatalf("stale worker released a newer hold: %v %v", ok, err)
	}
	for _, step := range []struct {
		outcome probeOutcome
		stage   int
		delay   time.Duration
	}{
		{probeWrongTool, 2, 6 * time.Hour},
		{probeInconclusive, 2, 15 * time.Minute},
		{probeRecoveryLimited, 2, time.Hour},
		{probeWrongTool, 3, 24 * time.Hour},
		{probeWrongTool, 3, 24 * time.Hour},
	} {
		s.finishContinuationRecovery(ctx, h, continuationResult{outcome: step.outcome}, 1, now)
		// Delayed diagnostics must not reset the stage or deadline.
		s.holdContinuation(ctx, target, probeWrongTool)
		s.holdContinuation(ctx, target, probeReviewTimeout)
		now = now.Add(step.delay)
		claim(now.Add(-time.Second), 0)
		h = claim(now, step.stage)
		checkRoute(true)
	}
	s.finishContinuationRecovery(ctx, h, continuationResult{outcome: probePassed}, 1, now)
	checkRoute(false)
	claim(now.Add(48*time.Hour), 0)
	s.holdContinuation(ctx, target, probeWrongTool)
	claim(time.Now().UTC().Add(61*time.Minute), 1)
}

func TestContinuationRecoveryPinned(t *testing.T) {
	for _, tc := range []struct {
		name                    string
		status, attempts, stage int
		delay                   time.Duration
		quota                   bool
	}{
		{"text with positive reasoning", 200, 1, 2, 6 * time.Hour, false},
		{"rate limited", 429, 1, 1, 15 * time.Minute, false},
		{"real model quota still blocked", 200, 0, 1, 15 * time.Minute, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newQualityAttemptFixture(t, scriptedBuildResponse{status: tc.status, body: continuationSSE("only", continuationText, 243)})
			ctx := t.Context()
			s := f.service
			s.ConfigureContinuationCheck("cooldown")
			now := time.Now().UTC()
			h := account.ContinuationRecovery{AccountID: f.credentials[0].ID, Provider: account.ProviderBuild, UpstreamModel: thinkingRecoveryModel, NextProbeAt: now.Add(-time.Hour)}
			if ok, err := f.accounts.StartContinuationRecovery(ctx, h); !ok || err != nil {
				t.Fatal("could not start recovery", err)
			}
			if tc.quota {
				if err := f.accounts.UpsertModelQuotaBlock(ctx, account.ModelQuotaBlock{AccountID: h.AccountID, UpstreamModel: h.UpstreamModel, Reason: "quota", CooldownUntil: now.Add(time.Hour), UpdatedAt: now}); err != nil {
					t.Fatal(err)
				}
			}
			lease, err := s.selector.AcquirePinned(ctx, h.Provider, h.AccountID, 0, h.UpstreamModel, "", true)
			if err == nil || lease != nil {
				t.Fatal("overdue hold released before verification")
			}
			if !s.recoverContinuation(ctx, now) || s.recoverContinuation(ctx, now.Add(tc.delay-time.Second)) {
				t.Fatal("unexpected recovery schedule")
			}
			if a := f.adapter.Attempts(); len(a) != tc.attempts || len(a) > 0 && a[0] != h.AccountID {
				t.Fatalf("wrong diagnostic attempts %v", a)
			}
			due := time.Now().UTC().Add(tc.delay + time.Second)
			got, ok, err := f.accounts.ClaimContinuationRecovery(ctx, h.UpstreamModel, due, due.Add(time.Minute))
			if !ok || err != nil || got.Failures != tc.stage {
				t.Fatalf("stage %d: %+v %v", tc.stage, got, err)
			}
		})
	}
}

func TestContinuationRequiredText(t *testing.T) {
	output := `{"type":"reasoning","encrypted_content":"x","summary":[{"type":"summary_text","text":"thinking"}]},` + continuationText
	data := continuationSSE("test", output, 174)
	for _, tc := range []struct {
		name, choice, data string
		want               bool
	}{
		{"required", `"required"`, data, true},
		{"named", `{"type":"function","name":"lookup"}`, data, true},
		{"undeclared", `{"type":"function","name":"other"}`, data, false},
		{"auto", `"auto"`, data, false},
		{"none", `"none"`, data, false},
		{"short", `"required"`, strings.Replace(data, "32200", "512", 1), true},
		{"refusal", `"required"`, strings.Replace(data, "output_text", "refusal", 1), false},
		{"mixed", `"required"`, continuationSSE("test", output+","+continuationCall, 0), false},
		{"zero successful first tool", `"required"`, continuationSSE("test", continuationCall, 0), false},
		{"error", `"required"`, strings.Replace(data, `"status":"completed"`, `"status":"failed"`, 1), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newQualityAttemptFixture(t, scriptedBuildResponse{status: 200, body: tc.data})
			s := f.service
			s.ConfigureContinuationCheck("cooldown")
			raw := `{"model":"grok-4.7","stream":true,"reasoning":{"effort":"high","summary":"auto"},"tools":[{"type":"function","name":"lookup"}],"input":"Call lookup","tool_choice":` + tc.choice + `}`
			res, err := s.CreateResponse(t.Context(), Input{RequestID: "test", ClientKey: f.key, PublicModel: thinkingRecoveryModel, Streaming: true, Body: []byte(raw)})
			if err != nil {
				t.Fatal(err)
			}
			body, err := io.ReadAll(res.Body)
			res.Finalize(Usage{Reported: true, InputTokens: 32200, OutputTokens: 350}, "", "")
			res.Body.Close()
			if err != nil || string(body) != tc.data || len(f.adapter.Attempts()) != 1 || (len(s.continuationCheck.queue) == 1) != tc.want {
				t.Fatalf("unexpected stream or queue, queued=%d err=%v", len(s.continuationCheck.queue), err)
			}
		})
	}
	// An explicit client opt-in in an otherwise valid auto history also qualifies.
	req := inspectQualityRequest([]byte(`{"store":false,"tools":[{"type":"function","name":"lookup"}],"input":[{"type":"function_call","name":"lookup","call_id":"1"},{"type":"function_call_output","call_id":"1","output":"ok"}],"client_metadata":{"grok2api_tool_retry":"required"}}`), 1)
	if !req.requireFunction {
		t.Fatal("missing explicit client requirement")
	}
	s := NewService(nil, nil, nil, nil, nil, nil, nil, 1)
	s.ConfigureContinuationCheck("verify")
	st := &qualityScanState{protocol: qualityProtocolResponses, awaitToolChoice: true, continuation: &continuationSample{}}
	ObserveQualityChunk(st, []byte(data))
	s.observeContinuation(&qualityTail{state: st}, account.Credential{ID: 2, Provider: account.ProviderConsole}, 0, "", clientkey.AccountScope{})
	if len(s.continuationCheck.queue) != 1 {
		t.Fatal("missing Console text diagnostic")
	}
}

func TestBuildRequiredToolReviewAtLimit(t *testing.T) {
	const streamError = "upstream_stream_error"
	text := strings.Replace(continuationText, "done", strings.Repeat("a", 256), 1)
	complete := strings.Replace(continuationSSE("test", text, 123), "32200", "1024", 1)
	limited := strings.Replace(strings.ReplaceAll(complete, "completed", "incomplete"), `"status":"incomplete"`, `"status":"incomplete","incomplete_details":{"reason":"max_output_tokens"}`, 1)
	partial := "data: " + `{"type":"response.function_call_arguments.delta","delta":"{"}` + "\n\n" + limited
	for _, tc := range []struct {
		name, choice, data, code string
		want                     continuationSignal
	}{
		{"short prompt no summary", "required", complete, "", missingFunction},
		{"limit", "required", limited, streamError, cappedFunction},
		{"incomplete message", "required", strings.Replace(limited, `"role":"assistant"`, `"role":"assistant","status":"incomplete"`, 1), streamError, cappedFunction},
		{"auto", "auto", limited, streamError, ""},
		{"no text", "required", strings.Replace(limited, text, `{"type":"reasoning"}`, 1), streamError, ""},
		{"small cap", "required", strings.Replace(limited, text, continuationText, 1), streamError, ""},
		{"no billing", "required", strings.Replace(limited, "1024", "0", 1), streamError, ""},
		{"filter", "required", strings.Replace(limited, "max_output_tokens", "content_filter", 1), streamError, ""},
		{"refusal", "required", strings.Replace(limited, `"type":"output_text"`, `"type":"refusal"`, 1), streamError, ""},
		{"partial arguments", "required", partial, streamError, ""},
		{"bad json", "required", "data: invalid\n\n" + limited, streamError, ""},
		{"cancelled", "required", limited, "request_canceled", ""},
		{"failed", "required", strings.ReplaceAll(limited, "incomplete", "failed"), streamError, ""},
		{"duplicate", "required", limited + limited, streamError, ""},
		{"timeout", "required", limited, "upstream_stream_idle_timeout", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newQualityAttemptFixture(t, scriptedBuildResponse{status: 200, body: tc.data})
			s := f.service
			s.ConfigureContinuationCheck("cooldown")
			body := `{"model":"grok-4.7","stream":true,"tools":[{"type":"function","name":"lookup"}],"input":"Call lookup","tool_choice":"` + tc.choice + `"}`
			res, err := s.CreateResponse(t.Context(), Input{RequestID: "test", ClientKey: f.key, PublicModel: thinkingRecoveryModel, Streaming: true, Body: []byte(body)})
			if err != nil {
				t.Fatal(err)
			}
			data, err := io.ReadAll(res.Body)
			res.Finalize(Usage{Reported: true, InputTokens: 1024, OutputTokens: 350}, "test", tc.code)
			res.Body.Close()
			if err != nil || string(data) != tc.data || len(f.adapter.Attempts()) != 1 {
				t.Fatal("changed stream or performed inline retry")
			}
			var got continuationSignal
			select {
			case j := <-s.continuationCheck.queue:
				got = j.signal
				if j.target.id != f.adapter.Attempts()[0] {
					t.Fatal("queued wrong account")
				}
			default:
			}
			if got != tc.want {
				t.Fatalf("review %q want %q", got, tc.want)
			}
		})
	}
}
