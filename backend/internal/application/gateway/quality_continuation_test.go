package gateway

import (
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"
)

const toolHistory = `{"model":"grok-4.7","stream":true,"reasoning":{"effort":"xhigh"},"tools":[{"type":"function","name":"lookup"}],"input":[{"type":"message","role":"user","content":"lookup"},{"type":"reasoning","encrypted_content":"opaque"},{"type":"function_call","call_id":"c1","name":"lookup","arguments":"{}"},{"type":"function_call_output","call_id":"c1","output":"private-result"}`

func continuationReply(reasoned bool) scriptedBuildResponse {
	if reasoned {
		return scriptedBuildResponse{status: http.StatusOK, reasoningEffort: "xhigh", body: sse(
			`data: {"type":"response.completed","response":{"output":[{"type":"function_call","call_id":"good","name":"lookup","arguments":"{\"n\":549}"}],"usage":{"output_tokens":50,"output_tokens_details":{"reasoning_tokens":5}}}}`,
		)}
	}
	return scriptedBuildResponse{status: http.StatusOK, reasoningEffort: "xhigh", body: sse(
		`data: {"type":"response.completed","response":{"output":[{"type":"function_call","call_id":"bad","name":"lookup","arguments":"{\"n\":647}"}],"usage":{"output_tokens":45,"output_tokens_details":{"reasoning_tokens":0}}}}`,
	)}
}

func TestToolHistorySharedFailures(t *testing.T) {
	bad := continuationReply(false)
	text := scriptedBuildResponse{status: http.StatusOK, reasoningEffort: "xhigh", body: sse(
		`data: {"type":"response.output_text.delta","delta":"continuation without any reasoning"}`,
		`data: {"type":"response.completed","response":{"usage":{"output_tokens":42,"output_tokens_details":{"reasoning_tokens":0}}}}`,
	)}
	for _, test := range []struct {
		name         string
		laterMessage bool
		maxAttempts  int
		autoDisable  bool
		responses    []scriptedBuildResponse
		want         int
	}{
		{"three different accounts", false, 5, false, []scriptedBuildResponse{bad, bad, bad, bad, bad}, 3},
		{"later user message", true, 5, true, []scriptedBuildResponse{bad, bad, bad, bad, bad}, 3},
		{"mixed text and tools", false, 5, true, []scriptedBuildResponse{text, bad, text, bad}, 3},
		{"completed text after tool results", false, 5, true, []scriptedBuildResponse{text, text, text, text}, 3},
		{"lower configured budget", false, 2, false, []scriptedBuildResponse{bad, bad, bad}, 2},
		{"no replacement", false, 5, true, []scriptedBuildResponse{bad}, 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := newQualityAttemptFixture(t, test.responses...)
			f.service.UpdateQualityRetry(QualityRetryRuntime{Enabled: true, AutoDisable: test.autoDisable, MaxAttempts: test.maxAttempts, OnExhausted: qualityRetryFailOpen})
			var logs strings.Builder
			f.service.SetLogger(slog.New(slog.NewJSONHandler(&logs, nil)))
			body := toolHistory
			if test.laterMessage {
				body += `,{"type":"message","role":"user","content":"next"}`
			}
			result, err := f.service.CreateResponse(t.Context(), Input{
				RequestID: "shared", PublicModel: "grok-4.7", ClientKey: f.key, Streaming: true,
				PromptCacheKey: "same-session", Body: []byte(body + `]}`),
			})
			var failure *UpstreamFailure
			if result != nil || !errors.As(err, &failure) || failure.Code != ErrorQualityDegraded || failure.HTTPStatus != http.StatusServiceUnavailable {
				t.Fatalf("expected a closed quality rejection, got result %v, err %v", result, err)
			}
			if attempts := f.adapter.Attempts(); len(attempts) != test.want {
				t.Fatalf("attempts=%v, want %d", attempts, test.want)
			}
			for _, id := range f.adapter.Attempts() {
				c, err := f.accounts.Get(t.Context(), id)
				if err != nil || !c.Enabled || c.CooldownUntil != nil || isMissingThinkingStrike(c.LastError) {
					t.Fatalf("unexpected penalty for account %d, err=%v", id, err)
				}
			}
			records, _, err := f.audits.List(t.Context(), 0, 10)
			if err != nil || len(records) != test.want+1 {
				t.Fatalf("audit records=%d, err=%v", len(records), err)
			}
			final := 0
			for _, record := range records {
				if record.StatusCode != http.StatusServiceUnavailable {
					continue
				}
				final++
				detail, err := f.audits.Get(t.Context(), record.ID)
				if err != nil || len(detail.Attempts) != test.want {
					t.Fatalf("audited attempts=%d, err=%v", len(detail.Attempts), err)
				}
			}
			if final != 1 {
				t.Fatalf("expected one 503 audit, got %d", final)
			}
			if strings.Contains(logs.String(), "private-result") || !strings.Contains(logs.String(), "quality_continuation_penalty_deferred") {
				t.Fatal("missing or unsafe continuation diagnostics")
			}
		})
	}
}

func TestToolHistoryReplacementEvidence(t *testing.T) {
	bad, good := continuationReply(false), continuationReply(true)
	for _, test := range []struct {
		name         string
		replies      []scriptedBuildResponse
		finalError   string
		usage        Usage
		wantCooldown bool
	}{
		{"one isolated failure", []scriptedBuildResponse{bad, good}, "", Usage{Reported: true, OutputTokens: 50, ReasoningTokens: 5}, true},
		{"third account recovers", []scriptedBuildResponse{bad, bad, good}, "", Usage{Reported: true, OutputTokens: 50, ReasoningTokens: 5}, false},
		{"aborted stream", []scriptedBuildResponse{bad, good}, "request_canceled", Usage{Reported: true, ReasoningTokens: 5}, false},
		{"unreported usage", []scriptedBuildResponse{bad, good}, "", Usage{}, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := newQualityAttemptFixture(t, test.replies...)
			f.service.UpdateQualityRetry(QualityRetryRuntime{Enabled: true, MaxAttempts: 5, AccountCooldown: 24 * time.Hour, OnExhausted: qualityRetryFailClosed})
			result, err := f.service.CreateResponse(t.Context(), Input{RequestID: "comparison", PublicModel: "grok-4.7", ClientKey: f.key, Streaming: true, PromptCacheKey: "session", Body: []byte(toolHistory + `]}`)})
			if err != nil {
				t.Fatal(err)
			}
			defer result.Body.Close()
			wire, err := io.ReadAll(result.Body)
			if err != nil || !strings.Contains(string(wire), "549") || strings.Contains(string(wire), "647") {
				t.Fatalf("unexpected tool delivered, err=%v", err)
			}
			first, err := f.accounts.Get(t.Context(), f.adapter.Attempts()[0])
			if err != nil || first.CooldownUntil != nil || !first.Enabled {
				t.Fatalf("penalized before stream finalization, err=%v", err)
			}
			result.Finalize(test.usage, "", test.finalError)
			for i, id := range f.adapter.Attempts() {
				c, err := f.accounts.Get(t.Context(), id)
				if err != nil {
					t.Fatal(err)
				}
				if i == 0 && test.wantCooldown {
					if c.CooldownUntil == nil || time.Until(*c.CooldownUntil) < 23*time.Hour || c.LastError != lastErrorMissingThinking {
						t.Fatal("missing isolated account penalty")
					}
				} else if !c.Enabled || c.CooldownUntil != nil || isMissingThinkingStrike(c.LastError) {
					t.Fatalf("unexpected penalty for %d", id)
				}
			}
		})
	}
}

func TestToolHistoryTimeoutIsNotAConfirmedFailureOrFallback(t *testing.T) {
	bad := continuationReply(false)
	reader, writer := io.Pipe()
	defer reader.Close()
	defer writer.Close()
	go func() {
		_, _ = io.WriteString(writer, sse(`data: {"type":"response.output_text.delta","delta":"unfinished assistant text without final usage"}`))
	}()
	timeout := scriptedBuildResponse{status: http.StatusOK, reasoningEffort: "xhigh", stream: reader}
	f := newQualityAttemptFixture(t, timeout, bad, bad, bad, continuationReply(true))
	f.service.UpdateQualityRetry(QualityRetryRuntime{
		Enabled: true, MaxAttempts: 5, OnExhausted: qualityRetryFailOpen, HoldTimeout: 200 * time.Millisecond,
	})
	result, err := f.service.CreateResponse(t.Context(), Input{
		RequestID: "tool-timeout", PublicModel: "grok-4.7", ClientKey: f.key, Streaming: true,
		PromptCacheKey: "session", Body: []byte(toolHistory + `]}`),
	})
	var failure *UpstreamFailure
	if result != nil || !errors.As(err, &failure) || failure.Code != ErrorQualityDegraded {
		t.Fatalf("timeout must not become a fallback after confirmed failures, got response %v, err %v", result != nil, err)
	}
	attempts := f.adapter.Attempts()
	if len(attempts) != 4 {
		t.Fatalf("expected timeout plus three confirmed failures, got %v", attempts)
	}
	for i, id := range attempts {
		c, err := f.accounts.Get(t.Context(), id)
		if err != nil || (c.CooldownUntil != nil) != (i == 0) || (i == 0 && c.LastError != "observation_timeout") || isMissingThinkingStrike(c.LastError) {
			t.Fatalf("unexpected penalty on attempt %d, err=%v", i+1, err)
		}
	}
}

func TestToolHistoryDelayedPenaltyPreservesNewerCooldown(t *testing.T) {
	f := newQualityAttemptFixture(t, continuationReply(false))
	failedAt := time.Now().UTC()
	previous := f.credentials[0]
	until := failedAt.Add(time.Hour)
	if err := f.accounts.UpdateHealth(t.Context(), previous.ID, previous.Provider, 1, &until, "newer_failure", false); err != nil {
		t.Fatal(err)
	}
	if err := f.service.applyIsolatedContinuationPenalty(t.Context(), "newer", previous.ID, failedAt, QualityRetryRuntime{AutoDisable: true}); err != nil {
		t.Fatal(err)
	}
	c, err := f.accounts.Get(t.Context(), previous.ID)
	if err != nil || !c.Enabled || c.CooldownUntil == nil || c.LastError != "newer_failure" || c.FailureCount != 1 {
		t.Fatalf("a delayed decision replaced a newer health record, err=%v", err)
	}
}

func TestToolHistoryRespectsConfiguredSessionRecovery(t *testing.T) {
	for _, after := range []int{1, 3} {
		bad := continuationReply(false)
		replies := []scriptedBuildResponse{bad, bad, bad}
		f := newQualityAttemptFixture(t, append(replies[:after], continuationReply(true))...)
		f.service.UpdateQualityRetry(QualityRetryRuntime{
			Enabled: true, MaxAttempts: 5, OnExhausted: qualityRetryFailClosed,
			ContinuationRecoveryEnabled: true, ContinuationRecoveryAfter: after,
		})
		result, err := f.service.CreateResponse(t.Context(), Input{
			RequestID: "history-recovery", PublicModel: "grok-4.7", ClientKey: f.key, Streaming: true,
			PromptCacheKey: "session", Body: []byte(toolHistory + `]}`),
		})
		if err != nil {
			t.Fatal(err)
		}
		_, err = io.ReadAll(result.Body)
		result.Body.Close()
		result.Finalize(Usage{Reported: true, ReasoningTokens: 5, OutputTokens: 50}, "", "")
		keys := f.adapter.PromptCacheKeys()
		if err != nil || len(keys) != after+1 || keys[after] != nextContinuationRecoverySession(keys[0], 1) {
			t.Fatalf("configured recovery after %d failures did not run, err=%v", after, err)
		}
		for _, id := range f.adapter.Attempts() {
			c, err := f.accounts.Get(t.Context(), id)
			if err != nil || !c.Enabled || c.CooldownUntil != nil || isMissingThinkingStrike(c.LastError) {
				t.Fatalf("changed session penalized account %d, err=%v", id, err)
			}
		}
	}
}
