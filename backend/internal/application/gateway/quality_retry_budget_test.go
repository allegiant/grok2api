package gateway

import (
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func TestQualityRetryBudget(t *testing.T) {
	if _, fits := (QualityRetryRuntime{}).estimateRetry(time.Minute, 1); !fits {
		t.Fatal("zero budget should disable time estimates")
	}
	cfg := QualityRetryRuntime{RetryBudget: 45 * time.Second}
	for _, tc := range []struct {
		name     string
		attempts int
		elapsed  time.Duration
		fits     bool
	}{
		{"first attempt", 0, time.Minute, true},
		{"exact fit", 1, 22500 * time.Millisecond, true},
		{"over by one millisecond", 1, 22501 * time.Millisecond, false},
		{"use mean of two attempts", 2, 30 * time.Second, true},
		{"insufficient time for fourth", 3, 34 * time.Second, false},
		{"already over budget", 1, time.Minute, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, fits := cfg.estimateRetry(tc.elapsed, tc.attempts)
			if fits != tc.fits {
				t.Fatalf("fits = %t, want %t", fits, tc.fits)
			}
		})
	}
}

func TestQualityRetryBudgetInAttemptLoop(t *testing.T) {
	const request = `{"model":"grok-4.7","stream":true,"input":"answer","reasoning":{"effort":"low"}}`
	bad := sse(qualityReasoningEvidenceSSEComment+" 1794",
		`data: {"type":"response.output_text.delta","delta":"unverified"}`,
		`data: {"type":"response.completed","response":{"usage":{"output_tokens":806,"output_tokens_details":{"reasoning_tokens":803}}}}`)
	good := sse(qualityReasoningEvidenceSSEComment+" 6179",
		`data: {"type":"response.output_text.delta","delta":"435"}`,
		`data: {"type":"response.completed","response":{"usage":{"output_tokens":1116,"output_tokens_details":{"reasoning_tokens":1115}}}}`)
	reply := func(ms int, text string) scriptedBuildResponse {
		return scriptedBuildResponse{status: 200, headerDelay: time.Duration(ms) * time.Millisecond, body: text, reasoningEffort: "low"}
	}
	for _, tc := range []struct {
		name    string
		replies []scriptedBuildResponse
		want    int
		wire    string
	}{
		{"slow rejection", []scriptedBuildResponse{reply(42713, bad), reply(31873, good)}, 1, ""},
		{"reject after two attempts", []scriptedBuildResponse{reply(14000, bad), reply(18000, bad), reply(1, good)}, 2, ""},
		{"third attempt succeeds", []scriptedBuildResponse{reply(9854, bad), reply(14577, bad), reply(15389, good)}, 3, good},
		{"slow first success", []scriptedBuildResponse{reply(60000, good), reply(1, bad)}, 1, good},
		{"retry finishes late", []scriptedBuildResponse{reply(12000, bad), reply(48000, good)}, 2, good},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newQualityAttemptFixture(t, tc.replies...)
				f.service.SetThinkingRecoveryKey(f.key.ID)
				f.service.UpdateQualityRetry(QualityRetryRuntime{Enabled: true, MaxAttempts: 5, RetryBudget: 45 * time.Second})
				var logs strings.Builder
				f.service.SetLogger(slog.New(slog.NewJSONHandler(&logs, nil)))
				result, err := f.service.CreateResponse(t.Context(), Input{RequestID: "budget", Streaming: true, PublicModel: "grok-4.7", Body: []byte(request), ClientKey: f.key})
				if tc.wire == "" {
					var failure *UpstreamFailure
					if result != nil || !errors.As(err, &failure) || failure.HTTPStatus != http.StatusServiceUnavailable || failure.Code != ErrorQualityDegraded {
						t.Fatalf("expected quality rejection, got %v, %v", result, err)
					}
				} else {
					if err != nil {
						t.Fatal(err)
					}
					defer result.Body.Close()
					body, err := io.ReadAll(result.Body)
					result.Finalize(Usage{Reported: true, ReasoningTokens: 1115, OutputTokens: 1116}, "", "")
					if err != nil || string(body) != tc.wire {
						t.Fatalf("unexpected delivered body: %v", err)
					}
				}
				if got := len(f.adapter.Attempts()); got != tc.want {
					t.Fatalf("attempts = %d, want %d", got, tc.want)
				}
				if stopped := strings.Contains(logs.String(), "quality_retry_budget_exhausted"); stopped != (tc.wire == "") {
					t.Fatalf("budget stop logged = %t", stopped)
				}
				for i, c := range f.credentials {
					state, err := f.accounts.Get(t.Context(), c.ID)
					if err != nil {
						t.Fatal(err)
					}
					queued := state.LastError == lastErrorMissingThinking && state.CooldownUntil != nil
					if queued != (i < tc.want && tc.replies[i].body == bad) {
						t.Fatalf("attempt %d verification queued = %t", i+1, queued)
					}
				}
			})
		})
	}
}

func TestQualityRetryBudgetOtherPaths(t *testing.T) {
	const request = `{"model":"grok-4.7","stream":true,"input":"answer","reasoning":{"effort":"low"}}`
	text := sse(pendingReasoning, pendingText)
	short := sse(`data: {"type":"response.output_text.delta","delta":"OK"}`,
		`data: {"type":"response.completed","response":{"usage":{"output_tokens":7,"output_tokens_details":{"reasoning_tokens":0}}}}`)
	for _, tc := range []struct {
		name, input, first, policy string
	}{
		{"skip optional same-account retry", pendingToolBody, text, qualityRetryFailClosed},
		{"deliver held fallback", request, short, qualityRetryFailOpen},
		{"empty stream cannot retry", request, "", qualityRetryFailClosed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				first := scriptedBuildResponse{status: 200, reasoningEffort: "low", headerDelay: 24 * time.Second, body: tc.first}
				next := scriptedBuildResponse{status: 200, body: sse(pendingReasoning, pendingCall)}
				f := newQualityAttemptFixture(t, first, next)
				id := f.credentials[0].ID
				f.adapter.responses[id] = append(f.adapter.responses[id], next)
				f.service.UpdateQualityRetry(QualityRetryRuntime{Enabled: true, MaxAttempts: 2, OnExhausted: tc.policy, RetryBudget: 45 * time.Second})
				var logs strings.Builder
				f.service.SetLogger(slog.New(slog.NewJSONHandler(&logs, nil)))
				result, err := f.service.CreateResponse(t.Context(), Input{RequestID: "other", Streaming: true, PublicModel: "grok-4.7", Body: []byte(tc.input), ClientKey: f.key})
				if got := len(f.adapter.Attempts()); got != 1 || !strings.Contains(logs.String(), "quality_retry_budget_exhausted") {
					t.Fatalf("expected budget stop after first attempt, got %d attempts", got)
				}
				if tc.first == "" {
					if result != nil || err == nil {
						t.Fatalf("expected empty stream error, got %v, %v", result, err)
					}
					return
				}
				if err != nil {
					t.Fatal(err)
				}
				defer result.Body.Close()
				got, err := io.ReadAll(result.Body)
				result.Finalize(Usage{}, "", "")
				if err != nil || string(got) != tc.first {
					t.Fatalf("wrong final response: %v", err)
				}
			})
		})
	}
}
