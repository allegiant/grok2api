package gateway

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

func encryptedReasoningStream(size int, extra string) string {
	item := fmt.Sprintf(`{"id":"r","type":"reasoning","encrypted_content":"%s","summary":[]}`, strings.Repeat("x", size))
	return sse(
		`data: {"type":"response.output_item.added","item":{"type":"reasoning","id":"r"}}`,
		`data: {"type":"response.output_item.done","item":`+item+`}`,
		fmt.Sprintf(`data: {"type":"response.completed","response":{"id":"resp","output":[%s%s],"usage":{"input_tokens":32503,"output_tokens":629,"output_tokens_details":{"reasoning_tokens":629}}}}`, item, extra),
	)
}

func TestQualityEncryptedReasoningOnly(t *testing.T) {
	const floor = 629 * defaultEncryptedBytesPerReasoningToken
	only := encryptedReasoningStream(3600, "")
	replace := func(from, to string) string { return strings.ReplaceAll(only, from, to) }
	for _, tc := range []struct {
		name, wire string
		empty      bool
	}{
		{"only encrypted reasoning", only, true},
		{"at threshold", encryptedReasoningStream(floor, ""), true},
		{"below threshold", encryptedReasoningStream(floor-1, ""), true},
		{"multiple reasoning items", encryptedReasoningStream(3600, `,{"type":"reasoning","encrypted_content":"more"}`), true},
		{"function call", encryptedReasoningStream(3600, `,{"type":"function_call","call_id":"f","name":"lookup","arguments":"{}"}`), false},
		{"message", encryptedReasoningStream(3600, `,{"type":"message","content":[{"type":"output_text","text":"ok"}]}`), false},
		{"refusal", encryptedReasoningStream(3600, `,{"type":"message","content":[{"type":"refusal","refusal":"No"}]}`), false},
		{"image", encryptedReasoningStream(3600, `,{"type":"image_generation_call","id":"m"}`), false},
		{"additional output tokens", replace(`"output_tokens":629`, `"output_tokens":630`), false},
		{"missing usage", replace(`"usage"`, `"unused"`), false},
		{"missing reasoning count", replace(`"reasoning_tokens":629`, `"reasoning_tokens":null`), false},
		{"incomplete", replace("response.completed", "response.incomplete"), false},
		{"failed", replace("response.completed", "response.failed"), false},
		{"text delta", sse(`data: {"type":"response.output_text.delta","delta":"ok"}`) + only, false},
		{"pending tool", sse(`data: {"type":"response.function_call_arguments.delta","delta":"{"}`) + only, false},
		{"reasoning delta", sse(`data: {"type":"response.reasoning_text.delta","delta":"ok"}`) + only, false},
		{"summary", replace(`"summary":[]`, `"summary":[{"type":"summary_text","text":"visible thinking"}]`), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state := qualityScanState{protocol: qualityProtocolResponses, reasoningEffort: "xhigh"}
			body := io.NopCloser(strings.NewReader(tc.wire))
			replay, verdict, obs, _, err := state.peekQualityStream(t.Context(), body, QualityRetryRuntime{Enabled: true}, time.Now())
			if err != nil {
				t.Fatal(err)
			}
			defer replay.Close()
			if data, err := io.ReadAll(replay); err != nil || string(data) != tc.wire {
				t.Fatalf("stream changed during inspection, err=%v", err)
			}
			if tc.empty {
				if verdict != QualityWithhold || obs.rule != qualityEmptyOutputRule || obs.penalizesAccount() {
					t.Fatalf("expected empty output without penalty, got %s (%s)", verdict, obs.rule)
				}
			} else if verdict != QualityDeliver {
				t.Fatalf("expected delivery, got %s (%s)", verdict, obs.rule)
			}
		})
	}
}

func TestQualityEncryptedReasoningOnlyRetry(t *testing.T) {
	const request = `{"model":"grok-4.7","stream":true,"reasoning":{"effort":"xhigh"},"input":[{"type":"function_call","name":"lookup","call_id":"c","arguments":"{}"},{"type":"function_call_output","call_id":"c","output":"ok"},{"type":"message","role":"user","content":"Continue."}]`
	blank := encryptedReasoningStream(3600, "")
	good := encryptedReasoningStream(3600, `,{"type":"function_call","call_id":"real","name":"lookup","arguments":"{}"}`)
	response := func(body string) scriptedBuildResponse {
		return scriptedBuildResponse{status: http.StatusOK, reasoningEffort: "xhigh", body: body}
	}
	for _, tc := range []struct {
		name, body, next, policy string
		attempts                 int
	}{
		{"recover on retry", request + "}", good, qualityRetryFailClosed, 2},
		{"exhausted", request + "}", blank, qualityRetryFailClosed, 2},
		{"no empty fallback", request + "}", blank, qualityRetryFailOpen, 2},
		{"non replayable", request + `,"tools":[{"type":"web_search"}]}`, blank, qualityRetryFailOpen, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newQualityAttemptFixture(t, response(blank), response(tc.next))
			f.service.UpdateQualityRetry(QualityRetryRuntime{Enabled: true, MaxAttempts: 2, AutoDisable: true, OnExhausted: tc.policy})
			out, err := f.service.CreateResponse(t.Context(), Input{RequestID: "encrypted-only", ClientKey: f.key, PublicModel: "grok-4.7", Streaming: true, Body: []byte(tc.body)})
			if out != nil {
				defer out.Body.Close()
			}
			if tc.next == good {
				if err != nil || out == nil {
					t.Fatalf("expected tool call on retry, err=%v", err)
				}
				data, err := io.ReadAll(out.Body)
				out.Finalize(Usage{OutputTokens: 629, ReasoningTokens: 629, Reported: true}, "", "")
				if err != nil || string(data) != good {
					t.Fatalf("unexpected retry stream, err=%v", err)
				}
			} else {
				var failure *UpstreamFailure
				if out != nil || !errors.As(err, &failure) || failure.Code != ErrorQualityDegraded || failure.HTTPStatus != http.StatusServiceUnavailable {
					t.Fatalf("expected 503 quality_degraded, output=%t err=%v", out != nil, err)
				}
			}
			attempts := f.adapter.Attempts()
			if len(attempts) != tc.attempts {
				t.Fatalf("attempts=%v, want %d", attempts, tc.attempts)
			}
			for _, id := range attempts {
				account, err := f.accounts.Get(t.Context(), id)
				if err != nil || !account.Enabled || account.CooldownUntil != nil {
					t.Fatalf("unexpected penalty on %d, err=%v", id, err)
				}
			}
		})
	}
}
