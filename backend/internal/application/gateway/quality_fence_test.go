package gateway

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"testing"
)

func TestToolResultBareFence(t *testing.T) {
	const result = `{"type":"function_call_output","call_id":"first","output":"record"}`
	const user = `{"role":"user","content":"show the delimiter"}`
	const request = `{"model":"grok-4.7","stream":true,"reasoning":{"effort":"xhigh"},"input":[%s]}`
	const fence = "```"
	const zero = `"usage":{"output_tokens":1,"output_tokens_details":{"reasoning_tokens":0}}`
	delta := func(text string) string {
		return fmt.Sprintf(`data: {"type":"response.output_text.delta","delta":%q}`, text)
	}
	done := func(fields string) string { return `data: {"type":"response.completed","response":{` + fields + `}}` }
	message := fmt.Sprintf(`{"type":"message","content":[{"type":"output_text","text":%q}]}`, fence)
	snapshot := done(zero + `,"output":[` + message + `]`)
	bare := sse(delta(fence), done(zero))
	ok := sse(delta("好"), done(zero))
	for _, tc := range []struct {
		name, items, wire string
		retry             bool
	}{
		{"bare fence after tool", result, bare, true},
		{"split deltas and whitespace", result, sse(delta(" \n`"), delta("``\n"), done(zero)), true},
		{"final snapshot only", result, sse(snapshot), true},
		{"repeated snapshots", result, sse(delta(fence), fmt.Sprintf(`data: {"type":"response.output_item.done","item":%s}`, message), snapshot), true},
		{"additional declarations", result + `,{"type":"additional_tools","tools":[]}`, bare, true},
		{"plain user request", user, bare, false},
		{"new user turn", result + "," + user, bare, false},
		{"genuine short reply", result, ok, false},
		{"number", result, sse(delta("7"), done(zero)), false},
		{"single backtick", result, sse(delta("`"), done(zero)), false},
		{"separated backticks", result, sse(delta("`"), delta(" "), delta("``"), done(zero)), false},
		{"continued delimiter", result, sse(delta(fence), delta("`"), done(zero)), false},
		{"inline code", result, sse(delta("`x`"), done(zero)), false},
		{"fence followed by code", result, sse(delta(fence), delta("\nx\n"+fence), done(`"usage":{"output_tokens":3,"output_tokens_details":{"reasoning_tokens":0}}`)), false},
		{"later snapshot supplies text", result, sse(delta(fence), done(zero+`,"output":[{"type":"message","content":[{"type":"output_text","text":"ok"}]}]`)), false},
		{"missing reasoning usage", result, sse(delta(fence), done(`"usage":{"output_tokens":1}`)), false},
		{"incomplete stream", result, sse(delta(fence), `data: {"type":"response.incomplete","response":{`+zero+`}}`), false},
		{"reasoning evidence", result, sse(`data: {"type":"response.reasoning_text.delta","delta":"considering"}`, delta(fence), done(zero)), false},
		{"reported reasoning", result, sse(delta(fence), done(`"usage":{"output_tokens":3,"output_tokens_details":{"reasoning_tokens":2}}`)), false},
		{"refusal", result, sse(`data: {"type":"response.refusal.delta","delta":"`+fence+`"}`, done(zero)), false},
		{"tool call", result, sse(delta(fence), done(zero+`,"output":[{"type":"function_call","call_id":"next","name":"lookup","arguments":"{}"}]`)), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			response := func(body string) scriptedBuildResponse {
				return scriptedBuildResponse{status: http.StatusOK, reasoningEffort: "xhigh", body: body}
			}
			f := newQualityAttemptFixture(t, response(tc.wire), response(ok))
			f.service.UpdateQualityRetry(QualityRetryRuntime{Enabled: true, AutoDisable: true, MaxAttempts: 2})
			r, err := f.service.CreateResponse(t.Context(), Input{RequestID: "bare-fence", ClientKey: f.key, PublicModel: "grok-4.7", Streaming: true, Body: []byte(fmt.Sprintf(request, tc.items))})
			if err != nil {
				t.Fatal(err)
			}
			defer r.Body.Close()
			data, err := io.ReadAll(r.Body)
			r.Finalize(Usage{Reported: true, OutputTokens: 1}, "", "")
			want, attempts := tc.wire, 1
			if tc.retry {
				want, attempts = ok, 2
			}
			if err != nil || string(data) != want || len(f.adapter.Attempts()) != attempts {
				t.Fatalf("attempts=%v, want %d, body=%q, err=%v", f.adapter.Attempts(), attempts, data, err)
			}
			for _, id := range f.adapter.Attempts() {
				account, err := f.accounts.Get(t.Context(), id)
				if err != nil || !account.Enabled || account.CooldownUntil != nil {
					t.Fatalf("unexpected penalty on %d: %v", id, err)
				}
			}
		})
	}
}

func TestToolResultBareFenceExhaustion(t *testing.T) {
	const req = `{"model":"grok-4.7","stream":true,"reasoning":{"effort":"xhigh"},"input":[{"type":"function_call_output","call_id":"one","output":"result"}]`
	bad := scriptedBuildResponse{status: http.StatusOK, reasoningEffort: "xhigh", body: sse(
		`data: {"type":"response.output_text.delta","delta":"`+"```"+`"}`,
		`data: {"type":"response.completed","response":{"usage":{"output_tokens":1,"output_tokens_details":{"reasoning_tokens":0}}}}`,
	)}
	for _, tc := range []struct {
		name, policy, body string
		attempts           int
	}{
		{"strict", qualityRetryFailClosed, req + "}", 2},
		{"fail open cannot deliver a bare fence", qualityRetryFailOpen, req + "}", 2},
		{"non replayable", qualityRetryFailOpen, req + `,"tools":[{"type":"web_search"}]}`, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newQualityAttemptFixture(t, bad, bad, bad)
			f.service.UpdateQualityRetry(QualityRetryRuntime{Enabled: true, AutoDisable: true, MaxAttempts: 3, OnExhausted: tc.policy})
			r, err := f.service.CreateResponse(t.Context(), Input{RequestID: "exhaust-fence", ClientKey: f.key, PublicModel: "grok-4.7", Streaming: true, Body: []byte(tc.body)})
			if r != nil {
				defer r.Body.Close()
			}
			var failure *UpstreamFailure
			if r != nil || !errors.As(err, &failure) || failure.HTTPStatus != http.StatusServiceUnavailable || failure.Code != ErrorQualityDegraded || len(f.adapter.Attempts()) != tc.attempts {
				t.Fatalf("want quality rejection after %d attempts, got attempts=%v err=%v", tc.attempts, f.adapter.Attempts(), err)
			}
		})
	}
}
