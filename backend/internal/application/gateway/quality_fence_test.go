package gateway

import (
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
	}{
		{"requested delimiter after tool", user + "," + result, bare},
		{"bare fence after tool", result, bare},
		{"split deltas and whitespace", result, sse(delta(" \n`"), delta("``\n"), done(zero))},
		{"final snapshot only", result, sse(snapshot)},
		{"repeated snapshots", result, sse(delta(fence), fmt.Sprintf(`data: {"type":"response.output_item.done","item":%s}`, message), snapshot)},
		{"additional declarations", result + `,{"type":"additional_tools","tools":[]}`, bare},
		{"plain user request", user, bare},
		{"new user turn", result + "," + user, bare},
		{"genuine short reply", result, ok},
		{"number", result, sse(delta("7"), done(zero))},
		{"single backtick", result, sse(delta("`"), done(zero))},
		{"separated backticks", result, sse(delta("`"), delta(" "), delta("``"), done(zero))},
		{"continued delimiter", result, sse(delta(fence), delta("`"), done(zero))},
		{"inline code", result, sse(delta("`x`"), done(zero))},
		{"fence followed by code", result, sse(delta(fence), delta("\nx\n"+fence), done(`"usage":{"output_tokens":3,"output_tokens_details":{"reasoning_tokens":0}}`))},
		{"later snapshot supplies text", result, sse(delta(fence), done(zero+`,"output":[{"type":"message","content":[{"type":"output_text","text":"ok"}]}]`))},
		{"missing reasoning usage", result, sse(delta(fence), done(`"usage":{"output_tokens":1}`))},
		{"incomplete stream", result, sse(delta(fence), `data: {"type":"response.incomplete","response":{`+zero+`}}`)},
		{"reasoning evidence", result, sse(`data: {"type":"response.reasoning_text.delta","delta":"considering"}`, delta(fence), done(zero))},
		{"reported reasoning", result, sse(delta(fence), done(`"usage":{"output_tokens":3,"output_tokens_details":{"reasoning_tokens":2}}`))},
		{"refusal", result, sse(`data: {"type":"response.refusal.delta","delta":"`+fence+`"}`, done(zero))},
		{"tool call", result, sse(delta(fence), done(zero+`,"output":[{"type":"function_call","call_id":"next","name":"lookup","arguments":"{}"}]`))},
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
			if err != nil || string(data) != tc.wire || len(f.adapter.Attempts()) != 1 {
				t.Fatalf("attempts=%v, want single pass, body=%q, err=%v", f.adapter.Attempts(), data, err)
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
