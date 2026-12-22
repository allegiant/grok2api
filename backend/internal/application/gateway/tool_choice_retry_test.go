package gateway

import (
	"bytes"
	"encoding/json"
	"io"
	"strings"
	"testing"
	"time"
)

const pendingToolBody = `{"model":"grok-4.7","stream":true,"store":false,"tool_choice":"auto","reasoning":{"effort":"xhigh"},
 "client_metadata":{"grok2api_tool_retry":"required"},
 "tools":[{"type":"function","name":"lookup","parameters":{"type":"object"}}],
 "input":[{"role":"user","content":"verify inventory"},
 {"type":"function_call","call_id":"a","name":"lookup","arguments":"{}"},
 {"type":"function_call_output","call_id":"a","output":"one ticket left"}]}`

const pendingReasoning = `data: {"type":"response.reasoning_summary_text.delta","delta":"progress"}`
const pendingText = `data: {"type":"response.completed","response":{"status":"completed","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"plain reply"}]}],"usage":{"input_tokens":30100,"output_tokens":90,"output_tokens_details":{"reasoning_tokens":72}}}}`
const pendingCall = `data: {"type":"response.completed","response":{"status":"completed","output":[{"type":"function_call","name":"lookup","call_id":"b","arguments":"{}"}],"usage":{"input_tokens":30100,"output_tokens":91,"output_tokens_details":{"reasoning_tokens":73}}}}`

func TestToolChoiceRetryRequest(t *testing.T) {
	for _, tc := range []struct {
		from, to string
		eligible bool
	}{
		{"", "", true},
		{`"grok2api_tool_retry":"required"`, `"grok2api_tool_retry":"auto"`, true},
		{`"grok2api_tool_retry":"required"`, `"grok2api_tool_retry":"unknown"`, false},
		{`"tool_choice":"auto",`, "", true},
		{`"grok2api_tool_retry":"required"`, `"other":"required"`, false},
		{`"grok2api_tool_retry":"required"`, `"grok2api_tool_retry":true`, false},
		{`"store":false`, `"store":true`, false},
		{`"store":false,`, "", false},
		{`"store":false`, `"store":false,"previous_response_id":"prev"`, false},
		{`"store":false`, `"store":false,"conversation":"conv"`, false},
		{`"store":false`, `"store":false,"background":true`, false},
		{`"auto"`, `"none"`, false},
		{`"auto"`, `"required"`, false},
		{`"auto"`, `{"type":"function","name":"lookup"}`, false},
		{`"type":"function"`, `"type":"web_search"`, false},
		{`"tools":[`, `"tools":[{"type":"mcp"},`, false},
		{`"tools":[`, `"tools":[{"type":"unknown"},`, false},
		{`"input":[`, `"input":[{"type":"additional_tools","tools":[]},`, false},
		{`"input":[`, `"input":[{"type":"function_call","call_id":"a","name":"lookup"},`, false},
		{`"call_id":"a","output"`, `"call_id":"other","output"`, false},
		{`"output":"one ticket left"`, `"status":"incomplete","output":"one ticket left"`, false},
		{`"output":"one ticket left"}`, `"output":"one ticket left"},{"role":"user","content":"done"}`, false},
	} {
		body := []byte(strings.Replace(pendingToolBody, tc.from, tc.to, 1))
		if !json.Valid(body) {
			t.Fatal("invalid request fixture", tc)
		}
		if got := inspectQualityRequest(body, 8).toolRetryChoice; (got != "") != tc.eligible {
			t.Errorf("replacement %q got %q", tc.to, got)
		}
	}
}

func TestToolChoiceRetryStream(t *testing.T) {
	for _, tc := range []struct {
		name, extra, final string
		retry              bool
	}{
		{"plain", "", pendingText, true},
		{"item then usage", `data: {"type":"response.output_item.done","item":{"type":"message","role":"assistant","content":[{"type":"output_text","text":"done"}]}}`,
			`data: {"type":"response.completed","response":{"usage":{"output_tokens":90,"output_tokens_details":{"reasoning_tokens":72}}}}`, true},
		{"delta only", `data: {"type":"response.output_text.delta","delta":"partial"}`,
			`data: {"type":"response.completed","response":{"usage":{"output_tokens":90,"output_tokens_details":{"reasoning_tokens":72}}}}`, false},
		{"no reasoning", "", strings.Replace(pendingText, `"reasoning_tokens":72`, `"reasoning_tokens":0`, 1), false},
		{"function", "", pendingCall, false},
		{"argument delta", `data: {"type":"response.function_call_arguments.delta","delta":"x"}`, pendingText, false},
		{"late function", `data: {"type":"response.output_text.delta","delta":"wait"}`, pendingCall, false},
		{"partial call", `data: {"type":"response.output_item.added","item":{"type":"function_call"}}`, pendingText, false},
		{"custom", `data: {"type":"response.custom_tool_call_input.delta","delta":"x"}`, pendingText, false},
		{"refusal", `data: {"type":"response.refusal.delta","delta":"no"}`, pendingText, false},
		{"unknown", `data: {"type":"response.unknown"}`, pendingText, false},
		{"invalid", `data: {`, pendingText, false},
		{"done only", "", "data: [DONE]", false},
		{"missing usage", "", strings.Replace(pendingText, `"usage"`, `"ignored"`, 1), false},
		{"server tool", "", strings.Replace(pendingText, `"input_tokens"`, `"num_server_side_tools_used":1,"input_tokens"`, 1), false},
		{"refusal snapshot", "", strings.Replace(pendingText, `"output_text"`, `"refusal"`, 1), false},
		{"not completed", "", strings.Replace(pendingText, "response.completed", "response.incomplete", 1), false},
		{"failed", "", strings.Replace(pendingText, `"status":"completed"`, `"status":"failed"`, 1), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := normalizeQualityRetry(QualityRetryRuntime{HoldTimeout: time.Second})
			st := qualityScanState{protocol: qualityProtocolResponses, awaitToolChoice: true}
			ObserveQualityChunk(&st, []byte(sse(pendingReasoning)))
			if v, _ := st.classify(st.signals(), cfg); v != QualityWait {
				t.Fatal("committed reasoning too early")
			}
			for _, line := range []string{tc.extra, tc.final} {
				for _, b := range []byte(sse(line)) {
					ObserveQualityChunk(&st, []byte{b})
				}
			}
			_, obs := st.classify(st.signals(), cfg)
			if obs.retryToolChoice != tc.retry {
				t.Fatalf("retry=%v, want %v", obs.retryToolChoice, tc.retry)
			}
		})
	}
}

func TestToolChoiceRetryHoldTimeout(t *testing.T) {
	reader, writer := io.Pipe()
	defer writer.Close()
	head, tail := sse(pendingReasoning), sse(pendingText)
	go func() { _, _ = io.WriteString(writer, head) }()
	state := qualityScanState{protocol: qualityProtocolResponses, reasoningEffort: "xhigh", awaitToolChoice: true}
	replay, verdict, obs, _, err := state.peekQualityStream(t.Context(), reader, QualityRetryRuntime{HoldTimeout: 50 * time.Millisecond}, time.Now())
	if err != nil || verdict != QualityDeliver || !obs.signals.HoldExpired || obs.retryToolChoice {
		t.Fatalf("wrong timeout handoff: %s, %v, %v", verdict, obs, err)
	}
	defer replay.Close()
	go func() {
		_, _ = io.WriteString(writer, tail)
		_ = writer.Close()
	}()
	wire, err := io.ReadAll(replay)
	if err != nil || string(wire) != head+tail {
		t.Fatal("original stream lost on timeout")
	}
}

func TestToolChoiceRetrySameLease(t *testing.T) {
	for _, mode := range []string{"auto", "required"} {
		t.Run(mode, func(t *testing.T) {
			testToolChoiceRetrySameLease(t, mode)
		})
	}
}

func testToolChoiceRetrySameLease(t *testing.T, mode string) {
	body := strings.Replace(pendingToolBody, `"required"`, `"`+mode+`"`, 1)
	for _, tc := range []struct {
		name, first, second string
		maxAttempts, want   int
	}{
		{"recovered", sse(pendingReasoning, pendingText), sse(pendingReasoning, pendingCall), 3, 2},
		{"still text", sse(pendingReasoning, pendingText), sse(strings.Replace(pendingText, "plain reply", "second reply", 1)), 3, 2},
		{"already called", sse(pendingReasoning, pendingCall), "", 3, 1},
		{"refused", sse(pendingReasoning, strings.Replace(pendingText, `"output_text"`, `"refusal"`, 1)), "", 3, 1},
		{"partial tool", sse(pendingReasoning, `data: {"type":"response.output_item.added","item":{"type":"function_call"}}`, pendingText), "", 3, 1},
		{"budget exhausted", sse(pendingReasoning, pendingText), "", 1, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reply := func(wire string) scriptedBuildResponse {
				return scriptedBuildResponse{status: 200, reasoningEffort: "xhigh", body: wire}
			}
			f := newQualityAttemptFixture(t, reply(tc.first), reply("unexpected account"), reply("unexpected account"))
			first := f.credentials[0].ID
			f.adapter.responses[first] = append(f.adapter.responses[first], reply(tc.second), reply(sse(pendingText)))
			f.service.UpdateQualityRetry(QualityRetryRuntime{Enabled: true, MaxAttempts: tc.maxAttempts, HoldTimeout: time.Second})
			input := Input{RequestID: "retry-tools", ClientKey: f.key, PublicModel: "grok-4.7", Streaming: true, Body: []byte(body), PromptCacheKey: "tool-session"}
			result, err := f.service.CreateResponse(t.Context(), input)
			if err != nil {
				t.Fatal(err)
			}
			got, err := io.ReadAll(result.Body)
			result.Finalize(Usage{Reported: true, OutputTokens: 91, ReasoningTokens: 73}, "", "")
			result.Body.Close()
			if err != nil {
				t.Fatal(err)
			}
			ids := f.adapter.Attempts()
			if len(ids) != tc.want || ids[0] != first {
				t.Fatalf("attempts %v want %d", ids, tc.want)
			}
			if string(input.Body) != body || !bytes.Equal(f.adapter.requestBodies[0], input.Body) {
				t.Fatal("mutated input")
			}
			if tc.want == 1 {
				if string(got) != tc.first {
					t.Fatal("first response changed")
				}
				return
			}
			if string(got) != tc.second {
				t.Fatalf("client received wrong response %q", got)
			}
			keys := f.adapter.IdempotencyIDs()
			sessions := f.adapter.PromptCacheKeys()
			if ids[1] != first || sessions[0] == "" || sessions[1] != sessions[0] || keys[1] == "" || keys[0] == keys[1] {
				t.Fatal("wrong account/session/idempotency key")
			}
			var retry, expected map[string]json.RawMessage
			if json.Unmarshal(f.adapter.requestBodies[1], &retry) != nil || json.Unmarshal(input.Body, &expected) != nil {
				t.Fatal("invalid request")
			}
			if mode == "required" {
				expected["tool_choice"] = json.RawMessage(`"required"`)
			} else if !bytes.Equal(f.adapter.requestBodies[1], input.Body) {
				t.Fatal("auto retry must preserve the exact request body")
			}
			a, _ := json.Marshal(retry)
			b, _ := json.Marshal(expected)
			if !bytes.Equal(a, b) {
				t.Fatal("changed fields beyond tool choice")
			}
			account, err := f.accounts.Get(t.Context(), first)
			if err != nil || !account.Enabled || account.CooldownUntil != nil {
				t.Fatal("penalized a text reply")
			}
			logs, _, err := f.audits.List(t.Context(), 0, 10)
			if err != nil || len(logs) != 2 {
				t.Fatalf("audits=%d, err=%v", len(logs), err)
			}
			recorded := false
			for _, l := range logs {
				if l.ErrorCode == "tool_choice_retry" && l.ReasoningTokens == 72 && l.InputTokens == 30100 {
					recorded = true
				}
			}
			if !recorded {
				t.Fatal("missing first response usage")
			}
			if tc.second != sse(pendingReasoning, pendingCall) {
				return
			}
			// The client ran the requested function. Its next turn on the same
			// session can finish in text without carrying over the forced choice.
			finalBody := strings.Replace(pendingToolBody, `"client_metadata":{"grok2api_tool_retry":"required"},`, "", 1)
			finalBody = strings.TrimSuffix(finalBody, "]}") + `,
				{"type":"function_call","call_id":"b","name":"lookup","arguments":"{}"},
				{"type":"function_call_output","call_id":"b","output":"verified"}]}`
			input.RequestID, input.Body = "finish-tools", []byte(finalBody)
			final, err := f.service.CreateResponse(t.Context(), input)
			if err != nil {
				t.Fatal(err)
			}
			text, err := io.ReadAll(final.Body)
			final.Finalize(Usage{Reported: true, OutputTokens: 90, ReasoningTokens: 72}, "", "")
			final.Body.Close()
			if err != nil || string(text) != sse(pendingText) || len(f.adapter.Attempts()) != 3 ||
				!bytes.Equal(f.adapter.requestBodies[2], input.Body) {
				t.Fatalf("final turn should deliver the original auto reply, attempts=%v, err=%v", f.adapter.Attempts(), err)
			}
		})
	}
}
