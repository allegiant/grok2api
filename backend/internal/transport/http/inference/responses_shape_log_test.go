package inference

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"
)

func TestResponsesRequestShapeOmitsSecretsAndCiphertext(t *testing.T) {
	const secret = "sk-test-secret-value"
	const cipher = "gAAAA-ciphertext-must-not-appear"
	const prompt = "user prompt must stay out of the log"
	body := []byte(`{
		"model":"grok-4.7",
		"stream":true,
		"store":false,
		"previous_response_id":"resp_previous",
		"reasoning":{"effort":"xhigh","summary":"concise"},
		"tools":[{"type":"function","name":"grep"},{"type":"web_search"}],
		"instructions":"` + secret + `",
		"input":[
			{"type":"message","role":"user","content":"` + prompt + `"},
			{"type":"reasoning","id":"rs_1","encrypted_content":"` + cipher + `","summary":[{"type":"summary_text","text":"hidden plan"}]},
			{"type":"function_call","call_id":"call_1","name":"grep","arguments":"{}"},
			{"type":"function_call_output","call_id":"call_1","output":"result"},
			{"role":"user","content":"next"},
			{"type":"reasoning","summary":[]}
		]
	}`)

	var output bytes.Buffer
	handler := NewHandler(nil, nil, 1<<20)
	handler.SetLogger(slog.New(slog.NewJSONHandler(&output, nil)))
	handler.logResponsesRequestShape("req-shape", body)

	line := output.String()
	for _, forbidden := range []string{secret, cipher, prompt, "hidden plan", "resp_previous"} {
		if strings.Contains(line, forbidden) {
			t.Fatalf("shape log leaked %q: %s", forbidden, line)
		}
	}
	for _, want := range []string{
		`"msg":"responses_request_shape"`,
		`"request_id":"req-shape"`,
		`"model":"grok-4.7"`,
		`"reasoning_effort":"xhigh"`,
		`"requested_reasoning_summary":"concise"`,
		`"has_previous_response_id":true`,
		`"store":"false"`,
		`"tool_count":2`,
		`"tool_types":"function,web_search"`,
		`"input_kind":"array"`,
		`"input_items":6`,
		`"reasoning_items":2`,
		`"reasoning_with_encrypted":1`,
		`"reasoning_with_summary":1`,
		`"function_calls":1`,
		`"function_call_outputs":1`,
		`"input_types":"message,reasoning,function_call,function_call_output,message,reasoning"`,
	} {
		if !strings.Contains(line, want) {
			t.Fatalf("shape log missing %s: %s", want, line)
		}
	}
}

func TestRequestSummaryModeAllowlist(t *testing.T) {
	for raw, want := range map[string]string{
		`{}`: "absent", `{"effort":"high"}`: "absent", `{"summary":null}`: "null",
		`{"summary":"auto"}`: "auto", `{"summary":"detailed"}`: "detailed",
		`{"summary":"private prompt"}`: "other", `{"summary":{"content":"private"}}`: "other",
	} {
		shape := summarizeResponsesRequest([]byte(`{"reasoning":` + raw + `}`))
		if shape.ReasoningSummary != want {
			t.Fatalf("got %q, want %q", shape.ReasoningSummary, want)
		}
	}
}

func TestResponsesRequestShapeStringInputAndNilLogger(t *testing.T) {
	shape := summarizeResponsesRequest([]byte(`{"model":"grok-4.7","input":"hello"}`))
	if shape.InputKind != "string" || shape.InputItems != 1 || shape.Store != "absent" || shape.HasReasoning || shape.HasPreviousResponseID {
		t.Fatalf("string input shape = %#v", shape)
	}
	NewHandler(nil, nil, 1).logResponsesRequestShape("req", []byte(`{"model":"grok-4.7","input":"hello"}`))
}
