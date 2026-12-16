package cli

import (
	"io"
	"log/slog"
	"strings"
	"testing"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/infra/provider"
)

func TestInspectResponsesInputShapeCountsTypesOnly(t *testing.T) {
	shape := inspectResponsesInputShape([]byte(`{"model":"grok-4.7","tools":[{"type":"function","name":"secret-tool"}],"input":[{"role":"user","content":"do not log this"},{"type":"reasoning","encrypted_content":"ciphertext"},{"type":"function_call","call_id":"call_1","arguments":"secret-arguments"},{"type":"function_call_output","call_id":"call_1","output":"secret-result"},{"type":"custom_tool_call","call_id":"call_2","input":"secret-input"},{"type":"custom_tool_call_output","call_id":"call_2","output":"secret-output"}]}`))
	if !shape.inputTypesPresent() || shape.InputItems != 6 || shape.ToolDeclarations != 1 {
		t.Fatalf("shape = %+v", shape)
	}
	if shape.MessageItems != 1 || shape.ReasoningItems != 1 || shape.ReasoningWithEncrypted != 1 || shape.ReasoningWithSummary != 0 || shape.ReasoningWithoutEncrypted != 0 || shape.FunctionCalls != 1 || shape.FunctionCallOutputs != 1 || shape.CustomToolCalls != 1 || shape.CustomToolOutputs != 1 {
		t.Fatalf("shape counts = %+v", shape)
	}
}

func TestResponsesOutputShapeTrackerLogsSafeTypes(t *testing.T) {
	var logs strings.Builder
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	request := provider.ResponseResourceRequest{RequestID: "shape-test", Model: "grok-4.7", Operation: "responses", Credential: account.Credential{ID: 42}}
	body := io.NopCloser(strings.NewReader(strings.Join([]string{
		`data: {"type":"response.output_item.done","item":{"type":"reasoning","encrypted_content":"secret-ciphertext"}}`,
		`data: {"type":"response.output_item.done","item":{"type":"function_call","call_id":"secret-call","arguments":"secret-arguments"}}`,
		`data: {"type":"response.completed","response":{"usage":{"output_tokens":22}}}`,
		"data: [DONE]",
		"",
	}, "\n")))
	tracked := wrapResponsesOutputShape(body, logger, request, 200)
	if _, err := io.ReadAll(tracked); err != nil {
		t.Fatal(err)
	}
	if err := tracked.Close(); err != nil {
		t.Fatal(err)
	}
	logText := logs.String()
	for _, value := range []string{"responses_output_shape", "function_call=1", "reasoning=1", `"stream_complete":true`} {
		if !strings.Contains(logText, value) {
			t.Fatalf("missing %q in diagnostic: %s", value, logText)
		}
	}
	for _, secret := range []string{"secret-ciphertext", "secret-call", "secret-arguments"} {
		if strings.Contains(logText, secret) {
			t.Fatalf("diagnostic leaked %q: %s", secret, logText)
		}
	}
}
