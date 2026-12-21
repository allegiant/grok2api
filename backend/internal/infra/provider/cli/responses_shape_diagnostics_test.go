package cli

import (
	"io"
	"log/slog"
	"strings"
	"testing"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/infra/provider"
	"github.com/chenyme/grok2api/backend/internal/pkg/reasoningreplay"
)

func TestInspectResponsesInputShapeCountsTypesOnly(t *testing.T) {
	shape := inspectResponsesInputShape([]byte(`{"model":"grok-4.7","tools":[{"type":"function","name":"secret-tool"}],"input":[{"role":"user","content":"do not log this"},{"type":"reasoning","encrypted_content":"ciphertext"},{"type":"function_call","call_id":"call_1","arguments":"secret-arguments"},{"type":"function_call_output","call_id":"call_1","output":"secret-result"},{"type":"custom_tool_call","call_id":"call_2","input":"secret-input"},{"type":"custom_tool_call_output","call_id":"call_2","output":"secret-output"}]}`))
	if !shape.inputTypesPresent() || shape.InputItems != 6 || shape.ToolDeclarations != 1 {
		t.Fatalf("shape = %+v", shape)
	}
	if shape.MessageItems != 1 || shape.ReasoningItems != 1 || shape.ReasoningWithEncrypted != 1 || shape.ReasoningWithSummary != 0 || shape.ReasoningWithoutEncrypted != 0 || shape.FunctionCalls != 1 || shape.FunctionCallOutputs != 1 || shape.CustomToolCalls != 1 || shape.CustomToolOutputs != 1 {
		t.Fatalf("shape counts = %+v", shape)
	}
	if shape.ItemTypeSequence != "message,reasoning,function_call,function_call_output,custom_tool_call,custom_tool_call_output" || shape.StructureFingerprint == "" || shape.UnmatchedCallIDs != 0 || shape.OrphanOutputCallIDs != 0 || shape.DuplicateCallIDs != 0 {
		t.Fatalf("shape structure = %+v", shape)
	}
}

func TestInspectResponsesInputShapeFingerprintIgnoresContentButKeepsOrder(t *testing.T) {
	first := inspectResponsesInputShape([]byte(`{"input":[{"role":"user","content":"first"},{"type":"function_call","call_id":"call-1","name":"read","arguments":"{}"},{"type":"function_call_output","call_id":"call-1","output":"one"}]}`))
	second := inspectResponsesInputShape([]byte(`{"input":[{"role":"user","content":"second"},{"type":"function_call","call_id":"different","name":"other","arguments":"{\"x\":1}"},{"type":"function_call_output","call_id":"different","output":"two"}]}`))
	reordered := inspectResponsesInputShape([]byte(`{"input":[{"type":"function_call_output","call_id":"call-1","output":"one"},{"role":"user","content":"first"},{"type":"function_call","call_id":"call-1","name":"read","arguments":"{}"}]}`))
	if first.StructureFingerprint == "" || first.StructureFingerprint != second.StructureFingerprint {
		t.Fatalf("content changed structure fingerprint: first=%q second=%q", first.StructureFingerprint, second.StructureFingerprint)
	}
	if first.StructureFingerprint == reordered.StructureFingerprint {
		t.Fatalf("item order did not change structure fingerprint: %q", first.StructureFingerprint)
	}
}

func TestInspectResponsesInputShapeSemanticFingerprintTracksWireContract(t *testing.T) {
	base := []byte(`{"model":"grok-4.7","store":false,"include":["reasoning.encrypted_content"],"reasoning":{"effort":"xhigh"},"tool_choice":"auto","tools":[{"type":"function","name":"checkpoint","parameters":{"type":"object"}}],"input":[{"type":"message","role":"user","content":"secret-a"},{"type":"reasoning","id":"r1","summary":[],"encrypted_content":"cipher-a"},{"type":"function_call","id":"fc1","call_id":"c1","name":"checkpoint","arguments":"{}"},{"type":"function_call_output","call_id":"c1","output":"result-a"}]}`)
	contentChanged := []byte(`{"model":"grok-4.7","store":false,"include":["reasoning.encrypted_content"],"reasoning":{"effort":"xhigh"},"tool_choice":"auto","tools":[{"type":"function","name":"other","parameters":{"type":"object"}}],"input":[{"type":"message","role":"user","content":"secret-b"},{"type":"reasoning","id":"r2","summary":[],"encrypted_content":"cipher-b"},{"type":"function_call","id":"fc2","call_id":"c2","name":"other","arguments":"{\"x\":1}"},{"type":"function_call_output","call_id":"c2","output":"result-b"}]}`)
	changedContract := []byte(`{"model":"grok-4.7","store":true,"reasoning":{"effort":"xhigh","summary":"concise"},"tool_choice":{"type":"allowed_tools","tools":[]},"tools":[{"type":"function","name":"checkpoint","parameters":{"type":"object"}}],"input":[{"type":"message","role":"user","content":"secret-a"},{"type":"reasoning","id":"r1","summary":[],"encrypted_content":"cipher-a"},{"type":"function_call","id":"fc1","call_id":"c1","name":"checkpoint","arguments":"{}"},{"type":"function_call_output","call_id":"c1","output":"result-a"}]}`)
	first := inspectResponsesInputShape(base)
	second := inspectResponsesInputShape(contentChanged)
	third := inspectResponsesInputShape(changedContract)
	if first.SemanticFingerprint == "" || first.SemanticFingerprint != second.SemanticFingerprint {
		t.Fatalf("content changed semantic fingerprint: first=%q second=%q", first.SemanticFingerprint, second.SemanticFingerprint)
	}
	if first.SemanticFingerprint == third.SemanticFingerprint {
		t.Fatalf("wire contract change did not change semantic fingerprint: first=%q third=%q", first.SemanticFingerprint, third.SemanticFingerprint)
	}
	if first.TopLevelFieldPresence == third.TopLevelFieldPresence || first.ToolChoiceShape != "string" || third.ToolChoiceShape != "object" || !first.StoreFalse || third.StoreFalse {
		t.Fatalf("semantic shape = first=%+v third=%+v", first, third)
	}
	if !first.IncludeReasoningEncrypted || !second.IncludeReasoningEncrypted || third.IncludeReasoningEncrypted {
		t.Fatalf("include reasoning shape = first=%t second=%t third=%t", first.IncludeReasoningEncrypted, second.IncludeReasoningEncrypted, third.IncludeReasoningEncrypted)
	}
	if first.ItemFieldPresenceSequence == "" || first.ItemFieldPresenceSequence != second.ItemFieldPresenceSequence || first.ToolFieldPresenceSequence != second.ToolFieldPresenceSequence {
		t.Fatalf("content changed field-presence sequences: first=%+v second=%+v", first, second)
	}
	if first.ItemValueFingerprintSequence == "" || first.ItemValueFingerprintSequence == second.ItemValueFingerprintSequence || first.ToolValueFingerprintSequence == second.ToolValueFingerprintSequence || first.TopLevelValueFingerprint == second.TopLevelValueFingerprint {
		t.Fatalf("content/value changes were not fingerprinted: first=%+v second=%+v", first, second)
	}
	if !strings.Contains(first.ItemFieldPresenceSequence, "reasoning{") || !strings.Contains(first.ItemFieldPresenceSequence, "id") || !strings.Contains(first.ItemFieldPresenceSequence, "encrypted_content") || !strings.Contains(first.ItemFieldPresenceSequence, "function_call{") || !strings.Contains(first.ItemFieldPresenceSequence, "function_call_output{") {
		t.Fatalf("missing history field-presence detail: %q", first.ItemFieldPresenceSequence)
	}
}

func TestResponsesOutboundShapeLogsSessionMetadataSafely(t *testing.T) {
	var logs strings.Builder
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	adapter := &Adapter{logger: logger, agentID: "agent-secret"}
	request := provider.ResponseResourceRequest{
		RequestID:                "metadata-test",
		QualityAttempt:           2,
		Model:                    "grok-4.7",
		Operation:                "responses",
		Credential:               account.Credential{ID: 42, UserID: "user-secret"},
		PromptCacheKey:           "session-secret",
		GrokTurnIndex:            "3",
		TransientRetry:           2,
		GrokDoomLoopCheck:        "doom-secret",
		GrokExactRepetitionCheck: "repeat-secret",
		IdempotencyID:            "idempotency-secret",
		ReasoningReplayKey:       "replay-secret",
	}
	body := []byte(`{"input":[{"role":"user","content":"secret-content"}]}`)
	adapter.logResponsesOutboundShape(request, body, body, body, "replay-secret", reasoningreplay.ApplyDiagnostics{}, "https://build.example")
	logText := logs.String()
	for _, field := range []string{
		`"quality_attempt":2`,
		`"prompt_cache_key_present":true`,
		`"grok_session_id_present":true`,
		`"grok_turn_index_present":true`,
		`"grok_turn_index":"3"`,
		`"grok_transient_retry_present":true`,
		`"grok_transient_retry":2`,
		`"grok_agent_id_present":true`,
		`"credential_user_id_present":true`,
		`"credential_user_id_fingerprint":"` + diagnosticFingerprint("user-secret") + `"`,
		`"grok_user_id_present":true`,
		`"grok_user_id_fingerprint":"` + diagnosticFingerprint("user-secret") + `"`,
		`"effective_grok_user_id_scope":"account"`,
		`"effective_grok_user_id_fingerprint":"` + diagnosticFingerprint("user-secret") + `"`,
		`"upstream_client_mode":"headless"`,
		`"upstream_xai_token_auth_present":false`,
		`"upstream_authenticate_response_present":true`,
		`"upstream_traceparent_generated":true`,
		`"upstream_accept":"application/json"`,
		`"upstream_accept_encoding":"gzip"`,
		`"grok_agent_id_scope":"adapter"`,
		`"prompt_cache_key_fingerprint":"` + diagnosticFingerprint("session-secret") + `"`,
		`"grok_agent_id_fingerprint":"` + diagnosticFingerprint("agent-secret") + `"`,
		`"grok_user_id_fingerprint":"` + diagnosticFingerprint("user-secret") + `"`,
		`"grok_doom_loop_check_present":true`,
		`"grok_exact_repetition_check_present":true`,
		`"idempotency_id_present":true`,
		`"idempotency_id_fingerprint":"` + diagnosticFingerprint("idempotency-secret") + `"`,
		`"replay_key_present":true`,
		`"replay_key_fingerprint":"` + diagnosticFingerprint("replay-secret") + `"`,
		`"grok_doom_loop_check_fingerprint":"` + diagnosticFingerprint("doom-secret") + `"`,
		`"grok_exact_repetition_check_fingerprint":"` + diagnosticFingerprint("repeat-secret") + `"`,
	} {
		if !strings.Contains(logText, field) {
			t.Fatalf("missing %q in diagnostic: %s", field, logText)
		}
	}
	for _, field := range []string{"raw_item_field_presence_sequence", "normalized_item_field_presence_sequence", "outbound_item_field_presence_sequence", "raw_tool_field_presence_sequence", "normalized_tool_field_presence_sequence", "outbound_tool_field_presence_sequence", "raw_top_level_value_fingerprint", "normalized_top_level_value_fingerprint", "outbound_top_level_value_fingerprint", "raw_item_value_fingerprint_sequence", "normalized_item_value_fingerprint_sequence", "outbound_item_value_fingerprint_sequence", "raw_tool_value_fingerprint_sequence", "normalized_tool_value_fingerprint_sequence", "outbound_tool_value_fingerprint_sequence", "raw_semantic_fingerprint", "outbound_semantic_fingerprint"} {
		if !strings.Contains(logText, `"`+field+`"`) {
			t.Fatalf("missing semantic diagnostic field %q: %s", field, logText)
		}
	}
	for _, secret := range []string{"session-secret", "secret-content", "agent-secret", "user-secret", "doom-secret", "repeat-secret", "idempotency-secret", "replay-secret"} {
		if strings.Contains(logText, secret) {
			t.Fatalf("diagnostic leaked %q: %s", secret, logText)
		}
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
	tracked := wrapResponsesOutputShape(body, logger, request, 200, request.Body)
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
