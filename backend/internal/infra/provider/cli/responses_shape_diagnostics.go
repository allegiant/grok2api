package cli

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"log/slog"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/chenyme/grok2api/backend/internal/infra/provider"
	"github.com/chenyme/grok2api/backend/internal/pkg/reasoningreplay"
)

// responsesWireShape contains counts and type names only. It must never retain
// request or response content because it is used by the outbound diagnostics.
type responsesWireShape struct {
	HasInput                     bool
	InputItems                   int
	ToolDeclarations             int
	ReasoningItems               int
	ReasoningWithEncrypted       int
	ReasoningWithSummary         int
	ReasoningWithoutEncrypted    int
	FunctionCalls                int
	FunctionCallOutputs          int
	CustomToolCalls              int
	CustomToolOutputs            int
	MessageItems                 int
	OtherItems                   int
	ItemTypeSequence             string
	StructureFingerprint         string
	UnmatchedCallIDs             int
	OrphanOutputCallIDs          int
	DuplicateCallIDs             int
	TopLevelFieldPresence        string
	ReasoningFieldPresence       string
	ToolChoiceShape              string
	StorePresent                 bool
	StoreFalse                   bool
	IncludeReasoningEncrypted    bool
	SemanticFingerprint          string
	ItemFieldPresenceSequence    string
	ToolFieldPresenceSequence    string
	TopLevelValueFingerprint     string
	ItemValueFingerprintSequence string
	ToolValueFingerprintSequence string
}

const (
	maxDiagnosticItemTypeSequenceBytes = 256
	maxDiagnosticFieldSequenceBytes    = 1024
	maxDiagnosticValueSequenceBytes    = 2048
)

var (
	diagnosticItemValueFields     = []string{"type", "id", "role", "content", "encrypted_content", "summary", "call_id", "name", "arguments", "input", "output", "status", "phase"}
	diagnosticToolValueFields     = []string{"type", "name", "parameters", "input_schema", "function"}
	diagnosticTopLevelValueFields = []string{"model", "tools", "tool_choice", "store", "include", "reasoning", "response_format", "previous_response_id", "instructions", "truncation", "parallel_tool_calls"}
)

func inspectResponsesInputShape(body []byte) responsesWireShape {
	var payload struct {
		Input []json.RawMessage `json:"input"`
		Tools []json.RawMessage `json:"tools"`
	}
	var root map[string]json.RawMessage
	if json.Unmarshal(body, &payload) != nil || json.Unmarshal(body, &root) != nil {
		return responsesWireShape{}
	}
	shape := responsesWireShape{HasInput: payload.Input != nil, InputItems: len(payload.Input), ToolDeclarations: len(payload.Tools)}
	shape.TopLevelFieldPresence = jsonFieldPresence(root, []string{
		"model", "input", "tools", "tool_choice", "store", "include", "reasoning", "response_format", "previous_response_id", "instructions", "truncation", "parallel_tool_calls",
	})
	shape.TopLevelValueFingerprint = diagnosticFieldValueFingerprintSequence(root, diagnosticTopLevelValueFields)
	if reasoning, ok := root["reasoning"]; ok {
		var fields map[string]json.RawMessage
		if json.Unmarshal(reasoning, &fields) == nil {
			shape.ReasoningFieldPresence = jsonFieldPresence(fields, []string{"effort", "summary", "verbosity"})
		}
	}
	if raw, ok := root["tool_choice"]; ok {
		shape.ToolChoiceShape = jsonValueKind(raw)
	}
	if raw, ok := root["store"]; ok {
		shape.StorePresent = true
		var value bool
		shape.StoreFalse = json.Unmarshal(raw, &value) == nil && !value
	}
	if raw, ok := root["include"]; ok {
		var values []string
		if json.Unmarshal(raw, &values) == nil {
			for _, value := range values {
				if value == "reasoning.encrypted_content" {
					shape.IncludeReasoningEncrypted = true
					break
				}
			}
		}
	}
	itemTypes := make([]string, 0, len(payload.Input))
	structureItems := make([]string, 0, len(payload.Input))
	itemValueItems := make([]string, 0, len(payload.Input))
	callIDs := make(map[string]struct{})
	outputCallIDs := make(map[string]struct{})
	for _, raw := range payload.Input {
		var fields map[string]json.RawMessage
		if json.Unmarshal(raw, &fields) != nil || fields == nil {
			shape.OtherItems++
			itemTypes = append(itemTypes, "invalid")
			structureItems = append(structureItems, "invalid")
			itemValueItems = append(itemValueItems, "invalid")
			continue
		}
		stringField := func(name string) string {
			var value string
			if rawValue, ok := fields[name]; ok {
				_ = json.Unmarshal(rawValue, &value)
			}
			return strings.TrimSpace(value)
		}
		typeName := stringField("type")
		if typeName == "" && stringField("role") != "" {
			typeName = "message"
		}
		if typeName == "" {
			typeName = "other"
		}
		itemTypes = append(itemTypes, typeName)
		presentFields := make([]string, 0, len(diagnosticItemValueFields))
		for _, fieldName := range diagnosticItemValueFields {
			if _, ok := fields[fieldName]; ok {
				presentFields = append(presentFields, fieldName)
			}
		}
		structureItems = append(structureItems, typeName+"{"+strings.Join(presentFields, ",")+"}")
		itemValueItems = append(itemValueItems, typeName+"{"+diagnosticFieldValueFingerprintSequence(fields, diagnosticItemValueFields)+"}")
		callID := stringField("call_id")
		switch typeName {
		case "reasoning":
			shape.ReasoningItems++
			encrypted := stringField("encrypted_content")
			if encrypted != "" {
				shape.ReasoningWithEncrypted++
			} else {
				shape.ReasoningWithoutEncrypted++
			}
			if summary, ok := fields["summary"]; ok && len(summary) > 0 && !bytes.Equal(bytes.TrimSpace(summary), []byte("null")) {
				shape.ReasoningWithSummary++
			}
		case "function_call", "local_shell_call", "shell_call", "apply_patch_call":
			shape.FunctionCalls++
			if callID != "" {
				if _, exists := callIDs[callID]; exists {
					shape.DuplicateCallIDs++
				}
				callIDs[callID] = struct{}{}
			}
		case "function_call_output", "local_shell_call_output", "shell_call_output", "apply_patch_call_output":
			shape.FunctionCallOutputs++
			if callID != "" {
				outputCallIDs[callID] = struct{}{}
			}
		case "custom_tool_call":
			shape.CustomToolCalls++
			if callID != "" {
				if _, exists := callIDs[callID]; exists {
					shape.DuplicateCallIDs++
				}
				callIDs[callID] = struct{}{}
			}
		case "custom_tool_call_output":
			shape.CustomToolOutputs++
			if callID != "" {
				outputCallIDs[callID] = struct{}{}
			}
		case "message":
			shape.MessageItems++
		default:
			shape.OtherItems++
		}
	}
	for callID := range callIDs {
		if _, exists := outputCallIDs[callID]; !exists {
			shape.UnmatchedCallIDs++
		}
	}
	for callID := range outputCallIDs {
		if _, exists := callIDs[callID]; !exists {
			shape.OrphanOutputCallIDs++
		}
	}
	shape.ItemTypeSequence = strings.Join(itemTypes, ",")
	if len(shape.ItemTypeSequence) > maxDiagnosticItemTypeSequenceBytes {
		shape.ItemTypeSequence = shape.ItemTypeSequence[:maxDiagnosticItemTypeSequenceBytes]
	}
	toolStructure := make([]string, 0, len(payload.Tools))
	toolValueItems := make([]string, 0, len(payload.Tools))
	for _, raw := range payload.Tools {
		var fields map[string]json.RawMessage
		if json.Unmarshal(raw, &fields) != nil || fields == nil {
			toolStructure = append(toolStructure, "invalid")
			toolValueItems = append(toolValueItems, "invalid")
			continue
		}
		var typeName string
		_ = json.Unmarshal(fields["type"], &typeName)
		toolFields := make([]string, 0, len(diagnosticToolValueFields))
		for _, fieldName := range diagnosticToolValueFields {
			if _, ok := fields[fieldName]; ok {
				toolFields = append(toolFields, fieldName)
			}
		}
		toolStructure = append(toolStructure, "tool:"+strings.TrimSpace(typeName)+"{"+strings.Join(toolFields, ",")+"}")
		toolValueItems = append(toolValueItems, "tool{"+diagnosticFieldValueFingerprintSequence(fields, diagnosticToolValueFields)+"}")
	}
	shape.ItemFieldPresenceSequence = truncateDiagnosticSequence(strings.Join(structureItems, "|"))
	shape.ToolFieldPresenceSequence = truncateDiagnosticSequence(strings.Join(toolStructure, "|"))
	shape.ItemValueFingerprintSequence = truncateDiagnosticValueSequence(strings.Join(itemValueItems, "|"))
	shape.ToolValueFingerprintSequence = truncateDiagnosticValueSequence(strings.Join(toolValueItems, "|"))
	canonical := strings.Join(structureItems, "|") + "||" + strings.Join(toolStructure, "|") + "||pairs=" + strconv.Itoa(shape.UnmatchedCallIDs) + "," + strconv.Itoa(shape.OrphanOutputCallIDs) + "," + strconv.Itoa(shape.DuplicateCallIDs)
	shape.StructureFingerprint = diagnosticFingerprint(canonical)
	semantic := strings.Join([]string{
		shape.TopLevelFieldPresence,
		shape.ReasoningFieldPresence,
		shape.ToolChoiceShape,
		strconv.FormatBool(shape.StorePresent),
		strconv.FormatBool(shape.StoreFalse),
		strconv.FormatBool(shape.IncludeReasoningEncrypted),
		shape.StructureFingerprint,
	}, "||")
	shape.SemanticFingerprint = diagnosticFingerprint(semantic)
	return shape
}

func jsonFieldPresence(fields map[string]json.RawMessage, orderedNames []string) string {
	present := make([]string, 0, len(orderedNames))
	for _, name := range orderedNames {
		if _, ok := fields[name]; ok {
			present = append(present, name)
		}
	}
	return strings.Join(present, ",")
}

func truncateDiagnosticSequence(value string) string {
	if len(value) <= maxDiagnosticFieldSequenceBytes {
		return value
	}
	return value[:maxDiagnosticFieldSequenceBytes]
}

func truncateDiagnosticValueSequence(value string) string {
	if len(value) <= maxDiagnosticValueSequenceBytes {
		return value
	}
	return value[:maxDiagnosticValueSequenceBytes]
}

func diagnosticJSONFingerprint(raw json.RawMessage) string {
	var value any
	if err := json.Unmarshal(raw, &value); err == nil {
		if encoded, marshalErr := json.Marshal(value); marshalErr == nil {
			return diagnosticFingerprint(string(encoded))
		}
	}
	return diagnosticFingerprint(string(bytes.TrimSpace(raw)))
}

func diagnosticFieldValueFingerprintSequence(fields map[string]json.RawMessage, orderedNames []string) string {
	values := make([]string, 0, len(orderedNames))
	for _, name := range orderedNames {
		if raw, ok := fields[name]; ok {
			values = append(values, name+"="+diagnosticJSONFingerprint(raw))
		}
	}
	return strings.Join(values, ",")
}

func jsonValueKind(raw json.RawMessage) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return "missing"
	}
	switch trimmed[0] {
	case '{':
		return "object"
	case '[':
		return "array"
	case '"':
		return "string"
	case 't', 'f':
		return "bool"
	case 'n':
		return "null"
	default:
		return "number"
	}
}

func (s responsesWireShape) inputTypesPresent() bool {
	return s.HasInput || s.InputItems > 0
}

// diagnosticFingerprint provides a stable, non-reversible correlation value for
// session metadata. It deliberately logs no raw identifiers or user data.
func diagnosticFingerprint(value string) string {
	value = strings.TrimSpace(value)
	if value == "" {
		return ""
	}
	digest := sha256.Sum256([]byte(value))
	return hex.EncodeToString(digest[:6])
}

func (a *Adapter) logResponsesOutboundShape(request provider.ResponseResourceRequest, rawBody, normalizedBody, outboundBody []byte, replayKey string, replayDiagnostics reasoningreplay.ApplyDiagnostics, base string) {
	if a == nil || a.logger == nil {
		return
	}
	raw := inspectResponsesInputShape(rawBody)
	normalized := inspectResponsesInputShape(normalizedBody)
	outbound := inspectResponsesInputShape(outboundBody)
	if !raw.inputTypesPresent() && !normalized.inputTypesPresent() && !outbound.inputTypesPresent() {
		return
	}
	plane := "build"
	if fallback := a.fallbackBaseURL(); fallback != "" && strings.EqualFold(strings.TrimRight(base, "/"), fallback) {
		plane = "xai"
	}
	promptCacheKeyPresent := strings.TrimSpace(request.PromptCacheKey) != ""
	sessionID, sessionErr := grokSessionID(request.PromptCacheKey)
	agentID := a.agentIDForCredential(request.Credential)
	effectiveUserID := a.userIDForCredential(request.Credential)
	conversationGroupID := ""
	if sessionErr == nil && sessionID != "" {
		conversationGroupID = grokConversationGroupID(sessionID)
	}
	turnIndex := normalizeGrokTurnIndex(request.GrokTurnIndex)
	config := a.config()
	a.logger.Info("responses_outbound_shape",
		"request_id", request.RequestID,
		"quality_attempt", request.QualityAttempt,
		"model", request.Model,
		"operation", request.Operation,
		"plane", plane,
		"account_id", request.Credential.ID,
		"stream", request.Streaming,
		"prompt_cache_key_present", promptCacheKeyPresent,
		"prompt_cache_key_fingerprint", diagnosticFingerprint(request.PromptCacheKey),
		"grok_agent_id_present", strings.TrimSpace(agentID) != "",
		"grok_agent_id_fingerprint", diagnosticFingerprint(agentID),
		"grok_agent_id_scope", normalizeGrokAgentIdentityScope(config.AgentIdentityScope),
		"credential_user_id_present", strings.TrimSpace(request.Credential.UserID) != "",
		"credential_user_id_fingerprint", diagnosticFingerprint(request.Credential.UserID),
		"grok_user_id_present", strings.TrimSpace(effectiveUserID) != "",
		"grok_user_id_fingerprint", diagnosticFingerprint(effectiveUserID),
		"effective_grok_user_id_fingerprint", diagnosticFingerprint(effectiveUserID),
		"effective_grok_user_id_scope", normalizeGrokUserIdentityScope(config.UserIdentityScope),
		"upstream_client_mode", "headless",
		"upstream_user_agent_fingerprint", diagnosticFingerprint(config.UserAgent),
		"upstream_xai_token_auth_present", strings.TrimSpace(config.TokenAuth) != "",
		"upstream_authenticate_response_present", true,
		"upstream_traceparent_generated", true,
		"upstream_model_override", request.Model,
		"upstream_accept", map[bool]string{true: "text/event-stream", false: "application/json"}[request.Streaming],
		"upstream_accept_encoding", map[bool]string{true: "identity", false: "gzip"}[request.Streaming],
		"grok_session_id_present", sessionErr == nil && sessionID != "",
		"grok_session_id_fingerprint", diagnosticFingerprint(sessionID),
		"grok_conv_id_present", sessionErr == nil && sessionID != "",
		"grok_conv_group_id_fingerprint", diagnosticFingerprint(conversationGroupID),

		"grok_req_id_present", strings.TrimSpace(request.GrokRequestID) != "",
		"grok_req_id_fingerprint", diagnosticFingerprint(request.GrokRequestID),
		"grok_turn_index_present", turnIndex != "",
		"grok_turn_index", turnIndex,
		"grok_transient_retry_present", request.TransientRetry > 0,
		"grok_transient_retry", request.TransientRetry,
		"grok_client_version", config.ClientVersion,
		"grok_client_identifier", config.ClientIdentifier,
		"grok_doom_loop_check_present", strings.TrimSpace(request.GrokDoomLoopCheck) != "",
		"grok_doom_loop_check_fingerprint", diagnosticFingerprint(request.GrokDoomLoopCheck),
		"grok_exact_repetition_check_present", strings.TrimSpace(request.GrokExactRepetitionCheck) != "",
		"grok_exact_repetition_check_fingerprint", diagnosticFingerprint(request.GrokExactRepetitionCheck),
		"raw_input_items", raw.InputItems,
		"normalized_input_items", normalized.InputItems,
		"outbound_input_items", outbound.InputItems,
		"raw_reasoning_items", raw.ReasoningItems,
		"raw_reasoning_with_encrypted", raw.ReasoningWithEncrypted,
		"raw_reasoning_with_summary", raw.ReasoningWithSummary,
		"normalized_reasoning_items", normalized.ReasoningItems,
		"normalized_reasoning_with_encrypted", normalized.ReasoningWithEncrypted,
		"normalized_reasoning_with_summary", normalized.ReasoningWithSummary,
		"outbound_tool_declarations", outbound.ToolDeclarations,
		"outbound_reasoning_items", outbound.ReasoningItems,
		"outbound_reasoning_with_encrypted", outbound.ReasoningWithEncrypted,
		"outbound_reasoning_with_summary", outbound.ReasoningWithSummary,
		"outbound_reasoning_without_encrypted", outbound.ReasoningWithoutEncrypted,
		"outbound_function_calls", outbound.FunctionCalls,
		"outbound_function_call_outputs", outbound.FunctionCallOutputs,
		"outbound_custom_tool_calls", outbound.CustomToolCalls,
		"outbound_custom_tool_outputs", outbound.CustomToolOutputs,
		"outbound_message_items", outbound.MessageItems,
		"outbound_other_items", outbound.OtherItems,
		"raw_body_bytes", len(rawBody),
		"normalized_body_bytes", len(normalizedBody),
		"outbound_body_bytes", len(outboundBody),
		"raw_top_level_fields", raw.TopLevelFieldPresence,
		"normalized_top_level_fields", normalized.TopLevelFieldPresence,
		"outbound_top_level_fields", outbound.TopLevelFieldPresence,
		"raw_reasoning_fields", raw.ReasoningFieldPresence,
		"normalized_reasoning_fields", normalized.ReasoningFieldPresence,
		"outbound_reasoning_fields", outbound.ReasoningFieldPresence,
		"raw_tool_choice_shape", raw.ToolChoiceShape,
		"normalized_tool_choice_shape", normalized.ToolChoiceShape,
		"outbound_tool_choice_shape", outbound.ToolChoiceShape,
		"raw_store_present", raw.StorePresent,
		"normalized_store_present", normalized.StorePresent,
		"outbound_store_present", outbound.StorePresent,
		"raw_store_false", raw.StoreFalse,
		"normalized_store_false", normalized.StoreFalse,
		"outbound_store_false", outbound.StoreFalse,
		"raw_include_reasoning_encrypted", raw.IncludeReasoningEncrypted,
		"normalized_include_reasoning_encrypted", normalized.IncludeReasoningEncrypted,
		"outbound_include_reasoning_encrypted", outbound.IncludeReasoningEncrypted,
		"raw_semantic_fingerprint", raw.SemanticFingerprint,
		"normalized_semantic_fingerprint", normalized.SemanticFingerprint,
		"outbound_semantic_fingerprint", outbound.SemanticFingerprint,
		"raw_item_type_sequence", raw.ItemTypeSequence,
		"normalized_item_type_sequence", normalized.ItemTypeSequence,
		"outbound_item_type_sequence", outbound.ItemTypeSequence,
		"raw_item_field_presence_sequence", raw.ItemFieldPresenceSequence,
		"normalized_item_field_presence_sequence", normalized.ItemFieldPresenceSequence,
		"outbound_item_field_presence_sequence", outbound.ItemFieldPresenceSequence,
		"raw_tool_field_presence_sequence", raw.ToolFieldPresenceSequence,
		"normalized_tool_field_presence_sequence", normalized.ToolFieldPresenceSequence,
		"outbound_tool_field_presence_sequence", outbound.ToolFieldPresenceSequence,
		"raw_top_level_value_fingerprint", raw.TopLevelValueFingerprint,
		"normalized_top_level_value_fingerprint", normalized.TopLevelValueFingerprint,
		"outbound_top_level_value_fingerprint", outbound.TopLevelValueFingerprint,
		"raw_item_value_fingerprint_sequence", raw.ItemValueFingerprintSequence,
		"normalized_item_value_fingerprint_sequence", normalized.ItemValueFingerprintSequence,
		"outbound_item_value_fingerprint_sequence", outbound.ItemValueFingerprintSequence,
		"raw_tool_value_fingerprint_sequence", raw.ToolValueFingerprintSequence,
		"normalized_tool_value_fingerprint_sequence", normalized.ToolValueFingerprintSequence,
		"outbound_tool_value_fingerprint_sequence", outbound.ToolValueFingerprintSequence,
		"raw_structure_fingerprint", raw.StructureFingerprint,
		"normalized_structure_fingerprint", normalized.StructureFingerprint,
		"outbound_structure_fingerprint", outbound.StructureFingerprint,
		"outbound_unmatched_call_ids", outbound.UnmatchedCallIDs,
		"outbound_orphan_output_call_ids", outbound.OrphanOutputCallIDs,
		"outbound_duplicate_call_ids", outbound.DuplicateCallIDs,
		"idempotency_id_present", strings.TrimSpace(request.IdempotencyID) != "",
		"idempotency_id_fingerprint", diagnosticFingerprint(request.IdempotencyID),
		"replay_key_present", strings.TrimSpace(replayKey) != "",
		"replay_key_fingerprint", diagnosticFingerprint(replayKey),
		"replay_enabled", replayDiagnostics.Enabled,
		"replay_cache_hit", replayDiagnostics.CacheHit,
		"replay_groups_cached", replayDiagnostics.CachedGroups,
		"replay_items_cached", replayDiagnostics.CachedItems,
		"replay_items_injected", replayDiagnostics.InjectedItems,
		"replay_reason", replayDiagnostics.Reason,
	)
}

// Keep presence only. Neither the encrypted value nor the text belongs in
// the stream diagnostics or the retained tool batch.
type diagnosticTextPresent bool

func (p *diagnosticTextPresent) UnmarshalJSON(raw []byte) error {
	var s string
	*p = len(raw) > 2 && raw[0] == '"' && json.Unmarshal(raw, &s) == nil && strings.TrimSpace(s) != ""
	return nil
}

type diagnosticSummaryPresent bool

func (p *diagnosticSummaryPresent) UnmarshalJSON(raw []byte) error {
	*p = false
	parts, ok := diagnosticArray[struct {
		Text diagnosticTextPresent `json:"text"`
	}](raw, 256)
	if ok {
		for _, part := range parts {
			if part.Text {
				*p = true
				break
			}
		}
	}
	return nil
}

type responsesOutputShapeTracker struct {
	inner            io.ReadCloser
	logger           *slog.Logger
	requestID        string
	model            string
	operation        string
	accountID        uint64
	attempt          int
	statusCode       int
	tools            diagnosticToolBatch
	mu               sync.Mutex
	pending          []byte
	skipLine         bool
	types            map[string]int
	reasoning        *int64
	cachedInput      *int64
	started          time.Time
	firstReadMS      int64
	firstDataMS      int64
	firstToolMS      int64
	firstReasoningMS int64
	firstTextMS      int64
	bytesRead        int64
	dataEvents       int
	sawDone          bool
	sawTerminal      bool
	logged           bool

	firstReasoningItemMS  int64
	firstSummaryDeltaMS   int64
	firstReasoningDeltaMS int64
	commentsBeforeData    int
	summaryDeltas         int
	reasoningDeltas       int
	encryptedSeen         bool
	summarySeen           bool
	eventsSkipped         bool
}

func wrapResponsesOutputShape(body io.ReadCloser, logger *slog.Logger, request provider.ResponseResourceRequest, statusCode int, outbound []byte) io.ReadCloser {
	if body == nil || logger == nil {
		return body
	}
	t := &responsesOutputShapeTracker{
		inner: body, logger: logger, statusCode: statusCode,
		requestID: request.RequestID, model: request.Model, operation: request.Operation,
		accountID: request.Credential.ID, attempt: request.QualityAttempt,
		types:   make(map[string]int),
		started: time.Now(), firstReadMS: -1, firstDataMS: -1, firstToolMS: -1, firstReasoningMS: -1, firstTextMS: -1,
		firstReasoningItemMS: -1, firstSummaryDeltaMS: -1, firstReasoningDeltaMS: -1,
	}
	// Match aliases and schemas on the same side of compatibility conversion.
	t.tools.groups = request.ToolCallGroups
	if len(outbound) <= maxDiagnosticToolRequestBytes {
		t.tools.request = outbound
	}
	return t
}

func (t *responsesOutputShapeTracker) Read(p []byte) (int, error) {
	n, err := t.inner.Read(p)
	t.mu.Lock()
	defer t.mu.Unlock()
	if !t.logged {
		if n > 0 {
			t.markFirst(&t.firstReadMS)
			t.bytesRead += int64(n)
		}
		t.observe(p[:n])
		if err == io.EOF && len(t.pending) != 0 {
			t.observeLine(t.pending)
		}
		if err != nil {
			t.log(err)
		}
	}
	return n, err
}

func (t *responsesOutputShapeTracker) Close() error {
	t.mu.Lock()
	t.log(nil)
	t.mu.Unlock()
	return t.inner.Close()
}

func (t *responsesOutputShapeTracker) observe(data []byte) {
	for len(data) > 0 {
		line, rest, complete := bytes.Cut(data, []byte{'\n'})
		if len(t.pending)+len(line) > 1<<20 {
			// Never interpret the suffix of an oversized line as another event.
			t.skipLine = true
			t.eventsSkipped = true
			t.tools.partial = true
			t.pending = nil
		}
		if !t.skipLine {
			t.pending = append(t.pending, line...)
			if complete {
				t.observeLine(t.pending)
				t.pending = t.pending[:0]
			}
		}
		if complete {
			t.skipLine = false
		}
		data = rest
	}
}

func (t *responsesOutputShapeTracker) observeLine(line []byte) {
	line = bytes.TrimSpace(line)
	if t.dataEvents == 0 && len(line) > 0 && line[0] == ':' {
		t.commentsBeforeData++
	}
	payload, ok := bytes.CutPrefix(line, []byte("data:"))
	if !ok {
		return
	}
	payload = bytes.TrimSpace(payload)
	if bytes.Equal(payload, []byte("[DONE]")) {
		t.sawDone = true
		return
	}
	var event struct {
		Type      string               `json:"type"`
		Item      diagnosticOutputItem `json:"item"`
		ItemID    string               `json:"item_id"`
		Name      string               `json:"name"`
		Arguments json.RawMessage      `json:"arguments"`
		Usage     *diagnosticUsage     `json:"usage"`
		Response  struct {
			Output json.RawMessage  `json:"output"`
			Usage  *diagnosticUsage `json:"usage"`
		} `json:"response"`
		Output json.RawMessage `json:"output"`
	}
	if json.Unmarshal(payload, &event) != nil {
		t.eventsSkipped = true
		t.tools.partial = true
		return
	}
	t.dataEvents++
	t.markFirst(&t.firstDataMS)
	// Event timing is independent of the final output counts. An early
	// reasoning placeholder is not proof that reasoning tokens were used.
	switch event.Type {
	case "response.output_item.added", "response.output_item.done":
		t.markItem(event.Item)
	case "response.function_call_arguments.delta", "response.function_call_arguments.done", "response.custom_tool_call_input.delta", "response.custom_tool_call_input.done":
		t.markFirst(&t.firstToolMS)
	case "response.reasoning_text.delta", "response.reasoning_summary_text.delta":
		t.markFirst(&t.firstReasoningMS)
		// Decode only on these two event types. A placeholder, heartbeat,
		// whitespace delta or final snapshot is not a streamed text delta.
		var part struct {
			Delta diagnosticTextPresent `json:"delta"`
		}
		if json.Unmarshal(payload, &part) == nil && part.Delta {
			if event.Type == "response.reasoning_summary_text.delta" {
				t.summaryDeltas++
				t.markFirst(&t.firstSummaryDeltaMS)
			} else {
				t.reasoningDeltas++
				t.markFirst(&t.firstReasoningDeltaMS)
			}
		}
	case "response.output_text.delta":
		t.markFirst(&t.firstTextMS)
	}
	switch strings.TrimSpace(event.Type) {
	case "response.output_item.added":
		t.tools.addName(event.Item)
	case "response.function_call_arguments.done":
		t.tools.addArguments(event.ItemID, event.Name, event.Arguments)
	case "response.output_item.done":
		t.note(event.Item.Type)
		t.tools.add(event.Item, "item")
	case "response.completed", "response.done", "":
		raw := event.Output
		if event.Type != "" {
			t.sawTerminal = true
			if len(event.Response.Output) != 0 {
				raw = event.Response.Output
			}
		}
		usage := event.Usage
		if usage == nil {
			usage = event.Response.Usage
		}
		if usage != nil {
			t.reasoning = usage.reasoningCount()
			if cached := usage.CachedTokens(); cached != nil {
				t.cachedInput = cached
			}
		}
		output, ok := diagnosticArray[diagnosticOutputItem](raw, 256)
		if !ok {
			t.eventsSkipped = true
			t.tools.partial = true
		} else if len(output) > 0 {
			t.types = make(map[string]int)
			// A second terminal snapshot replaces the first. Never append
			// another copy of a batch or merge incomplete representations.
			t.tools.items = nil
			t.tools.size = 0
			t.tools.source = "output"
			for _, item := range output {
				t.markItem(item)
				t.note(item.Type)
				t.tools.add(item, "output")
			}
		}
	}
}

func (t *responsesOutputShapeTracker) note(typeName string) {
	typeName = strings.TrimSpace(typeName)
	switch typeName {
	case "reasoning", "message", "function_call", "custom_tool_call", "local_shell_call", "shell_call",
		"apply_patch_call", "tool_search_call", "web_search_call", "file_search_call", "mcp_call",
		"computer_call", "image_generation_call", "code_interpreter_call", "compaction":
	case "":
		typeName = "unknown"
	default:
		typeName = "other"
	}
	t.types[typeName]++
}

func (t *responsesOutputShapeTracker) markFirst(offset *int64) {
	if *offset < 0 {
		*offset = time.Since(t.started).Milliseconds()
	}
}

func (t *responsesOutputShapeTracker) markItem(item diagnosticOutputItem) {
	switch item.Type {
	case "reasoning":
		t.markFirst(&t.firstReasoningMS)
		t.markFirst(&t.firstReasoningItemMS)
		t.encryptedSeen = t.encryptedSeen || bool(item.EncryptedContent)
		t.summarySeen = t.summarySeen || bool(item.Summary)
	case "function_call", "custom_tool_call", "local_shell_call", "shell_call", "apply_patch_call", "tool_search_call":
		t.markFirst(&t.firstToolMS)
	}
}

func (t *responsesOutputShapeTracker) log(err error) {
	if t == nil || t.logged {
		return
	}
	t.logged = true
	typeNames := make([]string, 0, len(t.types))
	for typeName := range t.types {
		typeNames = append(typeNames, typeName)
	}
	sort.Strings(typeNames)
	formatted := make([]string, 0, len(typeNames))
	for _, typeName := range typeNames {
		formatted = append(formatted, typeName+"="+strconv.Itoa(t.types[typeName]))
	}
	outputItemCount := 0
	for _, count := range t.types {
		outputItemCount += count
	}
	t.logger.Info("responses_output_shape",
		"request_id", t.requestID,
		"model", t.model,
		"operation", t.operation,
		"account_id", t.accountID,
		"quality_attempt", t.attempt,
		"status_code", t.statusCode,
		"stream_complete", err == io.EOF && (t.sawDone || t.sawTerminal),
		"stream_end", responsesStreamEnd(err),
		"stream_elapsed_ms", time.Since(t.started).Milliseconds(),
		"stream_bytes", t.bytesRead,
		"data_events", t.dataEvents,
		"first_read_ms", t.firstReadMS,
		"first_data_ms", t.firstDataMS,
		"first_reasoning_event_ms", t.firstReasoningMS,
		"sse_comments_before_data", t.commentsBeforeData,
		"first_reasoning_item_ms", t.firstReasoningItemMS,
		"first_reasoning_summary_delta_ms", t.firstSummaryDeltaMS,
		"first_reasoning_text_delta_ms", t.firstReasoningDeltaMS,
		"reasoning_summary_deltas", t.summaryDeltas,
		"reasoning_text_deltas", t.reasoningDeltas,
		"reasoning_item_has_encrypted_content", t.encryptedSeen,
		"reasoning_item_has_summary", t.summarySeen,
		"diagnostic_events_skipped", t.eventsSkipped,
		"first_tool_event_ms", t.firstToolMS,
		"first_text_delta_ms", t.firstTextMS,
		"output_terminal", t.sawTerminal,
		"output_reasoning_tokens", t.reasoning,
		"output_cached_input_tokens", t.cachedInput,
		"tool_checks", t.tools.summary(t.sawTerminal),
		"output_item_types", strings.Join(formatted, ","),
		"output_item_count", outputItemCount,
		"output_reasoning_items", t.types["reasoning"],
		"output_function_calls", t.types["function_call"],
		"output_custom_tool_calls", t.types["custom_tool_call"],
		"output_message_items", t.types["message"],
	)
	t.pending = nil
	t.tools = diagnosticToolBatch{}
}
