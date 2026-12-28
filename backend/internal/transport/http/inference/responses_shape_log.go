package inference

import (
	"encoding/json"
	"strings"
)

const maxLoggedInputItems = 80

type responsesRequestShape struct {
	Model                  string
	Stream                 bool
	ReasoningEffort        string
	ReasoningSummary       string
	HasReasoning           bool
	HasPreviousResponseID  bool
	Store                  string
	ToolCount              int
	ToolTypes              string
	InputKind              string
	InputItems             int
	InputTypes             string
	InputTypesTruncated    bool
	ReasoningItems         int
	ReasoningWithEncrypted int
	ReasoningWithSummary   int
	ReasoningWithContent   int
	FunctionCalls          int
	FunctionCallOutputs    int
}

func (h *Handler) logResponsesRequestShape(requestID string, body []byte) {
	if h == nil || h.logger == nil || len(body) == 0 {
		return
	}
	shape := summarizeResponsesRequest(body)
	h.logger.Info("responses_request_shape",
		"request_id", requestID,
		"model", shape.Model,
		"stream", shape.Stream,
		"reasoning_effort", shape.ReasoningEffort,
		"requested_reasoning_summary", shape.ReasoningSummary,
		"has_reasoning", shape.HasReasoning,
		"has_previous_response_id", shape.HasPreviousResponseID,
		"store", shape.Store,
		"tool_count", shape.ToolCount,
		"tool_types", shape.ToolTypes,
		"input_kind", shape.InputKind,
		"input_items", shape.InputItems,
		"input_types", shape.InputTypes,
		"input_types_truncated", shape.InputTypesTruncated,
		"reasoning_items", shape.ReasoningItems,
		"reasoning_with_encrypted", shape.ReasoningWithEncrypted,
		"reasoning_with_summary", shape.ReasoningWithSummary,
		"reasoning_with_content", shape.ReasoningWithContent,
		"function_calls", shape.FunctionCalls,
		"function_call_outputs", shape.FunctionCallOutputs,
	)
}

// summarizeResponsesRequest 只保留请求结构。正文、密钥和 encrypted_content 不进入日志。
func summarizeResponsesRequest(body []byte) responsesRequestShape {
	var payload map[string]json.RawMessage
	if json.Unmarshal(body, &payload) != nil {
		return responsesRequestShape{Store: "absent", InputKind: "invalid"}
	}
	shape := responsesRequestShape{Store: "absent", InputKind: "absent"}
	_ = json.Unmarshal(payload["model"], &shape.Model)
	_ = json.Unmarshal(payload["stream"], &shape.Stream)
	shape.HasPreviousResponseID = nonEmptyJSONString(payload["previous_response_id"])
	if raw, exists := payload["store"]; exists {
		var store bool
		if json.Unmarshal(raw, &store) == nil {
			if store {
				shape.Store = "true"
			} else {
				shape.Store = "false"
			}
		} else {
			shape.Store = "invalid"
		}
	}
	shape.HasReasoning, shape.ReasoningEffort, shape.ReasoningSummary = reasoningPresence(payload["reasoning"])
	shape.ToolCount, shape.ToolTypes = toolTypeSummary(payload["tools"])
	summarizeResponsesInput(payload["input"], &shape)
	return shape
}

func reasoningPresence(raw json.RawMessage) (bool, string, string) {
	if len(bytesTrim(raw)) == 0 || string(bytesTrim(raw)) == "null" {
		return false, "", "absent"
	}
	var reasoning struct {
		Effort  string          `json:"effort"`
		Summary json.RawMessage `json:"summary"`
	}
	if json.Unmarshal(raw, &reasoning) != nil {
		return true, "", "invalid"
	}
	mode := "absent"
	if len(reasoning.Summary) != 0 {
		// Never log arbitrary client content passed in place of a mode.
		var value string
		_ = json.Unmarshal(reasoning.Summary, &value)
		switch {
		case string(reasoning.Summary) == "null":
			mode = "null"
		case value == "concise", value == "auto", value == "detailed", value == "none":
			mode = value
		default:
			mode = "other"
		}
	}
	return true, strings.TrimSpace(reasoning.Effort), mode
}

func toolTypeSummary(raw json.RawMessage) (int, string) {
	var tools []map[string]json.RawMessage
	if json.Unmarshal(raw, &tools) != nil || len(tools) == 0 {
		return 0, ""
	}
	types := make([]string, 0, len(tools))
	for _, tool := range tools {
		kind := "unknown"
		if json.Unmarshal(tool["type"], &kind) != nil || strings.TrimSpace(kind) == "" {
			kind = "unknown"
		}
		types = append(types, strings.TrimSpace(kind))
	}
	return len(types), strings.Join(types, ",")
}

func summarizeResponsesInput(raw json.RawMessage, shape *responsesRequestShape) {
	trimmed := bytesTrim(raw)
	if len(trimmed) == 0 || string(trimmed) == "null" {
		return
	}
	var asString string
	if json.Unmarshal(raw, &asString) == nil {
		shape.InputKind = "string"
		shape.InputItems = 1
		shape.InputTypes = "string"
		return
	}
	var items []map[string]any
	if json.Unmarshal(raw, &items) != nil {
		shape.InputKind = "other"
		return
	}
	shape.InputKind = "array"
	shape.InputItems = len(items)
	types := make([]string, 0, min(len(items), maxLoggedInputItems))
	for index, item := range items {
		kind := strings.TrimSpace(stringField(item, "type"))
		if kind == "" {
			if strings.TrimSpace(stringField(item, "role")) != "" {
				kind = "message"
			} else {
				kind = "unknown"
			}
		}
		switch kind {
		case "reasoning":
			shape.ReasoningItems++
			if strings.TrimSpace(stringField(item, "encrypted_content")) != "" {
				shape.ReasoningWithEncrypted++
			}
			if hasPortableReasoningText(item["summary"]) {
				shape.ReasoningWithSummary++
			}
			if hasPortableReasoningText(item["content"]) {
				shape.ReasoningWithContent++
			}
		case "function_call", "custom_tool_call":
			shape.FunctionCalls++
		case "function_call_output", "custom_tool_call_output":
			shape.FunctionCallOutputs++
		}
		if index < maxLoggedInputItems {
			types = append(types, kind)
		}
	}
	shape.InputTypes = strings.Join(types, ",")
	shape.InputTypesTruncated = len(items) > maxLoggedInputItems
}

func hasPortableReasoningText(value any) bool {
	parts, ok := value.([]any)
	if !ok {
		return false
	}
	for _, raw := range parts {
		part, _ := raw.(map[string]any)
		if strings.TrimSpace(stringField(part, "text")) != "" {
			return true
		}
	}
	return false
}

func nonEmptyJSONString(raw json.RawMessage) bool {
	var value string
	return json.Unmarshal(raw, &value) == nil && strings.TrimSpace(value) != ""
}

func stringField(item map[string]any, key string) string {
	value, _ := item[key].(string)
	return value
}
