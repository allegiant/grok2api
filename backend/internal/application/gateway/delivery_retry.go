package gateway

import "encoding/json"

// The value is both the current step and the furthest safe step for a request.
type deliveryRetry uint8

const (
	noDeliveryRetry deliveryRetry = iota
	retrySameAccount
	retryOtherAccount
)

// Only inspect a request again after a block. Do not search user text, tool
// schemas or JSON arguments for field names, or rewrite the original history.
func deliveryRetryScope(input Input, q qualityRequest) deliveryRetry {
	if q.hosted || q.store || input.PreviousResponseID != "" ||
		input.ForcedAccountID != 0 || input.ForcedEgressNodeID != 0 || input.ThinkingRecovery {
		return noDeliveryRetry
	}
	var body map[string]any
	if json.Unmarshal(input.Body, &body) != nil || body == nil {
		return noDeliveryRetry
	}
	for _, name := range []string{"previous_response_id", "conversation", "web_search_options", "container", "mcp_servers"} {
		if body[name] != nil {
			return noDeliveryRetry
		}
	}
	for _, name := range []string{"store", "background"} {
		if v := body[name]; v != nil && v != false {
			return noDeliveryRetry
		}
	}
	if raw := body["tools"]; raw != nil && !deliveryClientTools(raw) {
		return noDeliveryRetry
	}
	if body["input"] == nil && body["messages"] == nil {
		return noDeliveryRetry
	}
	if accountBoundHistory(body["input"]) || accountBoundHistory(body["messages"]) ||
		accountBoundHistory(body["system"]) || body["prompt"] != nil {
		return retrySameAccount
	}
	return retryOtherAccount
}

// Only allow tools that need the client's participation to run. In particular
// a namespace may contain hosted tools, and shell has both execution modes.
func deliveryClientTools(raw any) bool {
	tools, ok := raw.([]any)
	if !ok {
		return false
	}
	for _, rawTool := range tools {
		tool, _ := rawTool.(map[string]any)
		switch tool["type"] {
		case "function", "custom", "apply_patch", "local_shell":
		case "namespace":
			if !deliveryClientTools(tool["tools"]) {
				return false
			}
		case "shell":
			env, _ := tool["environment"].(map[string]any)
			if env["type"] != "local" {
				return false
			}
		case "tool_search":
			if tool["execution"] != "client" {
				return false
			}
		case nil:
			// Messages client functions have no type.
			if tool["name"] == nil || tool["input_schema"] == nil {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func accountBoundHistory(v any) bool {
	switch item := v.(type) {
	case []any:
		for _, part := range item {
			if accountBoundHistory(part) {
				return true
			}
		}
	case map[string]any:
		for _, key := range []string{"encrypted_content", "signature", "file_id", "container_id", "response_id", "reasoning_details", "thinking_blocks"} {
			if item[key] != nil {
				return true
			}
		}
		switch item["type"] {
		case nil, "message", "input_text", "output_text", "text", "function", "function_call",
			"function_call_output", "custom_tool_call", "custom_tool_call_output",
			"local_shell_call", "local_shell_call_output", "apply_patch_call", "apply_patch_call_output",
			"tool_use", "tool_result", "input_image", "image_url", "image", "base64", "url":
		default:
			// Includes reasoning items, redacted thinking, file and item
			// references, and unknown provider-specific history.
			return true
		}
		return accountBoundHistory(item["content"]) || accountBoundHistory(item["output"]) ||
			accountBoundHistory(item["source"]) || accountBoundHistory(item["tool_calls"])
	}
	return false
}

// Keep the existing provider, model, scope and scheduler exclusions.
// Credential material is available only after the selector claims a slot.
func (session *selectionSession) prepareDeliverySwitch(excluded map[uint64]bool) bool {
	if !session.hasAvailableCandidate(excluded, false) {
		return false
	}
	session.deferStickyBind = true
	session.normalPlan = nil
	return true
}
