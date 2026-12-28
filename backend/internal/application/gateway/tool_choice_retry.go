package gateway

import (
	"encoding/json"
	"strings"
)

// A natural-language instruction or an auto choice alone can legally end
// the turn in text. Only recognize explicit choices of declared functions.
func requiresDeclaredFunction(payload map[string]any) bool {
	choice := payload["tool_choice"]
	var name string
	if choice != "required" {
		named, _ := choice.(map[string]any)
		name, _ = named["name"].(string)
		if named["type"] != "function" || strings.TrimSpace(name) == "" {
			return false
		}
	}
	tools, _ := payload["tools"].([]any)
	for _, raw := range tools {
		tool, _ := raw.(map[string]any)
		declared, _ := tool["name"].(string)
		if tool["type"] == "function" && strings.TrimSpace(declared) != "" && (name == "" || name == declared) {
			return true
		}
	}
	return false
}

// The caller knows whether work is outstanding. A tool result or a sentence
// resembling a command is not enough to authorize another model turn.
func requestedToolRetryChoice(payload map[string]any, items []any) string {
	meta, _ := payload["client_metadata"].(map[string]any)
	mode, _ := meta["grok2api_tool_retry"].(string)
	if (mode == "auto" || mode == "required") && canRetryToolChoice(payload, items) {
		return mode
	}
	return ""
}

func canRetryToolChoice(payload map[string]any, items []any) bool {
	if payload["store"] != false ||
		payload["previous_response_id"] != nil || payload["conversation"] != nil ||
		payload["background"] == true || payload["max_tool_calls"] != nil {
		return false
	}
	if choice, present := payload["tool_choice"]; present && choice != "auto" {
		return false
	}
	if len(items) < 2 {
		return false
	}
	last, _ := items[len(items)-1].(map[string]any)
	return last["type"] == "function_call_output" && pairedClientFunctions(payload["tools"], items)
}

func pairedClientFunctions(declared any, items []any) bool {
	// Limit the retry to declared client functions and complete, unambiguous
	// history. Unknown, dynamically loaded or server-executed tools opt out.
	tools, _ := declared.([]any)
	if len(tools) == 0 {
		return false
	}
	names := make(map[string]bool, len(tools))
	for _, raw := range tools {
		tool, _ := raw.(map[string]any)
		name, _ := tool["name"].(string)
		if tool["type"] != "function" || strings.TrimSpace(name) == "" || names[name] {
			return false
		}
		names[name] = true
	}
	open := make(map[string]bool)
	pending := 0
	for _, raw := range items {
		item, ok := raw.(map[string]any)
		if !ok {
			return false
		}
		kind, _ := item["type"].(string)
		switch kind {
		case "", "message", "reasoning":
			if pending != 0 || kind == "" && item["role"] == nil {
				return false
			}
			continue
		case "function_call", "function_call_output":
		default:
			return false
		}
		id, _ := item["call_id"].(string)
		if strings.TrimSpace(id) == "" || item["status"] != nil && item["status"] != "completed" {
			return false
		}
		if kind == "function_call" {
			name, _ := item["name"].(string)
			if _, seen := open[id]; seen || !names[name] {
				return false
			}
			open[id] = true
			pending++
		} else {
			if !open[id] || item["output"] == nil {
				return false
			}
			open[id] = false
			pending--
		}
	}
	return pending == 0
}

// Use RawMessage so large integers, tool schemas and opaque history survive.
func requireToolChoice(body []byte) ([]byte, error) {
	var request map[string]json.RawMessage
	if err := json.Unmarshal(body, &request); err != nil {
		return nil, err
	}
	request["tool_choice"] = json.RawMessage(`"required"`)
	return json.Marshal(request)
}

func completedAssistantText(items []qualityResponsesOutputItem) bool {
	messages := 0
	visible := false
	for _, item := range items {
		if item.Type == "reasoning" {
			continue
		}
		if item.Type != "message" || item.Role != "assistant" || item.Status != "" && item.Status != "completed" {
			return false
		}
		messages++
		for _, part := range item.Content {
			if part.Type != "output_text" || part.Refusal != "" {
				return false
			}
			visible = visible || strings.TrimSpace(part.Text) != ""
		}
	}
	return messages == 1 && visible
}
