package gateway

import (
	"encoding/json"
	"strings"
)

// Only a protocol item can turn a regular Responses request into compaction.
// Prompts inside user messages are opaque, including quoted client instructions.
func isResponsesCompactionRequest(body []byte) bool {
	var payload struct {
		Input []json.RawMessage `json:"input"`
	}
	return json.Unmarshal(body, &payload) == nil && hasCompactionTrigger(payload.Input)
}

func hasCompactionTrigger(items []json.RawMessage) bool {
	for _, raw := range items {
		var item struct {
			Type string `json:"type"`
		}
		if json.Unmarshal(raw, &item) != nil {
			continue
		}
		if strings.EqualFold(strings.TrimSpace(item.Type), "compaction_trigger") {
			return true
		}
	}
	return false
}
