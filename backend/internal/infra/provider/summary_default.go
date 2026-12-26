package provider

import (
	"encoding/json"
	"net/http"
)

// ApplyDefaultReasoningSummary only changes the final request sent to the
// selected provider. Do not mutate replay history or synthesize SSE events.
func (r ResponseResourceRequest) ApplyDefaultReasoningSummary(body []byte) []byte {
	if !r.DefaultReasoningSummary || !r.NormalizeBody || !r.Streaming || r.Model != "grok-4.7" ||
		r.Method != http.MethodPost || r.Path != "/responses" || r.Operation != "responses" {
		return body
	}
	// Preserve numeric literals in tool schemas and unrelated request fields.
	var payload, reasoning map[string]json.RawMessage
	if json.Unmarshal(body, &payload) != nil || json.Unmarshal(payload["reasoning"], &reasoning) != nil {
		return body
	}
	if _, exists := reasoning["summary"]; exists {
		return body
	}
	var effort string
	if json.Unmarshal(reasoning["effort"], &effort) != nil || (effort != "high" && effort != "xhigh") {
		return body
	}
	reasoning["summary"] = json.RawMessage(`"concise"`)
	updated, err := json.Marshal(reasoning)
	if err != nil {
		return body
	}
	payload["reasoning"] = updated
	out, err := json.Marshal(payload)
	if err != nil {
		return body
	}
	if r.NormalizedMetadata != nil {
		r.NormalizedMetadata.DefaultedReasoningSummary = true
	}
	return out
}
