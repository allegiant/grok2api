package gateway

import (
	"bytes"
	"encoding/json"

	"github.com/chenyme/grok2api/backend/internal/domain/audit"
	"github.com/chenyme/grok2api/backend/internal/infra/provider/conversation"
)

// Inspect the same tool history the adapter will see, without restoring cached
// reasoning, changing the client's body, or opting it into legacy quality holds.
func inspectConversationQuality(body []byte, op audit.Operation, model string, minOutput int64) qualityRequest {
	q := inspectQualityRequest(body, minOutput)
	if op != audit.OperationChat && op != audit.OperationMessages {
		return q
	}
	if q.hosted || !bytes.Contains(body, []byte(`"tools"`)) {
		return q
	}
	var orig map[string]json.RawMessage
	if json.Unmarshal(body, &orig) != nil || len(orig["tools"]) == 0 {
		return q
	}
	converted, options, err := conversation.ConvertRequestWithOptions(body, model, string(op))
	if err != nil || options.AnthropicWebSearch {
		return q
	}
	shape := inspectQualityRequest(converted, minOutput)
	q.coding = shape.coding && !shape.hosted && !q.store && orig["previous_response_id"] == nil && orig["conversation"] == nil
	q.largeToolInput = shape.largeToolInput && !q.store && orig["previous_response_id"] == nil && orig["conversation"] == nil
	if !shape.declaresFunction || shape.hosted {
		return q
	}
	q.compatTools = shape.hasToolResult
	q.preferToolBudget = shape.preferToolBudget && !q.store && orig["previous_response_id"] == nil && orig["conversation"] == nil
	q.pairedToolTurn = shape.pairedToolTurn && q.preferToolBudget
	q.firstAutoTool = shape.firstAutoTool && q.preferToolBudget && q.standalone
	q.longToolHistory, q.shortFollowup = shape.longToolHistory, shape.shortFollowup
	q.handoffFollowup = shape.handoffFollowup
	q.afterToolResult, q.hasToolResult = shape.afterToolResult, shape.hasToolResult
	return q
}
