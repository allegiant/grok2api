package gateway

import (
	"context"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
)

// Classify local capabilities only. Prompt text and arbitrary nested tool
// output cannot opt a request into a different routing policy.
func codingTool(kind string, tool map[string]any) bool {
	switch kind {
	case "apply_patch", "local_shell":
		return true
	case "shell":
		env, _ := tool["environment"].(map[string]any)
		return jsonNodeString(env["type"]) == "local"
	case "function", "custom", "":
		name := jsonNodeString(tool["name"])
		if nested, ok := tool["function"].(map[string]any); ok && name == "" {
			name = jsonNodeString(nested["name"])
		}
		switch name {
		case "strreplace", "str_replace", "str_replace_editor", "apply_patch", "applypatch", "edit", "multiedit",
			"edit_file", "editfile", "write_file", "writefile", "fs_write", "replace_in_file", "replace_string_in_file",
			"insert_edit_into_file", "exec_command", "run_terminal_cmd", "run_terminal_command", "run_shell_command",
			"shell_command", "local_shell", "bash", "powershell", "codebase_search":
			return true
		}
	}
	return false
}

type taskReserveKey struct{}

func (session *selectionSession) requestPlanContext(ctx context.Context, request qualityRequest) context.Context {
	ctx = session.toolPlanContext(ctx, request.preferToolBudget || request.coding)
	if session.upstreamModel == thinkingRecoveryModel && (session.provider == account.ProviderBuild || session.provider == account.ProviderConsole) &&
		(request.coding || request.longToolHistory || request.largeToolInput) {
		return context.WithValue(ctx, taskReserveKey{}, session.quotaConsumed)
	}
	return ctx
}

// Rank known reserves by remaining percentage on a new binding only.
// Unknown windows remain eligible. Never refresh quota on the request path.
func taskReserve(c account.RoutingCandidate, consumed map[accountQuotaConsumptionKey]int, now time.Time) int {
	if w := c.QuotaWindow; w != nil && w.Source == account.QuotaSourceUpstream && w.Total > 0 && (w.ResetAt == nil || w.ResetAt.After(now)) {
		left := w.Remaining - consumed[accountQuotaConsumptionKey{accountID: c.Credential.ID, mode: w.Mode}]
		return 1 + int(100*float64(min(w.Total, max(0, left)))/float64(w.Total))
	}
	if b := c.Billing; c.Credential.Provider == account.ProviderBuild && b != nil && now.Sub(b.SyncedAt) <= 30*time.Minute {
		if b.CreditUsageReported != nil && *b.CreditUsageReported {
			return 1 + int(max(0, min(100, 100-b.CreditUsagePercent)))
		}
		if b.MonthlyLimit > 0 {
			return 1 + int(100*min(1, b.Remaining()/b.MonthlyLimit))
		}
	}
	return 0
}
