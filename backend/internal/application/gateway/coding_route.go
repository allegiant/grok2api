package gateway

import (
	"context"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
)

// Only protocol-level local tools have defined capabilities. Client-defined
// function names and descriptions carry no routing semantics.
func codingTool(kind string, tool map[string]any) bool {
	switch kind {
	case "apply_patch", "local_shell":
		return true
	case "shell":
		env, _ := tool["environment"].(map[string]any)
		return jsonNodeString(env["type"]) == "local"
	}
	return false
}

type taskReserveKey struct{}

// The coding probe is itself an automatic, paired function continuation.
// Use that evidence on the same wire shape without classifying arbitrary
// function names as local tools or enabling retries for a new request type.
func (q qualityRequest) useTaskGrades() bool {
	return q.coding || q.pairedToolTurn
}

func (session *selectionSession) requestPlanContext(ctx context.Context, request qualityRequest) context.Context {
	ctx = session.toolPlanContext(ctx, request.preferToolBudget || request.coding)
	if session.upstreamModel == thinkingRecoveryModel && (session.provider == account.ProviderBuild || session.provider == account.ProviderConsole) &&
		(request.useTaskGrades() || request.longToolHistory || request.largeToolInput) {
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
