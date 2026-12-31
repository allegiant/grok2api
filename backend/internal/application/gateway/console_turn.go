package gateway

import (
	"context"
	"math"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/repository"
)

// Several user messages (e.g. attachments) can open a turn together. Never
// move a live tool chain, including a user interruption before its answer.
func startsAfterAssistant(items []any) bool {
	for i := len(items) - 1; i >= 0; i-- {
		msg, _ := items[i].(map[string]any)
		if kind := msg["type"]; kind != nil && kind != "message" {
			return false
		}
		if status := msg["status"]; status != nil && status != "completed" {
			return false
		}
		if msg["role"] != "user" {
			return i < len(items)-1 && msg["role"] == "assistant" && msg["content"] != nil
		}
	}
	return false
}

// Aggregate only metered tool traffic under the existing client/model/session
// key. Background requests without tools often share that key. Never cache
// prompts, arguments or reasoning. This is a routing hint, not a debit.
type consoleTurnSpend struct {
	accountID uint64
	results   int
	calls     int64
	ticks     int64
}

func (s *Service) noteConsoleTurn(key string, q qualityRequest, id uint64, ticks int64) {
	now := time.Now()
	turn := consoleTurnSpend{accountID: id, results: q.toolResults, calls: 1, ticks: ticks}
	if q.afterToolResult {
		prev, ok := s.consoleTurns.Get(key, now)
		if ok && prev.results < q.toolResults && ticks <= math.MaxInt64-prev.ticks {
			turn.ticks += prev.ticks
			turn.calls += prev.calls
		}
	}
	s.consoleTurns.Set(key, turn, now)
}

func (session *selectionSession) consoleRemaining(c account.RoutingCandidate, now time.Time) int {
	w := c.QuotaWindow
	if w == nil || w.Mode != "console" || w.Source != account.QuotaSourceUpstream || w.Total <= 0 ||
		(w.ResetAt != nil && !w.ResetAt.After(now)) {
		return 0
	}
	return w.Remaining - session.quotaConsumed[accountQuotaConsumptionKey{accountID: c.Credential.ID, mode: w.Mode}]
}

// The local quota table already includes all completed debits. A positive
// balance can correct the request's delta without mutating shared snapshots
// or querying the provider. Never override an expired or unknown window.
func (session *selectionSession) confirmConsoleBalance(ctx context.Context, c account.RoutingCandidate, now time.Time) bool {
	base := c.QuotaWindow
	if base.Source != account.QuotaSourceUpstream || base.Mode != "console" || base.SyncedAt == nil ||
		(base.ResetAt != nil && !base.ResetAt.After(now)) {
		return false
	}
	id := c.Credential.ID
	windows, err := session.selector.accounts.GetQuotaWindows(ctx, []uint64{id})
	if err != nil {
		return false
	}
	for _, w := range windows[id] {
		if w.Mode != base.Mode || w.Source != base.Source || w.SyncedAt == nil || w.SyncedAt.Before(*base.SyncedAt) ||
			w.UpdatedAt.Before(base.UpdatedAt) || w.Remaining <= 0 || w.UsagePercent >= 100 ||
			(w.ResetAt != nil && !w.ResetAt.After(now)) {
			continue
		}
		key := accountQuotaConsumptionKey{accountID: id, mode: base.Mode}
		session.quotaConsumed[key] = max(0, base.Remaining-w.Remaining)
		session.selector.logger.Info("console_sticky_balance_confirmed", "account_id", id, "remaining_cents", w.Remaining)
		return true
	}
	return false
}

// At a clean user boundary, prefer a peer that can fund the last turn or
// at least one additional average call. Preserve account scope, eligibility,
// priority and inspection quality. No upstream quota lookup on the hot path.
func (s *Service) reserveConsoleTurn(ctx context.Context, session *selectionSession, q qualityRequest) (*accountLease, uint64) {
	if _, ok := s.selector.sticky.(repository.StickySessionReplacer); !ok {
		return nil, 0
	}
	now := time.Now().UTC()
	prev, ok := s.consoleTurns.Get(session.stickyKey, now)
	if !ok || prev.calls < 2 || prev.results != q.toolResults || prev.ticks <= 0 {
		return nil, 0
	}
	bound, ok := routingCandidateByID(session.values, session.normalCandidates, prev.accountID)
	if !ok {
		return nil, 0
	}
	left := session.consoleRemaining(bound, now)
	const ticksPerCent = 100_000_000
	need := 1 + (prev.ticks-1)/ticksPerCent
	if left <= 0 || int64(left) >= need {
		return nil, 0
	}
	id, ok, err := s.selector.sticky.Get(ctx, session.stickyKey, now)
	if err != nil || !ok || id != prev.accountID {
		return nil, 0
	}
	minimum := min(need, int64(left)+1+(need-1)/prev.calls)
	ctx = session.requestPlanContext(s.pool.rankRequest(ctx, q), q)
	ranks, _ := ctx.Value(inspectionRanksKey{}).(inspectionRanks)
	var indexes []int
	for _, index := range session.normalCandidates {
		c := session.values[index]
		if int64(session.consoleRemaining(c, now)) < minimum || c.Credential.Priority < bound.Credential.Priority ||
			ranks[c.Credential.ID] < max(0, ranks[id]) || bound.SupportsModel && !c.SupportsModel ||
			bound.ModelCapabilityKnown && !c.ModelCapabilityKnown {
			continue
		}
		indexes = append(indexes, index)
	}
	if len(indexes) == 0 {
		return nil, 0
	}
	plan, err := s.selector.planCandidateIndexes(ctx, session.values, indexes, now, nil)
	if err != nil {
		return nil, 0
	}
	candidate, ok := plan.Next()
	if !ok {
		return nil, 0
	}
	lease, err := s.reserveConversationCandidate(ctx, session, candidate)
	if err != nil || lease == nil {
		return nil, 0
	}
	// A failed request must not steal the existing session binding.
	session.deferStickyBind = true
	return lease, id
}

func (s *Service) commitTurnBinding(budget finalizationBudget, event, key string, from, to uint64) {
	store, ok := s.selector.sticky.(repository.StickySessionReplacer)
	if !ok || key == "" {
		return
	}
	ttl, _, _, _ := s.selector.routingConfig()
	var changed bool
	err := budget.run(event, finalizationMetadataBudget, func(ctx context.Context) error {
		var err error
		changed, err = store.ReplaceSticky(ctx, key, from, to, time.Now().UTC().Add(ttl))
		return err
	})
	s.logger.Info(event, "previous_account_id", from, "account_id", to, "changed", changed, "failed", err != nil)
}
