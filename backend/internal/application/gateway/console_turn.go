package gateway

import (
	"context"
	"math"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/domain/model"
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

func (s *Service) previousConsoleTurn(session *selectionSession, q qualityRequest, now time.Time) (consoleTurnSpend, int64) {
	if _, ok := s.selector.sticky.(repository.StickySessionReplacer); !ok || session.stickyKey == "" {
		return consoleTurnSpend{}, 0
	}
	prev, ok := s.consoleTurns.Get(session.stickyKey, now)
	if !ok || prev.calls < 2 || prev.results != q.toolResults || prev.ticks <= 0 {
		return consoleTurnSpend{}, 0
	}
	const ticksPerCent = 100_000_000
	return prev, 1 + (prev.ticks-1)/ticksPerCent
}

// Only at a clean user boundary on the shared route. If the previous turn
// exceeded an entire Console window, look for a verified Build peer with
// fresh headroom. Build percentages are never converted to Console cents.
func (s *Service) reserveBuildForConsoleTurn(ctx context.Context, input Input, routes []model.Route, affinityKey string, q qualityRequest, session *selectionSession, boundID uint64) (conversationChoice, *accountLease) {
	now := time.Now().UTC()
	prev, need := s.previousConsoleTurn(session, q, now)
	if need == 0 || prev.accountID != boundID {
		return conversationChoice{}, nil
	}
	// The final debit may have removed the old account from the eligible
	// set. Use its window size only, never offer it a new request.
	bound, eligible := routingCandidateByID(session.values, session.normalCandidates, boundID)
	if !eligible {
		for _, c := range session.values {
			if c.Credential.ID == boundID && quotaWindowExhausted(c, session.quotaConsumed) &&
				accountScopeAllowsCandidate(session.provider, input.ClientKey.AccountScope(), c) {
				bound = c
				break
			}
		}
	}
	w := bound.QuotaWindow
	if w == nil || w.Mode != "console" || w.Source != account.QuotaSourceUpstream || w.Total <= 0 ||
		(w.ResetAt != nil && !w.ResetAt.After(now)) || need <= int64(w.Total) {
		return conversationChoice{}, nil
	}
	ranks, _ := ctx.Value(inspectionRanksKey{}).(inspectionRanks)
	minRank := max(inspectionFresh, ranks[prev.accountID])
	for _, idx := range session.normalCandidates {
		c := session.values[idx]
		if c.Credential.Priority < bound.Credential.Priority || ranks[c.Credential.ID] < max(0, ranks[prev.accountID]) {
			continue
		}
		if int64(session.consoleRemaining(c, now)) >= need {
			return conversationChoice{}, nil
		}
		minRank = max(minRank, ranks[c.Credential.ID])
	}
	for _, route := range routes {
		if route.Provider != account.ProviderBuild {
			continue
		}
		next, err := s.selector.beginSelectionSessionForKey(ctx, route.Provider, route.ID, route.UpstreamModel,
			s.providers.QuotaMode(route.Provider, route.UpstreamModel), affinityKey, nil, false, input.ClientKey.AccountScope())
		if err != nil || next.stickyKey != session.stickyKey {
			continue
		}
		var indexes []int
		for _, idx := range next.normalCandidates {
			c := next.values[idx]
			if ranks[c.Credential.ID] < minRank || c.Credential.Priority < bound.Credential.Priority ||
				!continuationAccount(c.Credential) || taskReserve(c, next.quotaConsumed, now) <= 1 {
				continue
			}
			indexes = append(indexes, idx)
		}
		if lease := s.reserveTurnPeer(next.requestPlanContext(ctx, q), next, indexes, prev.accountID, now); lease != nil {
			return conversationChoice{route, next}, lease
		}
	}
	return conversationChoice{}, nil
}

// At a clean user boundary, prefer a peer that can fund the last turn or
// at least one additional average call. Preserve account scope, eligibility,
// priority and inspection quality. No upstream quota lookup on the hot path.
func (s *Service) reserveConsoleTurn(ctx context.Context, session *selectionSession, q qualityRequest) *accountLease {
	now := time.Now().UTC()
	prev, need := s.previousConsoleTurn(session, q, now)
	if need == 0 {
		return nil
	}
	bound, ok := routingCandidateByID(session.values, session.normalCandidates, prev.accountID)
	if !ok {
		return nil
	}
	left := session.consoleRemaining(bound, now)
	if left <= 0 || int64(left) >= need {
		return nil
	}
	id, ok, err := s.selector.sticky.Get(ctx, session.stickyKey, now)
	if err != nil || !ok || id != prev.accountID {
		return nil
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
	return s.reserveTurnPeer(ctx, session, indexes, id, now)
}

func (s *Service) reserveTurnPeer(ctx context.Context, session *selectionSession, indexes []int, from uint64, now time.Time) *accountLease {
	if len(indexes) == 0 {
		return nil
	}
	plan, err := s.selector.planCandidateIndexes(ctx, session.values, indexes, now, nil)
	if err != nil {
		return nil
	}
	for candidate, ok := plan.Next(); ok && ctx.Err() == nil; candidate, ok = plan.Next() {
		lease, err := s.reserveConversationCandidate(ctx, session, candidate)
		if err != nil {
			return nil
		}
		if lease == nil {
			continue
		}
		if session.provider == account.ProviderBuild && !continuationAccount(lease.Credential) {
			lease.Release()
			continue
		}
		// Only successful delivery may replace the original binding.
		session.deferStickyBind, session.budgetFrom = true, from
		return lease
	}
	return nil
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
