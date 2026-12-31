package gateway

import (
	"context"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/repository"
)

// Only an advancing continuation of this client's already-filtered handoff
// can bypass the binding. Do not turn an observation into a pool-wide block.
func (m *continuationMonitor) pendingHandoff(id, route uint64, key reasoningRouteKey, results int, now time.Time) (*continuationJob, int) {
	if m == nil || !m.cooldown {
		return nil, 0
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	h := m.history[id]
	e := h.handoff
	if e == nil || e.key != key || e.route != route || e.results >= results || e.filtered <= 0 ||
		e.job == nil || e.job != h.pending || e.job.signal != zeroTool || !now.Before(h.retryAt) {
		return nil, 0
	}
	return e.job, e.filtered
}

// A pool ranking by itself never overrides a sticky binding. Reserve a
// verified peer before changing the route, then commit only after delivery.
func (s *Service) reserveReviewAlternative(ctx context.Context, input Input, session *selectionSession, q qualityRequest, bound uint64) *accountLease {
	if _, ok := s.selector.sticky.(repository.StickySessionReplacer); !ok {
		return nil
	}
	m := s.continuationCheck
	key := reasoningRouteKey{input.ClientKey.ID, q.lastReasoning}
	now := time.Now().UTC()
	job, filtered := m.pendingHandoff(bound, session.modelRouteID, key, q.toolResults, now)
	if job == nil || deliveryRetryScope(input, q, filtered) != retryOtherAccount {
		return nil
	}
	ctx = session.requestPlanContext(s.pool.rankRequest(ctx, q), q)
	ranks, _ := ctx.Value(inspectionRanksKey{}).(inspectionRanks)
	old, ok := routingCandidateByID(session.values, session.normalCandidates, bound)
	if !ok || len(ranks) == 0 {
		return nil
	}
	var indexes []int
	m.mu.Lock()
	for _, idx := range session.normalCandidates {
		c := session.values[idx]
		id := c.Credential.ID
		if id == bound || m.history[id].pending != nil || ranks[id] < inspectionValid ||
			c.Credential.Priority < old.Credential.Priority || old.SupportsModel && !c.SupportsModel ||
			old.ModelCapabilityKnown && !c.ModelCapabilityKnown {
			continue
		}
		indexes = append(indexes, idx)
	}
	m.mu.Unlock()
	if len(indexes) == 0 {
		return nil
	}
	plan, err := s.selector.planCandidateIndexes(ctx, session.values, indexes, now,
		s.selector.resolveTierOrder(session.provider, session.upstreamModel, session.quotaMode))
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
		if lease.Credential.Provider != account.ProviderBuild || !continuationAccount(lease.Credential) {
			lease.Release()
			continue
		}
		if current, _ := m.pendingHandoff(bound, session.modelRouteID, key, q.toolResults, time.Now()); current != job {
			lease.Release()
			return nil
		}
		session.reviewFrom, session.previousBinding, session.deferStickyBind = bound, bound, true
		return lease
	}
	return nil
}
