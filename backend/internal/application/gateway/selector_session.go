package gateway

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
	clientkeydomain "github.com/chenyme/grok2api/backend/internal/domain/clientkey"
)

// selectionSession 保存一次下游请求的候选快照和计划。账号切换时复用它，
// 避免每次失败都重新加载整个账号池、读取并发快照并建堆。
type selectionSession struct {
	selector         *Selector
	provider         account.Provider
	modelRouteID     uint64
	upstreamModel    string
	quotaMode        string
	stickyKey        string
	previousBinding  uint64
	reviewFrom       uint64
	budgetFrom       uint64
	values           []account.RoutingCandidate
	quotaConsumed    map[accountQuotaConsumptionKey]int
	normalCandidates []int
	probeCandidates  []int
	normalPlan       *candidatePlan
	probePlan        *candidatePlan
	retryAccountID   uint64
	stickyTried      bool
	deferStickyBind  bool
	renewSoftBinding bool
	staleCandidates  map[uint64]bool
	materialFailures credentialMaterialFailureTracker
}

type consoleToolBudgetKey struct{}

// Even the first call of a tool task can consume most of a Console window.
// Only break ties when planning a replacement or a new binding.
func (session *selectionSession) toolPlanContext(ctx context.Context, preferBudget bool) context.Context {
	if !preferBudget || session.provider != account.ProviderConsole || session.upstreamModel != thinkingRecoveryModel {
		return ctx
	}
	return context.WithValue(ctx, consoleToolBudgetKey{}, session.quotaConsumed)
}

func (session *selectionSession) switchedBinding(id uint64) bool {
	return session != nil && session.previousBinding != 0 && session.previousBinding != id
}

// Explain a switch using the same snapshot that excluded the old account.
// A missing candidate may belong to another provider or scope.
func (session *selectionSession) switchReason(failure *UpstreamFailure) string {
	id := session.previousBinding
	switch {
	case session.reviewFrom != 0 && session.reviewFrom == id:
		return "continuation_review"
	case failure != nil && failure.AccountID == id:
		return "failed_attempt"
	case session.staleCandidates[id]:
		return "credential_stale"
	}
	if _, eligible := routingCandidateByID(session.values, session.normalCandidates, id); eligible {
		return "capacity_or_excluded"
	}
	for _, c := range session.values {
		if c.Credential.ID != id {
			continue
		}
		switch {
		case c.QuotaRecovery != nil && c.QuotaRecovery.Status != account.QuotaRecoveryStatusActive:
			return "quota_recovery"
		case c.Billing != nil && c.Billing.IsExhausted(c.Credential.MinimumRemaining):
			return "billing_exhausted"
		case quotaWindowExhausted(c, session.quotaConsumed):
			return "quota_exhausted"
		default:
			return "ineligible"
		}
	}
	return "outside_snapshot"
}

func (s *Selector) beginSelectionSession(ctx context.Context, provider account.Provider, modelRouteID uint64, upstreamModel, quotaMode, affinityKey string, excluded map[uint64]bool, allowQuotaProbe bool) (*selectionSession, error) {
	return s.beginSelectionSessionForKey(ctx, provider, modelRouteID, upstreamModel, quotaMode, affinityKey, excluded, allowQuotaProbe, clientkeydomain.AccountScope{})
}

func (s *Selector) beginSelectionSessionForKey(ctx context.Context, provider account.Provider, modelRouteID uint64, upstreamModel, quotaMode, affinityKey string, excluded map[uint64]bool, allowQuotaProbe bool, requestedScope clientkeydomain.AccountScope) (session *selectionSession, err error) {
	accountScope, scopeValid := clientkeydomain.NormalizeAccountScope(requestedScope)
	defer annotateSelectionAccountScope(&err, accountScope)
	if !scopeValid || !accountScope.AllowsProvider(provider) {
		return nil, &SelectionUnavailableError{Reason: SelectionNoAccounts, Scope: accountScope}
	}
	now := time.Now().UTC()
	values, err := s.loadCandidates(ctx, provider, modelRouteID, upstreamModel, quotaMode, now)
	if err != nil {
		return nil, err
	}
	quotaConsumed := s.quotaConsumptionSnapshot(provider)
	healthOverrides := s.routingHealthSnapshot(provider, now)

	session = &selectionSession{
		selector:        s,
		provider:        provider,
		modelRouteID:    modelRouteID,
		upstreamModel:   upstreamModel,
		quotaMode:       quotaMode,
		stickyKey:       stickySessionKey(affinityKey),
		values:          values,
		quotaConsumed:   quotaConsumed,
		staleCandidates: make(map[uint64]bool),
	}
	consideredCandidates := 0
	supportedCandidates := 0
	coolingCandidates := 0
	modelCoolingCandidates := 0
	quotaCandidates := 0
	var earliestRetry time.Time
	var checkedBinding bool
	var boundID uint64

	for index, candidate := range values {
		value := applyHealthSnapshot(candidate.Credential, healthOverrides)
		if !accountScopeAllowsCandidate(provider, accountScope, candidate) {
			continue
		}
		if excluded[value.ID] || value.AuthStatus != account.AuthStatusActive {
			continue
		}
		consideredCandidates++
		if !s.candidateSupportsModel(provider, upstreamModel, quotaMode, candidate) {
			continue
		}
		supportedCandidates++
		if until := modelBlockedUntil(candidate, now, false); !until.IsZero() {
			modelCoolingCandidates++
			earliestRetry = earlierFuture(earliestRetry, until, now)
			continue
		}
		if candidateEgressLeaseCooling(candidate, value, now) {
			coolingCandidates++
			earliestRetry = earlierFuture(earliestRetry, candidate.EgressLeaseBlock.CooldownUntil, now)
			continue
		}
		if value.CooldownUntil != nil && now.Before(*value.CooldownUntil) {
			coolingCandidates++
			earliestRetry = earlierFuture(earliestRetry, *value.CooldownUntil, now)
			continue
		}
		if s.awaitingThinkingRecovery(&value, now) {
			coolingCandidates++
			continue
		}
		if recovery := candidate.QuotaRecovery; recovery != nil && recovery.Status != account.QuotaRecoveryStatusActive {
			if recovery.NextProbeAt != nil && !now.Before(*recovery.NextProbeAt) {
				session.probeCandidates = append(session.probeCandidates, index)
			} else {
				quotaCandidates++
				if recovery.NextProbeAt != nil {
					earliestRetry = earlierFuture(earliestRetry, *recovery.NextProbeAt, now)
				}
			}
			continue
		}
		if candidate.Billing != nil && candidate.Billing.IsExhausted(value.MinimumRemaining) {
			quotaCandidates++
			continue
		}
		if quotaWindowExhausted(candidate, quotaConsumed) {
			// A cache refill can see a durable debit before ConsumeQuota adds
			// the same delta. Only recheck the active binding, and only when
			// it was the local delta that crossed zero.
			if provider == account.ProviderConsole && quotaMode == "console" && candidate.QuotaWindow.Remaining > 0 &&
				session.stickyKey != "" && s.sticky != nil {
				if !checkedBinding {
					checkedBinding = true
					if id, ok, err := s.sticky.Get(ctx, session.stickyKey, now); err == nil && ok {
						boundID = id
					}
				}
				if value.ID == boundID && session.confirmConsoleBalance(ctx, candidate, now) {
					session.normalCandidates = append(session.normalCandidates, index)
					continue
				}
			}
			quotaCandidates++
			if candidate.QuotaWindow.ResetAt != nil {
				earliestRetry = earlierFuture(earliestRetry, *candidate.QuotaWindow.ResetAt, now)
			}
			continue
		}
		session.normalCandidates = append(session.normalCandidates, index)
	}

	if len(session.normalCandidates) > 0 || (allowQuotaProbe && len(session.probeCandidates) > 0) {
		return session, nil
	}
	reason := SelectionNoAccounts
	switch {
	case consideredCandidates > 0 && supportedCandidates == 0:
		reason = SelectionUnsupportedModel
	case modelCoolingCandidates > 0:
		reason = SelectionModelCooling
	case coolingCandidates > 0:
		reason = SelectionCooling
	case quotaCandidates > 0 || len(session.probeCandidates) > 0:
		reason = SelectionQuotaExhausted
	}
	return nil, &SelectionUnavailableError{Reason: reason, RetryAfter: retryDelay(now, earliestRetry), Scope: accountScope}
}

// Acquire 从请求级候选计划中获取下一个账号。被 excluded 的账号不会重新入选。
func (session *selectionSession) Acquire(ctx context.Context, excluded map[uint64]bool, allowQuotaProbe bool) (*accountLease, error) {
	if session.retryAccountID != 0 {
		accountID := session.retryAccountID
		session.retryAccountID = 0
		if !session.candidateExcluded(excluded, accountID) {
			if candidate, ok := routingCandidateByID(session.values, session.normalCandidates, accountID); ok {
				lease, err := session.selector.claimAccountSlotTracked(ctx, candidate.Credential, &session.materialFailures)
				if err != nil {
					if errors.Is(err, errRoutingCredentialStale) {
						session.markCandidateStale(accountID)
					} else {
						return nil, err
					}
				} else if lease != nil {
					return session.completeNormalLease(ctx, lease, candidate, excluded)
				}
			}
		}
	}
	return session.acquireNormal(ctx, excluded, allowQuotaProbe)
}

// A due free-quota probe uses the real request. On ranked continuations,
// give a pool with a verified candidate the first chance to serve it.
// Paid quota checks take a separate path and keep their existing precedence.
func (session *selectionSession) preferInspectedPool(ctx context.Context, excluded map[uint64]bool) bool {
	if len(session.probeCandidates) == 0 {
		return false
	}
	ranks, _ := ctx.Value(inspectionRanksKey{}).(inspectionRanks)
	if len(ranks) == 0 {
		return false
	}
	for _, idx := range session.probeCandidates {
		v := session.values[idx]
		if !session.candidateExcluded(excluded, v.Credential.ID) &&
			(v.QuotaRecovery == nil || v.QuotaRecovery.Kind != account.QuotaRecoveryKindFree) {
			return false
		}
	}
	for _, idx := range session.normalCandidates {
		id := session.values[idx].Credential.ID
		if ranks[id] > 0 && !session.candidateExcluded(excluded, id) {
			return true
		}
	}
	return false
}

// RetryAccount 将一个已被本请求取出的普通账号放回下一次选号的最前面。
// 仅用于出口重建后的无账号归因重试，不能用于账号级失败。
func (session *selectionSession) RetryAccount(accountID uint64) {
	if accountID == 0 {
		return
	}
	for _, index := range session.normalCandidates {
		if session.values[index].Credential.ID == accountID {
			session.retryAccountID = accountID
			return
		}
	}
}

func (session *selectionSession) acquireQuotaProbe(ctx context.Context, excluded map[uint64]bool) (*accountLease, error) {
	if len(session.probeCandidates) == 0 {
		return nil, nil
	}
	if session.probePlan == nil {
		plan, err := session.selector.planCandidateIndexes(ctx, session.values, session.probeCandidates, time.Now().UTC(), session.selector.resolveTierOrder(session.provider, session.upstreamModel, session.quotaMode))
		if err != nil {
			return nil, err
		}
		session.probePlan = plan
	}
	for candidate, ok := session.probePlan.Next(); ok; candidate, ok = session.probePlan.Next() {
		if session.candidateExcluded(excluded, candidate.Credential.ID) {
			continue
		}
		lease, err := session.selector.claimAccountSlotTracked(ctx, candidate.Credential, &session.materialFailures)
		if err != nil {
			if errors.Is(err, errRoutingCredentialStale) {
				session.markCandidateStale(candidate.Credential.ID)
				continue
			}
			return nil, err
		}
		if lease == nil {
			continue
		}
		now := time.Now().UTC()
		claimed, err := session.selector.accounts.ClaimQuotaProbe(ctx, candidate.Credential.ID, now, now.Add(quotaProbeLease))
		if err != nil || !claimed {
			lease.Release()
			if err != nil {
				return nil, err
			}
			continue
		}
		lease.QuotaProbe = true
		lease.QuotaProbeKind = candidate.QuotaRecovery.Kind
		lease.Billing = candidate.Billing
		return lease, nil
	}
	return nil, nil
}

func (session *selectionSession) acquireNormal(ctx context.Context, excluded map[uint64]bool, allowQuotaProbe bool) (*accountLease, error) {
	_, _, _, capacityWait := session.selector.routingConfig()
	// Do not spend a bound conversation's next turn on a different
	// account's quota probe while the original account is available.
	if len(session.normalCandidates) > 0 && !session.stickyTried && session.stickyKey != "" && session.selector.sticky != nil {
		session.stickyTried = true
		stickyID, ok, err := session.selector.sticky.Get(ctx, session.stickyKey, time.Now().UTC())
		if err != nil {
			return nil, fmt.Errorf("读取会话粘滞状态: %w", err)
		}
		if ok && !session.candidateExcluded(excluded, stickyID) {
			session.previousBinding = stickyID
			for _, index := range session.normalCandidates {
				candidate := session.values[index]
				if candidate.Credential.ID != stickyID {
					continue
				}
				lease, err := session.selector.acquirePinnedCapacity(ctx, candidate.Credential, &session.materialFailures, pinnedNormal)
				if err != nil {
					if errors.Is(err, errRoutingCredentialStale) {
						session.markCandidateStale(stickyID)
						_ = session.selector.sticky.DeleteByAccount(ctx, stickyID)
						break
					}
					if !isSelectionUnavailable(err, SelectionSaturated) {
						return nil, err
					}
					// The sticky account already consumed this request's bounded capacity wait.
					// Try an available fallback immediately without waiting for the whole pool again.
					capacityWait = 0
					break
				}
				return session.completeNormalLease(ctx, lease, candidate, excluded)
			}
		}
	}
	probeFallback := allowQuotaProbe && session.preferInspectedPool(ctx, excluded)
	if allowQuotaProbe && !probeFallback {
		lease, err := session.acquireQuotaProbe(ctx, excluded)
		if err != nil || lease != nil {
			return lease, err
		}
	}
	if len(session.normalCandidates) == 0 {
		return nil, &SelectionUnavailableError{Reason: SelectionNoAccounts}
	}
	ranks, _ := ctx.Value(inspectionRanksKey{}).(inspectionRanks)
	indexes := session.segmentedIndexes(excluded, ranks)
	var activeRequest *segmentedSelectorActiveRequest
	if len(indexes) > 0 {
		activeRequest = session.selector.nextSegmentedActiveRequest(session.provider, session.upstreamModel, session.quotaMode, len(indexes))
	}
	if activeRequest != nil {
		lease, err := session.selector.acquireSegmentedCandidates(ctx, session.values, indexes, session.quotaMode, session.selector.resolveTierOrder(session.provider, session.upstreamModel, session.quotaMode), *activeRequest, &session.materialFailures)
		if err != nil || lease == nil || session.stickyKey == "" {
			return lease, err
		}
		if lease.routingCandidate == nil {
			lease.Release()
			return nil, errors.New("分段选号缺少候选上下文")
		}
		return session.completeNormalLease(ctx, lease, *lease.routingCandidate, excluded)
	}

	deadline := time.Now().Add(capacityWait)
	for {
		if session.normalPlan == nil {
			plan, err := session.selector.planCandidateIndexes(ctx, session.values, session.normalCandidates, time.Now().UTC(), session.selector.resolveTierOrder(session.provider, session.upstreamModel, session.quotaMode))
			if err != nil {
				return nil, err
			}
			session.normalPlan = plan
		}
		for candidate, ok := session.normalPlan.Next(); ok; candidate, ok = session.normalPlan.Next() {
			if session.candidateExcluded(excluded, candidate.Credential.ID) {
				continue
			}
			lease, err := session.selector.claimAccountSlotTracked(ctx, candidate.Credential, &session.materialFailures)
			if err != nil {
				if errors.Is(err, errRoutingCredentialStale) {
					session.markCandidateStale(candidate.Credential.ID)
					continue
				}
				return nil, err
			}
			if lease != nil {
				return session.completeNormalLease(ctx, lease, candidate, excluded)
			}
		}
		// Exhausted or saturated normal pool: try the deferred probe before
		// waiting for capacity. A failed claim must not consume a retry.
		if probeFallback {
			probeFallback = false
			lease, err := session.acquireQuotaProbe(ctx, excluded)
			if err != nil || lease != nil {
				return lease, err
			}
		}
		if !session.hasUnexcludedNormal(excluded) {
			return nil, &SelectionUnavailableError{Reason: SelectionNoAccounts}
		}
		if capacityWait <= 0 {
			return nil, &SelectionUnavailableError{Reason: SelectionSaturated, RetryAfter: time.Second}
		}
		retry, err := session.selector.awaitLeaseRetry(ctx, deadline)
		if err != nil {
			return nil, err
		}
		if !retry {
			return nil, &SelectionUnavailableError{Reason: SelectionSaturated, RetryAfter: time.Second}
		}
		// 仅当池内账号都已饱和时重读剩余账号的动态并发状态；正常账号切换不会重建计划。
		session.normalPlan = nil
	}
}

func (session *selectionSession) completeNormalLease(ctx context.Context, lease *accountLease, candidate account.RoutingCandidate, excluded map[uint64]bool) (*accountLease, error) {
	if session.deferStickyBind {
		lease.Billing = candidate.Billing
		lease.QuotaMode = effectiveQuotaMode(candidate, session.quotaMode)
		return lease, nil
	}
	if session.renewSoftBinding {
		if err := session.bindDeliveredAccount(ctx, candidate.Credential.ID); err != nil {
			lease.Release()
			return nil, fmt.Errorf("更新首轮账号绑定: %w", err)
		}
	} else if session.stickyKey != "" && session.selector.sticky != nil {
		stickyTTL, _, _, _ := session.selector.routingConfig()
		now := time.Now().UTC()
		boundID, err := session.selector.sticky.Bind(ctx, session.stickyKey, candidate.Credential.ID, now, now.Add(stickyTTL))
		if err != nil {
			lease.Release()
			return nil, fmt.Errorf("写入会话粘滞状态: %w", err)
		}
		if boundID != candidate.Credential.ID {
			// A ranked reservation can reach Bind without going through Get.
			// Do not count a binding created by this request's own failed attempt.
			if session.previousBinding == 0 && !excluded[boundID] {
				session.previousBinding = boundID
			}
			if boundCandidate, eligible := routingCandidateByID(session.values, session.normalCandidates, boundID); eligible && !session.candidateExcluded(excluded, boundID) {
				boundLease, acquireErr := session.selector.claimAccountSlotTracked(ctx, boundCandidate.Credential, &session.materialFailures)
				if acquireErr != nil {
					if errors.Is(acquireErr, errRoutingCredentialStale) {
						session.markCandidateStale(boundID)
						_ = session.selector.sticky.DeleteByAccount(ctx, boundID)
						if err := session.selector.sticky.Set(ctx, session.stickyKey, candidate.Credential.ID, now.Add(stickyTTL)); err != nil {
							lease.Release()
							return nil, fmt.Errorf("重建会话粘滞状态: %w", err)
						}
					} else {
						lease.Release()
						return nil, acquireErr
					}
				} else if boundLease != nil {
					lease.Release()
					lease = boundLease
					candidate = boundCandidate
				}
			} else if err := session.selector.sticky.Set(ctx, session.stickyKey, candidate.Credential.ID, now.Add(stickyTTL)); err != nil {
				lease.Release()
				return nil, fmt.Errorf("重建会话粘滞状态: %w", err)
			}
		}
	}
	lease.Billing = candidate.Billing
	lease.QuotaMode = effectiveQuotaMode(candidate, session.quotaMode)
	return lease, nil
}

func (session *selectionSession) bindDeliveredAccount(ctx context.Context, accountID uint64) error {
	if session == nil || session.stickyKey == "" || session.selector == nil || session.selector.sticky == nil || accountID == 0 {
		return nil
	}
	stickyTTL, _, _, _ := session.selector.routingConfig()
	return session.selector.sticky.Set(ctx, session.stickyKey, accountID, time.Now().UTC().Add(stickyTTL))
}

func (session *selectionSession) clearSticky(ctx context.Context) error {
	if session == nil || session.stickyKey == "" || session.selector == nil || session.selector.sticky == nil {
		return nil
	}
	return session.selector.sticky.Unbind(ctx, session.stickyKey)
}

func (session *selectionSession) hasUnexcludedNormal(excluded map[uint64]bool) bool {
	for _, index := range session.normalCandidates {
		if !session.candidateExcluded(excluded, session.values[index].Credential.ID) {
			return true
		}
	}
	return false
}

// hasAvailableCandidate reports whether this request-level snapshot still has
// an account the quality retry is allowed to switch to. This is deliberately
// stronger than checking the routing attempt counter: a large attempt budget
// does not imply that another account exists.
func (session *selectionSession) hasAvailableCandidate(excluded map[uint64]bool, allowQuotaProbe bool) bool {
	if session == nil {
		return false
	}
	if session.hasUnexcludedNormal(excluded) {
		return true
	}
	if allowQuotaProbe {
		for _, index := range session.probeCandidates {
			if !session.candidateExcluded(excluded, session.values[index].Credential.ID) {
				return true
			}
		}
	}
	return false
}

// A rotating window may omit every healthy account. Use the full planner
// when a remaining candidate has a tool rank, preserving its higher-priority
// rules and leaving the segmented cursor untouched for ordinary requests.
func (session *selectionSession) segmentedIndexes(excluded map[uint64]bool, ranks inspectionRanks) []int {
	filter := len(excluded) != 0 || len(session.staleCandidates) != 0
	if !filter && len(ranks) == 0 {
		return session.normalCandidates
	}
	session.selector.configMu.RLock()
	cfg := session.selector.segmentedConfig
	session.selector.configMu.RUnlock()
	if !cfg.enabled || len(session.normalCandidates) < cfg.minCandidates {
		return nil
	}
	indexes := session.normalCandidates
	if filter {
		indexes = make([]int, 0, len(session.normalCandidates))
	}
	for _, index := range session.normalCandidates {
		id := session.values[index].Credential.ID
		if filter && session.candidateExcluded(excluded, id) {
			continue
		}
		if ranks[id] != 0 {
			return nil
		}
		if filter {
			indexes = append(indexes, index)
		}
	}
	return indexes
}

func (session *selectionSession) candidateExcluded(excluded map[uint64]bool, accountID uint64) bool {
	return excluded[accountID] || session.staleCandidates[accountID]
}

func (session *selectionSession) markCandidateStale(accountID uint64) {
	session.staleCandidates[accountID] = true
}
