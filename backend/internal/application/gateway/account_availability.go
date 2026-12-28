package gateway

import (
	"context"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
)

// AccountAvailability uses the same model overlays and in-memory health
// as normal selection, without claiming slots, probing or changing affinity.
// This is pool eligibility, before per-key scope and instantaneous load.
func (s *Service) AccountAvailability(ctx context.Context, provider account.Provider) (map[uint64]account.Availability, error) {
	now := time.Now().UTC()
	mode := s.providers.QuotaMode(provider, thinkingRecoveryModel)
	values, err := s.selector.loadCandidates(ctx, provider, 0, thinkingRecoveryModel, mode, now, true)
	if err != nil {
		return nil, err
	}
	health := s.selector.routingHealthSnapshot(provider, now)
	consumed := s.selector.quotaConsumptionSnapshot(provider)
	excludeBots := provider == account.ProviderBuild && s.selector.excludeBuildBotFlaggedEnabled()
	result := make(map[uint64]account.Availability, len(values))
	for _, candidate := range values {
		candidate.Credential = applyHealthSnapshot(candidate.Credential, health)
		result[candidate.Credential.ID] = s.candidateAvailability(candidate, mode, now, consumed, excludeBots)
	}
	return result, nil
}

func (s *Service) candidateAvailability(c account.RoutingCandidate, mode string, now time.Time, consumed map[accountQuotaConsumptionKey]int, excludeBots bool) account.Availability {
	v := c.Credential
	switch {
	case !v.Enabled:
		return account.Availability{Reason: "disabled"}
	case v.AuthStatus != account.AuthStatusActive:
		return account.Availability{Reason: "reauthRequired"}
	case excludeBots && (v.BuildBotFlagSource == 1 || v.BuildBotFlagSource == 2):
		return account.Availability{Reason: "risk"}
	case !s.selector.candidateSupportsModel(v.Provider, thinkingRecoveryModel, mode, c):
		return account.Availability{Reason: "unsupported"}
	case !modelBlockedUntil(c, now, false).IsZero():
		if b := c.ModelQuotaBlock; b != nil && now.Before(b.CooldownUntil) {
			return account.Availability{Reason: "modelCooldown", Until: &b.CooldownUntil}
		}
		if now.Before(c.ContinuationProbeAt) {
			return account.Availability{Reason: "continuationCooldown", Until: &c.ContinuationProbeAt}
		}
		return account.Availability{Reason: "review"}
	case candidateEgressLeaseCooling(c, v, now):
		return account.Availability{Reason: "egressCooldown", Until: &c.EgressLeaseBlock.CooldownUntil}
	case v.CooldownUntil != nil && now.Before(*v.CooldownUntil):
		return account.Availability{Reason: "cooldown", Until: v.CooldownUntil}
	case s.selector.awaitingThinkingRecovery(&v, now):
		return account.Availability{Reason: "review"}
	case c.QuotaRecovery != nil && c.QuotaRecovery.Status != account.QuotaRecoveryStatusActive:
		if c.QuotaRecovery.Status == account.QuotaRecoveryStatusProbing {
			return account.Availability{Reason: "probing"}
		}
		return account.Availability{Reason: "waitingReset", Until: c.QuotaRecovery.NextProbeAt}
	case c.Billing != nil && c.Billing.IsExhausted(v.MinimumRemaining):
		return account.Availability{Reason: "balance"}
	case quotaWindowExhausted(c, consumed):
		return account.Availability{Reason: "waitingReset", Until: c.QuotaWindow.ResetAt}
	}
	if limit, active := s.activeTeamModelRateLimit(v, thinkingRecoveryModel, now); active {
		return account.Availability{Reason: "teamLimit", Until: &limit.Until}
	}
	return account.Availability{Available: true}
}
