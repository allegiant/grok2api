package account

import (
	"context"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
)

type webProductStore interface {
	SaveWebQuotaObservation(context.Context, uint64, account.WebQuotaObservation) error
	GetWebQuotaObservations(context.Context, []uint64) (map[uint64][]account.WebQuotaObservation, error)
}

func (s *Service) webProductObservations(ctx context.Context, rows []account.Credential) (map[uint64][]account.WebQuotaObservation, error) {
	store, ok := s.accounts.(webProductStore)
	if !ok {
		return nil, nil
	}
	var ids []uint64
	for _, c := range rows {
		if c.Provider == account.ProviderWeb && !c.WebTier.UsesWebWeeklyPool() {
			ids = append(ids, c.ID)
		}
	}
	if len(ids) == 0 {
		return nil, nil
	}
	return store.GetWebQuotaObservations(ctx, ids)
}

// RecordQuotaConsumption updates a known counter if one exists. A completed
// Web request independently confirms access at that instant, even if the
// legacy sync endpoint is unavailable.
func (s *Service) RecordQuotaConsumption(ctx context.Context, c account.Credential, mode string, amount int) (bool, error) {
	if store, ok := s.accounts.(webProductStore); ok && c.TracksWebProduct(mode) {
		if err := store.SaveWebQuotaObservation(ctx, c.ID, account.WebQuotaObservation{Mode: mode, ObservedAt: s.now()}); err != nil {
			s.logger.Warn("web_product_observation_failed", "account_id", c.ID, "mode", mode, "error", err)
		}
	}
	return s.DecrementQuota(ctx, c.ID, mode, amount)
}

// ReconcileProductLimit does not convert a transient rejection into a zero
// balance. With no Retry-After we set a local retry time, not a reset time.
func (s *Service) ReconcileProductLimit(ctx context.Context, c account.Credential, mode string, retryAfter time.Duration) (RateLimitReconcileState, error) {
	store, ok := s.accounts.(webProductStore)
	if !ok || !c.TracksWebProduct(mode) {
		return s.ReconcileRateLimit(ctx, c.ID, mode, retryAfter)
	}
	now := s.now()
	estimated := retryAfter <= 0
	if estimated {
		retryAfter = unknownRemoteQuotaProbeDelay
	}
	retryAt := now.Add(retryAfter)
	err := store.SaveWebQuotaObservation(ctx, c.ID, account.WebQuotaObservation{Mode: mode, ObservedAt: now, RetryAt: &retryAt, Estimated: estimated})
	if err != nil {
		return RateLimitReconcileInconclusive, err
	}
	return RateLimitReconcileExhausted, nil
}
