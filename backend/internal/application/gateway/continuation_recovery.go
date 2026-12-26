package gateway

import (
	"context"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/repository"
)

func (s *Service) coolContinuation(ctx context.Context, t continuationTarget) {
	h := account.ContinuationRecovery{
		AccountID: t.id, Provider: t.provider, UpstreamModel: thinkingRecoveryModel,
		Failures: 1, NextProbeAt: time.Now().UTC().Add(time.Hour),
	}
	ctx, cancel := context.WithTimeout(ctx, finalizationTimeout)
	defer cancel()
	changed, err := s.selector.accounts.StartContinuationRecovery(ctx, h)
	if err != nil {
		s.logger.Warn("continuation_cooldown_failed", "account_id", t.id, "error", err)
		return
	}
	if changed {
		s.invalidateContinuation(h)
		s.logger.Warn("continuation_cooldown", "account_id", t.id, "provider", t.provider, "model", h.UpstreamModel, "stage", 1, "until", h.NextProbeAt)
	}
}

func (s *Service) invalidateContinuation(h account.ContinuationRecovery) {
	s.selector.ApplyInvalidation(repository.InvalidationEvent{
		Kind: repository.InvalidationAccountModelQuotaChanged, Provider: h.Provider, AccountID: h.AccountID, UpstreamModel: h.UpstreamModel,
	})
}

// Poll independently of the request-triggered queue so a batch of expired
// holds cannot delay the initial checks. Each worker probes serially.
func (s *Service) RunContinuationRecovery(ctx context.Context) error {
	if s.continuationCheck == nil || !s.continuationCheck.cooldown {
		<-ctx.Done()
		return ctx.Err()
	}
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	for {
		for i := 0; i < thinkingRecoveryBatch && ctx.Err() == nil; i++ {
			if !s.recoverContinuation(ctx, time.Now().UTC()) {
				break
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func (s *Service) recoverContinuation(ctx context.Context, now time.Time) bool {
	claimCtx, cancel := context.WithTimeout(ctx, finalizationTimeout)
	// Keep the claim through both full probe windows and the final database write.
	leaseUntil := now.Add(2*thinkingRecoveryTimeout + time.Minute)
	h, claimed, err := s.selector.accounts.ClaimContinuationRecovery(claimCtx, thinkingRecoveryModel, now, leaseUntil)
	cancel()
	if err != nil {
		s.logger.Warn("continuation_recovery_claim_failed", "error", err)
		return false
	}
	if !claimed {
		return false
	}
	t := continuationTarget{provider: h.Provider, id: h.AccountID, quota: s.providers.QuotaMode(h.Provider, h.UpstreamModel)}
	result, usage, attempts := s.verifyContinuation(ctx, t, nil)
	if ctx.Err() != nil {
		return false // the lease will expire; never release on shutdown
	}
	s.finishContinuationRecovery(ctx, h, result, usage, attempts, time.Now().UTC())
	return true
}

func (s *Service) finishContinuationRecovery(ctx context.Context, h account.ContinuationRecovery, outcome probeOutcome, usage Usage, attempts int, now time.Time) {
	stage := h.Failures
	next := now.Add(15 * time.Minute)
	switch outcome {
	case probePassed:
		stage, next = 0, time.Time{}
	case probeWrongTool:
		stage = min(stage+1, 3)
		next = now.Add(6 * time.Hour)
		if stage == 3 {
			next = now.Add(24 * time.Hour)
		}
	}
	ctx, cancel := context.WithTimeout(ctx, finalizationTimeout)
	defer cancel()
	changed, err := s.selector.accounts.FinishContinuationRecovery(ctx, h, stage, next)
	if err != nil {
		s.logger.Warn("continuation_recovery_save_failed", "account_id", h.AccountID, "error", err)
		return
	}
	if changed {
		s.invalidateContinuation(h)
	}
	if changed && outcome == probePassed {
		s.pool.recordPass(ctx, continuationTarget{provider: h.Provider, id: h.AccountID})
	}
	s.logger.Info("continuation_recovery_result", "account_id", h.AccountID, "provider", h.Provider, "model", h.UpstreamModel,
		"outcome", outcome, "attempts", attempts, "current", changed, "stage", stage, "next_probe_at", next,
		"input_tokens", usage.InputTokens, "output_tokens", usage.OutputTokens, "reasoning_tokens", usage.ReasoningTokens)
}
