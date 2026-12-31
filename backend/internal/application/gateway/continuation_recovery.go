package gateway

import (
	"context"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/repository"
)

const continuationRecheckDelay = 15 * time.Minute

func continuationFailureDelay(failures int) time.Duration {
	switch failures {
	case 1:
		return time.Hour
	case 2:
		return 6 * time.Hour
	default:
		return 24 * time.Hour
	}
}

func (s *Service) holdContinuation(ctx context.Context, t continuationTarget, reason probeOutcome) {
	now := time.Now().UTC()
	h := account.ContinuationRecovery{
		AccountID: t.id, Provider: t.provider, UpstreamModel: thinkingRecoveryModel,
	}
	switch reason {
	case probeWrongTool:
		h.Failures, h.NextProbeAt = 1, now.Add(continuationFailureDelay(1))
	case probeReviewTimeout:
		h.PendingReview, h.NextProbeAt = true, now.Add(continuationRecheckDelay)
	default:
		return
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
		s.logger.Warn("continuation_cooldown", "account_id", t.id, "provider", t.provider, "model", h.UpstreamModel, "reason", reason, "stage", h.Failures, "until", h.NextProbeAt)
	}
}

func (s *Service) invalidateContinuation(h account.ContinuationRecovery) {
	s.selector.ApplyInvalidation(repository.InvalidationEvent{
		Kind: repository.InvalidationAccountModelQuotaChanged, Provider: h.Provider, AccountID: h.AccountID, UpstreamModel: h.UpstreamModel,
	})
}

// Keep a dedicated worker even when inspection is off or its budget is spent.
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
	return s.recoverContinuationSlot(ctx, now, 0)
}

// Called by the inspection scheduler under p.mu. The independent worker
// keeps its own slot. Leave at least one of the inspection slots available
// to sample other accounts, even if the recovery queue never empties.
func (s *Service) lendInspectionSlots(ctx context.Context, limit, pending int) {
	p := s.pool
	free := min(thinkingRecoveryBatch, limit-1, limit-len(p.running)) - p.borrowed
	for range min(free, pending) {
		p.borrowed++
		p.workers.Go(func() {
			claimed := false
			defer func() {
				p.mu.Lock()
				p.borrowed--
				p.mu.Unlock()
				if recover() != nil {
					s.logger.Error("pool_inspection_recovery_worker_failed")
					p.fail()
					return
				}
				if claimed && ctx.Err() == nil {
					select {
					case p.wake <- struct{}{}:
					default:
					}
				}
			}()
			p.mu.Lock()
			current := inspectionLoadLimit(p.cfg, p.load())
			allowed := p.status.Enabled && p.status.PausedUntil == nil &&
				p.borrowed < current && p.borrowed+len(p.running) <= current
			p.mu.Unlock()
			if allowed && ctx.Err() == nil {
				claimed = s.recoverContinuationSlot(ctx, time.Now().UTC(), min(current, limit))
			}
		})
	}
}

func (s *Service) recoverContinuationSlot(ctx context.Context, now time.Time, parallel int) bool {
	inspect := s.pool.inspectionEnabled()
	if parallel > 0 && !inspect {
		return false
	}
	if inspect {
		p := s.pool
		p.mu.Lock()
		until := p.status.PausedUntil
		p.mu.Unlock()
		if until != nil && now.Before(until.Add(account.InspectionResumeWindow)) {
			return false
		}
	}
	claimCtx, cancel := context.WithTimeout(ctx, finalizationTimeout)
	// Keep the claim through both full probe windows and the final database write.
	leaseUntil := now.Add(2*thinkingRecoveryTimeout + time.Minute)
	var h account.ContinuationRecovery
	var claimed bool
	var err error
	if inspect {
		h, claimed, err = s.pool.store.ClaimPoolContinuationRecovery(claimCtx, thinkingRecoveryModel, now, leaseUntil, parallel)
	} else {
		h, claimed, err = s.selector.accounts.ClaimContinuationRecovery(claimCtx, thinkingRecoveryModel, now, leaseUntil)
	}
	cancel()
	if err != nil {
		s.logger.Warn("continuation_recovery_claim_failed", "error", err)
		return false
	}
	if !claimed {
		return false
	}
	if p := s.pool; p != nil {
		p.mu.Lock()
		p.recovering++
		p.mu.Unlock()
		defer func() {
			p.mu.Lock()
			p.recovering--
			p.mu.Unlock()
		}()
	}
	t := continuationTarget{provider: h.Provider, id: h.AccountID, quota: s.providers.QuotaMode(h.Provider, h.UpstreamModel)}
	result, attempts := s.verifyContinuation(ctx, t, nil)
	if ctx.Err() != nil {
		return false // the lease will expire; never release on shutdown
	}
	s.finishContinuationRecovery(ctx, h, result, attempts, time.Now().UTC())
	return true
}

func (p *poolInspector) inspectionEnabled() bool {
	if p == nil || p.store == nil {
		return false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.status.Enabled
}

func (s *Service) pauseInspectionOnRecoveryLimit(ctx context.Context, until time.Time) {
	p := s.pool
	p.pause(until)
	final, cancel := context.WithTimeout(context.WithoutCancel(ctx), finalizationTimeout)
	defer cancel()
	if err := p.store.PausePoolInspections(final, until); err != nil {
		s.logger.Warn("pool_inspection_recovery_pause_failed", "error", err)
	} else {
		s.logger.Info("pool_inspection_recovery_paused", "until", until)
	}
}

// Limits provide no grading evidence and must not advance the failure stage.
const (
	probeRecoveryLimited probeOutcome = "recovery_limited"
	probeRecoveryPayment probeOutcome = "recovery_payment_required"
)

func (s *Service) finishContinuationRecovery(ctx context.Context, h account.ContinuationRecovery, result continuationResult, attempts int, now time.Time) {
	outcome, usage := result.outcome, result.usage
	stage := h.Failures
	next := now.Add(continuationRecheckDelay)
	switch outcome {
	case probeRecoveryLimited, probeRecoveryPayment:
		next = now.Add(time.Hour)
		if outcome == probeRecoveryPayment {
			next = now.Add(defaultFreeQuotaRecoveryPause)
			if result.retryAt.After(next) {
				next = result.retryAt
			}
		}
		if p := s.pool; p != nil {
			p.mu.Lock()
			if until := p.status.PausedUntil; until != nil && until.After(next) {
				next = *until
			}
			p.mu.Unlock()
		}
	case probePassed:
		stage, next = 0, time.Time{}
	case probeWrongTool:
		stage = min(stage+1, 3)
		next = now.Add(continuationFailureDelay(stage))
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
		"input_tokens", usage.InputTokens, "output_tokens", usage.OutputTokens, "reasoning_tokens", usage.ReasoningTokens,
		"reasoning_tokens_reported", usage.ReasoningTokensReported, probeCost(usage), result.inventoryDetail())
}
