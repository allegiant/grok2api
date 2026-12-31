package relational

import (
	"context"
	"errors"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/repository"
	"github.com/google/uuid"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// Configured once at startup. Off and verify never enforce persisted holds.
func (r *AccountRepository) SetContinuationRecoveryEnabled(enabled bool) {
	r.continuationRecoveryEnabled = enabled
}

func (r *AccountRepository) continuationProbeTimes(ctx context.Context, p account.Provider, model string) (map[uint64]time.Time, error) {
	if !r.continuationRecoveryEnabled || model == "" || (p != account.ProviderBuild && p != account.ProviderConsole) {
		return nil, nil
	}
	var rows []continuationRecoveryModel
	err := r.db.db.WithContext(ctx).Table("account_continuation_recoveries AS h").
		Select("h.account_id, h.next_probe_at").
		Joins("JOIN provider_accounts AS a ON a.id = h.account_id").
		Where("h.upstream_model = ? AND a.provider = ?", model, p).Find(&rows).Error
	if err != nil || len(rows) == 0 {
		return nil, err
	}
	result := make(map[uint64]time.Time, len(rows))
	for _, row := range rows {
		result[row.AccountID] = row.NextProbeAt.UTC()
	}
	return result, nil
}

func (r *AccountRepository) StartContinuationRecovery(ctx context.Context, h account.ContinuationRecovery) (bool, error) {
	if h.AccountID == 0 || h.UpstreamModel == "" || h.NextProbeAt.IsZero() {
		return false, repository.ErrConflict
	}
	// A delayed, duplicate diagnostic must not reset an existing failure streak.
	row := continuationRecoveryModel{AccountID: h.AccountID, UpstreamModel: h.UpstreamModel, Failures: 1, NextProbeAt: h.NextProbeAt.UTC()}
	if h.PendingReview {
		row.Failures = 0
	}
	return r.changeContinuation(ctx, h, func(tx *gorm.DB) *gorm.DB {
		return tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&row)
	})
}

func dueContinuationRecoveries(db *gorm.DB, model string, now time.Time) *gorm.DB {
	query := db.Table("account_continuation_recoveries AS h").
		Joins("JOIN provider_accounts AS a ON a.id = h.account_id").
		Where("h.upstream_model = ? AND h.next_probe_at <= ? AND a.enabled = ? AND a.auth_status = ?", model, now.UTC(), true, account.AuthStatusActive)
	if model != inspectedModel {
		return query
	}
	// Pinned verification cannot run against exhausted quota. Leave these
	// holds due, but do not spend a worker slot or record an inconclusive
	// attempt. A refreshed balance makes them claimable on the next scan.
	return query.
		Where("NOT EXISTS (SELECT 1 FROM account_quota_recovery q WHERE q.account_id = h.account_id)").
		Where(`NOT EXISTS (SELECT 1 FROM account_quota_windows w
			WHERE a.provider = ? AND w.account_id = h.account_id AND w.mode = ? AND w.remaining <= 0)`, account.ProviderConsole, "console").
		Where(`NOT EXISTS (SELECT 1 FROM account_billing_snapshots b
			WHERE a.provider = ? AND b.account_id = h.account_id AND (
				(b.credit_usage_percent >= 100 AND (b.usage_period_type <> '' OR b.on_demand_cap > 0))
				OR (b.monthly_limit > 0 AND b.monthly_limit - b.used <= a.minimum_remaining)))`, account.ProviderBuild)
}

// Count only work that may be claimed now, including expired leases.
func (r *AccountRepository) PendingContinuationRecoveries(ctx context.Context, model string, now time.Time) (int, error) {
	if model == "" {
		return 0, repository.ErrConflict
	}
	var count int64
	err := dueContinuationRecoveries(r.db.db.WithContext(ctx), model, now).Count(&count).Error
	return int(count), err
}

// The dedicated recovery worker operates independently of pool inspections.
func (r *AccountRepository) ClaimContinuationRecovery(ctx context.Context, model string, now, leaseUntil time.Time) (account.ContinuationRecovery, bool, error) {
	return r.claimContinuationRecovery(ctx, model, now, leaseUntil, 0, false)
}

const sharedRecoveryPrefix = "pool:"

// With inspection enabled, zero selects the dedicated worker. Other workers
// borrow slots. Both respect pauses and neither consumes the inspection budget.
func (r *AccountRepository) ClaimPoolContinuationRecovery(ctx context.Context, model string, now, leaseUntil time.Time, parallel int) (account.ContinuationRecovery, bool, error) {
	if parallel < 0 || parallel == 1 {
		return account.ContinuationRecovery{}, false, nil
	}
	return r.claimContinuationRecovery(ctx, model, now, leaseUntil, parallel, true)
}

// Move the due date to the end of a short lease. A crashed worker leaves
// the model blocked, and another worker can take over after lease expiry.
func (r *AccountRepository) claimContinuationRecovery(ctx context.Context, model string, now, leaseUntil time.Time, sharedParallel int, inspect bool) (account.ContinuationRecovery, bool, error) {
	var h account.ContinuationRecovery
	if model == "" || !leaseUntil.After(now) {
		return h, false, repository.ErrConflict
	}
	claimed := false
	err := r.db.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if sharedParallel > 0 {
			budget, err := lockPoolSlot(tx, now, sharedParallel, true)
			if err != nil || budget == nil {
				return err
			}
		} else if inspect {
			if budget, err := lockPoolBudget(tx, now, true); err != nil || budget == nil {
				return err
			}
		}
		query := dueContinuationRecoveries(tx, model, now)
		// SQLite uses BEGIN IMMEDIATE. PostgreSQL workers can skip a peer's
		// locked recovery row without locking the joined provider account.
		if r.db.Dialect() == "postgres" {
			query = query.Clauses(clause.Locking{Strength: "UPDATE", Table: clause.Table{Name: "h"}, Options: "SKIP LOCKED"})
		}
		err := query.Select("h.account_id, h.upstream_model, h.failures, h.next_probe_at, a.provider").
			Order("h.next_probe_at ASC, h.account_id ASC").Take(&h).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		h.PendingReview = h.Failures == 0
		h.ClaimID = uuid.NewString()
		if sharedParallel > 0 {
			h.ClaimID = sharedRecoveryPrefix + h.ClaimID
		}
		result := tx.Model(&continuationRecoveryModel{}).
			Where("account_id = ? AND upstream_model = ? AND next_probe_at <= ?", h.AccountID, model, now.UTC()).
			Updates(map[string]any{"claim_id": h.ClaimID, "next_probe_at": leaseUntil.UTC()})
		claimed = result.RowsAffected == 1
		return result.Error
	})
	return h, claimed && err == nil, err
}

// Only a pass (zero failures AND no next probe) removes a hold. An
// inconclusive recheck may leave an unconfirmed hold at zero failures.
func (r *AccountRepository) FinishContinuationRecovery(ctx context.Context, h account.ContinuationRecovery, failures int, next time.Time) (bool, error) {
	if h.ClaimID == "" || failures < 0 || (failures > 0 && next.IsZero()) || (failures == 0 && !next.IsZero() && !h.PendingReview) {
		return false, repository.ErrConflict
	}
	return r.changeContinuation(ctx, h, func(tx *gorm.DB) *gorm.DB {
		q := tx.Model(&continuationRecoveryModel{}).
			Where("account_id = ? AND upstream_model = ? AND claim_id = ?", h.AccountID, h.UpstreamModel, h.ClaimID)
		if next.IsZero() {
			return q.Delete(&continuationRecoveryModel{})
		}
		return q.Updates(map[string]any{"failures": failures, "next_probe_at": next.UTC(), "claim_id": ""})
	})
}

func (r *AccountRepository) changeContinuation(ctx context.Context, h account.ContinuationRecovery, apply func(*gorm.DB) *gorm.DB) (bool, error) {
	changed := false
	err := r.db.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		result := apply(tx)
		changed = result.RowsAffected == 1
		if result.Error != nil || !changed || h.UpstreamModel != inspectedModel {
			return result.Error
		}
		// A hold breaks the pass streak and fences outstanding probes. Also
		// reset pre-upgrade holds before their first recovery pass is recorded.
		// Keep the daily debit, any earlier failures and the global pause.
		return tx.Model(&poolInspectionModel{}).
			Where("account_id = ? AND (passes > 0 OR lease_until <> 0 OR signal <> '' OR first_tool_result_at <> 0)", h.AccountID).
			Updates(map[string]any{"passes": 0, "signal": "", "lease_start": 0, "lease_until": 0,
				"coding_result_at": 0, "coding_passed": false, "first_tool_result_at": 0, "first_tool_passed": false}).Error
	})
	if err != nil || !changed {
		return false, err
	}
	r.notifyInvalidation(ctx, repository.InvalidationEvent{
		Kind: repository.InvalidationAccountModelQuotaChanged, Provider: h.Provider, AccountID: h.AccountID, UpstreamModel: h.UpstreamModel,
	})
	return true, nil
}
