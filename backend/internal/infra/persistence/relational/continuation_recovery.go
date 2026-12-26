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
	result := r.db.db.WithContext(ctx).Clauses(clause.OnConflict{DoNothing: true}).Create(&row)
	return r.continuationChanged(ctx, h, result)
}

// Move the due date to the end of a short lease. A crashed worker leaves
// the model blocked, and another worker can take over after lease expiry.
func (r *AccountRepository) ClaimContinuationRecovery(ctx context.Context, model string, now, leaseUntil time.Time) (account.ContinuationRecovery, bool, error) {
	var h account.ContinuationRecovery
	if model == "" || !leaseUntil.After(now) {
		return h, false, repository.ErrConflict
	}
	db := r.db.db.WithContext(ctx)
	err := db.Table("account_continuation_recoveries AS h").
		Select("h.account_id, h.upstream_model, h.failures, h.next_probe_at, a.provider").
		Joins("JOIN provider_accounts AS a ON a.id = h.account_id").
		Where("h.upstream_model = ? AND h.next_probe_at <= ? AND a.enabled = ? AND a.auth_status = ?", model, now.UTC(), true, account.AuthStatusActive).
		Order("h.next_probe_at ASC, h.account_id ASC").Take(&h).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return h, false, nil
	}
	if err != nil {
		return h, false, err
	}
	h.ClaimID = uuid.NewString()
	result := db.Model(&continuationRecoveryModel{}).
		Where("account_id = ? AND upstream_model = ? AND next_probe_at <= ?", h.AccountID, model, now.UTC()).
		Updates(map[string]any{"claim_id": h.ClaimID, "next_probe_at": leaseUntil.UTC()})
	return h, result.RowsAffected == 1, result.Error
}

// Only the current claimant may remove a hold (failures == 0) or reschedule it.
func (r *AccountRepository) FinishContinuationRecovery(ctx context.Context, h account.ContinuationRecovery, failures int, next time.Time) (bool, error) {
	if h.ClaimID == "" || failures < 0 || (failures > 0 && next.IsZero()) {
		return false, repository.ErrConflict
	}
	q := r.db.db.WithContext(ctx).Model(&continuationRecoveryModel{}).
		Where("account_id = ? AND upstream_model = ? AND claim_id = ?", h.AccountID, h.UpstreamModel, h.ClaimID)
	if failures == 0 {
		return r.continuationChanged(ctx, h, q.Delete(&continuationRecoveryModel{}))
	}
	return r.continuationChanged(ctx, h, q.Updates(map[string]any{
		"failures": failures, "next_probe_at": next.UTC(), "claim_id": "",
	}))
}

func (r *AccountRepository) continuationChanged(ctx context.Context, h account.ContinuationRecovery, result *gorm.DB) (bool, error) {
	if result.Error != nil || result.RowsAffected != 1 {
		return false, result.Error
	}
	r.notifyInvalidation(ctx, repository.InvalidationEvent{
		Kind: repository.InvalidationAccountModelQuotaChanged, Provider: h.Provider, AccountID: h.AccountID, UpstreamModel: h.UpstreamModel,
	})
	return true, nil
}
