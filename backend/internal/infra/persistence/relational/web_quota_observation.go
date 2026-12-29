package relational

import (
	"context"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/repository"
	"gorm.io/gorm/clause"
)

// Kept separate from account_quota_windows so replacing a legacy quota
// snapshot cannot erase a live Retry-After or create a fictitious balance.
type webQuotaObservationModel struct {
	AccountID  uint64    `gorm:"primaryKey;autoIncrement:false"`
	Mode       string    `gorm:"primaryKey;size:64;not null"`
	ObservedAt time.Time `gorm:"not null"`
	RetryAt    *time.Time
	Estimated  bool          `gorm:"not null"`
	Account    *accountModel `gorm:"foreignKey:AccountID;references:ID;constraint:OnUpdate:CASCADE,OnDelete:CASCADE"`
}

func (webQuotaObservationModel) TableName() string { return "web_quota_observations" }

func (r *AccountRepository) SaveWebQuotaObservation(ctx context.Context, id uint64, o account.WebQuotaObservation) error {
	row := webQuotaObservationModel{AccountID: id, Mode: o.Mode, ObservedAt: o.ObservedAt, RetryAt: o.RetryAt, Estimated: o.Estimated}
	// An earlier request may finish after a concurrent 429. Neither that
	// success nor a shorter delay can cancel a still-active limit.
	result := r.db.db.WithContext(ctx).Clauses(clause.OnConflict{
		Columns:   []clause.Column{{Name: "account_id"}, {Name: "mode"}},
		DoUpdates: clause.AssignmentColumns([]string{"observed_at", "retry_at", "estimated"}),
		Where: clause.Where{Exprs: []clause.Expression{clause.Expr{SQL: "web_quota_observations.observed_at <= excluded.observed_at AND " +
			"(web_quota_observations.retry_at IS NULL OR web_quota_observations.retry_at <= excluded.observed_at OR " +
			"web_quota_observations.retry_at <= excluded.retry_at)"}}},
	}).Create(&row)
	if result.Error == nil && result.RowsAffected != 0 && o.RetryAt != nil {
		r.notifyInvalidation(ctx, repository.InvalidationEvent{Kind: repository.InvalidationAccountQuotaChanged, Provider: account.ProviderWeb, AccountID: id})
	}
	return result.Error
}

func (r *AccountRepository) GetWebQuotaObservations(ctx context.Context, ids []uint64) (map[uint64][]account.WebQuotaObservation, error) {
	var rows []webQuotaObservationModel
	if err := r.db.db.WithContext(ctx).Where("account_id IN ?", ids).Order("mode").Find(&rows).Error; err != nil {
		return nil, err
	}
	out := make(map[uint64][]account.WebQuotaObservation)
	for _, row := range rows {
		out[row.AccountID] = append(out[row.AccountID], account.WebQuotaObservation{
			Mode: row.Mode, ObservedAt: row.ObservedAt, RetryAt: row.RetryAt, Estimated: row.Estimated,
		})
	}
	return out, nil
}

// Only project active holds. In particular a past success does not grant
// quota, and a shorter hold must not override a longer numeric exhaustion.
func (r *AccountRepository) applyWebProductLimits(ctx context.Context, mode string, credentials []account.Credential, windows map[uint64]account.QuotaWindow, now time.Time) error {
	if mode == account.QuotaModeWebImageEdit {
		mode = account.QuotaModeWebImagePro
	}
	var rows []webQuotaObservationModel
	if err := r.db.db.WithContext(ctx).Where("mode = ? AND retry_at > ?", mode, now).Find(&rows).Error; err != nil {
		return err
	}
	if len(rows) == 0 {
		return nil
	}
	active := make(map[uint64]webQuotaObservationModel, len(rows))
	for _, row := range rows {
		active[row.AccountID] = row
	}
	for _, c := range credentials {
		row, ok := active[c.ID]
		if !ok || !c.TracksWebProduct(mode) {
			continue
		}
		if w, exists := windows[c.ID]; exists && w.Remaining == 0 && (w.ResetAt == nil || w.ResetAt.After(*row.RetryAt)) {
			continue
		}
		windows[c.ID] = account.QuotaWindow{AccountID: c.ID, Mode: mode, ResetAt: row.RetryAt, UpdatedAt: row.ObservedAt, Source: account.QuotaSourceEstimated}
	}
	return nil
}
