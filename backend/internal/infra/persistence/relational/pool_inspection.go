package relational

import (
	"context"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/repository"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// 时间戳用 Unix 纳秒，避免 PostgreSQL 时间精度截断后租约标识不再相等。
type poolInspectionModel struct {
	AccountID  uint64        `gorm:"primaryKey;autoIncrement:false"`
	Provider   string        `gorm:"size:32;not null"`
	LastProbe  int64         `gorm:"not null"`
	LastPass   int64         `gorm:"not null"`
	Passes     int           `gorm:"not null"`
	Failures   int           `gorm:"not null"`
	LeaseUntil int64         `gorm:"not null;index:idx_pool_inspections_lease"`
	LeaseStart int64         `gorm:"not null"`
	Account    *accountModel `gorm:"foreignKey:AccountID;references:ID;constraint:OnUpdate:CASCADE,OnDelete:CASCADE"`
}

func (poolInspectionModel) TableName() string { return "account_pool_inspections" }

type poolInspectionBudgetModel struct {
	ID         int    `gorm:"primaryKey;autoIncrement:false"`
	Day        string `gorm:"size:10;not null"`
	Used       int    `gorm:"not null"`
	PauseUntil int64  `gorm:"not null"`
}

func (poolInspectionBudgetModel) TableName() string { return "pool_inspection_budget" }

func inspectionNanos(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UnixNano()
}

func inspectionTime(ns int64) time.Time {
	if ns == 0 {
		return time.Time{}
	}
	return time.Unix(0, ns).UTC()
}

// ConsolePoolInspectionIDs returns only account IDs. An inspection must never
// create a missing Console API key or fetch credential material for the pool.
func (r *AccountRepository) ConsolePoolInspectionIDs(ctx context.Context) ([]uint64, error) {
	var ids []uint64
	err := r.db.db.WithContext(ctx).Model(&accountCredentialModel{}).
		Where("console_api_key_id <> ''").Pluck("account_id", &ids).Error
	return ids, err
}

func (r *AccountRepository) PoolInspections(ctx context.Context, now time.Time) ([]account.PoolInspection, int, time.Time, error) {
	db := r.db.db.WithContext(ctx)
	var budget poolInspectionBudgetModel
	if err := db.First(&budget, 1).Error; err != nil {
		return nil, 0, time.Time{}, err
	}
	if budget.Day != now.UTC().Format(time.DateOnly) {
		budget.Used = 0
	}
	var rows []poolInspectionModel
	if err := db.Find(&rows).Error; err != nil {
		return nil, 0, time.Time{}, err
	}
	items := make([]account.PoolInspection, 0, len(rows))
	for _, row := range rows {
		items = append(items, account.PoolInspection{
			AccountID: row.AccountID, Provider: account.Provider(row.Provider),
			LastProbe: inspectionTime(row.LastProbe), LastPass: inspectionTime(row.LastPass),
			Passes: row.Passes, Failures: row.Failures, LeaseUntil: inspectionTime(row.LeaseUntil),
		})
	}
	return items, budget.Used, inspectionTime(budget.PauseUntil), nil
}

// SQLite 使用 IMMEDIATE 事务，PostgreSQL 锁同一预算行，串行化短暂的领取与结算。
// 网络请求在事务外进行。进程崩溃时保留已预扣的次数，过期租约不再占用并发名额。
func (r *AccountRepository) ClaimPoolInspection(ctx context.Context, item account.PoolInspection, now, until time.Time, limit, parallel int) (bool, error) {
	if item.AccountID == 0 || (item.Provider != account.ProviderBuild && item.Provider != account.ProviderConsole) || now.IsZero() || !until.After(now) {
		return false, repository.ErrConflict
	}
	if limit <= 0 || parallel <= 0 {
		return false, nil
	}
	day := now.UTC().Format(time.DateOnly)
	claimed := false
	err := r.db.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var budget poolInspectionBudgetModel
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).First(&budget, 1).Error; err != nil {
			return err
		}
		if budget.PauseUntil > now.UnixNano() || budget.Day > day {
			return nil
		}
		if budget.Day != day {
			budget.Day, budget.Used = day, 0
		}
		if budget.Used >= limit {
			return nil
		}
		var active int64
		if err := tx.Model(&poolInspectionModel{}).Where("lease_until > ?", now.UnixNano()).Count(&active).Error; err != nil || active >= int64(parallel) {
			return err
		}
		row, err := lockPoolInspection(tx, item.AccountID, item.Provider)
		if err != nil || row == nil {
			return err
		}
		if row.LastProbe != inspectionNanos(item.LastProbe) || row.LeaseUntil > now.UnixNano() {
			return nil
		}
		row.LeaseUntil, row.LeaseStart = until.UnixNano(), now.UnixNano()
		if err := tx.Save(row).Error; err != nil {
			return err
		}
		budget.Used++
		claimed = true
		return tx.Save(&budget).Error
	})
	return claimed && err == nil, err
}

// FinishPoolInspection 的布尔值仅表示成绩或退款是否生效。晚到的 402/429
// 即使已失去租约，也须通知其他实例暂停；较短的暂停不能覆盖较长的暂停。
func (r *AccountRepository) FinishPoolInspection(ctx context.Context, item account.PoolInspection, pauseUntil time.Time) (bool, error) {
	if item.AccountID == 0 || inspectionNanos(item.LeaseUntil) == 0 || item.Passes < 0 || item.Failures < 0 {
		return false, repository.ErrConflict
	}
	finished := false
	err := r.db.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var budget poolInspectionBudgetModel
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).First(&budget, 1).Error; err != nil {
			return err
		}
		var row poolInspectionModel
		result := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
			Where("account_id = ? AND provider = ? AND lease_until = ?", item.AccountID, item.Provider, item.LeaseUntil.UnixNano()).Find(&row)
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected != 1 {
			if pause := inspectionNanos(pauseUntil); pause > budget.PauseUntil {
				return tx.Model(&budget).Update("pause_until", pause).Error
			}
			return nil
		}
		if row.LastProbe == inspectionNanos(item.LastProbe) {
			// 未实际发出请求。跨 UTC 日的旧租约不能退还新一天的预算。
			if inspectionTime(row.LeaseStart).Format(time.DateOnly) == budget.Day && budget.Used > 0 {
				budget.Used--
			}
		} else {
			row.LastProbe, row.LastPass = inspectionNanos(item.LastProbe), inspectionNanos(item.LastPass)
			row.Passes, row.Failures = item.Passes, item.Failures
		}
		row.LeaseUntil, row.LeaseStart = 0, 0
		if err := tx.Save(&row).Error; err != nil {
			return err
		}
		budget.PauseUntil = max(budget.PauseUntil, inspectionNanos(pauseUntil))
		finished = true
		return tx.Save(&budget).Error
	})
	return finished && err == nil, err
}

// RecordPoolInspectionPass 复用后台复核通过的结果。更早发出的巡检不能再覆盖
// 本次成功，也不退还其预扣次数。主动巡检的每日预算及全局暂停保持不变。
func (r *AccountRepository) RecordPoolInspectionPass(ctx context.Context, id uint64, provider account.Provider, now time.Time) error {
	if id == 0 || (provider != account.ProviderBuild && provider != account.ProviderConsole) || now.IsZero() {
		return repository.ErrConflict
	}
	return r.db.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		row, err := lockPoolInspection(tx, id, provider)
		if err != nil || row == nil {
			return err
		}
		at := now.UnixNano()
		if row.LastProbe >= at || row.LeaseStart > at {
			return nil
		}
		row.LastProbe, row.LastPass = at, at
		row.Passes++
		row.Failures, row.LeaseUntil, row.LeaseStart = 0, 0, 0
		return tx.Save(row).Error
	})
}

// 先锁账号，再锁巡检行，避免首次建档时与并发录入、账号替换或删除交错。
func lockPoolInspection(tx *gorm.DB, id uint64, provider account.Provider) (*poolInspectionModel, error) {
	var owner accountModel
	result := tx.Clauses(clause.Locking{Strength: "UPDATE"}).Select("id").
		Where("id = ? AND provider = ? AND enabled = ? AND auth_status = ?", id, provider, true, account.AuthStatusActive).Find(&owner)
	if result.Error != nil || result.RowsAffected != 1 {
		return nil, result.Error
	}
	var row poolInspectionModel
	if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).Where("account_id = ?", id).Find(&row).Error; err != nil {
		return nil, err
	}
	row.AccountID, row.Provider = id, string(provider)
	return &row, nil
}
