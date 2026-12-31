package relational

import (
	"context"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/repository"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const inspectedModel = "grok-4.7"

// 时间戳用 Unix 纳秒，避免 PostgreSQL 时间精度截断后租约标识不再相等。
type poolInspectionModel struct {
	AccountID         uint64        `gorm:"primaryKey;autoIncrement:false"`
	Provider          string        `gorm:"size:32;not null"`
	LastProbe         int64         `gorm:"not null"`
	LastPass          int64         `gorm:"not null"`
	Passes            int           `gorm:"not null"`
	Failures          int           `gorm:"not null"`
	Signal            string        `gorm:"size:20;not null;default:''"`
	LeaseUntil        int64         `gorm:"not null;index:idx_pool_inspections_lease"`
	LeaseStart        int64         `gorm:"not null"`
	RetryAt           int64         `gorm:"not null;default:0"`
	CodingProbeAt     int64         `gorm:"not null;default:0"`
	CodingResultAt    int64         `gorm:"not null;default:0"`
	CodingPassed      bool          `gorm:"not null;default:false"`
	FirstToolProbeAt  int64         `gorm:"not null;default:0"`
	FirstToolResultAt int64         `gorm:"not null;default:0"`
	FirstToolPassed   bool          `gorm:"not null;default:false"`
	Account           *accountModel `gorm:"foreignKey:AccountID;references:ID;constraint:OnUpdate:CASCADE,OnDelete:CASCADE"`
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

// ConsolePoolInspectionIDs returns only IDs, without loading credentials for the entire pool.
func (r *AccountRepository) ConsolePoolInspectionIDs(ctx context.Context) ([]uint64, error) {
	var ids []uint64
	err := r.db.db.WithContext(ctx).Model(&accountCredentialModel{}).
		Where("trim(console_api_key_id) <> ''").Pluck("account_id", &ids).Error
	return ids, err
}

// Only fill an empty slot for the exact login that served the read. An
// intervening account replacement or interactive key update wins the race.
func (r *AccountRepository) CacheInspectionConsoleKey(ctx context.Context, c account.Credential, id string) (bool, error) {
	if c.ID == 0 || c.Provider != account.ProviderConsole || c.EncryptedAccessToken == "" || id == "" || len(id) > 64 {
		return false, repository.ErrInvalidRecord
	}
	db := r.db.db.WithContext(ctx)
	owner := db.Model(&accountModel{}).Select("id").Where("id = ? AND provider = ? AND enabled = ? AND auth_status = ?", c.ID, c.Provider, true, account.AuthStatusActive)
	result := db.Model(&accountCredentialModel{}).
		Where("account_id IN (?) AND encrypted_primary = ? AND trim(console_api_key_id) = ''", owner, c.EncryptedAccessToken).
		Update("console_api_key_id", id)
	return result.RowsAffected == 1, result.Error
}

// Business-triggered checks can enter recovery without an active inspection row.
// Read just their IDs so they can be counted once, including future reviews.
func (r *AccountRepository) PoolRecoveryIDs(ctx context.Context) ([]uint64, error) {
	var ids []uint64
	err := r.db.db.WithContext(ctx).Model(&continuationRecoveryModel{}).Where("upstream_model = ?", inspectedModel).Pluck("account_id", &ids).Error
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
			Passes: row.Passes, Failures: row.Failures, LeaseUntil: inspectionTime(row.LeaseUntil), RetryAt: inspectionTime(row.RetryAt),
			CodingProbeAt: inspectionTime(row.CodingProbeAt), CodingResultAt: inspectionTime(row.CodingResultAt), CodingPassed: row.CodingPassed,
			FirstToolProbeAt: inspectionTime(row.FirstToolProbeAt), FirstToolResultAt: inspectionTime(row.FirstToolResultAt), FirstToolPassed: row.FirstToolPassed,
		})
	}
	return items, budget.Used, inspectionTime(budget.PauseUntil), nil
}

// 复核也可触发全局暂停。条件更新避免缩短其他实例的暂停或改写每日用量。
func (r *AccountRepository) PausePoolInspections(ctx context.Context, until time.Time) error {
	pause := inspectionNanos(until)
	return r.db.db.WithContext(ctx).Model(&poolInspectionBudgetModel{}).
		Where("id = ? AND pause_until < ?", 1, pause).Update("pause_until", pause).Error
}

// Serialize a pause with every scheduled claim, including the dedicated
// worker, before locking a recovery row. This also works before the first scan.
func lockPoolBudget(tx *gorm.DB, now time.Time, recovery bool) (*poolInspectionBudgetModel, error) {
	var budget poolInspectionBudgetModel
	if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).First(&budget, 1).Error; err != nil {
		return nil, err
	}
	if recovery && budget.PauseUntil > 0 {
		now = now.Add(-account.InspectionResumeWindow)
	}
	if budget.PauseUntil > now.UnixNano() {
		return nil, nil
	}
	return &budget, nil
}

// 额外复核至少留一个名额给主动巡检，独立复核不占名额。
func lockPoolSlot(tx *gorm.DB, now time.Time, parallel int, recovery bool) (*poolInspectionBudgetModel, error) {
	budget, err := lockPoolBudget(tx, now, recovery)
	if err != nil || budget == nil {
		return nil, err
	}
	var probes, shared int64
	if err := tx.Model(&poolInspectionModel{}).Where("lease_until > ?", now.UnixNano()).Count(&probes).Error; err != nil || probes >= int64(parallel) {
		return nil, err
	}
	if err := tx.Model(&continuationRecoveryModel{}).
		Where("claim_id LIKE ? AND next_probe_at > ?", sharedRecoveryPrefix+"%", now.UTC()).Count(&shared).Error; err != nil {
		return nil, err
	}
	if probes+shared >= int64(parallel) || recovery && shared >= int64(parallel-1) {
		return nil, nil
	}
	return budget, nil
}

// 进程崩溃时保留已预扣的次数，过期租约不再占用并发名额。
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
		budget, err := lockPoolSlot(tx, now, parallel, false)
		if err != nil || budget == nil {
			return err
		}
		if budget.Day > day {
			return nil
		}
		if budget.Day != day {
			budget.Day, budget.Used = day, 0
		}
		if budget.Used >= limit {
			return nil
		}
		row, err := r.lockPoolInspection(tx, item.AccountID, item.Provider)
		if err != nil || row == nil {
			return err
		}
		// A hold can reset passes without changing the last probe timestamp.
		// Reject a pre-hold snapshot even just after recovery has released it.
		if row.LastProbe != inspectionNanos(item.LastProbe) || row.CodingProbeAt != inspectionNanos(item.CodingProbeAt) ||
			row.FirstToolProbeAt != inspectionNanos(item.FirstToolProbeAt) ||
			row.Passes != item.Passes || row.LeaseUntil > now.UnixNano() || row.RetryAt > now.UnixNano() {
			return nil
		}
		row.LeaseUntil, row.LeaseStart = until.UnixNano(), now.UnixNano()
		if err := tx.Save(row).Error; err != nil {
			return err
		}
		budget.Used++
		claimed = true
		return tx.Save(budget).Error
	})
	return claimed && err == nil, err
}

// FinishPoolInspection 的布尔值仅表示成绩或退款是否生效。晚到的 429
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
		if row.FirstToolProbeAt != inspectionNanos(item.FirstToolProbeAt) {
			row.FirstToolProbeAt = inspectionNanos(item.FirstToolProbeAt)
			row.FirstToolResultAt, row.FirstToolPassed = inspectionNanos(item.FirstToolResultAt), item.FirstToolPassed
		} else if row.CodingProbeAt != inspectionNanos(item.CodingProbeAt) {
			row.CodingProbeAt = inspectionNanos(item.CodingProbeAt)
			row.CodingResultAt, row.CodingPassed = inspectionNanos(item.CodingResultAt), item.CodingPassed
		} else if row.LastProbe == inspectionNanos(item.LastProbe) {
			// 未实际发出请求。跨 UTC 日的旧租约不能退还新一天的预算。
			if inspectionTime(row.LeaseStart).Format(time.DateOnly) == budget.Day && budget.Used > 0 {
				budget.Used--
			}
		} else {
			row.LastProbe, row.LastPass = inspectionNanos(item.LastProbe), inspectionNanos(item.LastPass)
			row.Passes, row.Failures, row.Signal = item.Passes, item.Failures, item.Verdict()
			if row.Failures > 0 {
				row.CodingResultAt, row.CodingPassed = 0, false
				row.FirstToolResultAt, row.FirstToolPassed = 0, false
			}
		}
		row.LeaseUntil, row.LeaseStart = 0, 0
		row.RetryAt = inspectionNanos(item.RetryAt)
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
		row, err := r.lockPoolInspection(tx, id, provider)
		if err != nil || row == nil {
			return err
		}
		at := now.UnixNano()
		if row.LastProbe >= at || row.LeaseStart > at {
			return nil
		}
		row.Signal = account.InspectionAvailable
		row.LastProbe, row.LastPass = at, at
		row.Passes++
		row.Failures, row.LeaseUntil, row.LeaseStart, row.RetryAt = 0, 0, 0, 0
		return tx.Save(row).Error
	})
}

// 先锁账号，再锁巡检行，避免首次建档时与并发录入、账号替换或删除交错。
func (r *AccountRepository) lockPoolInspection(tx *gorm.DB, id uint64, provider account.Provider) (*poolInspectionModel, error) {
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
	// A stale candidate or delayed background pass cannot reacquire a
	// cancelled lease while a recovery is outstanding. Verify mode ignores holds.
	if r.continuationRecoveryEnabled {
		var held int64
		if err := tx.Model(&continuationRecoveryModel{}).
			Where("account_id = ? AND upstream_model = ?", id, inspectedModel).Count(&held).Error; err != nil || held != 0 {
			return nil, err
		}
	}
	row.AccountID, row.Provider = id, string(provider)
	return &row, nil
}
