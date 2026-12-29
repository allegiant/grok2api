package account

import (
	"context"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/infra/provider"
)

// Personal Dashboard limits are separate from the chat and Imagine counters.
// A background read must not fall through to the per-mode refresh queue.
func (s *Service) runWebDashboardCatchup(ctx context.Context) {
	if s.providers == nil || s.accounts == nil {
		return
	}
	if _, ok := s.accounts.(dashboardQuotaRepository); !ok {
		return
	}
	adapter, _ := s.providers.Get(account.ProviderConsole)
	if _, ok := adapter.(provider.DashboardQuotaAdapter); !ok {
		return
	}
	s.runQuotaCatchup(ctx, "web_dashboard_quota_catchup", s.refreshNextWebDashboard)
}

func (s *Service) refreshNextWebDashboard(ctx context.Context, afterID uint64) (uint64, bool, error) {
	if s.refreshLock != nil {
		release, acquired, err := s.refreshLock.Acquire(ctx, "quota-refresh:web:dashboard", time.Minute)
		if err != nil || !acquired {
			return afterID, false, err
		}
		defer release()
	}
	const pageSize = 50
	rows, _, err := s.accounts.ListProviderAccountBatch(ctx, account.ProviderWeb, afterID, pageSize)
	if err != nil || len(rows) == 0 {
		return 0, false, err
	}
	quotas, err := s.loadDashboardQuotas(ctx, rows)
	if err != nil {
		return afterID, false, err
	}
	now := s.now()
	for _, row := range rows {
		if !row.Enabled || row.AuthStatus != account.AuthStatusActive || row.AuthType != account.AuthTypeSSO {
			continue
		}
		if q := quotas[row.ID]; q.Available(now) && q.SyncedAt.After(now.Add(-6*time.Hour)) {
			continue
		}
		return row.ID, true, s.refreshDashboardQuota(ctx, row.ID, false)
	}
	if len(rows) < pageSize {
		return 0, false, nil
	}
	return rows[len(rows)-1].ID, false, nil
}

// A linked Console reads the same personal usage-status endpoint. Expose
// its own timestamp and remaining balance separately, never as Web routing
// quota or a confirmed plan. Console cannot report the exact overage.
func (s *Service) linkedConsoleQuotas(ctx context.Context, rows []account.Credential) (map[uint64]*account.QuotaWindow, error) {
	ids := make([]uint64, 0, len(rows))
	for _, row := range rows {
		if row.Provider == account.ProviderWeb && row.Enabled && row.AuthStatus == account.AuthStatusActive {
			ids = append(ids, row.ID)
		}
	}
	if len(ids) == 0 {
		return nil, nil
	}
	store, ok := s.accounts.(interface {
		GetLinkedConsoleQuotas(context.Context, []uint64, time.Time) (map[uint64]*account.QuotaWindow, error)
	})
	if !ok {
		return nil, nil
	}
	return store.GetLinkedConsoleQuotas(ctx, ids, s.now())
}
