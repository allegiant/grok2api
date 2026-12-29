package account

import (
	"context"
	"errors"
	"net/http"
	"time"

	accountdomain "github.com/chenyme/grok2api/backend/internal/domain/account"
	infraegress "github.com/chenyme/grok2api/backend/internal/infra/egress"
	"github.com/chenyme/grok2api/backend/internal/infra/provider"
)

// Build has no quota-window recovery queue. Walk enabled accounts in ID order,
// including failures in the cursor so a blocked account cannot starve the pool.
// One worker, at most one account per tick, no model calls or browser launches.
func (s *Service) runBuildQuotaCatchup(ctx context.Context) {
	if s.providers == nil || s.accounts == nil {
		return
	}
	if _, ok := s.providers.Billing(accountdomain.ProviderBuild); !ok {
		return
	}
	s.runQuotaCatchup(ctx, "build_quota_catchup", s.refreshNextBuildQuota)
}

// Each provider runs one serial sweep. A worker that cannot acquire its
// distributed lock does not advance its cursor.
func (s *Service) runQuotaCatchup(ctx context.Context, event string, refresh func(context.Context, uint64) (uint64, bool, error)) {
	var afterID uint64
	var synced, failed int
	timer := time.NewTimer(20 * time.Second)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		start := time.Now()
		work, cancel := context.WithTimeout(infraegress.WithoutBrowserRefresh(ctx), 30*time.Second)
		next, attempted, err := refresh(work, afterID)
		cancel()
		if ctx.Err() != nil {
			return
		}
		afterID = next
		if err != nil {
			failed++
		} else if attempted {
			synced++
		}
		delay := max(0, 6*time.Second-time.Since(start))
		status := provider.ErrorHTTPStatusOrZero(err)
		limited := status == http.StatusTooManyRequests || status == http.StatusPaymentRequired
		blocked := errors.Is(err, provider.ErrEgressBlocked)
		if afterID == 0 || (err != nil && !attempted) || synced+failed >= 20 || limited || blocked {
			s.logger.Info(event, "synced", synced, "failed", failed, "complete", afterID == 0, "limited", limited, "blocked", blocked)
			synced, failed = 0, 0
		}
		if limited {
			delay = max(30*time.Minute, provider.ErrorRetryAfter(err))
		} else if blocked {
			delay = max(time.Minute, provider.ErrorRetryAfter(err))
		} else if err != nil && !attempted {
			delay = time.Minute
		} else if afterID == 0 {
			delay = 30 * time.Minute
		}
		timer.Reset(delay)
	}
}

func (s *Service) refreshNextBuildQuota(ctx context.Context, afterID uint64) (uint64, bool, error) {
	if s.refreshLock != nil {
		release, acquired, err := s.refreshLock.Acquire(ctx, "quota-refresh:build:catchup", time.Minute)
		if err != nil || !acquired {
			return afterID, false, err
		}
		defer release()
	}
	const pageSize = 50
	rows, _, err := s.accounts.ListProviderAccountBatch(ctx, accountdomain.ProviderBuild, afterID, pageSize)
	if err != nil {
		return afterID, false, err
	}
	if len(rows) == 0 {
		return 0, false, nil
	}
	ids := make([]uint64, 0, len(rows))
	for _, row := range rows {
		ids = append(ids, row.ID)
	}
	billings, err := s.accounts.GetBillings(ctx, ids)
	if err != nil {
		return afterID, false, err
	}
	now := s.now()
	for _, row := range rows {
		if !row.Enabled || row.AuthStatus != accountdomain.AuthStatusActive {
			continue
		}
		// RefreshBilling can renew an expired credential. Background catch-up
		// must not retry OAuth ahead of the credential scheduler.
		if row.RefreshFailureCount > 0 && row.RefreshDueAt != nil && row.RefreshDueAt.After(now) {
			continue
		}
		// Routing uses Build billing, even when a linked Web account has
		// a current Dashboard snapshot. Refresh only the routing source.
		if freshBuildBilling(billings[row.ID], now) {
			continue
		}
		_, err := s.RefreshBilling(ctx, row.ID)
		return row.ID, true, err
	}
	if len(rows) < pageSize {
		return 0, false, nil
	}
	return rows[len(rows)-1].ID, false, nil
}

func freshBuildBilling(b accountdomain.Billing, now time.Time) bool {
	if !b.SyncedAt.After(now.Add(-24 * time.Hour)) {
		return false
	}
	if b.UsagePeriodType != "USAGE_PERIOD_TYPE_WEEKLY" {
		return true
	}
	end, err := time.Parse(time.RFC3339, b.UsagePeriodEnd)
	return err == nil && end.After(now)
}
