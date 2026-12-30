package gateway

import (
	"context"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/infra/provider"
)

// recordConsoleSpend returns true if the upstream price replaces the adapter's
// per-request unit. Console text windows hold cents. Round up for routing only.
func (s *Service) recordConsoleSpend(budget finalizationBudget, c account.Credential, mode string, usage Usage) bool {
	if c.Provider != account.ProviderConsole || mode != "console" || !usage.Reported || usage.CostInUSDTicks <= 0 {
		return false
	}
	if kind, _ := s.providers.UsageKind(c.Provider); kind == provider.UsageEstimated {
		return false
	}
	if kind, _ := s.providers.QuotaKind(c.Provider); kind != provider.QuotaRemoteWindow {
		return false
	}
	if cents := s.accounts.QueueConsoleSpendRefresh(c.ID, usage.CostInUSDTicks); cents > 0 {
		s.debitResponseQuota(budget, c, mode, cents)
	}
	return true
}

func (s *Service) debitResponseQuota(budget finalizationBudget, c account.Credential, mode string, units int) {
	var updated bool
	err := budget.run("quota_decrement", finalizationQuotaBudget, func(ctx context.Context) error {
		var err error
		updated, err = s.accounts.RecordQuotaConsumption(ctx, c, mode, units)
		return err
	})
	if err != nil {
		s.logger.Warn("provider_quota_decrement_failed", "provider", c.Provider, "account_id", c.ID, "mode", mode, "units", units, "error", err)
	} else if updated {
		s.selector.ConsumeQuota(c.Provider, c.ID, mode, units)
	}
}
