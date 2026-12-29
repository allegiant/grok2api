package account

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"time"

	accountdomain "github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/infra/provider"
	"github.com/chenyme/grok2api/backend/internal/infra/security"
)

type dashboardQuotaRepository interface {
	GetDashboardQuotas(context.Context, []uint64) (map[uint64]accountdomain.DashboardQuota, error)
	SaveDashboardQuota(context.Context, uint64, string, accountdomain.DashboardQuota) error
	ClearDashboardQuota(context.Context, uint64, string) error
}

// Web is the hub of the existing high-confidence provider links. A standalone
// Console SSO can use its own snapshot. Unlinked Build OAuth has no SSO source.
func dashboardQuotaSourceID(credential accountdomain.Credential) uint64 {
	if credential.Provider == accountdomain.ProviderWeb {
		return credential.ID
	}
	if credential.Provider == accountdomain.ProviderConsole || credential.Provider == accountdomain.ProviderBuild {
		for _, linked := range credential.LinkedAccounts {
			if linked.Provider == accountdomain.ProviderWeb && linked.ID != 0 {
				return linked.ID
			}
		}
		if credential.Provider == accountdomain.ProviderConsole {
			return credential.ID
		}
	}
	return 0
}

func (s *Service) loadDashboardQuotas(ctx context.Context, credentials []accountdomain.Credential) (map[uint64]accountdomain.DashboardQuota, error) {
	store, ok := s.accounts.(dashboardQuotaRepository)
	if !ok {
		return nil, nil
	}
	ids := make([]uint64, 0, len(credentials))
	seen := make(map[uint64]struct{}, len(credentials))
	for _, credential := range credentials {
		id := dashboardQuotaSourceID(credential)
		if _, exists := seen[id]; id == 0 || exists {
			continue
		}
		seen[id] = struct{}{}
		ids = append(ids, id)
	}
	return store.GetDashboardQuotas(ctx, ids)
}

func currentDashboardQuota(credential accountdomain.Credential, quotas map[uint64]accountdomain.DashboardQuota, now time.Time) *accountdomain.DashboardQuota {
	value, ok := quotas[dashboardQuotaSourceID(credential)]
	if !ok || !value.Available(now) {
		return nil
	}
	return &value
}

// RefreshDashboardQuota prefers the new management snapshot, then falls back
// to the legacy provider quota source for accounts that cannot use Dashboard
// yet. This keeps old Web/Build accounts usable without pretending that a local
// record change completed the upstream Cursor unification.
func (s *Service) RefreshDashboardQuota(ctx context.Context, id uint64) error {
	return s.refreshDashboardQuota(ctx, id, true)
}

func (s *Service) refreshDashboardQuota(ctx context.Context, id uint64, allowLegacy bool) error {
	credential, err := s.accounts.Get(ctx, id)
	if err != nil {
		return mapRepositoryError(err)
	}
	store, hasStore := s.accounts.(dashboardQuotaRepository)
	if s.providers == nil {
		return provider.ErrDashboardQuotaUnavailable
	}
	sourceID := dashboardQuotaSourceID(credential)
	adapter, _ := s.providers.Get(accountdomain.ProviderConsole)
	reader, ok := adapter.(provider.DashboardQuotaAdapter)
	if !allowLegacy && (credential.Provider != accountdomain.ProviderWeb || !credential.Enabled || !hasStore || !ok || sourceID == 0) {
		return provider.ErrDashboardQuotaUnavailable
	}
	if !hasStore || !ok || sourceID == 0 {
		return s.refreshLegacyQuotaForDashboard(ctx, credential)
	}
	// Coalesce only the shared SSO read. Legacy quota endpoints and writes
	// belong to the individual caller, even when the Web source is shared.
	readFailed, err, _ := s.quotaSyncs.Do("dashboard:"+strconv.FormatUint(sourceID, 10), func() (any, error) {
		source, err := s.accounts.Get(ctx, sourceID)
		if err != nil {
			return nil, mapRepositoryError(err)
		}
		if source.AuthType != accountdomain.AuthTypeSSO || source.AuthStatus != accountdomain.AuthStatusActive || source.EncryptedAccessToken == "" {
			return true, provider.ErrDashboardQuotaUnavailable
		}
		fingerprint := security.HashToken(source.EncryptedAccessToken)
		quota, err := reader.ReadDashboardQuota(ctx, source)
		if err == nil && !quota.Available(s.now()) {
			err = provider.ErrDashboardQuotaUnavailable
		}
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			// A temporary network error says nothing about the last good snapshot.
			if errors.Is(err, provider.ErrUnauthorized) && !errors.Is(err, provider.ErrConsoleUnlinked) {
				if clearErr := store.ClearDashboardQuota(ctx, sourceID, fingerprint); clearErr != nil {
					return nil, errors.Join(err, clearErr)
				}
			}
			return true, err
		}
		return nil, store.SaveDashboardQuota(ctx, sourceID, fingerprint, quota)
	})
	if err == nil || ctx.Err() != nil {
		return err
	}
	if status := provider.ErrorHTTPStatusOrZero(err); status == http.StatusPaymentRequired || status == http.StatusTooManyRequests {
		return err
	}
	if allowLegacy && readFailed == true && (dashboardQuotaFallbackAllowed(err) || credential.Provider == accountdomain.ProviderBuild) {
		// Build has independent OAuth credentials. A blocked Web source
		// must not prevent the owner from reading their own weekly usage.
		legacyErr := s.refreshLegacyQuotaForDashboard(ctx, credential)
		if errors.Is(err, provider.ErrDashboardSessionIncomplete) && errors.Is(legacyErr, provider.ErrWebQuotaMetadataMissing) {
			return errors.Join(err, legacyErr)
		}
		return legacyErr
	}
	return err
}

func dashboardQuotaFallbackAllowed(err error) bool {
	switch {
	case errors.Is(err, provider.ErrDashboardQuotaUnavailable), errors.Is(err, provider.ErrConsoleUnlinked):
		return true
	case errors.Is(err, provider.ErrUnauthorized), errors.Is(err, provider.ErrEgressBlocked), errors.Is(err, provider.ErrQuotaBinding),
		errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return false
	default:
		// A changed Dashboard response shape or a transient Dashboard-only
		// failure should not strand a legacy account when its provider quota
		// endpoint is still usable.
		return true
	}
}

func (s *Service) refreshLegacyQuotaForDashboard(ctx context.Context, credential accountdomain.Credential) error {
	switch credential.Provider {
	case accountdomain.ProviderBuild:
		_, err := s.RefreshBilling(ctx, credential.ID)
		return err
	case accountdomain.ProviderWeb, accountdomain.ProviderConsole:
		_, err := s.RefreshQuota(ctx, credential.ID)
		return err
	default:
		return provider.ErrDashboardQuotaUnavailable
	}
}

func (s *Service) RefreshDashboardQuotas(ctx context.Context, value accountdomain.Provider, ids []uint64, all bool, progress BatchProgressObserver) (int, int, error) {
	var err error
	if all {
		ids, err = s.accounts.ListEnabledAccountIDs(ctx, value, false)
	} else {
		ids, err = normalizeBatchIDs(ids)
	}
	if err != nil {
		return 0, 0, err
	}
	return s.runAccountBatch(ctx, "dashboard_quota_sync", ids, s.syncPool, progress, s.RefreshDashboardQuota)
}
