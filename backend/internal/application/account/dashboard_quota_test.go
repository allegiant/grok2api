package account

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	accountdomain "github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/infra/persistence/relational"
	"github.com/chenyme/grok2api/backend/internal/infra/provider"
	"github.com/chenyme/grok2api/backend/internal/infra/runtime/memory"
)

func TestDashboardQuotaShowsOneSnapshotForLinkedProviders(t *testing.T) {
	now := time.Now().UTC()
	quota := accountdomain.DashboardQuota{PlanName: "Free", BudgetCents: 100, UsedCents: 18, ResetAt: now.Add(time.Hour), SyncedAt: now}
	values := map[uint64]accountdomain.DashboardQuota{7: quota}
	webLink := []accountdomain.LinkedAccount{{ID: 7, Provider: accountdomain.ProviderWeb}}
	for _, credential := range []accountdomain.Credential{
		{ID: 7, Provider: accountdomain.ProviderWeb},
		{ID: 8, Provider: accountdomain.ProviderConsole, LinkedAccounts: webLink},
		{ID: 9, Provider: accountdomain.ProviderBuild, LinkedAccounts: webLink},
	} {
		if got := currentDashboardQuota(credential, values, now); got == nil || *got != quota {
			t.Fatalf("provider %s returned %v, want the shared snapshot", credential.Provider, got)
		}
		if got := currentDashboardQuota(credential, values, quota.ResetAt); got != nil {
			t.Fatalf("provider %s showed a previous week's quota", credential.Provider)
		}
	}
	if got := currentDashboardQuota(accountdomain.Credential{ID: 9, Provider: accountdomain.ProviderBuild}, values, now); got != nil {
		t.Fatal("unlinked Build account unexpectedly used another account's Dashboard quota")
	}
}

func TestDashboardQuotaRefreshDoesNotChangeRoutingState(t *testing.T) {
	ctx := t.Context()
	db, err := relational.OpenSQLite(ctx, filepath.Join(t.TempDir(), "dashboard-quota.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.InitializeSchema(ctx); err != nil {
		t.Fatal(err)
	}
	repo := relational.NewAccountRepository(db)
	makeAccount := func(value accountdomain.Provider, auth accountdomain.AuthType) accountdomain.Credential {
		t.Helper()
		credential, _, err := repo.UpsertByIdentity(ctx, accountdomain.Credential{
			Provider: value, AuthType: auth, Name: string(value), SourceKey: string(value), UserID: "linked-test-user",
			EncryptedAccessToken: "synthetic-credential-" + string(value), AuthStatus: accountdomain.AuthStatusActive, Enabled: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		return credential
	}
	web := makeAccount(accountdomain.ProviderWeb, accountdomain.AuthTypeSSO)
	build := makeAccount(accountdomain.ProviderBuild, accountdomain.AuthTypeOAuth)
	console := makeAccount(accountdomain.ProviderConsole, accountdomain.AuthTypeSSO)
	for _, id := range []uint64{web.ID, build.ID, console.ID} {
		if err := repo.ReconcileProviderLinks(ctx, id); err != nil {
			t.Fatal(err)
		}
	}
	now := time.Now().UTC().Truncate(time.Second)
	if err := repo.ReplaceQuotaWindows(ctx, web.ID, accountdomain.WebTierBasic, now, []accountdomain.QuotaWindow{{
		Mode: "fast", Remaining: 7, Total: 10, SyncedAt: &now, UpdatedAt: now,
	}}); err != nil {
		t.Fatal(err)
	}
	adapter := &dashboardQuotaReaderStub{quota: accountdomain.DashboardQuota{PlanName: "Free", UsedCents: 18, BudgetCents: 100, ResetAt: now.Add(time.Hour), SyncedAt: now}}
	service := NewService(repo, nil, nil, nil, provider.NewRegistry(adapter), nil, memory.NewLockStore())
	if err := service.RefreshDashboardQuota(ctx, build.ID); err != nil || adapter.source != web.ID {
		t.Fatalf("refresh via Build: source=%d err=%v", adapter.source, err)
	}
	linked, err := repo.Get(ctx, console.ID)
	if err != nil {
		t.Fatal(err)
	}
	values, err := service.loadDashboardQuotas(ctx, []accountdomain.Credential{linked})
	if value := currentDashboardQuota(linked, values, now); err != nil || value == nil || *value != adapter.quota {
		t.Fatalf("Console dashboard quota=%v err=%v", value, err)
	}
	adapter.err = provider.ErrUnauthorized
	if err := service.RefreshDashboardQuota(ctx, console.ID); !errors.Is(err, provider.ErrUnauthorized) {
		t.Fatalf("refresh failure=%v", err)
	}
	values, err = repo.GetDashboardQuotas(ctx, []uint64{web.ID})
	if err != nil || len(values) != 0 {
		t.Fatalf("unavailable Dashboard snapshot still present: %v err=%v", values, err)
	}
	windows, err := repo.GetQuotaWindows(ctx, []uint64{web.ID})
	if err != nil || len(windows[web.ID]) != 1 || windows[web.ID][0].Remaining != 7 {
		t.Fatalf("legacy routing windows=%v err=%v", windows, err)
	}
	web, err = repo.Get(ctx, web.ID)
	if err != nil || !web.Enabled || web.AuthStatus != accountdomain.AuthStatusActive {
		t.Fatalf("Dashboard failure changed the inference account: enabled=%t auth=%s err=%v", web.Enabled, web.AuthStatus, err)
	}
}

func TestDashboardQuotaFallsBackToLegacyWebQuota(t *testing.T) {
	ctx := t.Context()
	db, err := relational.OpenSQLite(ctx, filepath.Join(t.TempDir(), "dashboard-quota-fallback.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.InitializeSchema(ctx); err != nil {
		t.Fatal(err)
	}
	repo := relational.NewAccountRepository(db)
	web, _, err := repo.UpsertByIdentity(ctx, accountdomain.Credential{
		Provider: accountdomain.ProviderWeb, AuthType: accountdomain.AuthTypeSSO, Name: "legacy-web", SourceKey: "legacy-web",
		EncryptedAccessToken: "legacy-token", AuthStatus: accountdomain.AuthStatusActive, Enabled: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	legacy := &legacyWebQuotaAdapter{snapshot: provider.QuotaSnapshot{Tier: accountdomain.WebTierBasic, Windows: []accountdomain.QuotaWindow{{Mode: "fast", Remaining: 4, Total: 10, Source: accountdomain.QuotaSourceUpstream}}}}
	service := NewService(repo, nil, nil, nil, provider.NewRegistry(&dashboardQuotaReaderStub{err: provider.ErrDashboardQuotaUnavailable}, legacy), nil, memory.NewLockStore())
	if next, attempted, err := service.refreshNextWebDashboard(ctx, 0); !attempted || next != web.ID || !errors.Is(err, provider.ErrDashboardQuotaUnavailable) || legacy.calls != 0 {
		t.Fatalf("background must advance without a legacy refresh: next=%d attempted=%v calls=%d err=%v", next, attempted, legacy.calls, err)
	}
	if err := service.RefreshDashboardQuota(ctx, web.ID); err != nil {
		t.Fatal(err)
	}
	if legacy.calls != 1 {
		t.Fatalf("legacy sync calls = %d, want 1", legacy.calls)
	}
	windows, err := repo.GetQuotaWindows(ctx, []uint64{web.ID})
	if err != nil || len(windows[web.ID]) != 1 || windows[web.ID][0].Remaining != 4 {
		t.Fatalf("legacy windows = %#v, err = %v", windows, err)
	}
}

func TestWebDashboardCatchupCursorFreshnessAndLinkedConsole(t *testing.T) {
	ctx := t.Context()
	db, err := relational.OpenSQLite(ctx, filepath.Join(t.TempDir(), "web-dashboard.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.InitializeSchema(ctx); err != nil {
		t.Fatal(err)
	}
	repo := relational.NewAccountRepository(db)
	add := func(p accountdomain.Provider, name, user string) accountdomain.Credential {
		t.Helper()
		row, _, err := repo.UpsertByIdentity(ctx, accountdomain.Credential{
			Provider: p, AuthType: accountdomain.AuthTypeSSO, AuthStatus: accountdomain.AuthStatusActive, Enabled: true,
			Name: name, SourceKey: name, UserID: user, EncryptedAccessToken: "synthetic-" + name,
		})
		if err != nil {
			t.Fatal(err)
		}
		return row
	}
	a := add(accountdomain.ProviderWeb, "a", "first")
	b := add(accountdomain.ProviderWeb, "b", "second")
	c := add(accountdomain.ProviderConsole, "c", "second")
	if err := repo.ReconcileProviderLinks(ctx, c.ID); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Truncate(time.Second)
	source := &dashboardQuotaReaderStub{err: provider.ErrEgressBlocked}
	s := NewService(repo, nil, nil, nil, provider.NewRegistry(source), nil, memory.NewLockStore())
	next, attempted, err := s.refreshNextWebDashboard(ctx, 0)
	if !attempted || next != a.ID || !errors.Is(err, provider.ErrEgressBlocked) {
		t.Fatalf("first: %d %v %v", next, attempted, err)
	}
	source.err = nil
	source.quota = accountdomain.DashboardQuota{PlanName: "Free", UsedCents: 24, BudgetCents: 100, SyncedAt: now, ResetAt: now.Add(time.Hour)}
	if id, ran, err := s.refreshNextWebDashboard(ctx, next); !ran || err != nil || id != b.ID || source.source != b.ID {
		t.Fatalf("second: %d %v %v", id, ran, err)
	}
	source.source = 0
	if id, ran, err := s.refreshNextWebDashboard(ctx, next); ran || err != nil || id != 0 || source.source != 0 {
		t.Fatalf("rechecked fresh snapshot: %d %v %v", id, ran, err)
	}
	if windows, err := repo.GetQuotaWindows(ctx, []uint64{b.ID}); err != nil || len(windows[b.ID]) > 0 {
		t.Fatalf("unexpected routing data %v %v", windows, err)
	}
	reset := now.Add(72 * time.Hour)
	window := accountdomain.QuotaWindow{Mode: "console", Total: 100, Remaining: 77, WindowSeconds: 604800, Source: accountdomain.QuotaSourceUpstream, SyncedAt: &now, ResetAt: &reset, UpdatedAt: now}
	if err := repo.SaveQuotaWindows(ctx, c.ID, "", now, []accountdomain.QuotaWindow{window}); err != nil {
		t.Fatal(err)
	}
	refs, err := s.linkedConsoleQuotas(ctx, []accountdomain.Credential{a, b, c})
	if err != nil || len(refs) != 1 || refs[b.ID] == nil || refs[b.ID].Remaining != 77 || refs[b.ID].AccountID != c.ID {
		t.Fatalf("wrong linked account: %+v %v", refs, err)
	}
	if expired, err := repo.GetLinkedConsoleQuotas(ctx, []uint64{b.ID}, reset); err != nil || len(expired) != 0 {
		t.Fatalf("expired reference %v %v", expired, err)
	}
	window.Source = accountdomain.QuotaSourceEstimated
	if err := repo.SaveQuotaWindows(ctx, c.ID, "", now, []accountdomain.QuotaWindow{window}); err != nil {
		t.Fatal(err)
	}
	if refs, err := s.linkedConsoleQuotas(ctx, []accountdomain.Credential{b}); err != nil || len(refs) != 0 {
		t.Fatalf("estimated reference: %v %v", refs, err)
	}
}

type dashboardQuotaReaderStub struct {
	quota  accountdomain.DashboardQuota
	source uint64
	err    error
}

func (*dashboardQuotaReaderStub) Provider() accountdomain.Provider {
	return accountdomain.ProviderConsole
}

func (s *dashboardQuotaReaderStub) ReadDashboardQuota(_ context.Context, credential accountdomain.Credential) (accountdomain.DashboardQuota, error) {
	s.source = credential.ID
	return s.quota, s.err
}

type legacyWebQuotaAdapter struct {
	snapshot provider.QuotaSnapshot
	calls    int
}

func (*legacyWebQuotaAdapter) Provider() accountdomain.Provider {
	return accountdomain.ProviderWeb
}

func (s *legacyWebQuotaAdapter) SyncQuota(_ context.Context, _ accountdomain.Credential) (provider.QuotaSnapshot, error) {
	s.calls++
	return s.snapshot, nil
}

func (s *legacyWebQuotaAdapter) SyncQuotaMode(_ context.Context, _ accountdomain.Credential, _ string) (accountdomain.QuotaWindow, error) {
	if len(s.snapshot.Windows) == 0 {
		return accountdomain.QuotaWindow{}, provider.ErrDashboardQuotaUnavailable
	}
	return s.snapshot.Windows[0], nil
}

func TestBuildQuotaCatchupRefreshesExpiredWeekAndSkipsCurrentBilling(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	s, value, adapter := newCredentialRefreshTestService(t, now)
	s.now = func() time.Time { return now }
	b := accountdomain.Billing{AccountID: value.ID, SyncedAt: now.Add(-time.Hour),
		UsagePeriodType: "USAGE_PERIOD_TYPE_WEEKLY", UsagePeriodEnd: now.Format(time.RFC3339), CreditUsagePercent: 100}
	if err := s.accounts.SaveBilling(ctx, b); err != nil {
		t.Fatal(err)
	}
	b.UsagePeriodEnd = now.Add(7 * 24 * time.Hour).Format(time.RFC3339)
	b.CreditUsagePercent = 23
	b.SyncedAt = now
	adapter.billing = b
	next, attempted, err := s.refreshNextBuildQuota(ctx, 0)
	if err != nil || !attempted || next != value.ID {
		t.Fatalf("refresh next=%d attempted=%v err=%v", next, attempted, err)
	}
	saved, err := s.accounts.GetBilling(ctx, value.ID)
	if err != nil || saved.CreditUsagePercent != 23 || saved.IsPaid() || saved.HasInferredFreeProfileSignal() {
		t.Fatalf("weekly usage must not establish a plan: %+v err=%v", saved, err)
	}
	if next, attempted, err = s.refreshNextBuildQuota(ctx, 0); err != nil || next != 0 || attempted || adapter.billingCount.Load() != 1 {
		t.Fatalf("fresh billing was retried next=%d attempted=%v err=%v", next, attempted, err)
	}
	s.now = func() time.Time { return now.Add(24 * time.Hour) }
	adapter.billingErr = provider.ErrEgressBlocked
	if next, attempted, err = s.refreshNextBuildQuota(ctx, 0); !errors.Is(err, provider.ErrEgressBlocked) || next != value.ID || !attempted {
		t.Fatalf("failure should advance the cursor next=%d attempted=%v err=%v", next, attempted, err)
	}
}

func TestBuildQuotaCatchupHonorsCredentialRetryAndKeepsWalking(t *testing.T) {
	ctx := t.Context()
	now := time.Now().UTC().Truncate(time.Second)
	s, first, adapter := newCredentialRefreshTestService(t, now)
	s.now = func() time.Time { return now }
	expired, err := s.accounts.UpdateTokens(ctx, first.ID, first.EncryptedAccessToken, first.EncryptedRefreshToken, now.Add(-time.Minute), 0)
	if err != nil {
		t.Fatal(err)
	}
	adapter.refreshErr = &provider.CredentialRefreshError{Status: 403, Code: "oauth_http_403"}
	if _, err := s.EnsureCredential(ctx, expired, false); err == nil {
		t.Fatal("expected failed renewal")
	}
	held, err := s.accounts.Get(ctx, first.ID)
	if err != nil || held.RefreshDueAt == nil || !held.RefreshDueAt.After(now) {
		t.Fatalf("missing future retry: %v", err)
	}
	second, _, err := s.accounts.UpsertByIdentity(ctx, accountdomain.Credential{
		Provider: accountdomain.ProviderBuild, SourceKey: "second", Name: "second", Enabled: true,
		AuthStatus: accountdomain.AuthStatusActive, EncryptedAccessToken: "active", ExpiresAt: now.Add(time.Hour),
	})
	if err != nil {
		t.Fatal(err)
	}
	adapter.billing = accountdomain.Billing{AccountID: second.ID, SyncedAt: now}
	if next, attempted, err := s.refreshNextBuildQuota(ctx, 0); err != nil || !attempted || next != second.ID || adapter.refreshCount.Load() != 1 {
		t.Fatalf("early retry or skipped healthy account: next=%d attempted=%v refreshes=%d err=%v", next, attempted, adapter.refreshCount.Load(), err)
	}
	now = *held.RefreshDueAt
	adapter.refreshErr = nil
	adapter.billing = accountdomain.Billing{AccountID: first.ID, SyncedAt: now}
	if next, attempted, err := s.refreshNextBuildQuota(ctx, 0); err != nil || !attempted || next != first.ID || adapter.refreshCount.Load() != 2 {
		t.Fatalf("due retry: next=%d attempted=%v refreshes=%d err=%v", next, attempted, adapter.refreshCount.Load(), err)
	}
}

func TestDashboardBlockedRetainsSnapshotAndFallsBackOnlyForBuild(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC()
	s, value, adapter := newCredentialRefreshTestService(t, now)
	repo := s.accounts.(*relational.AccountRepository)
	web, _, err := repo.UpsertByIdentity(ctx, accountdomain.Credential{
		Provider: accountdomain.ProviderWeb, AuthType: accountdomain.AuthTypeSSO, Name: "test-web", SourceKey: "web",
		EncryptedAccessToken: "test-web-credential", AuthStatus: accountdomain.AuthStatusActive, Enabled: true, UserID: "link",
	})
	if err != nil {
		t.Fatal(err)
	}
	value.UserID = "link"
	if _, _, err = repo.UpsertByIdentity(ctx, value); err != nil {
		t.Fatal(err)
	}
	if err = repo.ReconcileProviderLinks(ctx, value.ID); err != nil {
		t.Fatal(err)
	}
	source := &dashboardQuotaReaderStub{quota: accountdomain.DashboardQuota{PlanName: "Free", BudgetCents: 100, UsedCents: 15, ResetAt: now.Add(time.Hour), SyncedAt: now}}
	s.providers = provider.NewRegistry(adapter, source)
	if err = s.RefreshDashboardQuota(ctx, value.ID); err != nil || source.source != web.ID {
		t.Fatalf("missing link source=%d err=%v", source.source, err)
	}
	// Even a current shared snapshot cannot renew Build's routing balance.
	stale := accountdomain.Billing{AccountID: value.ID, SyncedAt: now.Add(-time.Hour),
		UsagePeriodType: "USAGE_PERIOD_TYPE_WEEKLY", UsagePeriodEnd: now.Add(-time.Minute).Format(time.RFC3339), CreditUsagePercent: 100}
	if err = repo.SaveBilling(ctx, stale); err != nil {
		t.Fatal(err)
	}
	source.source = 0
	adapter.billing = accountdomain.Billing{AccountID: value.ID, SyncedAt: now, PlanName: "Free",
		UsagePeriodType: stale.UsagePeriodType, UsagePeriodEnd: now.Add(time.Hour).Format(time.RFC3339), CreditUsagePercent: 25}
	if _, attempted, err := s.refreshNextBuildQuota(ctx, 0); err != nil || !attempted || source.source != 0 || adapter.billingCount.Load() != 1 {
		t.Fatalf("expected one native refresh, attempted=%v dashboard=%d calls=%d err=%v", attempted, source.source, adapter.billingCount.Load(), err)
	}
	saved, err := repo.GetBilling(ctx, value.ID)
	if err != nil || saved.IsExhausted(0) || saved.CreditUsagePercent != 25 {
		t.Fatalf("expired exhaustion was not replaced: %+v err=%v", saved, err)
	}
	if _, attempted, err := s.refreshNextBuildQuota(ctx, 0); err != nil || attempted {
		t.Fatalf("fresh billing was retried: %v", err)
	}
	source.err = provider.ErrEgressBlocked
	if err = s.RefreshDashboardQuota(ctx, web.ID); !errors.Is(err, provider.ErrEgressBlocked) {
		t.Fatalf("web error=%v", err)
	}
	if err = s.RefreshDashboardQuota(ctx, value.ID); err != nil || adapter.billingCount.Load() != 2 {
		t.Fatalf("independent billing calls=%d err=%v", adapter.billingCount.Load(), err)
	}
	snaps, err := repo.GetDashboardQuotas(ctx, []uint64{web.ID})
	if err != nil || snaps[web.ID].UsedCents != 15 {
		t.Fatalf("transient error discarded valid dashboard: %v %v", snaps, err)
	}
}
