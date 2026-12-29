package relational

import (
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
)

func concurrentRecoveryClaims(t *testing.T, repos []*AccountRepository, claim func(*AccountRepository) (account.ContinuationRecovery, bool, error)) map[uint64]account.ContinuationRecovery {
	t.Helper()
	var wg sync.WaitGroup
	start := make(chan struct{})
	claims := make(chan account.ContinuationRecovery, 6)
	for i := range cap(claims) {
		wg.Go(func() {
			<-start
			h, ok, err := claim(repos[i%len(repos)])
			if err != nil {
				t.Errorf("claim: %v", err)
			} else if ok {
				claims <- h
			}
		})
	}
	close(start)
	wg.Wait()
	close(claims)
	got := make(map[uint64]account.ContinuationRecovery)
	for h := range claims {
		if _, duplicate := got[h.AccountID]; duplicate || h.ClaimID == "" {
			t.Fatalf("duplicate or missing lease: %+v", h)
		}
		got[h.AccountID] = h
	}
	return got
}

func TestContinuationRecoveryConcurrentClaims(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "claims.db")
	repos := []*AccountRepository{openInspectionRepository(t, path), openInspectionRepository(t, path)}
	now := time.Now().UTC().Truncate(time.Second)
	until := now.Add(3 * time.Minute)
	const model = "grok-4.7"
	// Rows 1–6 are due first. Rows 6 and 7 tie, so the lower ID wins.
	var pending []account.ContinuationRecovery
	for i, minutes := range []int{0, -3, -5, -2, -6, -4, -1, -1, 1, -9, -9, -9} {
		provider := []account.Provider{account.ProviderBuild, account.ProviderConsole}[i%2]
		key := fmt.Sprintf("claim-%d", i)
		c, _, err := repos[0].UpsertByIdentity(ctx, account.Credential{
			Provider: provider, Name: key, SourceKey: key, AuthStatus: account.AuthStatusActive, EncryptedAccessToken: testEncryptedToken,
		})
		if err != nil {
			t.Fatal(err)
		}
		h := account.ContinuationRecovery{AccountID: c.ID, Provider: provider, UpstreamModel: model, NextProbeAt: now.Add(time.Duration(minutes) * time.Minute)}
		switch i {
		case 9:
			c.Enabled = false
			_, err = repos[0].Update(ctx, c)
		case 10:
			c.AuthStatus = account.AuthStatusReauthRequired
			_, err = repos[0].Update(ctx, c)
		case 11:
			h.UpstreamModel = "other-model"
		}
		if err != nil {
			t.Fatal(err)
		}
		if ok, err := repos[0].StartContinuationRecovery(ctx, h); !ok || err != nil {
			t.Fatalf("start row %d: ok=%v err=%v", i, ok, err)
		}
		pending = append(pending, h)
	}
	count := func(at time.Time, want int) {
		t.Helper()
		if got, err := repos[1].PendingContinuationRecoveries(ctx, model, at); got != want || err != nil {
			t.Fatalf("pending at %s: got %d, want %d: %v", at, got, want, err)
		}
	}
	claim := func(want []account.ContinuationRecovery) {
		t.Helper()
		got := concurrentRecoveryClaims(t, repos, func(r *AccountRepository) (account.ContinuationRecovery, bool, error) {
			return r.ClaimContinuationRecovery(ctx, model, now, until)
		})
		if len(got) != len(want) {
			t.Fatalf("claimed %d, want %d", len(got), len(want))
		}
		for _, expected := range want {
			h := got[expected.AccountID]
			if h.Provider != expected.Provider || h.Failures != 1 || !h.NextProbeAt.Equal(expected.NextProbeAt) {
				t.Fatalf("expected %+v, got %+v", expected, h)
			}
		}
	}
	count(now, 8)
	claim(pending[1:7])
	count(now, 2)
	claim([]account.ContinuationRecovery{pending[7], pending[0]})
	count(now, 0)
	claim(nil)      // All due records are leased. A future record must stay untouched.
	count(until, 9) // All leases expire and the future row becomes due.
}

func TestRecoveryWaitsForUsableQuotaWithoutResettingHold(t *testing.T) {
	ctx := t.Context()
	r := openInspectionRepository(t, filepath.Join(t.TempDir(), "quota-blocked.db"))
	r.SetContinuationRecoveryEnabled(true)
	now := time.Now().UTC()
	build := newInspectionItem(t, r, account.ProviderBuild)
	console := newInspectionItem(t, r, account.ProviderConsole)
	for _, item := range []account.PoolInspection{build, console} {
		ok, err := r.StartContinuationRecovery(ctx, account.ContinuationRecovery{
			AccountID: item.AccountID, Provider: item.Provider, UpstreamModel: inspectedModel, NextProbeAt: now.Add(-time.Hour),
		})
		if err != nil || !ok {
			t.Fatalf("start: %v %v", ok, err)
		}
	}
	check := func(want int) {
		t.Helper()
		if n, err := r.PendingContinuationRecoveries(ctx, inspectedModel, now); err != nil || n != want {
			t.Fatalf("queued %d, want %d: %v", n, want, err)
		}
		if held, err := r.PoolRecoveryIDs(ctx); err != nil || len(held) != 2 {
			t.Fatalf("waiting for quota changed the model hold: %v %v", held, err)
		}
	}
	check(2) // Missing snapshots do not imply exhaustion.
	// An overdue quota probe still belongs to quota recovery. A quality
	// worker must neither consume that probe nor release the model.
	overdue := now.Add(-time.Minute)
	if err := r.SaveQuotaRecovery(ctx, account.QuotaRecovery{
		AccountID: console.AccountID, Kind: account.QuotaRecoveryKindFree,
		Status: account.QuotaRecoveryStatusExhausted, NextProbeAt: &overdue,
	}); err != nil {
		t.Fatal(err)
	}
	check(1)
	if err := r.ClearQuotaRecovery(ctx, console.AccountID); err != nil {
		t.Fatal(err)
	}
	check(2)
	bill := account.Billing{AccountID: build.AccountID, CreditUsagePercent: 100, UsagePeriodType: "weekly", SyncedAt: now}
	if err := r.SaveBilling(ctx, bill); err != nil {
		t.Fatal(err)
	}
	chat := account.QuotaWindow{AccountID: console.AccountID, Mode: "console", Remaining: 0, Total: 100, SyncedAt: &now}
	image := chat
	image.Mode = "console_image"
	if err := r.SaveQuotaWindows(ctx, console.AccountID, "", now, []account.QuotaWindow{image, chat}); err != nil {
		t.Fatal(err)
	}
	check(0)
	until := now.Add(time.Minute)
	if _, ok, err := r.ClaimContinuationRecovery(ctx, inspectedModel, now, until); ok || err != nil {
		t.Fatalf("independent worker claimed a blocked account: %v %v", ok, err)
	}
	if _, ok, err := r.ClaimPoolContinuationRecovery(ctx, inspectedModel, now, until, 5); ok || err != nil {
		t.Fatalf("shared worker claimed a blocked account: %v %v", ok, err)
	}
	chat.Remaining = 1 // Only the chat window matters here.
	if err := r.SaveQuotaWindows(ctx, console.AccountID, "", now, []account.QuotaWindow{chat}); err != nil {
		t.Fatal(err)
	}
	check(1)
	if h, ok, err := r.ClaimPoolContinuationRecovery(ctx, inspectedModel, now, until, 5); !ok || err != nil || h.AccountID != console.AccountID || h.Failures != 1 {
		t.Fatalf("Console did not resume: %+v %v", h, err)
	}
	bill.CreditUsagePercent = 99
	if err := r.SaveBilling(ctx, bill); err != nil {
		t.Fatal(err)
	}
	check(1)
	if h, ok, err := r.ClaimContinuationRecovery(ctx, inspectedModel, now, until); !ok || err != nil || h.AccountID != build.AccountID || h.Failures != 1 {
		t.Fatalf("Build did not resume: %+v %v", h, err)
	}
	check(0)
}

func TestSharedContinuationRecoveryPoolSlots(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "shared.db")
	r, peer := openInspectionRepository(t, path), openInspectionRepository(t, path)
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	until := now.Add(3 * time.Minute)
	const model = "grok-4.7"
	for _, row := range seedBatchUpdateAccounts(t, r.db, 8) {
		h := account.ContinuationRecovery{AccountID: row.ID, Provider: account.ProviderBuild, UpstreamModel: model, NextProbeAt: now}
		if ok, err := r.StartContinuationRecovery(ctx, h); !ok || err != nil {
			t.Fatalf("start got %v, %v", ok, err)
		}
	}
	if h, ok, err := r.ClaimContinuationRecovery(ctx, model, now, until); !ok || err != nil || strings.HasPrefix(h.ClaimID, "pool:") {
		t.Fatalf("dedicated claim: %+v %v %v", h, ok, err)
	}
	shared := func(at time.Time, parallel int, want bool) {
		t.Helper()
		_, ok, err := peer.ClaimPoolContinuationRecovery(ctx, model, at, at.Add(3*time.Minute), parallel)
		if ok != want || err != nil {
			t.Fatalf("shared claim at %s, parallel %d: got %v, want %v: %v", at, parallel, ok, want, err)
		}
	}
	shared(now, 1, false)
	claims := concurrentRecoveryClaims(t, []*AccountRepository{r, peer}, func(repo *AccountRepository) (account.ContinuationRecovery, bool, error) {
		return repo.ClaimPoolContinuationRecovery(ctx, model, now, until, 3)
	})
	if len(claims) != 2 {
		t.Fatalf("got %d shared claims, want 2", len(claims))
	}
	var release account.ContinuationRecovery
	for _, h := range claims {
		if !strings.HasPrefix(h.ClaimID, "pool:") || len(h.ClaimID) > 64 {
			t.Fatalf("unexpected claim ID %q", h.ClaimID)
		}
		release = h
	}
	first := newInspectionItem(t, r, account.ProviderBuild)
	second := newInspectionItem(t, r, account.ProviderConsole)
	inspect := func(item account.PoolInspection, want bool) {
		t.Helper()
		if ok, err := r.ClaimPoolInspection(ctx, item, now, until, 2, 3); ok != want || err != nil {
			t.Fatalf("inspection got %v, want %v: %v", ok, want, err)
		}
	}
	inspect(first, true) // Dedicated recovery does not occupy the remaining slot.
	inspect(second, false)
	if ok, err := peer.FinishContinuationRecovery(ctx, release, 0, time.Time{}); !ok || err != nil {
		t.Fatalf("release got %v, %v", ok, err)
	}
	inspect(second, true)
	shared(now, 3, false) // Two inspections and one shared recovery occupy all slots.
	for _, item := range []account.PoolInspection{first, second} {
		item.LastProbe, item.LeaseUntil = now, until
		if ok, err := r.FinishPoolInspection(ctx, item, time.Time{}); !ok || err != nil {
			t.Fatalf("finish got %v, %v", ok, err)
		}
	}
	pause := now.Add(time.Minute)
	if err := peer.PausePoolInspections(ctx, pause); err != nil {
		t.Fatal(err)
	}
	if err := r.PausePoolInspections(ctx, now.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	shared(pause.Add(-time.Second), 3, false)
	shared(pause, 3, false)
	shared(now, 0, false)
	resume := pause.Add(account.InspectionResumeWindow)
	shared(resume.Add(-time.Nanosecond), 0, false)
	shared(resume, 0, true) // Dedicated slot, no inspection budget left.
	shared(resume, 3, true)
	shared(until.Add(-time.Second), 3, false)
	shared(until, 3, true)
	if _, used, paused, err := r.PoolInspections(ctx, until); err != nil || used != 2 || !paused.Equal(pause) {
		t.Fatalf("used=%d paused=%s err=%v", used, paused, err)
	}
}

func TestContinuationRecoveryRestart(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "restart.db")
	open := func() *Database {
		t.Helper()
		db, err := OpenSQLite(ctx, path)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		if err = db.InitializeSchema(ctx); err != nil {
			t.Fatal(err)
		}
		return db
	}
	db := open()
	r := NewAccountRepository(db)
	r.SetContinuationRecoveryEnabled(true)
	now := time.Now().UTC()
	const model = "grok-4.7"
	for _, p := range []account.Provider{account.ProviderConsole, account.ProviderBuild} {
		c, _, err := r.UpsertByIdentity(ctx, account.Credential{
			Name: string(p), Provider: p, SourceKey: string(p), Enabled: true, AuthStatus: account.AuthStatusActive,
			EncryptedAccessToken: "test", ExpiresAt: now.Add(time.Hour), MaxConcurrent: 1,
		})
		if err != nil {
			t.Fatal(err)
		}
		if ok, err := r.StartContinuationRecovery(ctx, account.ContinuationRecovery{
			AccountID: c.ID, Provider: p, UpstreamModel: model, NextProbeAt: now.Add(-time.Hour),
		}); !ok || err != nil {
			t.Fatalf("starting recovery: %v", err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = open()
	r = NewAccountRepository(db)
	for _, enabled := range []bool{false, true} {
		r.SetContinuationRecoveryEnabled(enabled)
		for _, p := range []account.Provider{account.ProviderConsole, account.ProviderBuild} {
			all, err := r.ListRoutingCandidates(ctx, p, 0, model, "")
			if err != nil || len(all) != 1 || all[0].ContinuationProbeAt.IsZero() == enabled {
				t.Fatalf("provider=%s enabled=%t count=%d err=%v", p, enabled, len(all), err)
			}
			overlay, err := r.ListRoutingAccountOverlays(ctx, p, 0, model)
			if err != nil {
				t.Fatal(err)
			}
			var held int
			for _, v := range overlay.Values {
				if !v.ContinuationProbeAt.IsZero() {
					held++
					if v.AccountID != all[0].Credential.ID || v.ContinuationProbeAt.After(now) {
						t.Fatalf("wrong account or changed deadline %+v", v)
					}
				}
			}
			if (held == 1) != enabled {
				t.Fatalf("provider=%s enabled=%t holds=%d", p, enabled, held)
			}
		}
	}
}
