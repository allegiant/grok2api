package relational

import (
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
)

func openInspectionRepository(t *testing.T, path string) *AccountRepository {
	t.Helper()
	db, err := OpenSQLite(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := db.InitializeSchema(t.Context()); err != nil {
		t.Fatal(err)
	}
	return NewAccountRepository(db)
}

func newInspectionItem(t *testing.T, repo *AccountRepository, provider account.Provider) account.PoolInspection {
	t.Helper()
	c, _, err := repo.UpsertByIdentity(t.Context(), account.Credential{
		Provider: provider, Name: string(provider), SourceKey: string(provider),
		EncryptedAccessToken: testEncryptedToken, AuthStatus: account.AuthStatusActive,
	})
	if err != nil {
		t.Fatal(err)
	}
	return account.PoolInspection{AccountID: c.ID, Provider: provider}
}

func TestFirstToolResultRestartAndRecovery(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "first-tool.db")
	r := openInspectionRepository(t, path)
	row := newInspectionItem(t, r, account.ProviderConsole)
	now := time.Now().UTC()
	claim := func(v account.PoolInspection, want bool) account.PoolInspection {
		t.Helper()
		v.LeaseUntil = now.Add(time.Minute)
		if ok, err := r.ClaimPoolInspection(ctx, v, now, v.LeaseUntil, 10, 1); ok != want || err != nil {
			t.Fatalf("claim=%v expected %v: %v", ok, want, err)
		}
		return v
	}
	stale := row
	row = claim(row, true)
	row.FirstToolProbeAt, row.FirstToolResultAt, row.FirstToolPassed = now, now, true
	if ok, err := r.FinishPoolInspection(ctx, row, time.Time{}); !ok || err != nil {
		t.Fatal(ok, err)
	}
	if err := r.db.Close(); err != nil {
		t.Fatal(err)
	}
	r = openInspectionRepository(t, path)
	r.SetContinuationRecoveryEnabled(true)
	rows, used, _, err := r.PoolInspections(ctx, now)
	if err != nil || len(rows) != 1 || used != 1 || !rows[0].FirstToolPassed || !rows[0].FirstToolResultAt.Equal(now) ||
		!rows[0].LastProbe.IsZero() || rows[0].Verdict() != "" {
		t.Fatalf("persisted first-turn result: %+v used=%d err=%v", rows, used, err)
	}
	claim(stale, false)
	h := account.ContinuationRecovery{AccountID: row.AccountID, Provider: row.Provider, UpstreamModel: "grok-4.7", NextProbeAt: now}
	if ok, err := r.StartContinuationRecovery(ctx, h); !ok || err != nil {
		t.Fatal(ok, err)
	}
	rows, used, _, err = r.PoolInspections(ctx, now)
	if err != nil || len(rows) != 1 || used != 1 || rows[0].FirstToolPassed || !rows[0].FirstToolResultAt.IsZero() {
		t.Fatalf("hold retained an automatic first-call bonus: %+v used=%d err=%v", rows, used, err)
	}
}

func TestPoolInspectionRestartAndFencing(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "pool.db")
	r := openInspectionRepository(t, path)
	now := time.Date(2026, 12, 1, 0, 0, 0, 123456789, time.UTC)
	build := newInspectionItem(t, r, account.ProviderBuild)
	console := newInspectionItem(t, r, account.ProviderConsole)
	claim := func(item account.PoolInspection, at time.Time, want bool) account.PoolInspection {
		t.Helper()
		item.LeaseUntil = at.Add(time.Minute)
		if ok, err := r.ClaimPoolInspection(ctx, item, at, item.LeaseUntil, 10, 2); ok != want || err != nil {
			t.Fatalf("claim at %s got %v, want %v: %v", at, ok, want, err)
		}
		return item
	}
	finish := func(item account.PoolInspection, pause time.Time, want bool) {
		t.Helper()
		if ok, err := r.FinishPoolInspection(ctx, item, pause); ok != want || err != nil {
			t.Fatalf("finish %+v got %v, want %v: %v", item, ok, want, err)
		}
	}
	old := claim(build, now, true)
	if err := r.db.Close(); err != nil {
		t.Fatal(err)
	}
	r = openInspectionRepository(t, path)
	claim(build, old.LeaseUntil.Add(-time.Nanosecond), false)
	current := claim(build, old.LeaseUntil, true)
	old.LastProbe, old.Failures = now, 1
	finish(old, time.Time{}, false)
	second := claim(console, old.LeaseUntil, true)
	current.LastProbe, current.LastPass, current.Passes = old.LeaseUntil, old.LeaseUntil, 2
	pause := now.Add(time.Hour)
	finish(current, pause, true)
	finish(current, time.Time{}, false)
	second.LastProbe, second.Failures = old.LeaseUntil, 3
	finish(second, now.Add(30*time.Minute), true)
	if err := r.db.Close(); err != nil {
		t.Fatal(err)
	}
	r = openInspectionRepository(t, path)
	rows, used, until, err := r.PoolInspections(ctx, now)
	if err != nil || len(rows) != 2 || used != 3 || !until.Equal(pause) {
		t.Fatalf("rows=%+v used=%d pause=%s err=%v", rows, used, until, err)
	}
	for _, row := range rows {
		want := current
		if row.Provider == account.ProviderConsole {
			want = second
		}
		want.LeaseUntil = time.Time{}
		if row != want {
			t.Fatalf("got %+v want %+v", row, want)
		}
	}
	claim(current, pause.Add(-time.Nanosecond), false)
	claim(build, pause, false) // stale LastProbe
	claim(current, pause, true)
}

func TestPoolInspectionConcurrentClaims(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "pool.db")
	first, second := openInspectionRepository(t, path), openInspectionRepository(t, path)
	accounts := seedBatchUpdateAccounts(t, first.db, 1200)
	now := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	run := func(count, want int) {
		t.Helper()
		var wg sync.WaitGroup
		start := make(chan struct{})
		claimed := make(chan account.PoolInspection, 16)
		for i := range 16 {
			wg.Go(func() {
				r := []*AccountRepository{first, second}[i%2]
				item := account.PoolInspection{AccountID: accounts[1199-i%count].ID, Provider: account.ProviderBuild, LeaseUntil: now.Add(time.Minute)}
				<-start
				ok, err := r.ClaimPoolInspection(ctx, item, now, item.LeaseUntil, 4, 2)
				if err != nil {
					t.Errorf("claim %d: %v", i, err)
				}
				if ok {
					claimed <- item
				}
			})
		}
		close(start)
		wg.Wait()
		close(claimed)
		if len(claimed) != want {
			t.Fatalf("claimed %d, want %d", len(claimed), want)
		}
		for item := range claimed {
			item.LastProbe = now
			if ok, err := second.FinishPoolInspection(ctx, item, time.Time{}); !ok || err != nil {
				t.Fatalf("finish got %v, %v", ok, err)
			}
		}
		now = now.Add(time.Second)
	}
	run(1, 1)  // a single account may be leased only once
	run(16, 2) // both processes share the same concurrency limit
	run(16, 1) // only one request left
	run(16, 0)
	if rows, used, _, err := first.PoolInspections(ctx, now); len(rows) != 4 || used != 4 || err != nil {
		t.Fatalf("got rows=%+v used=%d err=%v", rows, used, err)
	}
}

func TestPoolInspectionRefundAcrossUTCMidnight(t *testing.T) {
	ctx := t.Context()
	r := NewAccountRepository(openTestDatabase(t))
	now := time.Date(2026, 12, 1, 7, 59, 59, 0, time.FixedZone("UTC+8", 8*3600))
	later := now.Add(time.Second)
	build := newInspectionItem(t, r, account.ProviderBuild)
	console := newInspectionItem(t, r, account.ProviderConsole)
	claim := func(item account.PoolInspection, at time.Time, want bool) account.PoolInspection {
		t.Helper()
		item.LeaseUntil = at.Add(time.Minute)
		if ok, err := r.ClaimPoolInspection(ctx, item, at, item.LeaseUntil, 1, 2); ok != want || err != nil {
			t.Fatalf("claim got %v, want %v: %v", ok, want, err)
		}
		return item
	}
	build = claim(build, now, true)
	claim(console, now, false)
	if _, used, _, err := r.PoolInspections(ctx, later); used != 0 || err != nil {
		t.Fatalf("new UTC day used=%d err=%v", used, err)
	}
	console = claim(console, later, true)
	if ok, err := r.FinishPoolInspection(ctx, build, time.Time{}); !ok || err != nil {
		t.Fatalf("old-day refund got %v, %v", ok, err)
	}
	claim(build, later, false)
	if ok, err := r.FinishPoolInspection(ctx, console, time.Time{}); !ok || err != nil {
		t.Fatalf("same-day refund got %v, %v", ok, err)
	}
	claim(build, now, false) // a stale worker cannot roll the budget back
	claim(build, later, true)
}

func TestPoolInspectionOwnerReplacementAndDeletion(t *testing.T) {
	ctx := t.Context()
	r := NewAccountRepository(openTestDatabase(t))
	now := time.Now().UTC()
	item := newInspectionItem(t, r, account.ProviderBuild)
	owner, err := r.Get(ctx, item.AccountID)
	if err != nil {
		t.Fatal(err)
	}
	for i := range 3 {
		item.LeaseUntil = now.Add(time.Duration(i+1) * time.Minute)
		if ok, err := r.ClaimPoolInspection(ctx, item, now, item.LeaseUntil, 10, 1); !ok || err != nil {
			t.Fatalf("claim %d got %v, %v", i, ok, err)
		}
		switch i {
		case 0:
			owner.UserID = "new-owner"
			owner, _, err = r.UpsertByIdentity(ctx, owner)
		case 1:
			owner.SourceKey = "new-source"
			owner, err = r.Update(ctx, owner)
		case 2:
			err = r.Delete(ctx, owner.ID)
		}
		if err != nil {
			t.Fatal(err)
		}
		if ok, err := r.FinishPoolInspection(ctx, item, time.Time{}); ok || err != nil {
			t.Fatalf("stale result %d got %v, %v", i, ok, err)
		}
		if rows, used, _, err := r.PoolInspections(ctx, now); len(rows) != 0 || used != i+1 || err != nil {
			t.Fatalf("rows=%+v used=%d err=%v", rows, used, err)
		}
	}
	if ok, err := r.ClaimPoolInspection(ctx, item, now, item.LeaseUntil, 10, 1); ok || err != nil {
		t.Fatalf("deleted account claim got %v, %v", ok, err)
	}
}

func TestPoolInspectionBackgroundPass(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "pool.db")
	r, peer := openInspectionRepository(t, path), openInspectionRepository(t, path)
	now := time.Date(2026, 12, 1, 12, 0, 0, 123456789, time.UTC)
	build := newInspectionItem(t, r, account.ProviderBuild)
	console := newInspectionItem(t, r, account.ProviderConsole)
	record := func(item account.PoolInspection, at time.Time) {
		t.Helper()
		if err := r.RecordPoolInspectionPass(ctx, item.AccountID, item.Provider, at); err != nil {
			t.Fatal(err)
		}
	}
	// 首次复核即可建档，且不占用主动巡检预算。
	record(build, now.Add(-time.Hour))
	build.LastProbe, build.Passes = now.Add(-time.Hour), 1
	for _, item := range []*account.PoolInspection{&build, &console} {
		item.LeaseUntil = now.Add(time.Minute)
		if ok, err := r.ClaimPoolInspection(ctx, *item, now, item.LeaseUntil, 2, 2); !ok || err != nil {
			t.Fatalf("claim got %v, %v", ok, err)
		}
	}
	pause := now.Add(time.Hour)
	console.LastProbe, console.Failures = now.Add(time.Second), 2
	if ok, err := r.FinishPoolInspection(ctx, console, pause); !ok || err != nil {
		t.Fatalf("finish got %v, %v", ok, err)
	}
	record(build, now.Add(-time.Second)) // 早于当前租约的延迟复核不应终止它。
	pass := now.Add(2 * time.Second)
	record(build, pass)
	record(console, pass)
	record(console, pass) // 重复成功幂等。
	build.LastProbe, build.Failures = now.Add(3*time.Second), 5
	latePause := pause.Add(time.Hour)
	if ok, err := r.FinishPoolInspection(ctx, build, latePause); ok || err != nil {
		t.Fatalf("superseded lease got %v, %v", ok, err)
	}
	if ok, err := r.FinishPoolInspection(ctx, build, pause); ok || err != nil {
		t.Fatalf("shorter pause on stale lease got %v, %v", ok, err)
	}
	rows, used, until, err := peer.PoolInspections(ctx, pass)
	if err != nil || len(rows) != 2 || used != 2 || !until.Equal(latePause) {
		t.Fatalf("rows=%+v used=%d pause=%s err=%v", rows, used, until, err)
	}
	for _, row := range rows {
		want := 1
		if row.Provider == account.ProviderBuild {
			want = 2
		}
		if row.Passes != want || row.Failures != 0 || !row.LastProbe.Equal(pass) || !row.LastPass.Equal(pass) || !row.LeaseUntil.IsZero() {
			t.Fatalf("unexpected background pass %+v", row)
		}
		if ok, err := peer.ClaimPoolInspection(ctx, row, pause, pause.Add(time.Minute), 10, 2); ok || err != nil {
			t.Fatalf("newer pause not respected by peer got %v, %v", ok, err)
		}
	}
}

func TestPoolInspectionRecoveryRestartsPassStreak(t *testing.T) {
	for _, provider := range []account.Provider{account.ProviderBuild, account.ProviderConsole} {
		t.Run(string(provider), func(t *testing.T) {
			ctx := t.Context()
			r := NewAccountRepository(openTestDatabase(t))
			r.SetContinuationRecoveryEnabled(true)
			item := newInspectionItem(t, r, provider)
			now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
			record := func(at time.Time) {
				t.Helper()
				if err := r.RecordPoolInspectionPass(ctx, item.AccountID, provider, at); err != nil {
					t.Fatal(err)
				}
			}
			check := func(passes, used int, leased bool, pause time.Time) {
				t.Helper()
				rows, n, until, err := r.PoolInspections(ctx, now)
				if err != nil || n != used || len(rows) != 1 || rows[0].Passes != passes ||
					!until.Equal(pause) || rows[0].LeaseUntil.IsZero() == leased ||
					passes == 0 && rows[0].Verdict() != "" || passes == 1 && rows[0].Verdict() != account.InspectionAvailable {
					t.Fatalf("rows=%+v used=%d pause=%s err=%v", rows, n, until, err)
				}
			}
			record(now.Add(-time.Hour))
			item.LastProbe, item.Passes = now.Add(-time.Hour), 1
			item.LeaseUntil = now.Add(time.Minute)
			if ok, err := r.ClaimPoolInspection(ctx, item, now, item.LeaseUntil, 10, 2); !ok || err != nil {
				t.Fatalf("claim: %v %v", ok, err)
			}
			h := account.ContinuationRecovery{AccountID: item.AccountID, Provider: provider, UpstreamModel: "other-model", NextProbeAt: now}
			if ok, err := r.StartContinuationRecovery(ctx, h); !ok || err != nil {
				t.Fatalf("other model: %v %v", ok, err)
			}
			check(1, 1, true, time.Time{})
			h.UpstreamModel = "grok-4.7"
			if ok, err := r.StartContinuationRecovery(ctx, h); !ok || err != nil {
				t.Fatalf("cooldown: %v %v", ok, err)
			}
			check(0, 1, false, time.Time{})
			record(now.Add(time.Second))
			prior := item
			item.Passes = 0
			if ok, err := r.ClaimPoolInspection(ctx, item, now, item.LeaseUntil, 10, 2); ok || err != nil {
				t.Fatalf("claim while held: %v %v", ok, err)
			}
			pause := now.Add(15 * time.Minute)
			item.LastProbe, item.LastPass, item.Passes = now, now, 2
			if ok, err := r.FinishPoolInspection(ctx, item, pause); ok || err != nil {
				t.Fatalf("late result: %v %v", ok, err)
			}
			check(0, 1, false, pause)
			h, ok, err := r.ClaimContinuationRecovery(ctx, h.UpstreamModel, now, now.Add(time.Minute))
			if !ok || err != nil {
				t.Fatalf("claim recovery: %v %v", ok, err)
			}
			// Simulate a hold persisted before streaks were reset on entry.
			if err := r.db.db.Model(&poolInspectionModel{}).Where("account_id = ?", item.AccountID).Update("passes", 2).Error; err != nil {
				t.Fatal(err)
			}
			stale := h
			stale.ClaimID = "stale"
			if ok, err := r.FinishContinuationRecovery(ctx, stale, 0, time.Time{}); ok || err != nil {
				t.Fatalf("stale recovery: %v %v", ok, err)
			}
			check(2, 1, false, pause)
			if ok, err := r.FinishContinuationRecovery(ctx, h, 0, time.Time{}); !ok || err != nil {
				t.Fatalf("release: %v %v", ok, err)
			}
			if ok, err := r.ClaimPoolInspection(ctx, prior, pause, pause.Add(time.Minute), 10, 2); ok || err != nil {
				t.Fatalf("stale pre-hold candidate: %v %v", ok, err)
			}
			record(pause.Add(time.Second))
			check(1, 1, false, pause)
			record(pause.Add(2 * time.Second))
			check(2, 1, false, pause)
		})
	}
}

func TestPoolInspectionRetryUpgradeAndRestart(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "retry.db")
	r := openInspectionRepository(t, path)
	item := newInspectionItem(t, r, account.ProviderBuild)
	now := time.Now().UTC()
	if err := r.RecordPoolInspectionPass(ctx, item.AccountID, item.Provider, now); err != nil {
		t.Fatal(err)
	}
	if err := r.db.db.Exec("ALTER TABLE account_pool_inspections DROP COLUMN retry_at").Error; err != nil {
		t.Fatal(err)
	}
	reopen := func(want time.Time) account.PoolInspection {
		t.Helper()
		if err := r.db.Close(); err != nil {
			t.Fatal(err)
		}
		r = openInspectionRepository(t, path)
		rows, _, pause, err := r.PoolInspections(ctx, now)
		if err != nil || !pause.IsZero() || len(rows) != 1 || rows[0].Passes != 1 || !rows[0].RetryAt.Equal(want) {
			t.Fatalf("reopen: rows=%+v pause=%v err=%v", rows, pause, err)
		}
		return rows[0]
	}
	item = reopen(time.Time{})
	item.LeaseUntil = now.Add(time.Minute)
	if ok, err := r.ClaimPoolInspection(ctx, item, now, item.LeaseUntil, 10, 1); !ok || err != nil {
		t.Fatalf("claim after upgrade: %v %v", ok, err)
	}
	item.LastProbe, item.RetryAt = now.Add(time.Second), now.Add(24*time.Hour)
	if ok, err := r.FinishPoolInspection(ctx, item, time.Time{}); !ok || err != nil {
		t.Fatalf("defer: %v %v", ok, err)
	}
	item = reopen(item.RetryAt)
	for _, dt := range []time.Duration{-time.Nanosecond, 0} {
		at := item.RetryAt.Add(dt)
		if ok, err := r.ClaimPoolInspection(ctx, item, at, at.Add(time.Minute), 10, 1); err != nil || ok != (dt == 0) {
			t.Fatalf("claim at retry time %+v: %v %v", dt, ok, err)
		}
	}
}

func TestPoolInspectionSignalUpgrade(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "upgrade.db")
	r := openInspectionRepository(t, path)
	item := newInspectionItem(t, r, account.ProviderConsole)
	now := time.Now().UTC()
	if err := r.RecordPoolInspectionPass(ctx, item.AccountID, item.Provider, now); err != nil {
		t.Fatal(err)
	}
	if err := r.db.db.Exec("ALTER TABLE account_pool_inspections DROP COLUMN signal").Error; err != nil {
		t.Fatal(err)
	}
	if err := r.db.Close(); err != nil {
		t.Fatal(err)
	}
	r = openInspectionRepository(t, path)
	check := func(n int, want string) {
		t.Helper()
		rows, used, _, err := r.PoolInspections(ctx, now)
		if err != nil || used != 0 || len(rows) != 1 || rows[0].Passes != n || rows[0].Verdict() != want {
			t.Fatalf("passes=%d signal=%q rows=%v used=%d err=%v", n, want, rows, used, err)
		}
	}
	check(1, account.InspectionAvailable)
	for i, legacy := range []string{"high", "repeated_high", "drop", "low"} {
		if err := r.db.db.Exec("UPDATE account_pool_inspections SET signal = ? WHERE account_id = ?", legacy, item.AccountID).Error; err != nil {
			t.Fatal(err)
		}
		check(i+1, account.InspectionAvailable)
		if err := r.RecordPoolInspectionPass(ctx, item.AccountID, item.Provider, now.Add(time.Duration(i+1)*time.Minute)); err != nil {
			t.Fatal(err)
		}
		check(i+2, account.InspectionAvailable)
		var row poolInspectionModel
		if err := r.db.db.First(&row, item.AccountID).Error; err != nil || row.Signal != account.InspectionAvailable {
			t.Fatalf("persisted verdict %q: %v", row.Signal, err)
		}
	}
}
