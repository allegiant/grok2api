package relational

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
)

func TestCodingInspectionMigrationAndFencing(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "inspection.db")
	r := openInspectionRepository(t, path)
	item := newInspectionItem(t, r, account.ProviderConsole)
	now := time.Date(2026, 12, 29, 2, 0, 0, 0, time.UTC)
	if err := r.RecordPoolInspectionPass(ctx, item.AccountID, item.Provider, now); err != nil {
		t.Fatal(err)
	}
	// Simulate the old table with an existing successful inventory row.
	for _, col := range []string{"coding_probe_at", "coding_result_at", "coding_passed"} {
		if err := r.db.db.Exec("ALTER TABLE account_pool_inspections DROP COLUMN " + col).Error; err != nil {
			t.Fatal(err)
		}
	}
	if err := r.db.Close(); err != nil {
		t.Fatal(err)
	}
	r = openInspectionRepository(t, path)
	read := func(n int) account.PoolInspection {
		t.Helper()
		rows, used, _, err := r.PoolInspections(ctx, now)
		if err != nil || len(rows) != 1 || used != n {
			t.Fatalf("got %+v used=%d want=%d err=%v", rows, used, n, err)
		}
		return rows[0]
	}
	claim := func(x account.PoolInspection, at time.Time, want bool) account.PoolInspection {
		t.Helper()
		x.LeaseUntil = at.Add(6 * time.Minute)
		if ok, err := r.ClaimPoolInspection(ctx, x, at, x.LeaseUntil, 6, 1); ok != want || err != nil {
			t.Fatalf("claim=%v, want %v %v", ok, want, err)
		}
		return x
	}
	finish := func(x account.PoolInspection, want bool) {
		t.Helper()
		if ok, err := r.FinishPoolInspection(ctx, x, time.Time{}); ok != want || err != nil {
			t.Fatalf("finish=%v want=%v err=%v", ok, want, err)
		}
	}
	before := read(0)
	if !before.CodingProbeAt.IsZero() || !before.CodingResultAt.IsZero() || before.CodingPassed || before.Passes != 1 || !before.LastPass.Equal(now) {
		t.Fatal(before)
	}
	x := claim(before, now.Add(time.Second), true)
	x.CodingProbeAt = now.Add(time.Second)
	x.CodingResultAt = x.CodingProbeAt
	x.CodingPassed = true
	finish(x, true)
	claim(before, now.Add(2*time.Second), false)
	if err := r.db.Close(); err != nil {
		t.Fatal(err)
	}
	r = openInspectionRepository(t, path)
	r.SetContinuationRecoveryEnabled(true)
	y := read(1)
	if !y.CodingPassed || !y.CodingResultAt.Equal(x.CodingResultAt) || !y.LastProbe.Equal(now) || y.Passes != 1 {
		t.Fatal(y)
	}
	// An aborted claim is refunded, an inconclusive request consumes budget but keeps the verdict.
	finish(claim(y, now.Add(3*time.Second), true), true)
	z := claim(read(1), now.Add(4*time.Second), true)
	z.CodingProbeAt = now.Add(4 * time.Second)
	finish(z, true)
	z = read(2)
	if !z.CodingPassed || !z.CodingResultAt.Equal(x.CodingResultAt) {
		t.Fatal(z)
	}
	stale := claim(z, now.Add(5*time.Second), true)
	h := account.ContinuationRecovery{AccountID: item.AccountID, Provider: item.Provider, UpstreamModel: "grok-4.7", NextProbeAt: now.Add(time.Hour)}
	if ok, err := r.StartContinuationRecovery(ctx, h); !ok || err != nil {
		t.Fatal(ok, err)
	}
	stale.CodingProbeAt = now.Add(5 * time.Second)
	finish(stale, false)
	if row := read(3); row.Passes != 0 || row.CodingPassed || !row.CodingResultAt.IsZero() {
		t.Fatal(row)
	}
}
