package relational

import (
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/repository"
)

func TestConsoleQuotaRecoveryNewWeeklyWindow(t *testing.T) {
	ctx := t.Context()
	repo := openInspectionRepository(t, filepath.Join(t.TempDir(), "console-week.db"))
	id := newInspectionItem(t, repo, account.ProviderConsole).AccountID
	build := newInspectionItem(t, repo, account.ProviderBuild).AccountID
	now := time.Now().UTC().Truncate(time.Second)
	old, due := now.Add(-26*24*time.Hour), now.Add(-25*24*time.Hour)
	recent, future := now.Add(-2*time.Hour), now.Add(2*time.Hour)
	for _, tc := range []string{"renewed", "same week", "new rejection", "new write", "not due", "probing", "paid", "zero",
		"estimated", "expired", "not weekly", "partial", "inconsistent", "unknown reset", "build"} {
		t.Run(tc, func(t *testing.T) {
			h := account.QuotaRecovery{
				AccountID: id, Kind: account.QuotaRecoveryKindFree, Status: account.QuotaRecoveryStatusExhausted,
				ExhaustedAt: &old, LastConfirmedAt: &old, NextProbeAt: &due, UpdatedAt: old,
			}
			reset := now.Add(3 * 24 * time.Hour)
			w := account.QuotaWindow{Remaining: 60, Total: 100, Source: account.QuotaSourceUpstream,
				SyncedAt: &now, ResetAt: &reset, WindowSeconds: 7 * 86400}
			switch tc {
			case "same week":
				h.ExhaustedAt, h.UpdatedAt = &recent, recent
			case "new rejection":
				h.LastConfirmedAt = &recent
			case "new write":
				h.UpdatedAt = recent
			case "not due":
				h.NextProbeAt = &future
			case "probing":
				h.Status = account.QuotaRecoveryStatusProbing
			case "paid":
				h.Kind = account.QuotaRecoveryKindPaid
			case "zero":
				w.Remaining = 0
			case "estimated":
				w.Source = account.QuotaSourceDefault
			case "expired":
				w.ResetAt = &recent
			case "not weekly":
				w.WindowSeconds = 3600
			case "unknown reset":
				w.ResetAt = nil
			case "build":
				h.AccountID = build
			}
			if err := repo.SaveQuotaRecovery(ctx, h); err != nil {
				t.Fatal(err)
			}
			// Save auto-stamps updated_at. Recreate the historical row as it
			// would appear weeks later when the next snapshot arrives.
			if err := repo.db.db.Model(&quotaRecoveryModel{}).Where("account_id = ?", h.AccountID).UpdateColumn("updated_at", h.UpdatedAt).Error; err != nil {
				t.Fatal(err)
			}
			var windows []account.QuotaWindow
			for _, mode := range []string{"console", "console_image", "console_video"} {
				w.AccountID, w.Mode = h.AccountID, mode
				windows = append(windows, w)
			}
			if tc == "partial" {
				windows = windows[:1]
			}
			if tc == "inconsistent" {
				windows[1].Remaining = 0
			}
			if err := repo.ReplaceQuotaWindows(ctx, h.AccountID, "", now, windows); err != nil {
				t.Fatal(err)
			}
			got, err := repo.GetQuotaRecovery(ctx, h.AccountID)
			if tc == "renewed" {
				if !errors.Is(err, repository.ErrNotFound) {
					t.Fatalf("old hold still blocks a renewed weekly budget: %v", err)
				}
			} else if err != nil || got.Status != h.Status {
				t.Fatalf("lost protected quota state: %v %v", got.Status, err)
			}
		})
	}
}
