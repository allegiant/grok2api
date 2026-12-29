package relational

import (
	"context"
	"testing"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/repository"
)

func TestBasicWebProductLimitsSurviveReplacementAndExpire(t *testing.T) {
	ctx := context.Background()
	repo := NewAccountRepository(openTestDatabase(t))
	c, _, err := repo.UpsertByIdentity(ctx, account.Credential{
		Provider: account.ProviderWeb, AuthType: account.AuthTypeSSO, WebTier: account.WebTierBasic, Name: "web", SourceKey: "web",
		Enabled: true, AuthStatus: account.AuthStatusActive, EncryptedAccessToken: testEncryptedToken,
	})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	past, later, until := now.Add(-time.Hour), now.Add(time.Minute), now.Add(time.Hour)
	check := func(mode string, blocked bool) {
		t.Helper()
		bases, err := repo.ListRoutingAccountBases(ctx, account.ProviderWeb, mode)
		if err != nil || len(bases) != 1 {
			t.Fatalf("routing %s count %d: %v", mode, len(bases), err)
		}
		w := bases[0].QuotaWindow
		if (w != nil && w.Remaining == 0) != blocked {
			t.Fatalf("mode %s should be blocked=%t: %+v", mode, blocked, w)
		}
	}
	save := func(mode string, at time.Time, retry *time.Time) {
		t.Helper()
		if err := repo.SaveWebQuotaObservation(ctx, c.ID, account.WebQuotaObservation{Mode: mode, ObservedAt: at, RetryAt: retry}); err != nil {
			t.Fatal(err)
		}
	}
	checkSummary := func(waiting int64) {
		t.Helper()
		totals, err := repo.Summarize(ctx, now)
		if err != nil || len(totals) != 1 || totals[0].WaitingReset != waiting || totals[0].Available != 1-waiting {
			t.Fatalf("totals: %+v, err=%v", totals, err)
		}
		_, count, err := repo.List(ctx, repository.AccountListQuery{Filter: repository.AccountListFilter{Provider: string(account.ProviderWeb), Status: "waitingReset", Now: now}})
		if err != nil || count != waiting {
			t.Fatalf("waiting filter count %d, err=%v", count, err)
		}
	}
	// No quota rows yet. Edits use the same image bucket. Other products remain usable.
	save("image_pro", now, &until)
	save("image_pro", now.Add(time.Second), nil)
	save("image_pro", now.Add(2*time.Second), &later)
	check("image_pro", true)
	check("image_edit", true)
	check("video_720p", false)
	check("fast", false)
	checkSummary(0)
	rows, err := repo.GetWebQuotaObservations(ctx, []uint64{c.ID})
	if err != nil || len(rows[c.ID]) != 1 || rows[c.ID][0].RetryAt == nil || !rows[c.ID][0].RetryAt.Equal(until) {
		t.Fatalf("limit lost: %+v, %v", rows, err)
	}
	save("video_720p", past.Add(-time.Hour), &past)
	if err := repo.ReplaceQuotaWindows(ctx, c.ID, account.WebTierBasic, now, []account.QuotaWindow{
		{AccountID: c.ID, Mode: "fast", ResetAt: &past}, {AccountID: c.ID, Mode: "weekly", ResetAt: &until},
		{AccountID: c.ID, Mode: "image_pro", Remaining: 5, ResetAt: &until},
		{AccountID: c.ID, Mode: "video_720p", Remaining: 2, ResetAt: &past},
	}); err != nil {
		t.Fatal(err)
	}
	check("fast", false)
	check("video_720p", false)
	check("image_pro", true)
	if updated, err := repo.DecrementQuotaWindowBy(ctx, c.ID, "video_720p", 1, now); err != nil || updated {
		t.Fatalf("expired counter was consumed: %v, %v", updated, err)
	}
	save("fast", now, &later)
	checkSummary(0)
	save("video_720p", now, &later)
	checkSummary(1)
	check("fast", true)
	check("video_720p", true)
}
