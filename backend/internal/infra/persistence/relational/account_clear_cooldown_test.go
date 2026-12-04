package relational

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/repository"
)

func TestAccountRepositoryClearCooldownsPreservesQualityMarkers(t *testing.T) {
	ctx := context.Background()
	database := openTestDatabase(t)
	repo := NewAccountRepository(database)
	rows := seedBatchUpdateAccounts(t, database, 2)
	until := time.Now().UTC().Add(time.Hour)
	if err := repo.UpdateHealth(ctx, rows[0].ID, account.ProviderBuild, 3, &until, account.LastErrorMissingThinking, false); err != nil {
		t.Fatal(err)
	}
	if err := repo.UpdateHealth(ctx, rows[1].ID, account.ProviderBuild, 2, &until, "upstream status 504", false); err != nil {
		t.Fatal(err)
	}

	cleared, err := repo.ClearCooldowns(ctx, account.ProviderBuild, []uint64{rows[0].ID, rows[1].ID})
	if err != nil {
		t.Fatal(err)
	}
	if cleared != 2 {
		t.Fatalf("cleared = %d, want 2", cleared)
	}
	first, err := repo.Get(ctx, rows[0].ID)
	if err != nil {
		t.Fatal(err)
	}
	if first.FailureCount != 0 || first.CooldownUntil != nil || first.LastError != account.LastErrorMissingThinking {
		t.Fatalf("quality marker health = failure=%d cooldown=%v last=%q", first.FailureCount, first.CooldownUntil, first.LastError)
	}
	second, err := repo.Get(ctx, rows[1].ID)
	if err != nil {
		t.Fatal(err)
	}
	if second.FailureCount != 0 || second.CooldownUntil != nil || second.LastError != "" {
		t.Fatalf("transient health = failure=%d cooldown=%v last=%q", second.FailureCount, second.CooldownUntil, second.LastError)
	}
}

func TestAccountRepositoryClearCooldownsRejectsMixedProviderBeforeWriting(t *testing.T) {
	ctx := context.Background()
	database := openTestDatabase(t)
	repo := NewAccountRepository(database)
	rows := seedBatchUpdateAccounts(t, database, 2)
	if err := database.db.Model(&accountModel{}).Where("id = ?", rows[1].ID).Update("provider", account.ProviderWeb).Error; err != nil {
		t.Fatal(err)
	}
	until := time.Now().UTC().Add(time.Hour)
	if err := repo.UpdateHealth(ctx, rows[0].ID, account.ProviderBuild, 4, &until, "upstream status 429", false); err != nil {
		t.Fatal(err)
	}

	cleared, err := repo.ClearCooldowns(ctx, account.ProviderBuild, []uint64{rows[0].ID, rows[1].ID})
	if !errors.Is(err, repository.ErrAccountPoolMismatch) || cleared != 0 {
		t.Fatalf("cleared = %d, error = %v", cleared, err)
	}
	stored, err := repo.Get(ctx, rows[0].ID)
	if err != nil {
		t.Fatal(err)
	}
	if stored.FailureCount != 4 || stored.CooldownUntil == nil {
		t.Fatalf("mismatch cleared health = failure=%d cooldown=%v", stored.FailureCount, stored.CooldownUntil)
	}
}
