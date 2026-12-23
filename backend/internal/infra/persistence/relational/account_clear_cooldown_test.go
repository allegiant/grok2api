package relational

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/repository"
)

func TestAccountRepositoryUpdateTokensPreservesQualityMarkers(t *testing.T) {
	ctx := t.Context()
	repo := NewAccountRepository(openTestDatabase(t))
	now := time.Now().UTC()
	until := now.Add(time.Minute)
	for _, tc := range []struct {
		marker, want string
	}{
		{account.LastErrorMissingThinking, account.LastErrorMissingThinking},
		{account.LastErrorMissingThinkingDisabled, account.LastErrorMissingThinkingDisabled},
		{"expired login", ""},
	} {
		t.Run(tc.marker, func(t *testing.T) {
			c, _, err := repo.UpsertByIdentity(ctx, account.Credential{
				Provider: account.ProviderBuild, Name: tc.marker, SourceKey: tc.marker,
				EncryptedAccessToken: testEncryptedToken, Enabled: true, AuthStatus: account.AuthStatusActive,
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := repo.UpdateHealth(ctx, c.ID, c.Provider, 2, &until, tc.marker, false); err != nil {
				t.Fatal(err)
			}
			got, err := repo.UpdateTokens(ctx, c.ID, "refreshed", "", now.Add(time.Hour), 0)
			if err != nil {
				t.Fatal(err)
			}
			if got.LastError != tc.want || got.FailureCount != 2 || got.CooldownUntil == nil || !got.CooldownUntil.Equal(until) {
				t.Fatalf("after refresh marker=%q failures=%d until=%v", got.LastError, got.FailureCount, got.CooldownUntil)
			}
			if tc.marker == account.LastErrorMissingThinking {
				ids, err := repo.ListThinkingRecoveryIDs(ctx, until.Add(time.Second), 4)
				if err != nil || len(ids) != 1 || ids[0] != c.ID {
					t.Fatalf("pending verification lost after refresh: ids=%v err=%v", ids, err)
				}
			}
		})
	}
}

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
