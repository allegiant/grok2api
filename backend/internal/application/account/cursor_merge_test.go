package account

import (
	"context"
	"path/filepath"
	"testing"

	accountdomain "github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/infra/persistence/relational"
	"github.com/chenyme/grok2api/backend/internal/infra/provider"
	"github.com/chenyme/grok2api/backend/internal/infra/runtime/memory"
)

func TestCheckCursorMergeReportsMergedAndUnmergedWithoutMutation(t *testing.T) {
	ctx := context.Background()
	database, err := relational.OpenSQLite(ctx, filepath.Join(t.TempDir(), "cursor-merge.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	if err := database.InitializeSchema(ctx); err != nil {
		t.Fatal(err)
	}
	accounts := relational.NewAccountRepository(database)
	create := func(name string) accountdomain.Credential {
		t.Helper()
		value, _, err := accounts.UpsertByIdentity(ctx, accountdomain.Credential{
			Provider: accountdomain.ProviderWeb, AuthType: accountdomain.AuthTypeSSO,
			Name: name, SourceKey: "sso:" + name, EncryptedAccessToken: "encrypted-" + name,
			Enabled: true, AuthStatus: accountdomain.AuthStatusActive,
		})
		if err != nil {
			t.Fatal(err)
		}
		return value
	}
	merged := create("merged")
	unmerged := create("unmerged")
	reader := &cursorMergeReaderStub{statuses: map[uint64]provider.CursorMergeStatus{
		merged.ID:   {Merged: true, Known: true},
		unmerged.ID: {Merged: false, Known: false},
	}}
	service := NewService(accounts, nil, nil, nil, provider.NewRegistry(reader), nil, memory.NewLockStore())
	var items []CursorMergeItemResult
	result, err := service.CheckCursorMergeWithProgress(ctx, []uint64{merged.ID, unmerged.ID}, false, nil, func(item CursorMergeItemResult) error {
		items = append(items, item)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if result.Merged != 1 || result.Unmerged != 1 || result.Failed != 0 || len(result.MergedIDs) != 1 || len(result.UnmergedIDs) != 1 {
		t.Fatalf("result = %#v", result)
	}
	if len(items) != 2 {
		t.Fatalf("items = %#v", items)
	}
	stored, err := accounts.Get(ctx, unmerged.ID)
	if err != nil {
		t.Fatal(err)
	}
	if stored.AuthStatus != accountdomain.AuthStatusActive || !stored.Enabled {
		t.Fatalf("merge check changed account state: %+v", stored)
	}
}

type cursorMergeReaderStub struct {
	statuses map[uint64]provider.CursorMergeStatus
}

func (*cursorMergeReaderStub) Provider() accountdomain.Provider {
	return accountdomain.ProviderConsole
}

func (s *cursorMergeReaderStub) ReadCursorMergeStatus(_ context.Context, credential accountdomain.Credential) (provider.CursorMergeStatus, error) {
	return s.statuses[credential.ID], nil
}
