package relational

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
)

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
