package gateway

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/infra/persistence/relational"
	"github.com/chenyme/grok2api/backend/internal/infra/runtime/memory"
	"github.com/chenyme/grok2api/backend/internal/repository"
)

func TestSelectionSessionInspectionQuotaProbe(t *testing.T) {
	for _, provider := range []account.Provider{account.ProviderBuild, account.ProviderConsole} {
		t.Run(string(provider), func(t *testing.T) {
			ctx := t.Context()
			db, err := relational.OpenSQLite(ctx, filepath.Join(t.TempDir(), "inspection-quota.db"))
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			if err := db.InitializeSchema(ctx); err != nil {
				t.Fatal(err)
			}
			accounts := relational.NewAccountRepository(db)
			create := func(name string) uint64 {
				t.Helper()
				c := account.Credential{
					Provider: provider, Name: name, SourceKey: name, EncryptedAccessToken: "encrypted",
					Enabled: true, AuthStatus: account.AuthStatusActive, MaxConcurrent: 1,
				}
				if provider == account.ProviderConsole {
					c.AuthType = account.AuthTypeSSO
				}
				saved, _, err := accounts.UpsertByIdentity(ctx, c)
				if err != nil {
					t.Fatal(err)
				}
				return saved.ID
			}
			live, probe := create("live"), create("probe")
			for _, tc := range []struct {
				name                                       string
				ranks                                      inspectionRanks
				paid, excluded, saturated, wantLive, bound bool
			}{
				{name: "ordinary request"},
				{name: "bound session", bound: true, wantLive: true},
				{name: "bound session paid probe", bound: true, paid: true, wantLive: true},
				{name: "bound session excluded", bound: true, excluded: true},
				{name: "unrated normal candidate", ranks: inspectionRanks{probe: inspectionFresh}},
				{name: "suspect normal candidate", ranks: inspectionRanks{live: -1}},
				{name: "valid normal candidate", ranks: inspectionRanks{live: inspectionValid}, wantLive: true},
				{name: "fresh normal candidate", ranks: inspectionRanks{live: inspectionFresh}, wantLive: true},
				{name: "excluded normal candidate", ranks: inspectionRanks{live: inspectionFresh}, excluded: true},
				{name: "saturated normal candidate", ranks: inspectionRanks{live: inspectionFresh}, saturated: true},
				{name: "paid billing probe", ranks: inspectionRanks{live: inspectionFresh}, paid: true},
			} {
				t.Run(tc.name, func(t *testing.T) {
					ctx := t.Context()
					kind := account.QuotaRecoveryKindFree
					if tc.paid {
						kind = account.QuotaRecoveryKindPaid
					}
					now := time.Now().UTC()
					due := now.Add(-time.Minute)
					if err := accounts.SaveQuotaRecovery(ctx, account.QuotaRecovery{
						AccountID: probe, Kind: kind, Status: account.QuotaRecoveryStatusExhausted,
						NextProbeAt: &due, UpdatedAt: now,
					}); err != nil {
						t.Fatal(err)
					}
					limiter := memory.NewConcurrencyLimiter()
					if tc.saturated {
						release, ok, err := limiter.Acquire(ctx, repository.AccountConcurrencyKey(live), 1)
						if err != nil || !ok {
							t.Fatalf("saturate normal candidate: ok=%v err=%v", ok, err)
						}
						defer release()
					}
					selector := NewSelector(accounts, limiter, memory.NewStickyStore(), nil, time.Hour, time.Second, time.Minute, 0)
					session, err := selector.beginSelectionSession(ctx, provider, 0, thinkingRecoveryModel, "", "", nil, true)
					if err != nil {
						t.Fatal(err)
					}
					if len(session.normalCandidates) != 1 || len(session.probeCandidates) != 1 {
						t.Fatalf("expected one normal and one probe, got %v and %v", session.normalCandidates, session.probeCandidates)
					}
					if tc.bound {
						session.stickyKey = stickySessionKey("thread-1")
						if err := selector.sticky.Set(ctx, session.stickyKey, live, now.Add(time.Hour)); err != nil {
							t.Fatal(err)
						}
					}
					if tc.ranks != nil {
						ctx = context.WithValue(ctx, inspectionRanksKey{}, tc.ranks)
					}
					lease, err := session.Acquire(ctx, map[uint64]bool{live: tc.excluded}, true)
					if err != nil {
						t.Fatal(err)
					}
					defer lease.Release()
					state := requireQuotaRecovery(t, ctx, accounts, probe)
					if tc.wantLive {
						if lease.Credential.ID != live || lease.QuotaProbe || state.Status != account.QuotaRecoveryStatusExhausted || state.NextProbeAt == nil || !state.NextProbeAt.Equal(due) {
							t.Fatalf("wanted normal account %d with unclaimed probe, got account %d, probe state %s", live, lease.Credential.ID, state.Status)
						}
					} else if lease.Credential.ID != probe || !lease.QuotaProbe || lease.QuotaProbeKind != kind || state.Status != account.QuotaRecoveryStatusProbing {
						t.Fatalf("wanted %s probe %d, got account %d, probe state %s", kind, probe, lease.Credential.ID, state.Status)
					}
				})
			}
		})
	}
}
