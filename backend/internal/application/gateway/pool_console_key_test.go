package gateway

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/infra/config"
	"github.com/chenyme/grok2api/backend/internal/infra/provider"
)

type lookupConsoleAdapter struct {
	inspectionConsoleAdapter
	read    func(context.Context, account.Credential) (string, error)
	forward func(provider.ResponseResourceRequest)
}

func (a lookupConsoleAdapter) LookupInspectionKeyID(ctx context.Context, c account.Credential) (string, error) {
	return a.read(ctx, c)
}

func (a lookupConsoleAdapter) ForwardResponse(ctx context.Context, r provider.ResponseResourceRequest) (*provider.Response, error) {
	if a.forward != nil {
		a.forward(r)
	}
	return a.inspectionConsoleAdapter.ForwardResponse(ctx, r)
}

func setupConsoleLookup(t *testing.T, names ...string) (qualityAttemptFixture, *lookupConsoleAdapter, []account.Credential) {
	t.Helper()
	f := newQualityAttemptFixture(t, scriptedBuildResponse{})
	a := &lookupConsoleAdapter{inspectionConsoleAdapter: inspectionConsoleAdapter{f.adapter}}
	f.service.providers = provider.NewRegistry(a)
	f.service.ConfigureContinuationCheck("cooldown")
	cfg := config.DefaultPoolInspectionConfig()
	cfg.Enabled = true
	f.service.ConfigurePoolInspection(cfg, func() int { return 0 })
	var cs []account.Credential
	for _, name := range names {
		c, _, err := f.accounts.UpsertByIdentity(t.Context(), account.Credential{
			Provider: account.ProviderConsole, Name: name, SourceKey: name, EncryptedAccessToken: "fixture-" + name,
			Enabled: true, AuthStatus: account.AuthStatusActive, MaxConcurrent: 1,
		})
		if err != nil {
			t.Fatal(err)
		}
		cs = append(cs, c)
	}
	return f, a, cs
}

func TestConsoleLookupBeforeInspection(t *testing.T) {
	f, a, cs := setupConsoleLookup(t, "missing", "available")
	ctx, now := t.Context(), time.Now().UTC()
	s := f.service
	var reads atomic.Int32
	a.read = func(_ context.Context, c account.Credential) (string, error) {
		reads.Add(1)
		if c.ID == cs[0].ID {
			return "", nil
		}
		return "existing", nil
	}
	a.forward = func(r provider.ResponseResourceRequest) {
		mat, err := f.accounts.GetCredentialMaterial(ctx, r.Credential.ID, account.ProviderConsole)
		if err != nil || mat.ConsoleAPIKeyID != "existing" || r.Credential.ConsoleAPIKeyID != "existing" || !r.SingleAttempt {
			t.Error("inference started before durable cache or without single-attempt protection")
		}
	}
	run := func(at time.Time, wantReads, attempts int) {
		t.Helper()
		s.inspectPool(ctx, at)
		s.pool.workers.Wait()
		rows, used, _, err := f.accounts.PoolInspections(ctx, at)
		if err != nil || int(reads.Load()) != wantReads || len(a.Attempts()) != attempts || used != attempts {
			t.Fatalf("reads=%d calls=%v used=%d status=%+v err=%v", reads.Load(), a.Attempts(), used, s.PoolInspectionStatus(), err)
		}
		for _, r := range rows {
			if r.AccountID == cs[0].ID && (!r.LastProbe.IsZero() || r.Verdict() != "" || !r.LeaseUntil.IsZero()) {
				t.Errorf("absent key recorded as an answer: %+v", r)
			}
		}
	}
	load := 1
	s.pool.load = func() int { return load }
	run(now, 0, 0)
	load = 0
	run(now, 1, 0)
	run(now.Add(10*time.Second), 1, 0)
	run(now.Add(35*time.Second), 2, 1)
	run(now.Add(2*time.Minute), 2, 1)
	run(now.Add(30*time.Minute), 2, 2)
	if a.Attempts()[0] != cs[1].ID || a.Attempts()[1] != cs[1].ID {
		t.Fatal("wrong account probed")
	}
}

func TestConsoleLookupSerialAndCancelable(t *testing.T) {
	f, a, _ := setupConsoleLookup(t, "first", "second")
	s, now := f.service, time.Now().UTC()
	started := make(chan struct{})
	var calls atomic.Int32
	a.read = func(ctx context.Context, _ account.Credential) (string, error) {
		if calls.Add(1) == 1 {
			close(started)
		}
		<-ctx.Done()
		return "", ctx.Err()
	}
	s.inspectPool(t.Context(), now)
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("no lookup started")
	}
	s.inspectPool(t.Context(), now.Add(time.Minute))
	if count := s.PoolInspectionStatus().Running; count != 1 {
		t.Errorf("in-flight lookup should occupy one shared slot, got %d", count)
	}
	cfg := s.pool.cfg
	cfg.Enabled = false
	s.UpdatePoolInspection(cfg)
	s.pool.workers.Wait()
	rows, used, _, err := f.accounts.PoolInspections(t.Context(), now)
	if err != nil || len(rows) != 1 || !rows[0].LeaseUntil.IsZero() || used != 0 || calls.Load() != 1 || len(a.Attempts()) != 0 {
		t.Fatalf("unexpected work after cancellation: lookups=%d used=%d err=%v", calls.Load(), used, err)
	}
}

type lookupLimit int

func (e lookupLimit) Error() string                     { return "limited" }
func (e lookupLimit) HTTPStatusCode() int               { return int(e) }
func (e lookupLimit) RetryAfterDuration() time.Duration { return 40 * time.Minute }

func TestConsoleLookupFences(t *testing.T) {
	for _, tc := range []string{"402", "429", "failure", "replaced", "concurrent cache", "shared pause", "quota", "busy", "budget"} {
		t.Run(tc, func(t *testing.T) {
			f, a, cs := setupConsoleLookup(t, "candidate")
			s, c, ctx, now := f.service, cs[0], t.Context(), time.Now().UTC()
			var calls atomic.Int32
			a.read = func(ctx context.Context, v account.Credential) (string, error) {
				calls.Add(1)
				switch tc {
				case "402":
					return "", lookupLimit(402)
				case "429":
					return "", lookupLimit(429)
				case "failure":
					return "", errors.New("read failed")
				case "replaced":
					v.EncryptedAccessToken = "previous"
					if ok, err := f.accounts.CacheInspectionConsoleKey(ctx, v, "old"); err != nil || ok {
						t.Error("stale credential write")
					}
					return "", nil
				case "concurrent cache":
					if err := f.accounts.UpdateConsoleAPIKeyID(ctx, v.ID, "interactive"); err != nil {
						t.Error(err)
					}
				}
				return "from-lookup", nil
			}
			want := int32(1)
			switch tc {
			case "shared pause":
				want = 0
				if err := f.accounts.PausePoolInspections(ctx, now.Add(time.Hour)); err != nil {
					t.Fatal(err)
				}
			case "quota":
				want = 0
				if err := f.accounts.SaveQuotaRecovery(ctx, account.QuotaRecovery{AccountID: c.ID, Kind: account.QuotaRecoveryKindFree, Status: account.QuotaRecoveryStatusExhausted}); err != nil {
					t.Fatal(err)
				}
			case "busy":
				want = 0
				s.pool.load = func() int { return 1 }
			case "budget":
				want = 0
				cfg := s.pool.cfg
				cfg.DailyBudget = 0
				s.UpdatePoolInspection(cfg)
			}
			s.inspectPool(ctx, now)
			s.pool.workers.Wait()
			_, used, pause, err := f.accounts.PoolInspections(ctx, now)
			if err != nil || used != 0 || len(a.Attempts()) != 0 || calls.Load() != want {
				t.Fatalf("calls=%d used=%d attempts=%v err=%v", calls.Load(), used, a.Attempts(), err)
			}
			if tc == "429" && pause.Before(now.Add(40*time.Minute)) {
				t.Fatalf("lost shared pause %v", pause)
			}
			if tc == "402" {
				rows, _, _, err := f.accounts.PoolInspections(ctx, now)
				if !pause.IsZero() || err != nil || len(rows) != 1 || rows[0].RetryAt.Before(now.Add(defaultFreeQuotaRecoveryPause)) || !rows[0].LastProbe.IsZero() {
					t.Fatalf("lookup payment must defer only the account: %v rows=%+v err=%v", pause, rows, err)
				}
			}
			m, err := f.accounts.GetCredentialMaterial(ctx, c.ID, c.Provider)
			expected := ""
			if tc == "concurrent cache" {
				expected = "interactive"
			}
			if err != nil || m.ConsoleAPIKeyID != expected {
				t.Fatalf("unexpected key update: %v", err)
			}
		})
	}
}
