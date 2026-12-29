package gateway

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/infra/config"
	"github.com/chenyme/grok2api/backend/internal/infra/provider"
)

type blockedInspectionAdapter struct {
	*scriptedBuildAdapter
	started chan uint64
	release chan struct{}
}

func (a *blockedInspectionAdapter) ForwardResponse(ctx context.Context, req provider.ResponseResourceRequest) (*provider.Response, error) {
	a.started <- req.Credential.ID
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-a.release:
		return &provider.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(continuationSSE("review", continuationText, 123)))}, nil
	}
}

func TestPoolInspectionLendsRecoverySlots(t *testing.T) {
	f := newQualityAttemptFixture(t, make([]scriptedBuildResponse, 10)...)
	s := f.service
	s.ConfigureContinuationCheck("cooldown")
	cfg := config.DefaultPoolInspectionConfig()
	cfg.Enabled = true
	cfg.DailyBudget = 1
	load := 0
	s.ConfigurePoolInspection(cfg, func() int { return load })
	now := time.Now().UTC()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	for _, cred := range f.credentials[:8] {
		h := account.ContinuationRecovery{AccountID: cred.ID, Provider: cred.Provider, UpstreamModel: thinkingRecoveryModel, NextProbeAt: now.Add(-time.Minute)}
		if ok, err := f.accounts.StartContinuationRecovery(ctx, h); !ok || err != nil {
			t.Fatal(err)
		}
	}
	a := &blockedInspectionAdapter{f.adapter, make(chan uint64, 16), make(chan struct{})}
	s.providers = provider.NewRegistry(a)
	base := make(chan bool, 1)
	go func() { base <- s.recoverContinuation(ctx, now) }()
	seen := map[uint64]bool{}
	waitStart := func(n int) {
		t.Helper()
		for range n {
			select {
			case id := <-a.started:
				if seen[id] {
					t.Fatalf("duplicate %d", id)
				}
				seen[id] = true
			case <-time.After(3 * time.Second):
				t.Fatalf("missing work: %+v", s.PoolInspectionStatus())
			}
		}
	}
	waitStart(1)
	s.inspectPool(ctx, now)
	waitStart(5)
	st := s.PoolInspectionStatus()
	if st.RecoveryDue == nil || *st.RecoveryDue != 7 || st.RecoveryRunning != 5 || st.Running != 1 || st.Concurrency != 1 || st.Used != 1 {
		t.Fatalf("did not preserve the independent slot and one active probe: %+v", st)
	}
	s.inspectPool(ctx, now)
	if st = s.PoolInspectionStatus(); st.Reason != "budget" || st.RecoveryRunning != 5 || st.Running != 1 {
		t.Fatalf("overbooked: %+v", st)
	}
	close(a.release)
	s.pool.workers.Wait()
	if !<-base {
		t.Fatal("independent worker did not finish")
	}
	load = cfg.HighLoad
	s.inspectPool(ctx, now)
	if s.PoolInspectionStatus().Reason != "busy" {
		t.Fatal("unexpected work at high load")
	}
	load = cfg.LowLoad
	s.inspectPool(ctx, now)
	s.pool.workers.Wait()
	waitStart(2)
	pending, err := f.accounts.PendingContinuationRecoveries(ctx, thinkingRecoveryModel, now)
	if err != nil || pending != 1 {
		t.Fatalf("low load should lend two slots, pending=%d err=%v", pending, err)
	}
	_, used, _, err := f.accounts.PoolInspections(ctx, now)
	if err != nil || used != 1 {
		t.Fatalf("recovery consumed budget: used=%d err=%v", used, err)
	}
	cfg.Enabled = false
	s.UpdatePoolInspection(cfg)
	s.inspectPool(ctx, now)
	s.pool.workers.Wait()
	if !s.recoverContinuation(ctx, now) {
		t.Fatal("independent recovery must still work after disabling inspections")
	}
}

func TestPoolInspectionRecoveryRateLimit(t *testing.T) {
	f := newQualityAttemptFixture(t, scriptedBuildResponse{status: 429, header: http.Header{"Retry-After": {"2400"}}}, scriptedBuildResponse{status: 200})
	s := f.service
	s.ConfigureContinuationCheck("cooldown")
	cfg := config.DefaultPoolInspectionConfig()
	cfg.Enabled = true
	s.ConfigurePoolInspection(cfg, func() int { return 0 })
	ctx := t.Context()
	now := time.Now().UTC()
	for _, cred := range f.credentials {
		if ok, err := f.accounts.StartContinuationRecovery(ctx, account.ContinuationRecovery{AccountID: cred.ID, Provider: cred.Provider, UpstreamModel: thinkingRecoveryModel, NextProbeAt: now.Add(-time.Minute)}); !ok || err != nil {
			t.Fatal(err)
		}
	}
	if !s.recoverContinuationSlot(ctx, now, 5) {
		t.Fatal("expected shared recovery")
	}
	_, used, pause, err := f.accounts.PoolInspections(ctx, now)
	if err != nil || used != 0 || pause.Before(now.Add(40*time.Minute)) {
		t.Fatalf("pause %v used %d err %v", pause, used, err)
	}
	if n, err := f.accounts.PendingContinuationRecoveries(ctx, thinkingRecoveryModel, pause.Add(time.Minute)); err != nil || n != 1 {
		t.Fatalf("limited account should still be deferred at restart: %d %v", n, err)
	}
	if s.recoverContinuation(ctx, now) {
		t.Fatal("dedicated worker ignored local pause")
	}
	s.ConfigurePoolInspection(cfg, func() int { return 0 })
	if s.recoverContinuation(ctx, now) || s.recoverContinuation(ctx, pause) {
		t.Fatal("dedicated worker ignored shared pause or restart window before first scan")
	}
	s.inspectPool(ctx, now)
	s.pool.workers.Wait()
	if s.PoolInspectionStatus().Reason != "paused" || len(f.adapter.Attempts()) != 1 {
		t.Fatal("paused worker borrowed another slot")
	}
	if !s.recoverContinuation(ctx, pause.Add(account.InspectionResumeWindow)) {
		t.Fatal("dedicated worker did not resume")
	}
}

func TestRecoveryPaymentRequiredBackoff(t *testing.T) {
	for _, tc := range []struct {
		name       string
		status     int
		body       string
		retryAfter string
		delay      time.Duration
	}{
		{"HTTP", 402, "", "", 24 * time.Hour},
		{"long Retry-After", 402, "", "108000", 30 * time.Hour},
		{"stream", 200, "data: {\"type\":\"response.failed\",\"response\":{\"error\":{\"code\":\"insufficient_quota\"}}}\n\n", "", 24 * time.Hour},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newQualityAttemptFixture(t, scriptedBuildResponse{status: tc.status, body: tc.body, header: http.Header{"Retry-After": {tc.retryAfter}}})
			s := f.service
			s.ConfigureContinuationCheck("cooldown")
			cfg := config.DefaultPoolInspectionConfig()
			cfg.Enabled = true
			s.ConfigurePoolInspection(cfg, func() int { return 0 })
			ctx, now := t.Context(), time.Now().UTC()
			c := f.credentials[0]
			if ok, err := f.accounts.StartContinuationRecovery(ctx, account.ContinuationRecovery{
				AccountID: c.ID, Provider: c.Provider, UpstreamModel: thinkingRecoveryModel, NextProbeAt: now.Add(-time.Minute),
			}); err != nil || !ok {
				t.Fatal("start", err)
			}
			if !s.recoverContinuationSlot(ctx, now, 5) {
				t.Fatal("missing recovery attempt")
			}
			_, used, pause, err := f.accounts.PoolInspections(ctx, now)
			if err != nil || used != 0 || !pause.IsZero() || s.PoolInspectionStatus().PausedUntil != nil {
				t.Fatalf("global pause %v used %d err %v", pause, used, err)
			}
			if n, err := f.accounts.PendingContinuationRecoveries(ctx, thinkingRecoveryModel, now.Add(tc.delay-time.Minute)); err != nil || n != 0 {
				t.Fatalf("402 account already due: %d %v", n, err)
			}
			at := now.Add(tc.delay + time.Minute)
			h, ok, err := f.accounts.ClaimContinuationRecovery(ctx, thinkingRecoveryModel, at, at.Add(time.Minute))
			if err != nil || !ok || h.Failures != 1 || h.AccountID != c.ID || len(f.adapter.Attempts()) != 1 {
				t.Fatalf("payment rejection changed grade or repeated: %+v %v", h, err)
			}
		})
	}
}

func TestPoolInspectionRestartWithNoFreshPass(t *testing.T) {
	ctx := t.Context()
	now := time.Now().UTC()
	wrong := scriptedBuildResponse{status: 200, body: continuationSSE("wrong", continuationText, 0)}
	f := newQualityAttemptFixture(t, wrong, wrong, wrong)
	s := f.service
	s.providers = provider.NewRegistry(f.adapter, inspectionConsoleAdapter{f.adapter})
	s.ConfigureContinuationCheck("cooldown")
	cfg := config.DefaultPoolInspectionConfig()
	cfg.Enabled = true
	s.ConfigurePoolInspection(cfg, func() int { return 0 })
	c, _, err := f.accounts.UpsertByIdentity(ctx, account.Credential{
		Provider: account.ProviderConsole, Name: "stale", SourceKey: "stale", ConsoleAPIKeyID: "key",
		EncryptedAccessToken: "fixture", Enabled: true, AuthStatus: account.AuthStatusActive, MaxConcurrent: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	f.adapter.responses[c.ID] = []scriptedBuildResponse{wrong}
	if err := f.accounts.RecordPoolInspectionPass(ctx, c.ID, c.Provider, now.Add(-18*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if ok, err := f.accounts.StartContinuationRecovery(ctx, account.ContinuationRecovery{
		AccountID: f.credentials[0].ID, Provider: account.ProviderBuild, UpstreamModel: thinkingRecoveryModel, NextProbeAt: now,
	}); !ok || err != nil {
		t.Fatal(err)
	}
	if err := f.accounts.PausePoolInspections(ctx, now); err != nil {
		t.Fatal(err)
	}
	s.inspectPool(ctx, now)
	s.pool.workers.Wait()
	st := s.PoolInspectionStatus()
	if a := f.adapter.Attempts(); len(a) != 1 || a[0] != c.ID || st.Concurrency != 1 || st.Used != 1 || st.Fresh != 0 || st.TestUnavailable != 1 || st.TestAvailable != 1 {
		t.Fatalf("unexpected restart: %+v attempts=%v", st, a)
	}
	short, _ := inventoryProbeWithRows(42, 48)
	rows, used, _, err := f.accounts.PoolInspections(ctx, now)
	if err != nil || used != 1 || len(f.adapter.requestBodies[0]) < 5*len(short) || len(rows) != 1 || rows[0].Failures != 1 {
		t.Fatalf("missing long recheck: %v used=%d err=%v", rows, used, err)
	}
	if n, err := f.accounts.PendingContinuationRecoveries(ctx, thinkingRecoveryModel, now.Add(2*time.Hour)); err != nil || n != 1 {
		t.Fatalf("a first wrong sample must not create a hold: %d %v", n, err)
	}
}
