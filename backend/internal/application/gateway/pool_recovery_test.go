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
	s.ConfigurePoolInspection(cfg, func() int { return 0 })
	s.inspectPool(ctx, now)
	s.pool.workers.Wait()
	if s.PoolInspectionStatus().Reason != "paused" || len(f.adapter.Attempts()) != 1 {
		t.Fatal("paused worker borrowed another slot")
	}
}
