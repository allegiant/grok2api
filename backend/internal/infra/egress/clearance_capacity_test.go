package egress

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	domain "github.com/chenyme/grok2api/backend/internal/domain/egress"
	"github.com/chenyme/grok2api/backend/internal/infra/runtime/memory"
	"github.com/chenyme/grok2api/backend/internal/infra/security"
)

type blockingBrowserSolver struct {
	calls   atomic.Int32
	started chan struct{}
	finish  chan struct{}
}

func (s *blockingBrowserSolver) Solve(ctx context.Context, _ ClearanceConfig, _ string) (clearanceSolution, error) {
	if s.calls.Add(1) == 1 {
		close(s.started)
		select {
		case <-ctx.Done():
			return clearanceSolution{}, ctx.Err()
		case <-s.finish:
		}
	}
	return clearanceSolution{UserAgent: "test-browser"}, nil
}

func TestBrowserRefreshCapacity(t *testing.T) {
	for _, tc := range []struct {
		name string
		peer bool
	}{{"one gateway", false}, {"two gateways sharing the runtime store", true}} {
		t.Run(tc.name, func(t *testing.T) {
			cipher, err := security.NewCipher("AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=")
			if err != nil {
				t.Fatal(err)
			}
			repo := &mutableEgressRepository{node: domain.Node{ID: 7, Name: "console", Scope: domain.ScopeConsole, Enabled: true}}
			solver := &blockingBrowserSolver{started: make(chan struct{}), finish: make(chan struct{})}
			manager := NewManager(repo, cipher)
			other := manager
			if tc.peer {
				other = NewManager(repo, cipher)
				lock := memory.NewLockStore()
				manager.SetClearanceLock(lock)
				other.SetClearanceLock(lock)
			}
			cfg := ClearanceConfig{Mode: "flaresolverr", Timeout: time.Minute, RefreshInterval: time.Hour}
			for _, m := range []*Manager{manager, other} {
				m.solver = solver
				m.UpdateClearanceConfig(cfg)
			}
			first := make(chan error, 1)
			go func() { first <- manager.RefreshClearance(t.Context(), 0) }()
			<-solver.started
			busy := other.RefreshClearance(t.Context(), repo.node.ID)
			// A stale, usable result still serves the request while refresh is busy.
			const cachedKey = "cached-binding"
			other.cacheClearance(cachedKey, clearanceSolution{UserAgent: "cached"}, time.Now().Add(-2*time.Hour),
				other.clearanceVersion, clearanceFingerprint(cfg, ""), clearanceBindingFingerprint(cfg, ""), cfg.RefreshInterval)
			_, ua, cachedErr := other.ensureClearance(t.Context(), repo.node, "", "", "", cachedKey, false)
			other.invalidateClearanceKey(cachedKey, nil)
			_, _, invalidErr := other.ensureClearance(t.Context(), repo.node, "", "", "", cachedKey, false)
			callsWhileBusy := solver.calls.Load()
			writesWhileBusy := repo.updates
			close(solver.finish)
			if err := <-first; err != nil {
				t.Fatal(err)
			}
			if !errors.Is(busy, domain.ErrClearanceBusy) || callsWhileBusy != 1 || writesWhileBusy != 0 {
				t.Fatalf("busy=%v, browser calls=%d, node writes=%d", busy, callsWhileBusy, writesWhileBusy)
			}
			if cachedErr != nil || ua != "cached" || !errors.Is(invalidErr, domain.ErrClearanceBusy) {
				t.Fatalf("cached UA=%q, cached error=%v, invalidated error=%v", ua, cachedErr, invalidErr)
			}
			if err := other.RefreshClearance(t.Context(), repo.node.ID); err != nil || solver.calls.Load() != 2 {
				t.Fatalf("next refresh: %v, calls=%d", err, solver.calls.Load())
			}
		})
	}
}

func TestCanceledBrowserRefreshKeepsCapacityUntilCleanup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const timeout = 10 * time.Second
		manager := NewManager(egressRepositoryTestStub{}, nil)
		solver := &blockingBrowserSolver{started: make(chan struct{}), finish: make(chan struct{})}
		manager.solver = solver
		manager.UpdateClearanceConfig(ClearanceConfig{Mode: "flaresolverr", Timeout: timeout})
		ctx, cancel := context.WithCancel(t.Context())
		first := make(chan error, 1)
		go func() { first <- manager.RefreshClearance(ctx, 0) }()
		<-solver.started
		cancel()
		if err := <-first; !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled refresh: %v", err)
		}
		time.Sleep(timeout)
		if err := manager.RefreshClearance(t.Context(), 0); !errors.Is(err, domain.ErrClearanceBusy) || solver.calls.Load() != 1 {
			t.Fatalf("overlapped abandoned browser: %v, calls=%d", err, solver.calls.Load())
		}
		time.Sleep(clearanceLockGrace)
		synctest.Wait()
		if err := manager.RefreshClearance(t.Context(), 0); err != nil || solver.calls.Load() != 2 {
			t.Fatalf("refresh after cleanup: %v, calls=%d", err, solver.calls.Load())
		}
	})
}

func TestBrowserRefreshBackoffAcrossReplicas(t *testing.T) {
	const timeout = time.Minute
	for _, tc := range []struct {
		name string
		err  error
		hold time.Duration
	}{
		{"rejected before submission", errSolverNotSubmitted, 0},
		{"solver reported failure", errors.New("solver reported failure"), clearanceLockGrace},
		{"lost solver response", errSolverUnconfirmed, timeout + clearanceLockGrace},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				lock := memory.NewLockStore()
				solver := &clearanceSolverStub{err: tc.err}
				start := func() *Manager {
					m := NewManager(egressRepositoryTestStub{}, nil)
					m.solver = solver
					m.SetClearanceLock(lock)
					m.UpdateClearanceConfig(ClearanceConfig{Mode: "flaresolverr", Timeout: timeout})
					return m
				}
				first, peer := start(), start()
				if err := first.RefreshClearance(t.Context(), 0); !errors.Is(err, tc.err) {
					t.Fatalf("first refresh: %v", err)
				}
				solver.err = nil
				if tc.hold > 0 {
					time.Sleep(tc.hold - time.Millisecond)
					if err := peer.RefreshClearance(t.Context(), 0); !errors.Is(err, domain.ErrClearanceBusy) || solver.calls != 1 {
						t.Fatalf("during cleanup: %v, calls=%d", err, solver.calls)
					}
					time.Sleep(time.Millisecond)
					synctest.Wait()
				}
				if err := peer.RefreshClearance(t.Context(), 0); err != nil || solver.calls != 2 {
					t.Fatalf("after cleanup: %v, calls=%d", err, solver.calls)
				}
			})
		})
	}
}

func TestBrowserRefreshBusyPeerDoesNotPollDatabase(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		repo := &mutableEgressRepository{node: domain.Node{ID: 7, Scope: domain.ScopeConsole, Enabled: true}}
		manager := NewManager(repo, nil)
		lock := memory.NewLockStore()
		release, acquired, err := lock.Acquire(t.Context(), "egress-clearance:7", time.Minute)
		if err != nil || !acquired {
			t.Fatalf("peer lock: %v, %v", acquired, err)
		}
		defer release()
		manager.SetClearanceLock(lock)
		manager.UpdateClearanceConfig(ClearanceConfig{Mode: "flaresolverr", Timeout: time.Minute})
		start := time.Now()
		if err := manager.RefreshClearance(t.Context(), 7); !errors.Is(err, domain.ErrClearanceBusy) {
			t.Fatalf("busy peer: %v", err)
		}
		if time.Since(start) != 0 || repo.reads > 2 || repo.updates != 0 {
			t.Fatalf("busy peer took %v, reads=%d, writes=%d", time.Since(start), repo.reads, repo.updates)
		}
	})
}

func TestBrowserRefreshMaintenanceResumesAtBusyBinding(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cipher, err := security.NewCipher("AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=")
		if err != nil {
			t.Fatal(err)
		}
		repo := egressRepositoryTestStub{}
		proxies := []string{"http://one.test:8080", "http://two.test:8080", ""}
		for i, proxy := range proxies[:2] {
			encrypted, err := cipher.Encrypt(proxy)
			if err != nil {
				t.Fatal(err)
			}
			repo.nodes = append(repo.nodes, domain.Node{ID: uint64(i + 1), Scope: domain.ScopeWeb, Enabled: true, EncryptedProxyURL: encrypted})
		}
		manager := NewManager(repo, cipher)
		solver := &clearanceSolverStub{err: errors.New("browser failed")}
		manager.solver = solver
		manager.UpdateClearanceConfig(ClearanceConfig{Mode: "flaresolverr"})
		manager.invalidateClearanceKey("direct", nil)
		for i, proxy := range proxies {
			err := manager.RefreshDueClearances(t.Context(), false)
			if !errors.Is(err, domain.ErrClearanceBusy) || solver.calls != i+1 || solver.proxyURL != proxy {
				t.Fatalf("sweep %d: %v, calls=%d, proxy=%q", i+1, err, solver.calls, solver.proxyURL)
			}
			time.Sleep(clearanceLockGrace)
			synctest.Wait()
		}
	})
}
