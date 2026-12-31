package gateway

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/infra/config"
	"github.com/chenyme/grok2api/backend/internal/infra/provider"
)

func TestPoolInspectionPlan(t *testing.T) {
	now := time.Now().UTC()
	c := config.DefaultPoolInspectionConfig()
	c.Enabled = true
	var cs []account.PoolInspection
	for i := 1; i <= 2062; i++ {
		p := account.ProviderBuild
		if i > 1187 {
			p = account.ProviderConsole
		}
		cs = append(cs, account.PoolInspection{AccountID: uint64(i), Provider: p})
	}
	st := PoolInspectionStatus{}
	due, _ := inspectionPlan(c, now, cs, nil, nil, &st, false)
	if st.Target != 619 || st.Due != 2062 || st.Unknown != 2062 || st.Eligible != 2062 {
		t.Fatalf("pool: %+v", st)
	}
	seen := map[uint64]bool{}
	for i, v := range due {
		if seen[v.AccountID] || i < 1750 && (i%2 == 0) != (v.Provider == account.ProviderBuild) {
			t.Fatalf("unfair or duplicate at %d", i)
		}
		seen[v.AccountID] = true
	}
	for _, tc := range []struct{ load, healthy, cap int }{{0, 0, 5}, {1, 0, 3}, {3, 200, 3}, {4, 200, 1}, {10, 0, 0}, {0, 619, 3}, {0, 1031, 1}} {
		if got := inspectionCapacity(c, tc.load, tc.healthy, len(cs)); got != tc.cap {
			t.Errorf("capacity: %+v got %d", tc, got)
		}
	}
	rs := append([]account.PoolInspection{}, cs[:6]...)
	for i, hours := range []int{23, 25, 25, 1, 2, 49} {
		rs[i].LastProbe = now.Add(-time.Duration(hours) * time.Hour)
		rs[i].LastPass = rs[i].LastProbe
		rs[i].Passes = 1
	}
	rs[1].Passes, rs[5].Passes = 2, 2
	rs[3].Failures, rs[4].Failures = 1, 1
	rs[5].LeaseUntil = now.Add(time.Minute)
	st = PoolInspectionStatus{}
	due, ranks := inspectionPlan(c, now, cs[:8], rs, map[uint64]time.Time{7: now.Add(time.Hour)}, &st, false)
	if st.Excellent != 1 || st.Healthy != 2 || st.Suspect != 2 || st.Unknown != 4 || len(due) != 3 ||
		due[0].AccountID != 5 || due[1].AccountID != 8 || due[2].AccountID != 3 ||
		ranks[2] != 1 || ranks[3] != 0 || ranks[4] != -1 {
		t.Fatalf("classification: %+v due=%v ranks=%v", st, due, ranks)
	}
}

func checkInventory(raw []byte, want map[string]inventoryAnswer) (probeOutcome, Usage, bool) {
	return scanGeneratedInventory(raw, nil, want, &continuationSample{}, 25000)
}

func TestPoolInspectionShortInventory(t *testing.T) {
	body, want := inventoryProbeWithRows(54321, 48)
	full, _ := inventoryProbe(54321)
	if len(body)*5 >= len(full) || len(want) != 3 {
		t.Fatal("expected shorter three-tool continuation")
	}
	var calls []string
	for name, answer := range want {
		args, _ := json.Marshal(answer)
		calls = append(calls, fmt.Sprintf(`{"type":"function_call","call_id":%q,"name":%q,"arguments":%q}`, name, name, string(args)))
	}
	raw := []byte(strings.Replace(continuationSSE("test", strings.Join(calls, ","), 0), "32200", "3200", 1))
	if result, _, _ := scanGeneratedInventory(raw, body, want, &continuationSample{}, 1000); result != probePassed {
		t.Fatalf("short correct: %s", result)
	}
	if result, _, _ := checkInventory(raw, want); result != probeInconclusive {
		t.Fatalf("weakened full probe: %s", result)
	}
	for _, raw := range []string{strings.Replace(string(raw), "3200", "999", 1), strings.Replace(string(raw), "grok-4.7", "grok-4.6", 1), string(raw) + "data: bad\n", strings.Replace(string(raw), "response.completed", "response.failed", 1)} {
		if result, _, _ := scanGeneratedInventory([]byte(raw), body, want, &continuationSample{}, 1000); result != probeInconclusive {
			t.Errorf("unsafe short grade: %s", result)
		}
	}
}

type inspectionConsoleAdapter struct{ *scriptedBuildAdapter }

func (a inspectionConsoleAdapter) Provider() account.Provider { return account.ProviderConsole }
func (a inspectionConsoleAdapter) Definition() provider.Definition {
	return statelessConsoleAdapter{}.Definition()
}

func TestPoolInspectionSkipsBusyAccountsWithSpareCapacity(t *testing.T) {
	ctx := t.Context()
	f := newQualityAttemptFixture(t, scriptedBuildResponse{status: 200})
	build := f.credentials[0]
	build.MaxConcurrent = 8
	if _, err := f.accounts.Update(ctx, build); err != nil {
		t.Fatal(err)
	}
	console, _, err := f.accounts.UpsertByIdentity(ctx, account.Credential{
		Provider: account.ProviderConsole, Name: "busy", SourceKey: "busy", ConsoleAPIKeyID: "key",
		EncryptedAccessToken: "fixture", Enabled: true, AuthStatus: account.AuthStatusActive, MaxConcurrent: 8,
	})
	if err != nil {
		t.Fatal(err)
	}
	f.adapter.responses[console.ID] = []scriptedBuildResponse{{status: 200}}
	s := f.service
	s.providers = provider.NewRegistry(f.adapter, inspectionConsoleAdapter{f.adapter})
	s.ConfigureContinuationCheck("cooldown")
	cfg := config.DefaultPoolInspectionConfig()
	cfg.Enabled = true
	s.ConfigurePoolInspection(cfg, func() int { return 0 })
	var leases []*accountLease
	for _, c := range []account.Credential{build, console} {
		quota := s.providers.QuotaMode(c.Provider, thinkingRecoveryModel)
		lease, err := s.selector.AcquirePinned(ctx, c.Provider, c.ID, 0, thinkingRecoveryModel, quota, true)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(lease.Release)
		leases = append(leases, lease)
		// A second real request must still be able to use the spare slots.
		second, err := s.selector.AcquirePinned(ctx, c.Provider, c.ID, 0, thinkingRecoveryModel, quota, true)
		if err != nil {
			t.Fatal(err)
		}
		second.Release()
	}
	now := time.Now().UTC()
	s.inspectPool(ctx, now)
	s.pool.workers.Wait()
	rows, used, _, err := f.accounts.PoolInspections(ctx, now)
	if err != nil || used != 0 || len(rows) != 0 || len(f.adapter.Attempts()) != 0 {
		t.Fatalf("probed active accounts: calls=%v used=%d rows=%d err=%v", f.adapter.Attempts(), used, len(rows), err)
	}
	for _, lease := range leases {
		lease.Release()
	}
	s.inspectPool(ctx, now.Add(2*time.Minute))
	s.pool.workers.Wait()
	if got := f.adapter.Attempts(); len(got) != 2 || got[0] == got[1] {
		t.Fatalf("expected both accounts to be inspected once idle, got %v", got)
	}
}

func TestPoolInspectionBothProviders(t *testing.T) {
	for _, mode := range []string{"verify", "cooldown"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			wrong := scriptedBuildResponse{status: 200, body: strings.Replace(continuationSSE("wrong", continuationText, 12), "32200", "3550", 1)}
			long := scriptedBuildResponse{status: 200, body: continuationSSE("wrong2", continuationText, 0)}
			f := newQualityAttemptFixture(t, wrong)
			build := f.credentials[0]
			build.ExpiresAt = time.Now().Add(12 * time.Hour)
			if _, _, err := f.accounts.UpsertByIdentity(ctx, build); err != nil {
				t.Fatal(err)
			}
			console, _, err := f.accounts.UpsertByIdentity(ctx, account.Credential{Provider: account.ProviderConsole, Name: "pool-console", SourceKey: "pool-console", ConsoleAPIKeyID: "key", EncryptedAccessToken: "fixture", Enabled: true, AuthStatus: account.AuthStatusActive, MaxConcurrent: 1})
			if err != nil {
				t.Fatal(err)
			}
			f.adapter.responses[console.ID] = []scriptedBuildResponse{wrong, long}
			if _, _, err := f.accounts.UpsertByIdentity(ctx, account.Credential{Provider: account.ProviderConsole, Name: "no-key", SourceKey: "no-key", EncryptedAccessToken: "no-key", Enabled: true, AuthStatus: account.AuthStatusActive}); err != nil {
				t.Fatal(err)
			}
			f.adapter.responses[f.credentials[0].ID] = []scriptedBuildResponse{wrong, long}
			s := f.service
			s.providers = provider.NewRegistry(f.adapter, inspectionConsoleAdapter{f.adapter})
			s.ConfigureContinuationCheck(mode)
			cfg := config.DefaultPoolInspectionConfig()
			load := 0
			s.ConfigurePoolInspection(cfg, func() int { return load })
			now := time.Now().UTC()
			s.inspectPool(ctx, now)
			if s.PoolInspectionStatus().Reason != "disabled" {
				t.Fatal("disabled inspector ran")
			}
			cfg.Enabled = true
			s.UpdatePoolInspection(cfg)
			load = cfg.HighLoad
			s.inspectPool(ctx, now)
			if s.PoolInspectionStatus().Reason != "busy" || len(f.adapter.Attempts()) > 0 {
				t.Fatal("high load ran")
			}
			load = 0
			s.inspectPool(ctx, now)
			s.pool.workers.Wait()
			rows, used, _, err := f.accounts.PoolInspections(ctx, now)
			if err != nil || used != 2 || s.PoolInspectionStatus().Eligible != 2 || len(rows) != 2 || rows[0].Failures != 1 || rows[1].Failures != 1 {
				t.Fatalf("first: %+v rows=%v used=%d attempts=%v err=%v", s.PoolInspectionStatus(), rows, used, f.adapter.Attempts(), err)
			}
			s.inspectPool(ctx, now.Add(time.Hour))
			s.pool.workers.Wait()
			if s.PoolInspectionStatus().Suspect != 2 || len(f.adapter.Attempts()) != 2 {
				t.Fatal("unexpected cooldown or early retry")
			}
			s.inspectPool(ctx, now.Add(3*time.Hour))
			s.pool.workers.Wait()
			if len(f.adapter.Attempts()) != 4 || len(f.adapter.requestBodies[2]) <= 5*len(f.adapter.requestBodies[0]) {
				t.Fatal("missing long confirmation")
			}
			for _, r := range rows {
				l, err := s.selector.AcquirePinned(ctx, r.Provider, r.AccountID, 0, thinkingRecoveryModel, "", true)
				if l != nil {
					l.Release()
				}
				if (err != nil) != (mode == "cooldown") {
					t.Errorf("%v expected only cooldown to block: %v", r.Provider, err)
				}
			}
		})
	}
}

func TestInspectionLimitEventVariants(t *testing.T) {
	for _, tc := range []struct {
		event string
		want  probeOutcome
	}{
		{`{"type":"error","code":402}`, probeRecoveryPayment},
		{`{"type":"error","error":{"code":429}}`, probeRecoveryLimited},
		{`{"type":"response.failed","response":{"status":"failed","error":{"status_code":"402"}}}`, probeRecoveryPayment},
		{`{"type":"response.failed","status_code":429}`, probeRecoveryLimited},
		{`{"type":"error","status":"failed","error":{"code":"insufficient_quota"}}`, probeRecoveryPayment},
		{`{"type":"response.output_text.delta","delta":"error 402","code":"429"}`, ""},
		{`{"type":"error","error":{"message":"402","code":"unknown_error"}}`, ""},
		{`{"type":"error","error":{"code":{"value":402}}}`, ""},
	} {
		if got := inspectionStreamLimit([]byte("data: "+tc.event+"\n\n"), nil).outcome(); got != tc.want {
			t.Errorf("event %s: got %q, want %q", tc.event, got, tc.want)
		}
	}
}

func TestInspectionMixedLimitsKeepBothDeadlines(t *testing.T) {
	now := time.Now().UTC()
	raw := []byte("data: {\"type\":\"error\",\"code\":\"payment_required\"}\n\ndata: {\"type\":\"error\",\"code\":\"rate_limit_exceeded\"}\n\n")
	limits := inspectionStreamLimit(raw, http.Header{"Retry-After": {"1800"}})
	if limits.outcome() != probeRecoveryPayment || limits.paymentUntil.Before(now.Add(24*time.Hour)) ||
		limits.pauseUntil.Before(now.Add(30*time.Minute)) || limits.pauseUntil.After(now.Add(31*time.Minute)) {
		t.Fatalf("payment and rate-limit delays must be independent: %+v", limits)
	}
}

func TestPoolInspectionRateLimitAndBudget(t *testing.T) {
	for _, code := range []int{429, 200} {
		t.Run(fmt.Sprint(code), func(t *testing.T) {
			f := newQualityAttemptFixture(t, scriptedBuildResponse{status: code, header: http.Header{"Retry-After": {"1800"}}, body: `data: {"type":"response.failed","response":{"error":{"code":"rate_limit_exceeded"}}}`}, scriptedBuildResponse{status: 200})
			s := f.service
			s.ConfigureContinuationCheck("cooldown")
			cfg := config.DefaultPoolInspectionConfig()
			cfg.IdleConcurrency, cfg.LowConcurrency, cfg.Enabled = 1, 1, true
			s.ConfigurePoolInspection(cfg, func() int { return 0 })
			now := time.Now().UTC()
			s.inspectPool(t.Context(), now)
			s.pool.workers.Wait()
			rows, used, pause, err := f.accounts.PoolInspections(t.Context(), now)
			delay := 15 * time.Minute
			if code != 200 {
				delay = 30 * time.Minute
			}
			if err != nil || used != 1 || len(rows) != 1 || rows[0].Failures != 0 || pause.Before(now.Add(delay)) {
				t.Fatalf("pause: %v %v %v %v", rows, used, pause, err)
			}
			s.ConfigurePoolInspection(cfg, func() int { return 0 })
			s.inspectPool(t.Context(), now.Add(time.Minute))
			if s.PoolInspectionStatus().Reason != "paused" || len(f.adapter.Attempts()) != 1 {
				t.Fatal("pause not persisted")
			}
			cfg.DailyBudget = 1
			s.UpdatePoolInspection(cfg)
			s.inspectPool(t.Context(), pause.Add(time.Second))
			s.pool.workers.Wait()
			if pause.UTC().Day() == now.Day() && (s.PoolInspectionStatus().Reason != "budget" || len(f.adapter.Attempts()) != 1) {
				t.Fatal("budget exceeded")
			}
		})
	}
}

func TestInspectionPaymentIsAccountScopedAcrossRestart(t *testing.T) {
	for _, code := range []int{402, 200} {
		t.Run(fmt.Sprint(code), func(t *testing.T) {
			f := newQualityAttemptFixture(t, scriptedBuildResponse{
				status: code, header: http.Header{"Retry-After": {"90000"}},
				body: "data: {\"type\":\"error\",\"code\":\"payment_required\"}\n\n",
			}, scriptedBuildResponse{status: 200})
			s := f.service
			s.ConfigureContinuationCheck("cooldown")
			cfg := config.DefaultPoolInspectionConfig()
			cfg.IdleConcurrency, cfg.LowConcurrency, cfg.Enabled = 1, 1, true
			s.ConfigurePoolInspection(cfg, func() int { return 0 })
			ctx, now := t.Context(), time.Now().UTC()
			s.inspectPool(ctx, now)
			s.pool.workers.Wait()
			rows, used, pause, err := f.accounts.PoolInspections(ctx, now)
			if err != nil || used != 1 || !pause.IsZero() || len(rows) != 1 || rows[0].Failures != 0 || rows[0].RetryAt.Before(now.Add(25*time.Hour)) {
				t.Fatalf("payment: %+v used=%d pause=%v err=%v", rows, used, pause, err)
			}
			stale := rows[0]
			stale.RetryAt = time.Time{}
			if ok, err := f.accounts.ClaimPoolInspection(ctx, stale, now.Add(time.Hour), now.Add(2*time.Hour), 10, 1); ok || err != nil {
				t.Fatalf("stale view reclaimed depleted account: %v %v", ok, err)
			}
			s.ConfigurePoolInspection(cfg, func() int { return 0 })
			s.inspectPool(ctx, now.Add(time.Minute))
			s.pool.workers.Wait()
			if ids := f.adapter.Attempts(); len(ids) != 2 || ids[0] == ids[1] {
				t.Fatalf("another account should run while depleted account backs off: %v", ids)
			}
		})
	}
}

func TestPoolInspectionRanking(t *testing.T) {
	f := newQualityAttemptFixture(t, scriptedBuildResponse{}, scriptedBuildResponse{})
	s := f.service
	s.ConfigureContinuationCheck("cooldown")
	cfg := config.DefaultPoolInspectionConfig()
	cfg.Enabled = true
	s.ConfigurePoolInspection(cfg, func() int { return 0 })
	now := time.Now().UTC()
	s.pool.status.UpdatedAt = &now
	cs := []account.RoutingCandidate{{Credential: f.credentials[0]}, {Credential: f.credentials[1]}}
	cs[0].Credential.Priority = cs[1].Credential.Priority
	s.pool.ranks = inspectionRanks{cs[0].Credential.ID: -1, cs[1].Credential.ID: 1}
	for _, mode := range []string{"cooldown", "verify", "disabled"} {
		s.pool.status.Mode = mode
		plan, err := s.selector.planCandidates(s.pool.rankTools(t.Context()), cs, now, nil)
		if err != nil {
			t.Fatal(err)
		}
		first, ok := plan.Next()
		if !ok || (first.Credential.ID == cs[1].Credential.ID) != (mode == "cooldown") {
			t.Fatalf("incorrect ranking in %s", mode)
		}
		if _, ok := plan.Next(); !ok {
			t.Fatal("lost fallback")
		}
	}
}
