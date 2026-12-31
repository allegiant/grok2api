package gateway

import (
	"io"
	"strings"
	"testing"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/infra/provider"
)

func TestConsoleTurnBoundary(t *testing.T) {
	full := toolFollowupBody(3)
	replace := func(old, next string) string { return strings.Replace(full, old, next, 1) }
	for _, tc := range []struct {
		name, input string
		want        bool
	}{
		{"new message", full, true},
		{"attachment and message", replace(`{"role":"user","content":"Did`, `{"role":"user","content":"attachment"},{"role":"user","content":"Did`), true},
		{"active tool", toolHandoffBody(3), false},
		{"unpaired", replace(`"call_id":"id1"`, `"call_id":"other"`), false},
		{"interrupted", replace(`"role":"assistant"`, `"role":"user"`), false},
		{"partial", replace(`"role":"assistant"`, `"role":"assistant","status":"incomplete"`), false},
		{"encrypted", replace(`"input":[`, `"input":[{"type":"reasoning","encrypted_content":"owner"},`), false},
		{"stateful", replace(`"store":false`, `"store":true`), false},
		{"linked", replace(`"store":false`, `"previous_response_id":"prior"`), false},
		{"required tool", replace(`"auto"`, `"required"`), false},
		{"hosted", replace(`"tools":[`, `"tools":[{"type":"web_search"},`), false},
	} {
		if got := inspectQualityRequest([]byte(tc.input), 64).newToolTurn; got != tc.want {
			t.Errorf("%s: got %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestConsoleTurnReservation(t *testing.T) {
	for _, tc := range []struct {
		name                      string
		available, peer, peerRank int
		want                      int
	}{
		{"covers another turn", 90, 100, inspectionFresh, 0},
		{"enough for previous turn", 53, 95, inspectionFresh, 1},
		{"one more average call", 40, 68, inspectionFresh, 1},
		{"insignificant improvement", 53, 56, inspectionFresh, 0},
		{"no quality downgrade", 53, 100, inspectionValid, 0},
		{"unknown balance", 53, 0, inspectionFresh, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			f, ids := newStallRetryFixture(t)
			s := f.service
			s.providers = provider.NewRegistry(f.adapter, meteredConsoleAdapter{budgetConsoleAdapter{inspectionConsoleAdapter{f.adapter}}})
			s.pool.ranks = inspectionRanks{ids[0]: inspectionFresh, ids[1]: tc.peerRank, ids[2]: -1}
			now := time.Now().UTC()
			for i, left := range []int{tc.available + 75, tc.peer, 200} {
				if left == 0 {
					continue
				}
				if err := f.accounts.SaveQuotaWindows(ctx, ids[i], "", now, []account.QuotaWindow{{
					AccountID: ids[i], Mode: "console", Remaining: left, Total: 200, Source: account.QuotaSourceUpstream, SyncedAt: &now,
				}}); err != nil {
					t.Fatal(err)
				}
			}
			key := stickySessionKey(resolveBuildSessionIdentity(f.key.ID, account.ProviderBuild, thinkingRecoveryModel, "", "session", nil).affinityKey)
			if err := s.selector.sticky.Set(ctx, key, ids[0], now.Add(time.Hour)); err != nil {
				t.Fatal(err)
			}
			run := func(body string, cents int64, want int, code string) {
				t.Helper()
				before := len(f.adapter.Attempts())
				r, err := s.CreateResponse(ctx, Input{ClientKey: f.key, PublicModel: "Console/grok-4.7", RequestID: "shared",
					PromptCacheSeed: "session", Streaming: true, Body: []byte(body)})
				if err != nil {
					t.Fatal(err)
				}
				defer r.Body.Close()
				if _, err := io.ReadAll(r.Body); err != nil {
					t.Fatal(err)
				}
				r.Finalize(Usage{Reported: true, OutputTokens: 47, CostInUSDTicks: cents * 100_000_000}, "answer", code)
				if calls := f.adapter.Attempts()[before:]; len(calls) != 1 || calls[0] != ids[want] {
					t.Fatalf("attempts %v, want only %d", calls, ids[want])
				}
				if got := string(f.adapter.requestBodies[before]); got != body {
					t.Fatal("rewrote the client's tool history")
				}
			}
			// Multiple parallel results are one upstream call. A switch is
			// only considered after the client submits its next user message.
			run(toolFollowupBody(296), 23, 0, "")
			run(toolHandoffBody(300), 25, 0, "")
			run(toolHandoffBody(304), 26, 0, "")
			run(`{"store":false,"input":"title","stream":true}`, 1, 0, "")
			if tc.want == 1 {
				run(toolFollowupBody(304), 0, 1, "client_stream_interrupted")
				if id, ok, _ := s.selector.sticky.Get(ctx, key, time.Now()); !ok || id != ids[0] {
					t.Fatalf("interrupted turn changed the binding to %d", id)
				}
			}
			run(toolFollowupBody(304), 21, tc.want, "")
			if id, ok, _ := s.selector.sticky.Get(ctx, key, time.Now()); !ok || id != ids[tc.want] {
				t.Fatalf("unexpected owner %d after delivery", id)
			}
			run(toolHandoffBody(305), 20, tc.want, "")
		})
	}
}

func TestConsoleTurnConcurrentQuotaReload(t *testing.T) {
	ctx := t.Context()
	f, ids := newStallRetryFixture(t)
	s := f.service.selector
	now := time.Now().UTC()
	id := ids[0]
	if err := f.accounts.SaveQuotaWindows(ctx, id, "", now, []account.QuotaWindow{{
		AccountID: id, Mode: "console", Remaining: 45, Total: 100, Source: account.QuotaSourceUpstream, SyncedAt: &now,
	}}); err != nil {
		t.Fatal(err)
	}
	if err := s.sticky.Set(ctx, stickySessionKey("active"), id, now.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	open := func() *selectionSession {
		t.Helper()
		session, err := s.beginSelectionSession(ctx, account.ProviderConsole, 0, thinkingRecoveryModel, "console", "active", nil, false)
		if err != nil {
			t.Fatal(err)
		}
		return session
	}
	// Interleave a cache refill between the durable charge and publishing
	// its delta. The new base already reflects that charge.
	if ok, err := f.service.accounts.DecrementQuota(ctx, id, "console", 23); err != nil || !ok {
		t.Fatal("charge failed", err)
	}
	snapshot := open()
	s.ConsumeQuota(account.ProviderConsole, id, "console", 23)
	next := open()
	c, ok := routingCandidateByID(next.values, next.normalCandidates, id)
	if !ok || next.consoleRemaining(c, now) != 22 {
		t.Fatal("the same 23 cents were subtracted twice, losing the active account")
	}
	before, _ := routingCandidateByID(snapshot.values, snapshot.normalCandidates, id)
	if snapshot.consoleRemaining(before, now) != 22 {
		t.Fatal("mutated a previous request's routing snapshot")
	}
	if ok, err := f.service.accounts.DecrementQuota(ctx, id, "console", 22); err != nil || !ok {
		t.Fatal("final charge failed", err)
	}
	s.ConsumeQuota(account.ProviderConsole, id, "console", 22)
	depleted := open()
	if _, ok := routingCandidateByID(depleted.values, depleted.normalCandidates, id); ok {
		t.Fatal("reused an exhausted account")
	}
}

func TestConsoleTurnHandoffAcrossTwoRequests(t *testing.T) {
	ctx := t.Context()
	f, ids := newStallRetryFixture(t)
	s := f.service
	s.providers = provider.NewRegistry(f.adapter, meteredConsoleAdapter{budgetConsoleAdapter{inspectionConsoleAdapter{f.adapter}}})
	s.pool.ranks = inspectionRanks{ids[0]: inspectionFresh, ids[1]: inspectionFresh, ids[2]: inspectionFresh}
	now := time.Now().UTC()
	for i, left := range []int{70, 100, 100} {
		if err := f.accounts.SaveQuotaWindows(ctx, ids[i], "", now, []account.QuotaWindow{{
			AccountID: ids[i], Mode: "console", Remaining: left, Total: 100, Source: account.QuotaSourceUpstream, SyncedAt: &now,
		}}); err != nil {
			t.Fatal(err)
		}
	}
	key := stickySessionKey(resolveBuildSessionIdentity(f.key.ID, account.ProviderBuild, thinkingRecoveryModel, "", "main", nil).affinityKey)
	if err := s.selector.sticky.Set(ctx, key, ids[0], now.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	// The first task costs more than a full window. The second fits on
	// a fresh peer, but would run out halfway through on the old binding.
	for i, step := range []struct {
		body  string
		ticks int64
		want  int
	}{
		{toolFollowupBody(286), 2113800000, 0},
		{toolHandoffBody(289), 2369600000, 0},
		{toolHandoffBody(292), 2632800000, 0},
		{toolHandoffBody(295), 2279040000, 1},
		{toolHandoffBody(296), 2129920000, 1},
		{toolFollowupBody(296), 2324000000, 2},
		{toolHandoffBody(300), 2429160000, 2},
		{toolHandoffBody(304), 2251040000, 2},
		{toolHandoffBody(305), 2161440000, 2},
	} {
		r, err := s.CreateResponse(ctx, Input{ClientKey: f.key, PublicModel: thinkingRecoveryModel, RequestID: "shared",
			PromptCacheSeed: "main", Streaming: true, Body: []byte(step.body)})
		if err != nil {
			t.Fatal(err)
		}
		_, err = io.ReadAll(r.Body)
		r.Finalize(Usage{Reported: true, CostInUSDTicks: step.ticks, OutputTokens: 47}, "completed", "")
		r.Body.Close()
		if err != nil {
			t.Fatal(err)
		}
		if got := f.adapter.Attempts(); len(got) != i+1 || got[i] != ids[step.want] {
			t.Fatalf("step %d: attempts %v, want account %d", i, got, ids[step.want])
		}
	}
}
