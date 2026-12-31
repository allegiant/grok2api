package gateway

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/domain/audit"
	"github.com/chenyme/grok2api/backend/internal/infra/persistence/relational"
	"github.com/chenyme/grok2api/backend/internal/infra/provider"
	"github.com/chenyme/grok2api/backend/internal/repository"
)

func TestConsoleToolBudgetOrdering(t *testing.T) {
	f := newQualityAttemptFixture(t, scriptedBuildResponse{})
	s := &selectionSession{selector: f.service.selector, provider: account.ProviderConsole, upstreamModel: thinkingRecoveryModel}
	for i, cents := range []int{9, 94, 98} {
		s.values = append(s.values, account.RoutingCandidate{
			Credential:  account.Credential{ID: uint64(i + 1), Provider: s.provider},
			QuotaWindow: &account.QuotaWindow{Mode: "console", Remaining: cents, Total: 100, Source: account.QuotaSourceUpstream},
		})
	}
	pick := func(long bool, ranks inspectionRanks, want uint64) {
		t.Helper()
		ctx := context.WithValue(t.Context(), inspectionRanksKey{}, ranks)
		plan, err := s.selector.planCandidateIndexes(s.toolPlanContext(ctx, long), s.values, nil, time.Now(), nil)
		if err != nil {
			t.Fatal(err)
		}
		got, ok := plan.Next()
		if !ok || got.Credential.ID != want {
			t.Fatalf("got %d, want %d", got.Credential.ID, want)
		}
	}
	pick(false, nil, 1)
	pick(true, nil, 3)
	s.quotaConsumed = map[accountQuotaConsumptionKey]int{{accountID: 3, mode: "console"}: 8}
	pick(true, nil, 2)
	pick(true, inspectionRanks{1: inspectionFresh, 2: inspectionValid}, 1)
	s.values[0].Credential.Priority = 1
	pick(true, nil, 1)
	s.values[0].Credential.Priority = 0
	s.values[1].QuotaWindow.Source = ""
	pick(true, nil, 3)
	s.provider = account.ProviderBuild
	pick(true, nil, 1)
}

func toolHandoffBody(n int) string {
	prefix, _, _ := strings.Cut(toolFollowupBody(n), `,{"role":"assistant"`)
	return prefix + "]}"
}

type budgetConsoleAdapter struct{ inspectionConsoleAdapter }

func (budgetConsoleAdapter) QuotaMode(string) string            { return "console" }
func (budgetConsoleAdapter) TierOrder(string) []account.WebTier { return nil }

type meteredConsoleAdapter struct{ budgetConsoleAdapter }

func (a meteredConsoleAdapter) Definition() provider.Definition {
	d := a.budgetConsoleAdapter.Definition()
	d.Quota = provider.QuotaRemoteWindow
	return d
}

func TestConsoleToolTurnBudgetDebit(t *testing.T) {
	for _, tc := range []struct {
		name  string
		ticks int64
		cents int
	}{
		{"over budget", 10_876_280_000, 109},
		{"cached edit", 2_959_360_000, 30},
		{"cached test", 2_775_520_000, 28},
		{"exact", 200_000_000, 2},
		{"subcent", 69_440_000, 1},
		{"missing price", 0, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			f, ids := newStallRetryFixture(t)
			s := f.service
			s.providers = provider.NewRegistry(f.adapter, meteredConsoleAdapter{budgetConsoleAdapter{inspectionConsoleAdapter{f.adapter}}})
			now := time.Now().UTC()
			for _, id := range ids {
				if err := f.accounts.SaveQuotaWindows(ctx, id, "", now, []account.QuotaWindow{{
					AccountID: id, Mode: "console", Remaining: 100, Total: 100, Source: account.QuotaSourceUpstream, SyncedAt: &now,
				}}); err != nil {
					t.Fatal(err)
				}
				f.adapter.responses[id] = []scriptedBuildResponse{{status: 200, body: continuationSSE("usage", continuationText, 123)}}
			}
			input := Input{ClientKey: f.key, PublicModel: "Console/grok-4.7", RequestID: "console-spend", PromptCacheSeed: "session", Streaming: true, Body: []byte(toolHandoffBody(3))}
			r, err := s.CreateResponse(ctx, input)
			if err != nil {
				t.Fatal(err)
			}
			defer r.Body.Close()
			if _, err := io.ReadAll(r.Body); err != nil {
				t.Fatal(err)
			}
			r.Finalize(Usage{Reported: true, InputTokens: 266171, CachedInputTokens: 1152, OutputTokens: 2200, CostInUSDTicks: tc.ticks}, "usage", "")
			calls := f.adapter.Attempts()
			if len(calls) != 1 {
				t.Fatalf("unexpected calls: %v", calls)
			}
			id := calls[0]
			windows, err := f.accounts.GetQuotaWindows(ctx, []uint64{id})
			if err != nil || len(windows[id]) != 1 || windows[id][0].Remaining != max(0, 100-tc.cents) {
				t.Errorf("expected %d cents left, got %+v, %v", max(0, 100-tc.cents), windows[id], err)
			}
			key := accountQuotaConsumptionKey{accountID: id, mode: "console"}
			if got := s.selector.quotaConsumptionSnapshot(account.ProviderConsole)[key]; got != tc.cents {
				t.Errorf("selector spent %d cents, want %d", got, tc.cents)
			}
			rows, _, err := f.audits.List(ctx, 0, 10)
			if err != nil || len(rows) != 1 || rows[0].CostInUSDTicks != tc.ticks {
				t.Errorf("expected unrounded cost %d, got %+v, %v", tc.ticks, rows, err)
			}
			if stats := s.accounts.QuotaRefreshStats(); stats.Pending != 1 || (stats.Queued == 1) != (tc.ticks == 0) {
				t.Errorf("unexpected quota refresh for %d cents: %+v", tc.cents, stats)
			}
			if tc.cents >= 100 {
				// The next tool result has the same session binding. Do not
				// spend an extra upstream attempt discovering a known overrun.
				input.RequestID = "console-followup"
				input.Body = []byte(toolHandoffBody(4))
				next, err := s.CreateResponse(ctx, input)
				if err != nil {
					t.Fatal(err)
				}
				defer next.Body.Close()
				if _, err := io.ReadAll(next.Body); err != nil {
					t.Fatal(err)
				}
				next.Finalize(Usage{Reported: true, OutputTokens: 10}, "followup", "")
				if got := f.adapter.Attempts(); len(got) != 2 || got[1] == id {
					t.Fatalf("reused exhausted account: %v", got)
				}
			}
		})
	}
}

func TestConsoleReviewOnlyDebitsUpstreamQuota(t *testing.T) {
	ctx := t.Context()
	f, ids := newStallRetryFixture(t)
	s := f.service
	s.providers = provider.NewRegistry(f.adapter, meteredConsoleAdapter{budgetConsoleAdapter{inspectionConsoleAdapter{f.adapter}}})
	id := ids[0]
	now := time.Now().UTC()
	if err := f.accounts.SaveQuotaWindows(ctx, id, "", now, []account.QuotaWindow{{
		AccountID: id, Mode: "console", Remaining: 60, Total: 100, Source: account.QuotaSourceUpstream, SyncedAt: &now,
	}}); err != nil {
		t.Fatal(err)
	}
	wire := strings.Replace(continuationSSE("check", continuationText, 0), `"input_tokens"`, `"cost_in_usd_ticks":2775520000,"input_tokens"`, 1)
	f.adapter.responses[id] = []scriptedBuildResponse{
		{status: 200, body: strings.Replace(wire, "response.completed", "response.in_progress", 1)},
		{status: 200, body: wire},
	}
	target := continuationTarget{provider: account.ProviderConsole, id: id, quota: "console"}
	for _, want := range []int{60, 32} {
		s.probeContinuation(ctx, target, pinnedContinuationCheck, zeroTool)
		windows, err := f.accounts.GetQuotaWindows(ctx, []uint64{id})
		if err != nil || len(windows[id]) != 1 || windows[id][0].Remaining != want {
			t.Fatalf("expected %d cents left, got %+v, %v", want, windows[id], err)
		}
	}
	if rows, _, err := f.audits.List(ctx, 0, 10); err != nil || len(rows) != 0 {
		t.Errorf("review created a client audit: %v, %v", rows, err)
	}
	if stats := s.accounts.QuotaRefreshStats(); stats.Pending != 1 || stats.Queued != 0 {
		t.Errorf("unexpected review reconciliation: %+v", stats)
	}
}

func TestConsoleShortToolTurnWithInterruptedOutput(t *testing.T) {
	for _, tc := range []struct {
		name, code, body string
		output           bool
	}{
		{"text before idle", "upstream_stream_idle_timeout", toolHandoffBody(3), true},
		{"summary before deadline", "upstream_reasoning_stall", toolFollowupBody(3), true},
		{"no output", "upstream_stream_idle_timeout", toolHandoffBody(0), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			f, ids := newStallRetryFixture(t)
			s := f.service
			s.providers = provider.NewRegistry(f.adapter, meteredConsoleAdapter{budgetConsoleAdapter{inspectionConsoleAdapter{f.adapter}}})
			now := time.Now().UTC()
			for i, cents := range []int{4, 8, 98} {
				id := ids[i]
				if err := f.accounts.SaveQuotaWindows(ctx, id, "", now, []account.QuotaWindow{{
					AccountID: id, Mode: "console", Remaining: cents, Total: 100, Source: account.QuotaSourceUpstream, SyncedAt: &now,
				}}); err != nil {
					t.Fatal(err)
				}
				f.adapter.responses[id] = []scriptedBuildResponse{{status: 200, body: "data: {}\n\n"}}
			}
			r, err := s.CreateResponse(ctx, Input{ClientKey: f.key, PublicModel: "Console/grok-4.7", RequestID: "short-tool", PromptCacheSeed: "session", Streaming: true, Body: []byte(tc.body)})
			if err != nil {
				t.Fatal(err)
			}
			defer r.Body.Close()
			_, _ = io.ReadAll(r.Body)
			if tc.output {
				r.MarkFirstToken()
			}
			r.Finalize(Usage{OutputObserved: tc.output}, "", tc.code)
			if calls := f.adapter.Attempts(); len(calls) != 1 || calls[0] != ids[2] {
				t.Errorf("expected one call on funded account %d, got %v", ids[2], calls)
			}
			rows, _, err := f.audits.List(ctx, 0, 10)
			if err != nil || len(rows) != 1 || rows[0].ErrorCode != tc.code || (rows[0].FirstTokenMS != nil) != tc.output || rows[0].UsageSource != audit.UsageSourceNone || rows[0].HasOutputSpeedSample() {
				t.Errorf("interrupted output audit: %+v, %v", rows, err)
			}
			if got := s.accounts.QuotaRefreshStats(); (got.Queued == 1) != tc.output {
				t.Errorf("unexpected quota queue: %+v", got)
			}
		})
	}
}

func TestToolHandoffReviewScope(t *testing.T) {
	body := toolHandoffBody(565)
	for _, tc := range []struct {
		body string
		want bool
	}{
		{body, true},
		{toolHandoffBody(1), true},
		{toolHandoffBody(0), false},
		{toolFollowupBody(565), false},
		{strings.Replace(body, `"auto"`, `"none"`, 1), false},
		{strings.Replace(body, `"auto"`, `"required"`, 1), false},
		{strings.Replace(body, `"store":false`, `"store":true`, 1), false},
		{strings.Replace(body, `"store":false`, `"previous_response_id":"prior"`, 1), false},
		{strings.Replace(body, `"tools":[`, `"tools":[{"type":"web_search"},`, 1), false},
		{strings.Replace(body, `"id0"`, `"missing"`, 1), false},
	} {
		q := inspectQualityRequest([]byte(tc.body), 8)
		if q.handoffFollowup != tc.want {
			t.Fatalf("handoff review %v want %v for %.170s", q.handoffFollowup, tc.want, tc.body)
		}
	}
}

func TestToolHandoffReview(t *testing.T) {
	for _, p := range []account.Provider{account.ProviderBuild, account.ProviderConsole} {
		for _, scenario := range []string{"same", "402", "empty_window", "blocked_402", "blocked_empty_window"} {
			name, blocked := strings.CutPrefix(scenario, "blocked_")
			if name == "empty_window" && p != account.ProviderConsole {
				continue
			}
			t.Run(string(p)+"/"+scenario, func(t *testing.T) {
				ctx := t.Context()
				first := scriptedBuildResponse{status: 200, body: referenceDelta + continuationSSE("first", continuationCall, 79)}
				stop := scriptedBuildResponse{status: 200, body: continuationSSE("stop", continuationText, 0)}
				f := newQualityAttemptFixture(t, first, stop)
				f.accounts.SetInvalidationObserver(func(_ context.Context, event repository.InvalidationEvent) {
					f.service.selector.ApplyInvalidation(event)
				})
				model := "Build/grok-4.7"
				ids := []uint64{f.credentials[0].ID, f.credentials[1].ID}
				setBalance := func(id uint64, cents int) {
					t.Helper()
					now := time.Now().UTC()
					if err := f.accounts.SaveQuotaWindows(ctx, id, "", now, []account.QuotaWindow{{
						AccountID: id, Mode: "console", Remaining: cents, Total: 100, Source: account.QuotaSourceUpstream, SyncedAt: &now,
					}}); err != nil {
						t.Fatal(err)
					}
				}
				if p == account.ProviderConsole {
					model = "Console/grok-4.7"
					repo := f.service.models.(*relational.ModelRepository)
					if err := repo.UpsertDiscovered(ctx, p, []string{thinkingRecoveryModel}); err != nil {
						t.Fatal(err)
					}
					for i, label := range []string{"a", "b"} {
						c, _, err := f.accounts.UpsertByIdentity(ctx, account.Credential{
							Provider: p, AuthType: account.AuthTypeSSO, Name: label, SourceKey: label, ConsoleAPIKeyID: "key",
							EncryptedAccessToken: "fixture", Enabled: true, AuthStatus: account.AuthStatusActive, MaxConcurrent: 1,
						})
						if err != nil {
							t.Fatal(err)
						}
						if err := repo.ReplaceAccountCapabilities(ctx, c.ID, []string{thinkingRecoveryModel}, time.Now().UTC()); err != nil {
							t.Fatal(err)
						}
						ids[i] = c.ID
					}
					f.service.providers = provider.NewRegistry(f.adapter, inspectionConsoleAdapter{f.adapter})
					if name == "empty_window" {
						f.service.providers = provider.NewRegistry(f.adapter, budgetConsoleAdapter{inspectionConsoleAdapter{f.adapter}})
						// The higher ID has more budget. It wins the initial tie,
						// stays bound even at one cent and rotates at zero.
						ids[0], ids[1] = ids[1], ids[0]
						setBalance(ids[0], 94)
						setBalance(ids[1], 52)
					}
				}
				f.adapter.responses[ids[0]] = []scriptedBuildResponse{first, stop}
				turns := []string{"first", "stop"}
				if name == "empty_window" {
					f.adapter.responses[ids[0]][1] = scriptedBuildResponse{status: 200, body: referenceDelta + continuationSSE("second", continuationCall, 2626)}
					turns = []string{"first", "second", "stop"}
				}
				if name == "402" {
					f.adapter.responses[ids[0]][1] = scriptedBuildResponse{status: 402, body: `{"code":"personal-team-blocked:spending-limit","error":"quota exhausted"}`}
				}
				f.adapter.responses[ids[1]] = []scriptedBuildResponse{stop}
				var logs bytes.Buffer
				f.service.SetLogger(slog.New(slog.NewJSONHandler(&logs, nil)))
				f.service.ConfigureContinuationCheck("cooldown")
				if blocked {
					f.service.ConfigureZeroReasoningBlock(true)
					f.service.UpdateMaxAttempts(len(ids))
					if name == "empty_window" {
						f.service.UpdateMaxAttempts(1)
					}
				}
				for i, id := range turns {
					if name == "empty_window" && i > 0 {
						setBalance(ids[0], 2-i)
					}
					res, err := f.service.CreateResponse(ctx, Input{ClientKey: f.key, PublicModel: model, Streaming: true, PromptCacheSeed: "test-private-session", RequestID: id, Body: []byte(toolHandoffBody(564 + i))})
					if blocked && id == "stop" {
						var failure *UpstreamFailure
						if res != nil || !errors.As(err, &failure) || failure.Code != "zero_reasoning" {
							t.Fatalf("expected blocked handoff, got %v", err)
						}
						break
					}
					if err != nil {
						t.Fatal(err)
					}
					data, err := io.ReadAll(res.Body)
					res.Finalize(Usage{Reported: true, InputTokens: 32200, OutputTokens: 350}, id, "")
					res.Body.Close()
					if err != nil || id == "stop" && string(data) != stop.body {
						t.Fatalf("unexpected response %.200s: %v, got accounts %v, want %v: %s", data, err, f.adapter.Attempts(), ids, logs.String())
					}
				}
				attempts := f.adapter.Attempts()
				queue := f.service.continuationCheck.queue
				if name == "same" {
					if len(attempts) != 2 || attempts[0] != attempts[1] || len(queue) != 0 || strings.Contains(logs.String(), "tool_handoff") {
						t.Fatalf("stable account %v, queued %d", attempts, len(queue))
					}
					return
				}
				if len(attempts) != 3 || attempts[0] != ids[0] || attempts[1] != ids[0] || attempts[2] != ids[1] {
					t.Fatalf("attempts %v, queued %d: %s", attempts, len(queue), logs.String())
				}
				wantReason := `"previous_status":402`
				if name == "empty_window" {
					wantReason = `"reason":"quota_exhausted"`
				}
				if blocked {
					_, line, ok := strings.Cut(logs.String(), `"msg":"response_delivery_blocked"`)
					line, _, _ = strings.Cut(line, "\n")
					if !ok || !strings.Contains(line, wantReason) || !strings.Contains(line, `"outcome":"blocked"`) || strings.Contains(logs.String(), "test-private-session") {
						t.Fatalf("missing blocked handoff diagnosis: %s", line)
					}
					return
				}
				if len(queue) != 1 {
					t.Fatalf("queued %d reviews", len(queue))
				}
				job := <-queue
				if job.target.id != ids[1] || job.signal != shortFollowupStop {
					t.Fatalf("reviewed wrong account or signal %+v", job)
				}
				if !strings.Contains(logs.String(), wantReason) || !strings.Contains(logs.String(), `"outcome":"text_only"`) || strings.Contains(logs.String(), "test-private-session") {
					t.Errorf("unexpected diagnostic %s", logs.String())
				}
			})
		}
	}
}
