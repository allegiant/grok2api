package gateway

import (
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/infra/config"
	"github.com/chenyme/grok2api/backend/internal/infra/persistence/relational"
	"github.com/chenyme/grok2api/backend/internal/infra/provider"
)

type offlineRouteLedger struct{ auditRecorder }

func (offlineRouteLedger) CheckLedgerReady() error { return ErrLedgerUnavailable }

func TestConversationQualityRouting(t *testing.T) {
	ctx := t.Context()
	ok := scriptedBuildResponse{status: 200, body: `{"id":"ok"}`}
	f := newQualityAttemptFixture(t, ok, ok)
	s := f.service
	models := s.models.(*relational.ModelRepository)
	c, _, err := f.accounts.UpsertByIdentity(ctx, account.Credential{
		Provider: account.ProviderConsole, AuthType: account.AuthTypeSSO, Name: "console", SourceKey: "console", ConsoleAPIKeyID: "key",
		EncryptedAccessToken: "fixture", Enabled: true, AuthStatus: account.AuthStatusActive, MaxConcurrent: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	supported := []string{"grok-4.7", "grok-4.6"}
	if err := models.UpsertDiscovered(ctx, account.ProviderConsole, supported); err != nil {
		t.Fatal(err)
	}
	if err := models.ReplaceAccountCapabilities(ctx, c.ID, supported, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	s.providers = provider.NewRegistry(f.adapter, inspectionConsoleAdapter{f.adapter})
	s.ConfigureContinuationCheck("cooldown")
	cfg := config.DefaultPoolInspectionConfig()
	cfg.Enabled = true
	s.ConfigurePoolInspection(cfg, func() int { return 0 })
	now := time.Now().UTC()
	s.pool.status.UpdatedAt = &now
	b1, b2 := f.credentials[0].ID, f.credentials[1].ID
	s.pool.ranks = inspectionRanks{b1: inspectionValid, b2: inspectionFresh, c.ID: inspectionFresh}
	const plain = `{"model":"grok-4.7","input":"hello"}`
	const followup = `{"model":"grok-4.7","input":[{"type":"function_call_output","call_id":"c","output":"done"}]}`
	run := func(key, model, body string, want uint64) {
		t.Helper()
		n := len(f.adapter.Attempts())
		result, err := s.CreateResponse(ctx, Input{ClientKey: f.key, PublicModel: model, RequestID: "test-" + key, PromptCacheSeed: key, Body: []byte(body)})
		if err != nil {
			t.Fatalf("%s: %v", key, err)
		}
		_, _ = io.ReadAll(result.Body)
		result.Finalize(Usage{}, "", "")
		_ = result.Body.Close()
		got := f.adapter.Attempts()[n:]
		if len(got) != 1 || got[0] != want {
			t.Fatalf("%s: upstream accounts %v, want only %d", key, got, want)
		}
	}
	run("tie", "grok-4.7", plain, c.ID)
	run("followup", "grok-4.7", followup, c.ID)
	const resumed = `{"model":"grok-4.7","input":[{"type":"reasoning","encrypted_content":"recent"},{"role":"user","content":"continue"}]}`
	key := reasoningRouteKey{f.key.ID, inspectQualityRequest([]byte(resumed), 8).lastReasoning}
	s.reasoningRoutes.Set(key, b2, now)
	run("lost-session", "grok-4.7", resumed, b2)
	staleKey := stickySessionKey(resolveBuildSessionIdentity(f.key.ID, account.ProviderBuild, thinkingRecoveryModel, "", "stale-binding", nil).affinityKey)
	if err := s.selector.sticky.Set(ctx, staleKey, 999999, now.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	replay := strings.Replace(toolHandoffBody(2), `"input":[`, `"input":[{"type":"reasoning","encrypted_content":"recent"},`, 1)
	run("stale-binding", "grok-4.7", replay, b2)
	if id, ok, err := s.selector.sticky.Get(ctx, staleKey, now); err != nil || !ok || id != b2 {
		t.Fatalf("stale binding still points to %d, want %d: %v", id, b2, err)
	}
	run("stale-binding", "grok-4.7", followup, b2)
	run("tie", "grok-4.7", resumed, c.ID)
	run("explicit-route", "Console/grok-4.7", resumed, c.ID)
	s.reasoningRoutes.Set(key, b2, now.Add(-2*continuationWindow))
	run("expired-session", "grok-4.7", resumed, c.ID)
	const coding = `{"model":"grok-4.7","input":"fix","tools":[{"type":"apply_patch"}]}`
	s.pool.coding = map[uint64]bool{b2: true, c.ID: false}
	run("coding-balanced", "grok-4.7", coding, b2)
	run("coding-bound-console", "Console/grok-4.7", coding, c.ID)
	run("coding-build", "Build/grok-4.7", coding, b2)
	run("coding-chat", "grok-4.7", plain, c.ID)
	s.pool.coding = map[uint64]bool{b2: false, c.ID: true}
	run("coding-balanced", "grok-4.7", coding, b2)
	run("coding-next", "grok-4.7", coding, c.ID)
	// The same follow-up is portable across tools with arbitrary names.
	// Its completed calls, not the names or the amount of text, matter.
	s.pool.coding = map[uint64]bool{b1: false, b2: true, c.ID: false}
	paired := strings.ReplaceAll(toolHandoffBody(2), "lookup", "custom_inventory")
	run("paired", "grok-4.7", paired, b2)
	run("new-turn", "grok-4.7", toolFollowupBody(2), b2)
	run("paired-explicit", "Console/grok-4.7", paired, c.ID)
	run("unpaired", "grok-4.7", strings.Replace(paired, `"id0"`, `"unknown"`, 1), c.ID)
	run("no-tool", "grok-4.7", strings.Replace(paired, `"auto"`, `"none"`, 1), c.ID)
	run("plain-long", "grok-4.7", strings.Replace(plain, "hello", strings.Repeat("x", 160000), 1), c.ID)
	s.pool.coding = map[uint64]bool{b1: false, b2: false}
	run("paired", "grok-4.7", paired, b2) // A live binding wins.
	run("new-paired", "grok-4.7", paired, c.ID)
	s.pool.coding = nil
	// A fresh repeat pass wins only on deep tool histories. Existing
	// affinity and explicit routing must take precedence over this preference.
	s.pool.historyRanks = s.pool.ranks.forToolHistory([]account.PoolInspection{{AccountID: b2, Passes: 2}})
	run("deep-bound", "grok-4.7", plain, c.ID)
	run("deep-bound", "grok-4.7", toolFollowupBody(497), c.ID)
	run("deep-new", "grok-4.7", toolFollowupBody(497), b2)
	run("renamed-deep", "grok-4.7", strings.ReplaceAll(toolFollowupBody(664), "lookup", "StrReplace"), b2)
	editor := localToolHistory(664)
	run("editor-new", "grok-4.7", editor, c.ID)
	s.pool.coding = map[uint64]bool{b2: true}
	run("editor-new", "grok-4.7", editor, c.ID) // Preserve an existing binding.
	run("editor-next", "grok-4.7", editor, b2)
	s.pool.coding = nil
	run("ordinary-new", "grok-4.7", toolFollowupBody(2), c.ID)
	// A first-call miss must not affect binding, the final receipt, ordinary
	// conversation or a client-selected function. The model still decides.
	const automatic = `{"model":"grok-4.7","input":"start","tools":[{"type":"function","name":"any_name"}],"tool_choice":"auto"}`
	s.pool.firstToolRanks = inspectionRanks{b2: inspectionBothTools, c.ID: -1}
	run("auto-start", "grok-4.7", automatic, b2)
	run("auto-start", "grok-4.7", toolFollowupBody(2), b2)
	run("auto-plain", "grok-4.7", plain, c.ID)
	run("auto-required", "grok-4.7", strings.Replace(automatic, `"auto"`, `"required"`, 1), c.ID)
	run("auto-pinned", "Console/grok-4.7", automatic, c.ID)
	s.pool.firstToolRanks = nil
	run("deep-explicit", "Console/grok-4.7", toolFollowupBody(497), c.ID)
	s.pool.historyRanks = nil
	s.pool.ranks = inspectionRanks{b1: inspectionValid, b2: inspectionFresh, c.ID: inspectionFresh}
	run("tie", "grok-4.7", followup, c.ID)
	run("new-console", "grok-4.7", plain, c.ID)
	s.pool.ranks = inspectionRanks{b1: -1, b2: inspectionFresh, c.ID: inspectionFresh}
	run("equal-pass-console", "grok-4.7", plain, c.ID)
	// Explicit Build uses the configured account priority before quality.
	run("client-tool", "Build/grok-4.7", `{"input":"call lookup","tools":[{"type":"function","name":"lookup"}]}`, b1)
	s.pool.ranks = inspectionRanks{b1: inspectionValid, b2: inspectionFresh, c.ID: inspectionValid}
	run("higher-build", "grok-4.7", plain, b2)
	s.pool.ranks = inspectionRanks{b1: -1, b2: inspectionValid, c.ID: inspectionFresh}
	run("higher-build", "grok-4.7", followup, b2)
	run("fresh", "grok-4.7", plain, c.ID)
	run("explicit", "Build/grok-4.7", plain, b1)
	// A repeated standalone prompt may match an old first-message hash.
	// A real conversation (even with no client key for the session) keeps affinity.
	const first = `{"model":"grok-4.7","store":false,"instructions":"draw","input":[{"role":"user","type":"message","content":"pelican"}],"tools":[{"type":"function","name":"write"}]}`
	const history = `{"model":"grok-4.7","instructions":"draw","input":[{"role":"user","content":"pelican"},{"role":"assistant","content":"one"},{"role":"user","content":"revise"}]}`
	run("", "Build/grok-4.7", first, b1)
	run("", "grok-4.7", first, c.ID)
	run("", "grok-4.7", history, c.ID)
	s.pool.ranks = inspectionRanks{b1: -1, b2: inspectionFresh, c.ID: inspectionFresh}
	run("", "grok-4.7", first, c.ID)
	s.pool.ranks = inspectionRanks{b1: -1, b2: inspectionFresh}
	run("", "grok-4.7", first, b2)
	s.pool.ranks = inspectionRanks{b1: -1, b2: inspectionValid, c.ID: inspectionFresh}
	run("", "grok-4.7", history, b2)
	run("explicit", "grok-4.7", plain, b1)
	run("stored", "grok-4.7", `{"model":"grok-4.7","store":true,"input":"hi"}`, b1)
	run("hosted", "grok-4.7", `{"model":"grok-4.7","tools":[{"type":"web_search"}],"input":"hi"}`, b1)
	run("other-model", "grok-4.6", `{"model":"grok-4.6","input":"hi"}`, b1)
	s.pool.status.Mode = "verify"
	run("observe", "grok-4.7", plain, b1)
	run("tie", "grok-4.7", followup, c.ID)
	s.pool.status.Mode = "cooldown"
	stale := now.Add(-24 * time.Hour)
	s.pool.status.UpdatedAt = &stale
	run("stale", "grok-4.7", plain, b1)
	s.pool.status.UpdatedAt = &now
	s.audits = offlineRouteLedger{s.audits}
	_, err = s.CreateResponse(ctx, Input{ClientKey: f.key, PublicModel: "grok-4.7", PromptCacheSeed: "ledger", Body: []byte(plain)})
	if !errors.Is(err, ErrLedgerUnavailable) {
		t.Fatalf("ledger: %v", err)
	}
	s.audits = f.audits
	release, acquired, err := s.selector.concurrency.Acquire(ctx, accountConcurrencyKey(c.ID), 1)
	if err != nil || !acquired {
		t.Fatalf("slot leaked after validation: %v", err)
	}
	run("saturated", "grok-4.7", plain, b2)
	release()
	// The forced-route case needs a fresh view after manually releasing
	// the only Console slot, even when both cases run within the 25ms TTL.
	s.selector.concurrencySnapshots.Delete(concurrencySnapshotKey([]string{accountConcurrencyKey(c.ID)}))
	s.pool.ranks = inspectionRanks{b1: inspectionFresh, c.ID: -1}
	run("forced-console", "Console/grok-4.7", plain, c.ID)
	run("forced-console", "grok-4.7", followup, c.ID)
	s.pool.ranks = inspectionRanks{b1: inspectionFresh, c.ID: inspectionFresh}
	s.selector.MarkFailure(ctx, c, 503, time.Hour)
	run("cooling", "grok-4.7", plain, b1)
	run("tie", "grok-4.7", followup, b1)
}

func TestExplicitBuildFirstToolRanksEqualPriority(t *testing.T) {
	ctx := t.Context()
	ok := scriptedBuildResponse{status: 200, body: `{"id":"ok"}`}
	f := newQualityAttemptFixture(t, ok, ok)
	s := f.service
	second := f.credentials[1]
	second.Priority = f.credentials[0].Priority
	if _, err := f.accounts.Update(ctx, second); err != nil {
		t.Fatal(err)
	}
	s.ConfigureContinuationCheck("cooldown")
	cfg := config.DefaultPoolInspectionConfig()
	cfg.Enabled = true
	s.ConfigurePoolInspection(cfg, func() int { return 0 })
	now := time.Now().UTC()
	s.pool.status.UpdatedAt = &now
	s.pool.ranks = inspectionRanks{f.credentials[0].ID: -1, second.ID: inspectionFresh}
	res, err := s.CreateResponse(ctx, Input{ClientKey: f.key, PublicModel: "Build/grok-4.7", Body: []byte(`{"input":"call lookup","tools":[{"type":"function","name":"lookup"}]}`)})
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.ReadAll(res.Body)
	res.Finalize(Usage{}, "", "")
	res.Body.Close()
	if got := f.adapter.Attempts(); len(got) != 1 || got[0] != second.ID {
		t.Fatalf("wanted verified account %d, got %v", second.ID, got)
	}
}

func TestStandaloneUserPrompt(t *testing.T) {
	for _, tc := range []struct {
		body string
		want bool
	}{
		{`{"input":"draw"}`, true},
		{`{"messages":[{"role":"system","content":"art"},{"role":"user","content":"draw"}]}`, true},
		{`{"input":[{"role":"user","content":"draw"},{"type":"function_call_output","output":"ok"}]}`, false},
		{`{"input":[{"type":"reasoning"},{"role":"user","content":"draw"}]}`, false},
		{`{"messages":[{"role":"user"},{"role":"assistant"},{"role":"user"}]}`, false},
		{`{"input":[{"role":"user"},{"role":"user"}]}`, false},
		{`{"input":[{"role":"user"},{"type":"unknown"}]}`, false},
	} {
		if got := inspectQualityRequest([]byte(tc.body), 0).standalone; got != tc.want {
			t.Errorf("standalone = %v for %s, want %v", got, tc.body, tc.want)
		}
	}
}

func TestToolHistoryUsesOnlyFreshVerifiedRanks(t *testing.T) {
	ranks := inspectionRanks{1: inspectionFresh, 2: inspectionValid, 3: inspectionFresh, 5: -1}
	records := []account.PoolInspection{
		{AccountID: 1, Passes: 2}, {AccountID: 2, Passes: 3}, {AccountID: 3, Passes: 1},
		{AccountID: 4, Passes: 3}, {AccountID: 5, Passes: 3, Failures: 1},
	}
	p := &poolInspector{ranks: ranks, historyRanks: ranks.forToolHistory(records)}
	p.status.Mode, p.status.Enabled = "cooldown", true
	h := p.historyRanks
	if h[1] != inspectionRepeated || h[2] != inspectionValid || h[3] != inspectionFresh || h[4] != 0 || h[5] != -1 || ranks[1] != inspectionFresh {
		t.Fatalf("history=%v normal=%v", h, ranks)
	}
	p.flagStalledTurn(1, time.Now())
	if p.ranks[1] != 0 || p.historyRanks[1] != 0 || h[1] != inspectionRepeated || ranks[1] != inspectionFresh {
		t.Fatal("stall should revoke both bonuses without mutating published rankings")
	}
}
