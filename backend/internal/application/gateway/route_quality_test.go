package gateway

import (
	"errors"
	"io"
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
	s.pool.ranks = inspectionRanks{b1: inspectionValid, b2: inspectionFreshExcellent, c.ID: inspectionFreshExcellent}
	const plain = `{"model":"grok-4.7","input":"hello"}`
	const followup = `{"model":"grok-4.7","input":[{"type":"function_call_output","call_id":"c","output":"done"}]}`
	run := func(key, model, body string, want uint64) {
		t.Helper()
		n := len(f.adapter.Attempts())
		result, err := s.CreateResponse(ctx, Input{ClientKey: f.key, PublicModel: model, RequestID: key, PromptCacheSeed: key, Body: []byte(body)})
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
	s.pool.ranks = inspectionRanks{b1: inspectionValid, b2: inspectionFreshExcellent, c.ID: inspectionFresh}
	run("higher-build", "grok-4.7", plain, b2)
	s.pool.ranks = inspectionRanks{b1: -1, b2: inspectionValid, c.ID: inspectionFreshExcellent}
	run("higher-build", "grok-4.7", followup, b2)
	run("fresh", "grok-4.7", plain, c.ID)
	run("explicit", "Build/grok-4.7", plain, b1)
	run("stored", "grok-4.7", `{"model":"grok-4.7","store":true,"input":"hi"}`, b1)
	run("hosted", "grok-4.7", `{"model":"grok-4.7","tools":[{"type":"web_search"}],"input":"hi"}`, b1)
	run("other-model", "grok-4.6", `{"model":"grok-4.6","input":"hi"}`, b1)
	s.pool.status.Mode = "verify"
	run("observe", "grok-4.7", plain, b1)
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
	s.pool.ranks = inspectionRanks{b1: inspectionFreshExcellent, c.ID: -1}
	run("forced-console", "Console/grok-4.7", plain, c.ID)
	s.pool.ranks = inspectionRanks{b1: inspectionFresh, c.ID: inspectionFreshExcellent}
	s.selector.MarkFailure(ctx, c, 503, time.Hour)
	run("cooling", "grok-4.7", plain, b1)
}
