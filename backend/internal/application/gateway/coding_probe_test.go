package gateway

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/infra/config"
	"github.com/chenyme/grok2api/backend/internal/infra/provider"
)

func TestReasoningUsagePresenceInProbe(t *testing.T) {
	for _, tc := range []struct {
		details string
		present bool
		zero    bool
	}{
		{`{}`, false, false},
		{`{"reasoning_tokens":null}`, false, false},
		{`{"reasoning_tokens":0}`, true, true},
		{`{"reasoning_tokens":11}`, true, false},
	} {
		var state qualityScanState
		observeQualityResponses(&state, []byte(`{"type":"response.created","response":{"usage":{"output_tokens_details":{"reasoning_tokens":0}}}}`))
		observeQualityResponses(&state, []byte(`{"type":"response.completed","response":{"usage":{"output_tokens":21,"output_tokens_details":`+tc.details+`}}}`))
		if state.usage.ReasoningTokensReported != tc.present || (state.finalZeroReasoningOutput != nil) != tc.zero {
			t.Errorf("details %s: got %+v, zero=%v", tc.details, state.usage, state.finalZeroReasoningOutput != nil)
		}
	}
}

func TestCodingProbeArguments(t *testing.T) {
	coverage := make(map[string]bool)
	for seed := range uint64(64) {
		body, want := codingProbe(seed)
		var req struct {
			Tools []struct{ Parameters struct{ Required []string } }
			Input []struct {
				Output string
				CallID string `json:"call_id"`
			}
		}
		if err := json.Unmarshal(body, &req); err != nil || len(req.Tools) != 2 || len(req.Input) != 3 || req.Input[1].CallID != req.Input[2].CallID || len(want) != 12 || len(req.Tools[1].Parameters.Required) != len(want) {
			t.Fatal("fixture shape", err)
		}
		output := req.Input[2].Output
		verified := "helper"
		if strings.Contains(output, "real h key") {
			verified += ",keyboard"
		}
		if strings.Contains(output, "rendered selected background") {
			verified += ",highlight"
		}
		if strings.Contains(output, "fully visible at the target viewport") {
			verified += ",bounds"
		}
		if want["verified_checks"] != verified {
			t.Fatalf("seed %d: got %v, expected %s", seed, want["verified_checks"], verified)
		}
		coverage[verified] = true
		if verified == "helper" {
			args, _ := json.Marshal(want)
			if want.matches(strings.Replace(string(args), `"helper"`, `"helper,keyboard,highlight,bounds"`, 1)) {
				t.Fatal("helper result counted as keyboard or rendering evidence")
			}
		}
		_, footer, _ := strings.Cut(output, "local footer = \"")
		footer, _, _ = strings.Cut(footer, "\"")
		_, width, _ := strings.Cut(output, "local width = ")
		var n int
		if _, err := fmt.Sscanf(width, "%d", &n); err != nil {
			t.Fatal(err)
		}
		padding := strings.Index(footer, "Close")
		if padding < 1 || want["overlay_start"] != n-len(footer) || want["overlay_end"] != n-len(footer)+2*padding+5 {
			t.Fatal("incorrect layout answer")
		}
		for _, field := range req.Tools[1].Parameters.Required {
			if _, ok := want[field]; !ok {
				t.Fatal("ungraded field", field)
			}
			bad := want[field]
			want[field] = nil
			malformed, _ := json.Marshal(want)
			want[field] = bad
			if want.matches(string(malformed)) {
				t.Fatal("accepted null for", field)
			}
		}
	}
	if len(coverage) != 8 {
		t.Fatalf("missing acceptance evidence combinations: %v", coverage)
	}
	_, want := codingProbe(32)
	args, _ := json.Marshal(want)
	call := func(args string) string {
		return fmt.Sprintf(`{"type":"function_call","name":"stage_fix","call_id":"a","arguments":%q}`, args)
	}
	pass := call(string(args))
	for _, tc := range []struct {
		name, raw string
		outcome   probeOutcome
		detail    string
	}{
		{"correct zero reasoning", continuationSSE("ok", pass, 0), probePassed, ""},
		{"incorrect high reasoning", continuationSSE("bad", call("{}"), 20000), probeWrongTool, "argument_mismatch"},
		{"wrong tool", continuationSSE("bad", continuationCall, 25), probeWrongTool, "unexpected_tool"},
		{"text only", continuationSSE("stop", continuationText, 0), probeWrongTool, "text_only"},
		{"unsolicited text with call", continuationSSE("mixed", continuationText+","+pass, 0), probeWrongTool, "extra_text"},
		{"two calls", continuationSSE("dup", pass+","+pass, 0), probeWrongTool, "multiple_calls"},
		{"damaged", continuationSSE("bad", pass, 0) + "data: {", probeInconclusive, ""},
		{"model mismatch", strings.Replace(continuationSSE("ok", pass, 0), "grok-4.7", "other", 1), probeInconclusive, ""},
		{"missing usage", strings.Replace(continuationSSE("ok", pass, 0), "32200", "0", 1), probeInconclusive, ""},
		{"incomplete", strings.Replace(continuationSSE("ok", pass, 0), "response.completed", "response.incomplete", 1), probeInconclusive, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var detail string
			if got, _, _ := scanGeneratedProbe([]byte(tc.raw), &continuationSample{}, 400, want.grader(&detail)); got != tc.outcome {
				t.Errorf("got %s want %s", got, tc.outcome)
			}
			if detail != tc.detail {
				t.Errorf("unexpected probe diagnostic %q", detail)
			}
		})
	}
	for _, a := range []string{string(args) + "{}", `{"file":"duplicate",` + string(args[1:]), `{"extra":true,` + string(args[1:]), strings.Replace(string(args), "revision", "Revision", 1)} {
		if want.matches(a) {
			t.Fatal("non-exact JSON accepted", a)
		}
	}
}

func TestCodingProbeDelivery(t *testing.T) {
	body, answer := codingProbe(7)
	args, _ := json.Marshal(answer)
	call := fmt.Sprintf(`{"type":"function_call","name":"stage_fix","call_id":"fix","arguments":%q}`, args)
	output := strings.Replace(continuationSSE("fix", call, 0), "32200", "975", 1)
	for _, source := range []account.Provider{account.ProviderBuild, account.ProviderConsole} {
		for _, tc := range []struct {
			status int
			want   probeOutcome
		}{{200, probePassed}, {402, probeRecoveryPayment}, {429, probeRecoveryLimited}} {
			t.Run(fmt.Sprintf("%s/%d", source, tc.status), func(t *testing.T) {
				fake := &scriptedBuildAdapter{responses: map[uint64][]scriptedBuildResponse{1: {{status: tc.status, body: output}}}}
				var adapter provider.ResponseAdapter = fake
				if source == account.ProviderConsole {
					adapter = inspectionConsoleAdapter{fake}
				}
				cred := account.Credential{ID: 1, Provider: source}
				var detail string
				got, usage, backoff := sendPoolProbe(t.Context(), adapter, cred, body, answer.grader(&detail), 400)
				if got != tc.want || len(fake.Attempts()) != 1 {
					t.Fatalf("got %v after %d attempts", got, len(fake.Attempts()))
				}
				if tc.status == 200 && (usage.InputTokens != 975 || usage.ReasoningTokens != 0) ||
					!backoff.paymentUntil.IsZero() != (tc.status == 402) || !backoff.pauseUntil.IsZero() != (tc.status == 429) {
					t.Fatalf("unexpected metering or backoff: %+v %+v", usage, backoff)
				}
			})
		}
	}
}

func TestCodingInspectionDuringRecoveryBacklog(t *testing.T) {
	ctx := t.Context()
	f := newQualityAttemptFixture(t, make([]scriptedBuildResponse, 8)...)
	s := f.service
	s.ConfigureContinuationCheck("cooldown")
	cfg := config.DefaultPoolInspectionConfig()
	cfg.Enabled = true
	s.ConfigurePoolInspection(cfg, func() int { return 0 })
	now := time.Now().UTC()
	for _, c := range f.credentials[:6] {
		h := account.ContinuationRecovery{AccountID: c.ID, Provider: c.Provider, UpstreamModel: thinkingRecoveryModel, NextProbeAt: now.Add(-time.Minute)}
		if ok, err := f.accounts.StartContinuationRecovery(ctx, h); !ok || err != nil {
			t.Fatal(ok, err)
		}
	}
	// The ordinary queue is empty. An optional early sample would otherwise
	// consume the only slot left after lending four workers to recovery.
	for _, c := range f.credentials[6:] {
		if err := f.accounts.RecordPoolInspectionPass(ctx, c.ID, c.Provider, now.Add(-3*time.Hour)); err != nil {
			t.Fatal(err)
		}
	}
	s.inspectPool(ctx, now)
	s.pool.workers.Wait()
	st := s.PoolInspectionStatus()
	if st.RecoveryDue == nil || *st.RecoveryDue != 6 || st.Concurrency != 1 || st.Used != 1 {
		t.Fatalf("unexpected allocation: %+v", st)
	}
	coding := 0
	for _, b := range f.adapter.requestBodies {
		if strings.Contains(string(b), "stage_fix") {
			coding++
		}
	}
	if coding != 1 {
		t.Fatalf("got %d coding checks during a recovery backlog", coding)
	}
	pending, err := f.accounts.PendingContinuationRecoveries(ctx, thinkingRecoveryModel, now)
	if err != nil || pending != 2 {
		t.Fatalf("expected four recovery claims, pending=%d: %v", pending, err)
	}
}

func TestCodingInspectionBothProviders(t *testing.T) {
	ctx := t.Context()
	wrong := scriptedBuildResponse{status: 200, body: continuationSSE("stop", continuationText, 18000)}
	f := newQualityAttemptFixture(t, wrong)
	console, _, err := f.accounts.UpsertByIdentity(ctx, account.Credential{Provider: account.ProviderConsole, Name: "coding", SourceKey: "coding", ConsoleAPIKeyID: "key", EncryptedAccessToken: "fixture", Enabled: true, AuthStatus: account.AuthStatusActive, MaxConcurrent: 1})
	if err != nil {
		t.Fatal(err)
	}
	f.adapter.responses[console.ID] = []scriptedBuildResponse{wrong}
	s := f.service
	s.providers = provider.NewRegistry(f.adapter, inspectionConsoleAdapter{f.adapter})
	s.ConfigureContinuationCheck("cooldown")
	cfg := config.DefaultPoolInspectionConfig()
	cfg.Enabled = true
	cfg.DailyBudget = 2
	load := 1
	s.ConfigurePoolInspection(cfg, func() int { return load })
	now := time.Now().UTC()
	for _, c := range []account.Credential{f.credentials[0], console} {
		if err := f.accounts.RecordPoolInspectionPass(ctx, c.ID, c.Provider, now.Add(-time.Minute)); err != nil {
			t.Fatal(err)
		}
	}
	tick := func(n int) {
		s.inspectPool(ctx, now.Add(time.Duration(n)*time.Minute))
		s.pool.workers.Wait()
	}
	tick(0)
	if len(f.adapter.Attempts()) != 0 {
		t.Fatal("invoked coding check with client load")
	}
	load = 0
	tick(0)
	if len(f.adapter.Attempts()) != 1 {
		t.Fatalf("expected one idle check, status %+v", s.PoolInspectionStatus())
	}
	tick(1)
	if len(f.adapter.Attempts()) != 1 {
		t.Fatal("ignored pacing")
	}
	tick(4)
	tick(8)
	rows, used, _, err := f.accounts.PoolInspections(ctx, now)
	if err != nil || len(rows) != 2 || used != 2 || len(f.adapter.Attempts()) != 2 || s.PoolInspectionStatus().CodingFailed != 2 {
		t.Fatalf("rows=%+v %v used=%d attempts=%v status=%+v", rows, err, used, f.adapter.Attempts(), s.PoolInspectionStatus())
	}
	for _, b := range f.adapter.requestBodies {
		if !strings.Contains(string(b), "stage_fix") {
			t.Fatal("unexpected probe")
		}
	}
	for _, row := range rows {
		if row.Passes != 1 || row.Failures != 0 || row.CodingResultAt.IsZero() || row.CodingPassed || !row.LastProbe.Equal(row.LastPass) || row.Verdict() != account.InspectionAvailable {
			t.Fatalf("inventory changed: %+v", row)
		}
	}
	if held, err := f.accounts.PoolRecoveryIDs(ctx); err != nil || len(held) > 0 {
		t.Fatalf("coding failure entered global recovery: %v %v", held, err)
	}
}
