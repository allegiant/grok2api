package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/domain/audit"
	"github.com/chenyme/grok2api/backend/internal/infra/config"
	"github.com/chenyme/grok2api/backend/internal/infra/provider"
)

func firstToolAnswer(t *testing.T, body []byte) string {
	t.Helper()
	var req struct {
		Choice string `json:"tool_choice"`
		Input  []struct{ Role, Content string }
		Tools  []struct{ Name string }
	}
	if err := json.Unmarshal(body, &req); err != nil || req.Choice != "auto" || len(req.Input) != 1 ||
		req.Input[0].Role != "user" || len(req.Tools) != 1 || !strings.Contains(req.Input[0].Content, req.Tools[0].Name) {
		t.Errorf("unexpected first call probe: %s", body)
		return ""
	}
	msg := req.Input[0].Content
	start, end := strings.Index(msg, "{"), strings.LastIndex(msg, "}")
	if start < 0 || end < start {
		t.Error("missing parameters")
		return ""
	}
	return fmt.Sprintf(`{"type":"function_call","call_id":"abc","name":%q,"arguments":%q}`, req.Tools[0].Name, msg[start:end+1])
}

func TestFirstToolProbe(t *testing.T) {
	body, grade := firstToolProbe(11)
	call := firstToolAnswer(t, body)
	other, _ := firstToolProbe(72)
	if firstToolAnswer(t, other) == call {
		t.Fatal("probe did not randomize")
	}
	for _, tc := range []struct {
		output    string
		reasoning int
		want      probeOutcome
	}{
		{call, 0, probePassed},
		{continuationText + "," + call, 180, probePassed},
		{continuationText, 280, probeWrongTool},
		{strings.Replace(call, `units\":`, `units\":99`, 1), 0, probeWrongTool},
		{strings.Replace(call, `units\":`, `units\":1,\"units\":`, 1), 0, probeInconclusive},
		{call + "," + call, 0, probeInconclusive},
		{`{"type":"reasoning"}`, 0, probeInconclusive},
		{`{"type":"message","role":"assistant","content":[{"type":"refusal"}]}`, 0, probeInconclusive},
	} {
		stream := continuationSSE("answer", tc.output, tc.reasoning)
		got, _, _ := scanGeneratedProbe([]byte(stream), &continuationSample{}, 1, grade)
		if got != tc.want {
			t.Errorf("got %s, want %s for %s", got, tc.want, tc.output)
		}
	}
}

func TestFirstToolScope(t *testing.T) {
	base := `{"tools":[{"type":"function","name":"custom_fn"}],"input":"start"`
	for _, tc := range []struct {
		suffix string
		want   bool
	}{
		{`}`, true}, {`,"tool_choice":"auto"}`, true}, {`,"tool_choice":"required"}`, false},
		{`,"tool_choice":{"type":"function","name":"custom_fn"}}`, false}, {`,"tool_choice":"none"}`, false},
		{`,"previous_response_id":"prior"}`, false}, {`,"conversation":"bound"}`, false},
		{`,"store":true}`, false}, {`,"background":true}`, false},
	} {
		if got := inspectQualityRequest([]byte(base+tc.suffix), 64).firstAutoTool; got != tc.want {
			t.Errorf("first call=%v for %s", got, tc.suffix)
		}
	}
	for _, body := range []string{toolFollowupBody(2), localToolHistory(2), `{"input":"hello"}`,
		strings.Replace(base, `"tools":[`, `"tools":[{"type":"web_search"},`, 1) + "}",
		strings.Replace(base, `"tools":[`, `"tools":[{"type":"apply_patch"},`, 1) + "}"} {
		if inspectQualityRequest([]byte(body), 64).firstAutoTool {
			t.Fatalf("unexpected first call: %s", body)
		}
	}
	chat := `{"model":"grok-4.7","messages":[{"role":"user","content":"start"}],"tools":[{"type":"function","function":{"name":"custom_fn","parameters":{"type":"object"}}}]}`
	if !inspectConversationQuality([]byte(chat), audit.OperationChat, thinkingRecoveryModel, 64).firstAutoTool {
		t.Fatal("missed Chat auto call")
	}
}

func TestFirstToolPendingWithdrawal(t *testing.T) {
	s := newQualityAttemptFixture(t, scriptedBuildResponse{}).service
	s.ConfigureContinuationCheck("cooldown")
	now := time.Now()
	base, history, first := inspectionRanks{1: inspectionFresh, 2: -1}, inspectionRanks{1: inspectionRepeated, 2: -1}, inspectionRanks{1: inspectionBothTools, 2: -1}
	p := &poolInspector{ranks: base, historyRanks: history, firstToolRanks: first, status: PoolInspectionStatus{Enabled: true, Mode: "cooldown", UpdatedAt: &now, Fresh: 1}}
	s.pool = p
	for _, id := range []uint64{1, 2} {
		s.noteContinuation(continuationTarget{provider: account.ProviderBuild, id: id}, "missing", missingFunction)
	}
	for _, r := range []inspectionRanks{p.ranks, p.historyRanks, p.firstToolRanks} {
		if r[1] != 0 || r[2] != -1 {
			t.Errorf("pending ranks: %v", r)
		}
	}
	if base[1] != inspectionFresh || history[1] != inspectionRepeated || first[1] != inspectionBothTools || p.status.Reviewing != 1 || p.status.Fresh != 0 {
		t.Fatal("changed an active request or counted a review twice")
	}
}

func TestFirstToolRanksAndExpiry(t *testing.T) {
	cfg, now := config.DefaultPoolInspectionConfig(), time.Now()
	records := []account.PoolInspection{}
	for id := uint64(1); id <= 6; id++ {
		records = append(records, account.PoolInspection{AccountID: id, Provider: account.ProviderConsole, FirstToolPassed: true, FirstToolResultAt: now})
	}
	records[1].FirstToolPassed = false
	records[2].FirstToolResultAt = now.Add(-3 * time.Hour)
	records[3].Failures = 1
	ranks := inspectionRanks{1: inspectionValid, 2: inspectionFresh, 3: inspectionFresh, 4: -1}
	out := ranks.forFirstTool(cfg, now, records[:5], records)
	if out[1] != inspectionBothTools || out[2] != -1 || out[3] != inspectionFresh || out[4] != -1 || out[5] != inspectionFirstTool || out[6] != 0 || ranks[2] != inspectionFresh {
		t.Fatalf("ranks=%v auto=%v", ranks, out)
	}
	p := &poolInspector{status: PoolInspectionStatus{Enabled: true, Mode: "cooldown", UpdatedAt: &now}, firstToolRanks: out}
	q := qualityRequest{firstAutoTool: true}
	before := p.rankRequest(t.Context(), q).Value(inspectionRanksKey{}).(inspectionRanks)
	p.flagStalledTurn(5, now)
	if before[5] != inspectionFirstTool || p.firstToolRanks[5] != 0 {
		t.Fatal("stall did not remove the bonus safely")
	}
}

func TestFirstToolBonusWithConflictingContinuation(t *testing.T) {
	now, cfg := time.Now().UTC(), config.DefaultPoolInspectionConfig()
	review := time.Duration(cfg.SuspectHours) * time.Hour
	for _, source := range []account.Provider{account.ProviderBuild, account.ProviderConsole} {
		ranks := inspectionRanks{1: inspectionFresh, 2: inspectionFresh, 3: inspectionFresh, 4: inspectionFresh, 5: inspectionFresh}
		rows := make([]account.PoolInspection, 5)
		for i := range rows {
			rows[i] = account.PoolInspection{AccountID: uint64(i + 1), Provider: source,
				FirstToolPassed: true, FirstToolResultAt: now.Add(-time.Minute)}
		}
		rows[0].CodingResultAt = now.Add(-time.Hour)
		rows[1].CodingResultAt = now.Add(-review)
		rows[2].CodingProbeAt = now // no conclusive grade
		rows[3].CodingResultAt, rows[3].CodingPassed = now, true
		rows[4].CodingResultAt, rows[4].FirstToolPassed = now, false
		got := ranks.forFirstTool(cfg, now, rows, rows)
		if got[1] != inspectionFresh || got[2] != inspectionBothTools || got[3] != inspectionBothTools ||
			got[4] != inspectionBothTools || got[5] != -1 || ranks[5] != inspectionFresh {
			t.Errorf("%s: first-tool ranks %v, base %v", source, got, ranks)
		}
	}
}

func TestInspectionInProgressWithholdsBonusOnlyForNewPlans(t *testing.T) {
	now := time.Now()
	p := &poolInspector{status: PoolInspectionStatus{Mode: "cooldown", Enabled: true, UpdatedAt: &now},
		ranks:          inspectionRanks{1: inspectionFresh, 2: inspectionValid, 3: -1},
		historyRanks:   inspectionRanks{1: inspectionRepeated, 2: inspectionValid, 3: -1},
		firstToolRanks: inspectionRanks{1: inspectionBothTools, 2: inspectionValid, 3: -1},
		running:        make(map[uint64]context.CancelFunc)}
	for _, q := range []qualityRequest{{}, {firstAutoTool: true}, {longToolHistory: true}, {coding: true}} {
		current := func() inspectionRanks {
			return p.rankRequest(t.Context(), q).Value(inspectionRanksKey{}).(inspectionRanks)
		}
		before := current()
		p.running[1], p.running[3] = func() {}, func() {}
		during := current()
		clear(p.running)
		after := current()
		if before[1] <= 0 || during[1] != 0 || during[2] != inspectionValid || during[3] != -1 || after[1] != before[1] {
			t.Fatalf("before=%v active=%v finished=%v", before, during, after)
		}
	}
}

func TestFirstToolWithUncachedConsole(t *testing.T) {
	f, a, cs := setupConsoleLookup(t, "empty", "active")
	s, ctx, now := f.service, t.Context(), time.Now().UTC()
	a.read = func(_ context.Context, c account.Credential) (string, error) {
		if c.ID == cs[0].ID {
			return "", nil
		}
		return "existing", nil
	}
	a.forward = func(req provider.ResponseResourceRequest) {
		if !req.SingleAttempt || req.Credential.ConsoleAPIKeyID != "existing" {
			t.Error("unexpected admission")
		}
		call := firstToolAnswer(t, req.Body)
		f.adapter.responses[cs[1].ID] = []scriptedBuildResponse{{status: 200, body: continuationSSE("first", call, 0)}}
	}
	for _, d := range []time.Duration{0, 35 * time.Second, time.Minute} {
		s.inspectPool(ctx, now.Add(d))
		s.pool.workers.Wait()
	}
	rows, used, _, err := f.accounts.PoolInspections(ctx, now)
	if err != nil || len(f.adapter.Attempts()) != 1 || used != 1 || s.pool.firstToolRanks[cs[1].ID] != inspectionFirstTool || s.pool.ranks[cs[1].ID] != 0 {
		t.Fatalf("rows=%v used=%d err=%v ranks=%v", rows, used, err, s.pool.firstToolRanks)
	}
}

func TestFirstToolInspectionPacingAndIsolation(t *testing.T) {
	ctx, now := t.Context(), time.Now().UTC()
	wrong := scriptedBuildResponse{status: 200, body: continuationSSE("no-call", continuationText, 172)}
	f := newQualityAttemptFixture(t, wrong)
	s := f.service
	console, _, err := f.accounts.UpsertByIdentity(ctx, account.Credential{
		Provider: account.ProviderConsole, Name: "auto", SourceKey: "auto", ConsoleAPIKeyID: "key", EncryptedAccessToken: "fixture",
		Enabled: true, AuthStatus: account.AuthStatusActive, MaxConcurrent: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	f.adapter.responses[console.ID] = []scriptedBuildResponse{wrong}
	s.providers = provider.NewRegistry(f.adapter, inspectionConsoleAdapter{f.adapter})
	s.ConfigureContinuationCheck("cooldown")
	cfg := config.DefaultPoolInspectionConfig()
	cfg.Enabled = true
	cfg.DailyBudget = 1200
	load := 1
	s.ConfigurePoolInspection(cfg, func() int { return load })
	s.pool.nextCoding = now.Add(time.Hour)
	for _, c := range []account.Credential{f.credentials[0], console} {
		if err := f.accounts.RecordPoolInspectionPass(ctx, c.ID, c.Provider, now.Add(-time.Hour)); err != nil {
			t.Fatal(err)
		}
	}
	step := func(after time.Duration, n int) {
		t.Helper()
		s.inspectPool(ctx, now.Add(after))
		s.pool.workers.Wait()
		if got := len(f.adapter.Attempts()); got != n {
			t.Fatalf("at %v got %d attempts, expected %d", after, got, n)
		}
	}
	step(0, 0)
	load = 0
	step(0, 1)
	step(time.Minute, 1)
	step(10*time.Minute, 2)
	step(11*time.Minute, 2)
	rows, used, _, err := f.accounts.PoolInspections(ctx, now)
	if err != nil || len(rows) != 2 || used != 2 {
		t.Fatalf("rows=%v used=%d err=%v", rows, used, err)
	}
	for _, r := range rows {
		if r.FirstToolResultAt.IsZero() || r.FirstToolPassed || r.Passes != 1 || r.Failures != 0 ||
			s.pool.firstToolRanks[r.AccountID] != -1 || s.pool.ranks[r.AccountID] != inspectionFresh {
			t.Errorf("first call must be isolated: %+v auto=%v normal=%v", r, s.pool.firstToolRanks, s.pool.ranks)
		}
	}
	for _, b := range f.adapter.requestBodies {
		firstToolAnswer(t, b)
	}
	if held, err := f.accounts.PoolRecoveryIDs(ctx); err != nil || len(held) > 0 {
		t.Errorf("unexpected recovery %v %v", held, err)
	}
}

func TestFirstToolSlotPreservesProtectedWork(t *testing.T) {
	now := time.Now()
	p := &poolInspector{cfg: config.DefaultPoolInspectionConfig()}
	p.cfg.DailyBudget = 1200
	review := account.PoolInspection{AccountID: 1, Provider: account.ProviderBuild, Passes: 2, LastPass: now}
	unknown := account.PoolInspection{AccountID: 2, Provider: account.ProviderConsole}
	records := []account.PoolInspection{review}
	ranks := inspectionRanks{1: inspectionFresh}
	for _, r := range []account.PoolInspection{{AccountID: 3, Failures: 1}, {AccountID: 4, Passes: 1, LastPass: now}} {
		if i, _ := p.firstToolSlot(now, 1, []account.PoolInspection{r}, records, ranks, nil, 0); i != -1 {
			t.Fatal("displaced protected work")
		}
	}
	for _, n := range []int{0, 1, 3} {
		i, r := p.firstToolSlot(now, n, []account.PoolInspection{unknown}, records, ranks, nil, 2)
		if n == 0 && i != -1 || n > 0 && (i < 0 || r.AccountID != 1) {
			t.Fatalf("available=%d slot=%d review=%v", n, i, r)
		}
	}
	p.nextFirstProvider = account.ProviderConsole
	if i, r := p.firstToolSlot(now, 1, []account.PoolInspection{unknown}, records, ranks, nil, 2); i != 0 || r.AccountID != 2 {
		t.Fatal("missed Console when only one lookup can run")
	}
	if i, _ := p.firstToolSlot(now, 1, nil, records, ranks, map[uint64]time.Time{1: now.Add(time.Hour)}, 0); i != -1 {
		t.Fatal("ignored exclusion")
	}
}
