package gateway

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/domain/audit"
	"github.com/chenyme/grok2api/backend/internal/infra/config"
)

func localToolHistory(n int) string {
	return strings.Replace(toolFollowupBody(n), `"tools":[`, `"tools":[{"type":"local_shell"},`, 1)
}

func TestCodingRequestScope(t *testing.T) {
	for _, tc := range []struct {
		op   audit.Operation
		raw  string
		want bool
	}{
		{audit.OperationResponses, `{"tools":[{"type":"function","name":"StrReplace"}]}`, false},
		{audit.OperationResponses, `{"tools":[{"type":"apply_patch"}]}`, true},
		{audit.OperationResponses, `{"tools":[{"type":"namespace","tools":[{"type":"function","name":"exec_command"}]}]}`, false},
		{audit.OperationResponses, `{"input":[{"type":"additional_tools","tools":[{"type":"custom","name":"apply_patch"}]}]}`, false},
		{audit.OperationChat, `{"model":"grok-4.7","messages":[{"role":"user","content":"fix"}],"tools":[{"type":"function","function":{"name":"Edit","parameters":{"type":"object"}}}]}`, false},
		{audit.OperationMessages, `{"model":"grok-4.7","max_tokens":1000,"messages":[{"role":"user","content":"fix"}],"tools":[{"name":"Bash","input_schema":{"type":"object"}}]}`, false},
		{audit.OperationResponses, `{"tools":[{"type":"function","name":"lookup","description":"StrReplace"}],"input":"use apply_patch"}`, false},
		{audit.OperationResponses, `{"tools":[{"type":"local_shell"}],"store":true}`, false},
		{audit.OperationResponses, `{"tools":[{"type":"local_shell"}],"tool_choice":"none"}`, false},
		{audit.OperationResponses, `{"tools":[{"type":"local_shell"}],"previous_response_id":"id"}`, false},
		{audit.OperationResponses, `{"tools":[{"type":"local_shell"},{"type":"web_search"}]}`, false},
	} {
		if q := inspectConversationQuality([]byte(tc.raw), tc.op, thinkingRecoveryModel, 64); q.coding != tc.want {
			t.Errorf("%s %s: coding=%v", tc.op, tc.raw, q.coding)
		}
	}
	raw := `{"tools":[{"type":"function","name":"lookup"}],"input":"` + strings.Repeat("a", 128<<10) + `"}`
	if q := inspectQualityRequest([]byte(raw), 64); q.coding || !q.largeToolInput {
		t.Fatal("large noncoding tool request")
	}
}

func TestCodingRankingAndReserve(t *testing.T) {
	f := newQualityAttemptFixture(t, scriptedBuildResponse{})
	now := time.Now().UTC()
	cfg := config.DefaultPoolInspectionConfig()
	p := &poolInspector{cfg: cfg, status: PoolInspectionStatus{Mode: "cooldown", Enabled: true, UpdatedAt: &now}, ranks: inspectionRanks{1: inspectionFresh, 2: inspectionFresh}}
	session := &selectionSession{selector: f.service.selector, provider: account.ProviderConsole, upstreamModel: thinkingRecoveryModel}
	for i, cents := range []int{83, 90} {
		session.values = append(session.values, account.RoutingCandidate{Credential: account.Credential{ID: uint64(i + 1), Provider: session.provider}, QuotaWindow: &account.QuotaWindow{Mode: "console", Source: account.QuotaSourceUpstream, Total: 100, Remaining: cents}})
	}
	pick := func(q qualityRequest, want uint64) {
		t.Helper()
		ctx := session.requestPlanContext(p.rankRequest(t.Context(), q), q)
		plan, err := session.selector.planCandidateIndexes(ctx, session.values, nil, now, nil)
		if err != nil {
			t.Fatal(err)
		}
		got, ok := plan.Next()
		if !ok || got.Credential.ID != want {
			t.Fatalf("got %d want %d", got.Credential.ID, want)
		}
	}
	// Reproduce a long editor session after a coding probe timed out. Repeated
	// inventory passes should only break the tie on non-coding tool traffic.
	records := []account.PoolInspection{{AccountID: 1, Passes: 8, CodingProbeAt: now.Add(-5 * time.Minute)}, {AccountID: 2, Passes: 1}}
	p.historyRanks = p.ranks.forToolHistory(records)
	p.coding = codingPlan(cfg, now, records, p.ranks, &p.status)
	long := inspectQualityRequest([]byte(localToolHistory(664)), 64)
	if !long.coding || !long.longToolHistory {
		t.Fatal("missed editor tool or deep history")
	}
	pick(long, 2)
	pick(qualityRequest{longToolHistory: true, preferToolBudget: true}, 1)
	coding := qualityRequest{coding: true, preferToolBudget: true}
	p.coding = map[uint64]bool{1: true, 2: false}
	pick(long, 1)
	p.historyRanks = nil
	pick(coding, 1)
	pick(qualityRequest{preferToolBudget: true}, 2)
	p.status.Mode = "verify"
	pick(coding, 2)
	p.status.Mode = "cooldown"
	p.coding = map[uint64]bool{2: false}
	pick(coding, 1) // More credit must not restore a failed account's bonus.
	p.coding = map[uint64]bool{1: true, 2: true}
	pick(coding, 2)
	session.quotaConsumed = map[accountQuotaConsumptionKey]int{{accountID: 2, mode: "console"}: 24}
	pick(coding, 1)
	session.quotaConsumed = nil
	p.flagStalledTurn(2, now)
	pick(coding, 1)
	p.ranks = inspectionRanks{1: inspectionFresh, 2: inspectionFresh}
	session.provider = account.ProviderBuild
	reported := true
	for i := range session.values {
		c := &session.values[i]
		c.Credential.Provider = session.provider
		c.QuotaWindow = nil
		c.Billing = &account.Billing{CreditUsageReported: &reported, CreditUsagePercent: float64(95 - 70*i), SyncedAt: now}
	}
	pick(qualityRequest{}, 1)
	pick(coding, 2)
	pick(qualityRequest{longToolHistory: true}, 2)
	pick(qualityRequest{largeToolInput: true}, 2)
	p.coding = nil
	p.historyRanks = p.ranks.forToolHistory(records)
	pick(long, 2)
	pick(qualityRequest{longToolHistory: true}, 1)
	session.values[1].Billing.SyncedAt = now.Add(-time.Hour)
	if v := taskReserve(session.values[1], nil, now); v != 0 {
		t.Fatal("stale billing preferred", v)
	}
}

func TestPairedToolGradesAreIndependent(t *testing.T) {
	now := time.Now().UTC()
	p := &poolInspector{
		cfg:    config.DefaultPoolInspectionConfig(),
		status: PoolInspectionStatus{Mode: "cooldown", Enabled: true, UpdatedAt: &now},
		ranks:  inspectionRanks{1: inspectionFresh, 2: inspectionFresh, 3: inspectionFresh},
		coding: map[uint64]bool{1: false, 2: true, 4: true},
	}
	p.historyRanks = inspectionRanks{1: inspectionRepeated, 2: inspectionFresh, 3: inspectionFresh}
	get := func(body string) inspectionRanks {
		q := inspectQualityRequest([]byte(body), 64)
		r, _ := p.rankRequest(t.Context(), q).Value(inspectionRanksKey{}).(inspectionRanks)
		return r
	}
	history := strings.Replace(toolFollowupBody(8), "I will update the table.", strings.Repeat("a", 2048), 1)
	history = strings.Replace(history, `"input":[`, `"input":[{"type":"reasoning","encrypted_content":"old"},`, 1)
	for _, body := range []string{toolHandoffBody(1), toolFollowupBody(8), toolHandoffBody(412), localToolHistory(2), history} {
		r := get(body)
		if r[1] >= 0 || r[2] != inspectionCoding || r[3] != inspectionFresh || r[4] != 0 {
			t.Fatalf("unexpected task ranks: %v", r)
		}
	}
	if p.ranks[1] != inspectionFresh || p.historyRanks[1] != inspectionRepeated || get(`{"input":"hello"}`)[2] != inspectionFresh {
		t.Fatal("task grades leaked into ordinary rankings")
	}
	p.pendingReview(2)
	if get(toolHandoffBody(2))[2] != 0 {
		t.Fatal("a coding pass overrode a pending review")
	}
	p.status.Mode = "verify"
	if len(get(toolHandoffBody(2))) != 0 {
		t.Fatal("verify mode changed routing")
	}
}

func TestCodingReserveAcrossProviders(t *testing.T) {
	choices := make([]conversationChoice, 2)
	for i, p := range []account.Provider{account.ProviderConsole, account.ProviderBuild} {
		choices[i].route.Provider = p
		choices[i].session = &selectionSession{normalPlan: &candidatePlan{scores: []candidateScore{{}}}}
	}
	for _, tc := range []struct{ consoleRank, buildRank, consoleLeft, buildLeft, want int }{
		{inspectionFresh, inspectionFresh, 0, 0, 0},
		{inspectionFresh, inspectionFresh, 5, 80, 1},
		{inspectionCoding, inspectionFresh, 5, 80, 0},
		{inspectionCoding, inspectionCoding, 5, 80, 1},
		{inspectionCoding, inspectionCoding, 90, 80, 0},
	} {
		choices[0].session.normalPlan.scores[0] = candidateScore{toolReliability: tc.consoleRank, reserve: tc.consoleLeft}
		choices[1].session.normalPlan.scores[0] = candidateScore{toolReliability: tc.buildRank, reserve: tc.buildLeft}
		if bestConversationChoice(choices) != &choices[tc.want] {
			t.Fatalf("wrong choice for %+v", tc)
		}
	}
}

func TestCodingSlotRespectsInventory(t *testing.T) {
	due := []account.PoolInspection{{Passes: 1}, {}, {Failures: 1}, {}}
	for n, want := range []int{-1, -1, 1, -1, 3, 4, 4} {
		if slot := codingSlot(due, n, 0, nil); slot != want {
			t.Errorf("%d available: got slot %d, want %d", n, slot, want)
		}
	}
	sample := []account.PoolInspection{{Provider: account.ProviderConsole, AccountID: 1, Passes: 2}}
	for used, want := range map[int]int{0: -1, 1: 0, 6: 0, 7: -1, 8: -1, 9: 0} {
		if slot := codingSlot(sample, 1, used, inspectionRanks{1: inspectionValid}); slot != want {
			t.Errorf("used %d: got slot %d, want %d", used, slot, want)
		}
	}
	if codingSlot(sample, 1, 1, nil) != -1 {
		t.Fatal("displaced due recheck of an expired pass")
	}
}

func TestCodingGradeExpirationAndScheduling(t *testing.T) {
	now := time.Now()
	cfg := config.DefaultPoolInspectionConfig()
	r := []account.PoolInspection{
		{AccountID: 1, Provider: account.ProviderBuild, CodingResultAt: now, CodingPassed: true},
		{AccountID: 2, Provider: account.ProviderConsole, CodingResultAt: now},
		{AccountID: 3, Provider: account.ProviderBuild, CodingResultAt: now.Add(-48 * time.Hour), CodingPassed: true},
		{AccountID: 4, Provider: account.ProviderConsole, CodingResultAt: now, CodingPassed: true},
		{AccountID: 5, Provider: account.ProviderConsole},
	}
	ranks := inspectionRanks{1: 1, 2: 1, 3: 1, 4: -1, 5: 1}
	st := PoolInspectionStatus{}
	p := &poolInspector{cfg: cfg, nextCodingProvider: account.ProviderConsole, coding: codingPlan(cfg, now, r, ranks, &st)}
	if st.CodingPassed != 1 || st.CodingFailed != 1 || len(p.coding) != 2 {
		t.Fatal(st)
	}
	s := &Selector{lastSuccessAt: map[uint64]time.Time{3: now}}
	if row, ok := s.nextCodingCheck(now, r, nil, nil, p, ranks); !ok || row.AccountID != 5 {
		t.Fatal(row)
	}
	if _, ok := s.nextCodingCheck(now, r, r[4:], nil, p, ranks); ok {
		t.Fatal("reused due or recently active account")
	}
	if _, ok := s.nextCodingCheck(now, r, nil, map[uint64]time.Time{5: now.Add(time.Hour)}, p, ranks); ok {
		t.Fatal("ignored payment backoff")
	}
	p.status = PoolInspectionStatus{Mode: "cooldown", Enabled: true, UpdatedAt: &now}
	p.ranks = ranks
	ctx := p.rankRequest(context.Background(), qualityRequest{coding: true})
	if ctx.Value(codingGradesKey{}) == nil {
		t.Fatal("missing grade snapshot")
	}
}
