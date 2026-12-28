package gateway

import (
	"testing"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/infra/config"
)

func TestPoolBinaryTestResults(t *testing.T) {
	now := time.Now().UTC()
	for _, p := range []account.Provider{account.ProviderBuild, account.ProviderConsole} {
		item := account.PoolInspection{Provider: p, AccountID: 1, LastProbe: now}
		for _, tc := range []struct {
			outcome          probeOutcome
			want             string
			passes, failures int
		}{
			{probeInconclusive, "", 0, 0},
			{probePassed, "available", 1, 0},
			{probeInconclusive, "available", 1, 0},
			{probePassed, "available", 2, 0},
			{probeWrongTool, "unavailable", 0, 1},
			{probeInconclusive, "unavailable", 0, 1},
			{probeWrongTool, "unavailable", 0, 2},
			{probePassed, "available", 1, 0},
		} {
			item.LastProbe = item.LastProbe.Add(time.Minute)
			applyInspectionResult(&item, tc.outcome)
			if item.Verdict() != tc.want || item.Passes != tc.passes || item.Failures != tc.failures {
				t.Fatalf("%s: outcome %v got %+v", p, tc.outcome, item)
			}
		}
	}
}

func TestPoolTestResultsIncludeHeldAndExcludeExpiredOrUntested(t *testing.T) {
	now := time.Now().UTC()
	c := config.DefaultPoolInspectionConfig()
	var st PoolInspectionStatus
	rows := []account.PoolInspection{
		{AccountID: 1, Provider: account.ProviderBuild, LastPass: now, Passes: 1},
		{AccountID: 2, Provider: account.ProviderBuild, LastPass: now, Passes: 3},
		{AccountID: 3, Provider: account.ProviderConsole, Failures: 2},
		{AccountID: 4, Provider: account.ProviderBuild, LastPass: now.Add(-36 * time.Hour), Passes: 1},
		{AccountID: 5, Provider: account.ProviderConsole},
	}
	_, ranks := inspectionPlan(c, now, rows[:2], rows, nil, &st, false)
	st.countTestResults(c, now, rows, []uint64{3, 6})
	if st.TestAvailable != 2 || st.TestUnavailable != 2 || st.Eligible != 2 || ranks[1] != ranks[2] || ranks[1] != inspectionFresh {
		t.Fatalf("status %+v, ranks %v", st, ranks)
	}
}
