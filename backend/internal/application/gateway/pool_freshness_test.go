package gateway

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/infra/config"
)

func TestPoolInspectionFreshness(t *testing.T) {
	now := time.Now().UTC()
	cfg := config.DefaultPoolInspectionConfig()
	var records []account.PoolInspection
	for i, age := range []time.Duration{6*time.Hour - time.Second, 6 * time.Hour, 24 * time.Hour, 11 * time.Hour, 12 * time.Hour, 48 * time.Hour, time.Hour} {
		at := now.Add(-age)
		r := account.PoolInspection{Provider: account.ProviderBuild, AccountID: uint64(i + 1), LastPass: at, LastProbe: at, Passes: 1}
		if i >= 3 {
			r.Passes = 2
		}
		records = append(records, r)
	}
	records[6].Failures = 1
	st := PoolInspectionStatus{}
	due, ranks := inspectionPlan(cfg, now, records, records, nil, &st, false)
	if len(due) != 2 || st.Healthy != 4 || st.Excellent != 2 || st.Fresh != 2 || st.Suspect != 1 ||
		ranks[4] <= ranks[1] || ranks[1] <= ranks[2] || ranks[5] != ranks[2] || ranks[3] != 0 || ranks[6] != 0 {
		t.Fatalf("unexpected plan %+v ranks %v", st, ranks)
	}
	ranks.withholdPending([]uint64{1, 2, 3, 7}, &st)
	if st.Reviewing != 2 || st.Fresh != 1 || st.Healthy != 4 || ranks[1] != 0 || ranks[2] != 0 || ranks[7] != -1 {
		t.Fatalf("pending: %+v ranks %v", st, ranks)
	}
	cfg.HealthyHours = 8
	st = PoolInspectionStatus{}
	_, ranks = inspectionPlan(cfg, now, records, records, nil, &st, false)
	if ranks[1] != inspectionValid || st.Fresh != 1 || st.Reviewing != 0 {
		t.Fatalf("custom windows/resolved review: %+v ranks %v", st, ranks)
	}
}

func TestPoolInspectionPassSampling(t *testing.T) {
	now := time.Now().UTC()
	cfg := config.DefaultPoolInspectionConfig()
	cfg.IdleConcurrency = 32
	var records []account.PoolInspection
	for i := 1; i <= 44; i++ {
		r := account.PoolInspection{Provider: account.ProviderBuild, AccountID: uint64(i)}
		if i <= 10 {
			if i%2 == 0 {
				r.Provider = account.ProviderConsole
			}
			r.Passes = 1
			r.LastPass = now.Add(-time.Duration(6+i) * time.Hour)
			r.LastProbe = r.LastPass
		}
		records = append(records, r)
	}
	records[9].LeaseUntil = now.Add(time.Minute)
	records[7].LastProbe = now.Add(-time.Hour) // previous early sample was inconclusive
	skip := map[uint64]time.Time{9: now.Add(time.Minute)}
	st := PoolInspectionStatus{}
	due, _ := inspectionPlan(cfg, now, records, records, skip, &st, false)
	if st.Due != 38 || st.Healthy != 10 || len(due) != st.Due {
		t.Fatalf("counts: %+v", st)
	}
	seen := map[uint64]bool{}
	for i, r := range due {
		if seen[r.AccountID] || (r.Passes > 0) != (i < 32 && i%8 == 7) {
			t.Fatalf("unexpected sample slot %d: %+v", i, r)
		}
		seen[r.AccountID] = true
	}
	if due[7].AccountID != 7 || due[15].AccountID != 6 || due[23].AccountID != 5 || due[31].AccountID != 4 {
		t.Fatalf("sampling did not alternate or sampled blocked rows: %v", due)
	}
	cfg.IdleConcurrency = 1
	for used := 0; used < 32; used++ {
		st = PoolInspectionStatus{Used: used}
		due, _ = inspectionPlan(cfg, now, records, records, skip, &st, false)
		if (due[0].Passes > 0) != (used%8 == 7) || used == 15 && due[0].Provider != account.ProviderConsole {
			t.Fatalf("single worker slot %d: %v", used, due[0])
		}
	}
}

func TestPoolInspectionExactReplay(t *testing.T) {
	for _, rows := range []int{48, 650} {
		body, want := inventoryProbeWithRows(123, rows)
		var req struct{ Input []json.RawMessage }
		if err := json.Unmarshal(body, &req); err != nil {
			t.Fatal(err)
		}
		for _, start := range []int{1, 7} {
			calls := []string{string(req.Input[start+2]), string(req.Input[start]), string(req.Input[start+1])}
			grade := func(raw string) probeOutcome {
				result, _, _ := scanGeneratedInventory([]byte(raw), body, want, &continuationSample{}, 1000)
				return result
			}
			stream := continuationSSE("r", strings.Join(calls, ","), 123)
			if grade(stream) != probeWrongTool {
				t.Fatal("all historical arguments replayed")
			}
			for _, bad := range []string{
				continuationSSE("r", strings.Join(calls[:2], ","), 123),
				continuationSSE("r", strings.Join([]string{calls[0], calls[1], calls[1]}, ","), 123),
				strings.Replace(stream, "units", "unknown", 1),
				strings.Replace(stream, "32200", "200", 1),
				stream + "data: invalid\n",
			} {
				if grade(bad) != probeInconclusive {
					t.Fatal("ambiguous or malformed replay counted")
				}
			}
		}
	}
}

func TestConsoleReserveAfterConcurrentExhaustion(t *testing.T) {
	now := time.Now().UTC()
	cfg := config.DefaultPoolInspectionConfig()
	cfg.Enabled = true
	var cs []account.PoolInspection
	add := func(p account.Provider, passes int, age time.Duration, signal account.InspectionSignal) {
		at := now.Add(-age)
		cs = append(cs, account.PoolInspection{Provider: p, AccountID: uint64(len(cs) + 1), Passes: passes, LastProbe: at, LastPass: at, Signal: signal})
	}
	for range 3 {
		add(account.ProviderBuild, 2, time.Minute, "")
	}
	add(account.ProviderConsole, 1, time.Minute, "")
	add(account.ProviderConsole, 2, time.Minute, "")
	add(account.ProviderConsole, 4, 19*time.Hour, "")
	add(account.ProviderConsole, 3, 18*time.Hour, "")
	add(account.ProviderConsole, 7, 20*time.Hour, account.InspectionLow)
	cs = append(cs, account.PoolInspection{AccountID: 9, Provider: account.ProviderBuild})
	check := func(mode string, restart bool, used int, skip map[uint64]time.Time, want uint64) {
		t.Helper()
		st := PoolInspectionStatus{Mode: mode, Used: used}
		due, ranks := inspectionPlan(cfg, now, cs, nil, skip, &st, restart)
		if len(due) == 0 || due[0].AccountID != want || st.Due != len(due) || ranks[7] != inspectionValid {
			t.Fatalf("mode=%s restart=%v used=%d want=%d due=%v ranks=%v", mode, restart, used, want, due, ranks)
		}
	}
	check("cooldown", true, 1, nil, 6)
	check("cooldown", true, 1, map[uint64]time.Time{6: now.Add(time.Minute)}, 7)
	check("cooldown", false, inspectionSampleStride, nil, 6)
	check("cooldown", false, 1, nil, 9)
	check("verify", true, 1, nil, 9)
	cs[5].LastPass, cs[5].LastProbe = now, now
	check("cooldown", true, 1, nil, 9)
}
