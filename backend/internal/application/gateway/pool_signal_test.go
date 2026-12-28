package gateway

import (
	"testing"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/infra/config"
)

func TestPoolInspectionMetering(t *testing.T) {
	for _, p := range []account.Provider{account.ProviderConsole, account.ProviderBuild} {
		high, other := int64(4340), int64(4354)
		if p == account.ProviderConsole {
			high, other = other, high
		}
		for _, extra := range []int64{0, 28896} {
			for input, want := range map[int64]account.InspectionSignal{
				3303: account.InspectionLow, 3305: account.InspectionLow, 3309: account.InspectionLow,
				high: account.InspectionHigh, high + 2: account.InspectionHigh, high + 6: account.InspectionHigh,
				other: "", 3302: "", 3310: "", 4250: "", high - 1: "", high + 7: "", 9000: "",
			} {
				if got := inventorySignal(p, extra != 0, input+extra); got != want {
					t.Errorf("%s input %d got %q want %q", p, input+extra, got, want)
				}
			}
		}
		if inventorySignal(p, true, high) != "" || inventorySignal(p, false, high+28896) != "" {
			t.Fatal("matched wrong table size")
		}
	}
}

func TestPoolInspectionSignalTransitions(t *testing.T) {
	now := time.Now().UTC()
	cfg := config.DefaultPoolInspectionConfig()
	for _, p := range []account.Provider{account.ProviderConsole, account.ProviderBuild} {
		high := int64(4342)
		if p == account.ProviderConsole {
			high = 4356
		}
		r := account.PoolInspection{Provider: p, AccountID: 1, LastProbe: now}
		check := func(age time.Duration, rank int, due bool) {
			t.Helper()
			st := PoolInspectionStatus{}
			items, ranks := inspectionPlan(cfg, r.LastProbe.Add(age), []account.PoolInspection{r}, nil, nil, &st, false)
			if ranks[1] != rank || (len(items) > 0) != due || (st.Fresh == 1) != (rank >= inspectionFresh) || (st.Healthy == 1) != (r.Passes > 0) {
				t.Fatalf("age=%s rank=%d due=%v record=%+v status=%+v", age, ranks[1], items, r, st)
			}
		}
		applyInspectionResult(&r, false, probePassed, high)
		check(0, inspectionFresh, false)
		check(time.Hour, inspectionValid, true)
		r.LastProbe = now.Add(time.Hour)
		applyInspectionResult(&r, true, probePassed, high+28896)
		check(0, inspectionConfirmed, false)
		check(2*time.Hour, inspectionValid, true)
		stable := r
		r.LastProbe = r.LastProbe.Add(time.Minute)
		applyInspectionResult(&r, false, probePassed, 3305)
		if r.Signal != account.InspectionDrop || r.Failures != 0 || r.Passes != 3 {
			t.Fatalf("drop %+v", r)
		}
		check(continuationWindow-time.Second, inspectionValid, false)
		check(continuationWindow, inspectionValid, true)
		r.LastProbe = r.LastProbe.Add(continuationWindow)
		applyInspectionResult(&r, false, probePassed, 3303)
		check(time.Hour, inspectionValid, false)
		check(2*time.Hour, inspectionValid, true)
		r.LastProbe = r.LastProbe.Add(2 * time.Hour)
		applyInspectionResult(&r, false, probeInconclusive, high)
		if r.Signal != account.InspectionLow || r.Passes != 4 || r.Failures != 0 {
			t.Fatalf("inconclusive %+v", r)
		}
		check(time.Minute, inspectionValid, false)
		r = stable
		r.LastProbe = r.LastProbe.Add(time.Minute)
		applyInspectionResult(&r, false, probeWrongTool, 3305)
		check(0, -1, false)
		check(continuationWindow, -1, true)
		r.LastProbe = r.LastProbe.Add(continuationWindow)
		applyInspectionResult(&r, true, probePassed, high+28896)
		check(0, inspectionFresh, false)
		r = stable
		r.LastProbe = r.LastProbe.Add(7 * time.Hour)
		applyInspectionResult(&r, false, probePassed, high)
		if r.Signal != account.InspectionHigh {
			t.Fatalf("stale streak %+v", r)
		}
		r.LastProbe = r.LastProbe.Add(time.Hour)
		applyInspectionResult(&r, false, probePassed, 5900)
		if r.Signal != "" {
			t.Fatalf("unknown count %+v", r)
		}
		check(time.Hour, inspectionFreshExcellent, false)
	}
}

func TestPoolInspectionDropPriority(t *testing.T) {
	cfg := config.DefaultPoolInspectionConfig()
	now := time.Now().UTC()
	at := now.Add(-continuationWindow)
	var cs []account.PoolInspection
	for id := uint64(1); id <= 10; id++ {
		r := account.PoolInspection{Provider: account.ProviderBuild, AccountID: id}
		if id >= 7 {
			r.Passes, r.LastProbe, r.LastPass = 2, at, at
			r.Signal = account.InspectionDrop
		}
		cs = append(cs, r)
	}
	cs[0].Failures = 1
	cs[6].LeaseUntil = now.Add(time.Minute)
	cs[9].Signal = account.InspectionRepeatedHigh
	st := PoolInspectionStatus{}
	due, ranks := inspectionPlan(cfg, now, cs, nil, map[uint64]time.Time{8: now.Add(time.Minute)}, &st, false)
	if len(due) != 7 || due[0].AccountID != 9 || due[1].AccountID != 1 || ranks[10] != inspectionConfirmed {
		t.Fatalf("due=%v ranks=%v", due, ranks)
	}
	ranks.withholdPending([]uint64{10}, &st)
	if ranks[10] != 0 || st.Fresh != 0 || st.Reviewing != 1 {
		t.Fatalf("pending %+v %v", st, ranks)
	}
}

func TestPoolInspectionConfirmationSlots(t *testing.T) {
	now := time.Now().UTC()
	cfg := config.DefaultPoolInspectionConfig()
	cfg.IdleConcurrency = 1
	var cs []account.PoolInspection
	for _, p := range []account.Provider{account.ProviderBuild, account.ProviderConsole} {
		for i, age := range []time.Duration{8 * time.Hour, 7 * time.Hour, time.Hour} {
			at := now.Add(-age)
			r := account.PoolInspection{AccountID: uint64(len(cs) + 1), Provider: p, LastPass: at, LastProbe: at, Passes: 1}
			if i > 0 {
				r.Signal = account.InspectionHigh
			}
			cs = append(cs, r)
		}
	}
	for i, id := range []uint64{3, 6, 1, 4} {
		st := PoolInspectionStatus{Used: 7 + i*8}
		due, _ := inspectionPlan(cfg, now, cs, nil, nil, &st, false)
		if len(due) != 1 || due[0].AccountID != id {
			t.Fatalf("used=%d got %v want %d", st.Used, due, id)
		}
	}
}
