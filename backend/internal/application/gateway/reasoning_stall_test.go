package gateway

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/infra/provider"
	"github.com/chenyme/grok2api/backend/internal/pkg/neterror"
)

type stallProbeAdapter struct {
	*scriptedBuildAdapter
	enabled []bool
}

func (a *stallProbeAdapter) ForwardResponse(ctx context.Context, req provider.ResponseResourceRequest) (*provider.Response, error) {
	a.enabled = append(a.enabled, req.GuardSummaryOnly)
	return a.scriptedBuildAdapter.ForwardResponse(ctx, req)
}

func TestReasoningStallTriggersIsolatedCheck(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		cool   bool
	}{
		{"wrong tool", 200, true}, {"rate limit", 429, false}, {"billing", 402, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newQualityAttemptFixture(t, scriptedBuildResponse{status: 200, body: "data: {}\n\n"})
			s := f.service
			s.ConfigureContinuationCheck("cooldown")
			id := f.credentials[0].ID
			a := &stallProbeAdapter{scriptedBuildAdapter: f.adapter}
			s.providers = provider.NewRegistry(a)
			ranks := inspectionRanks{id: inspectionConfirmed, 42: inspectionFresh}
			s.pool = &poolInspector{status: PoolInspectionStatus{Mode: "cooldown", Enabled: true, Fresh: 2}, ranks: ranks}
			a.responses[id] = append(a.responses[id], scriptedBuildResponse{status: tc.status, body: continuationSSE("probe", continuationText, 125)})
			res, err := s.CreateResponse(t.Context(), Input{RequestID: "stall-1", ClientKey: f.key, PublicModel: thinkingRecoveryModel, Streaming: true, Body: []byte(`{"model":"grok-4.7","stream":true,"input":"PRIVATE_TASK","reasoning":{"effort":"xhigh"},"tools":[{"type":"function","name":"read_file"}]}`)})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := io.ReadAll(res.Body); err != nil {
				t.Fatal(err)
			}
			res.Finalize(Usage{OutputObserved: true}, "", neterror.ReasoningStallCode)
			res.Body.Close()
			m := s.continuationCheck
			if len(m.queue) != 1 || len(a.Attempts()) != 1 || !a.enabled[0] {
				t.Fatalf("queue=%d attempts=%v guard=%v", len(m.queue), a.Attempts(), a.enabled)
			}
			if ranks[id] != inspectionConfirmed || s.pool.ranks[id] != 0 || s.pool.status.Reviewing != 1 {
				t.Fatal("routing bonus not withheld atomically")
			}
			j := <-m.queue
			if j.target.id != id || j.signal != reasoningStall {
				t.Fatal("wrong review")
			}
			s.runContinuationJob(t.Context(), j)
			if attempts := a.Attempts(); len(attempts) != 2 || attempts[1] != id || a.enabled[1] || bytes.Contains(a.requestBodies[1], []byte("PRIVATE_TASK")) {
				t.Fatalf("unsafe or missing probe: %v", attempts)
			}
			lease, err := s.selector.AcquirePinned(t.Context(), account.ProviderBuild, id, 0, thinkingRecoveryModel, "", true)
			if lease != nil {
				lease.Release()
			}
			var blocked *SelectionUnavailableError
			if tc.cool && (!errors.As(err, &blocked) || blocked.Reason != SelectionModelCooling) || !tc.cool && err != nil {
				t.Fatalf("cool=%t err=%v", tc.cool, err)
			}
		})
	}
}

func TestReasoningStallRankRecovery(t *testing.T) {
	now := time.Now()
	for _, tc := range []struct {
		name      string
		age, pass time.Duration
		want      int
	}{
		{"old pass", time.Minute, -time.Minute, 0},
		{"rechecked", time.Minute, time.Second, inspectionConfirmed},
		{"expired", continuationWindow, -time.Second, inspectionConfirmed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := &poolInspector{status: PoolInspectionStatus{Enabled: true, Mode: "cooldown"}}
			p.flagReasoningStall(1, now)
			p.flagReasoningStall(2, now)
			st := PoolInspectionStatus{Fresh: 1}
			ranks := inspectionRanks{1: inspectionConfirmed, 2: -1}
			p.applyStalls(now.Add(tc.age), []account.PoolInspection{{AccountID: 1, LastPass: now.Add(tc.pass)}}, ranks, &st)
			if ranks[1] != tc.want || ranks[2] != -1 || st.Fresh+st.Reviewing != 1 {
				t.Fatalf("ranks=%v status=%+v", ranks, st)
			}
		})
	}
}

func TestReasoningStallBothProvidersDeduplicate(t *testing.T) {
	for _, kind := range []account.Provider{account.ProviderConsole, account.ProviderBuild} {
		s := &Service{}
		s.ConfigureContinuationCheck("cooldown")
		m := s.continuationCheck
		target := continuationTarget{provider: kind, id: 21}
		now := time.Now()
		if !m.observe(now, target, "first", reasoningStall) || m.observe(now, target, "second", reasoningStall) || len(m.queue) != 1 {
			t.Fatalf("%s duplicate review", kind)
		}
		if !m.current(<-m.queue, true) || m.observe(now.Add(time.Minute), target, "third", reasoningStall) {
			t.Fatal("review window ignored")
		}
	}
}
