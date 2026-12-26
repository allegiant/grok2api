package gateway

import (
	"bytes"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/domain/clientkey"
)

func TestFirstOutputTimeoutQueue(t *testing.T) {
	s := NewService(nil, nil, nil, nil, nil, nil, nil, 1)
	scope := clientkey.AccountScope{Providers: clientkey.ProviderScopeBuild | clientkey.ProviderScopeConsole, Tiers: clientkey.TierScopeFree}
	build := account.Credential{ID: 1, Provider: account.ProviderBuild}
	console := account.Credential{ID: 2, Provider: account.ProviderConsole, ConsoleAPIKeyID: "test"}
	s.ConfigureContinuationCheck("off")
	s.observeFirstOutputTimeout(build, 9, "quota", scope)
	s.ConfigureContinuationCheck("verify")
	m := s.continuationCheck
	s.observeFirstOutputTimeout(account.Credential{ID: 3, Provider: account.ProviderBuild, BuildAPIFallback: true}, 9, "quota", scope)
	s.observeFirstOutputTimeout(account.Credential{ID: 4, Provider: account.ProviderConsole}, 9, "quota", scope)
	for _, c := range []account.Credential{build, console} {
		want := continuationTarget{c.Provider, c.ID, 9, "quota", scope}
		m.observe(time.Now(), want, "one", withoutSummary)
		m.observe(time.Now(), want, "two", textWithoutSummary)
		s.observeFirstOutputTimeout(c, 9, "quota", scope)
		s.observeFirstOutputTimeout(c, 10, "other", scope)
		if len(m.queue) != 1 {
			t.Fatalf("unexpected number of checks: %d", len(m.queue))
		}
		j := <-m.queue
		h := m.history[c.ID]
		if j.target != want || j.signal != firstOutputTimedOut || h.responseID != "" || h.textID != "" || !h.last.IsZero() || !h.textAt.IsZero() {
			t.Fatal("timeout lost account scope or inherited old response evidence")
		}
		if !m.current(j, false) {
			t.Fatal("missing pending check")
		}
		m.observe(time.Now(), want, "summary", textWithSummary)
		if m.current(j, true) || m.observe(j.at.Add(time.Second), want, "", firstOutputTimedOut) || !m.observe(j.at.Add(continuationWindow), want, "", firstOutputTimedOut) {
			t.Fatal("summary or per-account window ignored")
		}
		<-m.queue
	}
}

func TestFirstOutputTimeoutPriority(t *testing.T) {
	var s Service
	s.ConfigureContinuationCheck("cooldown")
	m := s.continuationCheck
	now := time.Now()
	for i := 0; i < cap(m.queue); i++ {
		target := continuationTarget{provider: account.ProviderBuild, id: uint64(i + 1)}
		if m.observe(now, target, "", firstOutputTimedOut) != (i < cap(m.queue)/2) {
			t.Fatal("timeout consumed a slot reserved for explicit failures")
		}
		target.route = 7
		m.observe(now, target, "required", missingFunction)
		m.observe(now, target, "", firstOutputTimedOut)
		m.observe(now, target, "text", textWithSummary)
	}
	if len(m.queue) != cap(m.queue) || m.observe(now, continuationTarget{id: 100}, "", firstOutputTimedOut) {
		t.Fatal("expected one check per account and a bounded queue")
	}
	for len(m.queue) > 0 {
		j := <-m.queue
		if j.signal != missingFunction || j.target.route != 7 || !m.current(j, true) {
			t.Fatal("timeout suppressed a stronger signal")
		}
	}
}

func TestFirstOutputTimeoutReference(t *testing.T) {
	body, _ := inventoryProbe(inventoryReferenceSeed)
	bad := continuationSSE("id", continuationText, 400)
	for _, tc := range []struct {
		name, mode, stream string
		blocked            bool
	}{
		{"confirmed", "cooldown", bad, true},
		{"verify only", "verify", bad, false},
		{"summary", "cooldown", referenceDelta + bad, false},
		{"unknown input", "cooldown", strings.Replace(bad, "32200", "32201", 1), false},
		{"incomplete", "cooldown", strings.ReplaceAll(bad, "completed", "incomplete"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newQualityAttemptFixture(t, scriptedBuildResponse{status: 200, body: tc.stream})
			s, c := f.service, f.credentials[0]
			s.ConfigureContinuationCheck(tc.mode)
			s.observeFirstOutputTimeout(c, 0, "", clientkey.AccountScope{})
			if len(s.continuationCheck.queue) != 1 || len(f.adapter.Attempts()) != 0 {
				t.Fatal("expected exactly one deferred check")
			}
			s.runContinuationJob(t.Context(), <-s.continuationCheck.queue)
			if got := f.adapter.Attempts(); len(got) != 1 || got[0] != c.ID || !bytes.Equal(f.adapter.requestBodies[0], body) {
				t.Fatal("expected one fixed question on the timed-out account")
			}
			lease, err := s.selector.AcquirePinned(t.Context(), c.Provider, c.ID, 0, thinkingRecoveryModel, "", true)
			if lease != nil {
				lease.Release()
			}
			var blocked *SelectionUnavailableError
			if tc.blocked && (!errors.As(err, &blocked) || blocked.Reason != SelectionModelCooling) || !tc.blocked && err != nil {
				t.Fatalf("expected blocked=%t, got %v", tc.blocked, err)
			}
		})
	}
}
