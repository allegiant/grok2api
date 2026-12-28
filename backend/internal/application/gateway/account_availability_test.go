package gateway

import (
	"testing"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
)

func TestAccountAvailabilityNormalTraffic(t *testing.T) {
	s := &Service{selector: &Selector{}}
	s.selector.SetThinkingRecovery(true)
	now := time.Now().UTC()
	later, past := now.Add(time.Hour), now.Add(-time.Hour)
	consumed := map[accountQuotaConsumptionKey]int{{accountID: 7, mode: "console"}: 1}
	for _, test := range []struct {
		name, reason string
		set          func(*account.RoutingCandidate)
	}{
		{"ungraded", "", func(c *account.RoutingCandidate) {}},
		{"disabled", "disabled", func(c *account.RoutingCandidate) { c.Credential.Enabled = false }},
		{"expired login", "reauthRequired", func(c *account.RoutingCandidate) { c.Credential.AuthStatus = account.AuthStatusReauthRequired }},
		{"unsupported", "unsupported", func(c *account.RoutingCandidate) { c.ModelCapabilityKnown = true }},
		{"model", "modelCooldown", func(c *account.RoutingCandidate) { c.ModelQuotaBlock = &account.ModelQuotaBlock{CooldownUntil: later} }},
		{"expired model", "", func(c *account.RoutingCandidate) { c.ModelQuotaBlock = &account.ModelQuotaBlock{CooldownUntil: past} }},
		{"egress", "egressCooldown", func(c *account.RoutingCandidate) {
			c.EgressLeaseBlock = &account.EgressLeaseBlock{AccountID: 7, NodeID: 11, CooldownUntil: later}
		}},
		{"health", "cooldown", func(c *account.RoutingCandidate) { c.Credential.CooldownUntil = &later }},
		{"last unit consumed", "waitingReset", func(c *account.RoutingCandidate) { c.QuotaWindow = &account.QuotaWindow{Mode: "console", Remaining: 1} }},
		{"probe", "probing", func(c *account.RoutingCandidate) {
			c.QuotaRecovery = &account.QuotaRecovery{Status: account.QuotaRecoveryStatusProbing}
		}},
		{"console strike expires", "", func(c *account.RoutingCandidate) {
			c.Credential.CooldownUntil, c.Credential.LastError = &past, lastErrorMissingThinking
		}},
		{"build waits for check", "review", func(c *account.RoutingCandidate) {
			c.Credential.Provider = account.ProviderBuild
			c.Credential.CooldownUntil, c.Credential.LastError = &past, lastErrorMissingThinking
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := account.RoutingCandidate{Credential: account.Credential{ID: 7, Provider: account.ProviderConsole, Enabled: true, AuthStatus: account.AuthStatusActive}}
			test.set(&c)
			got := s.candidateAvailability(c, "", now, consumed, false)
			if got.Available != (test.reason == "") || got.Reason != test.reason {
				t.Fatalf("got %+v, want reason %q", got, test.reason)
			}
		})
	}
}
