package gateway

import (
	"context"
	"sort"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/domain/settings"
)

// Counts describe routable accounts only. Excellent is a subset of healthy.
// Leave the snapshot time unset until both providers have been read.
type PoolInspectionStatus struct {
	Enabled         bool       `json:"enabled"`
	Mode            string     `json:"mode"`
	Load            int        `json:"load"`
	Concurrency     int        `json:"concurrency"`
	Running         int        `json:"running"`
	RecoveryDue     *int       `json:"recoveryDue,omitempty"`
	RecoveryRunning int        `json:"recoveryRunning"`
	Eligible        int        `json:"eligible"`
	Healthy         int        `json:"healthy"`
	Excellent       int        `json:"excellent"`
	Suspect         int        `json:"suspect"`
	Unknown         int        `json:"unknown"`
	Target          int        `json:"target"`
	Due             int        `json:"due"`
	Used            int        `json:"used"`
	Budget          int        `json:"budget"`
	PausedUntil     *time.Time `json:"pausedUntil,omitempty"`
	UpdatedAt       *time.Time `json:"updatedAt,omitempty"`
	Reason          string     `json:"reason"`
}

func (s *Service) inspectionCandidates(ctx context.Context, now time.Time) ([]account.PoolInspection, error) {
	var values []account.PoolInspection
	for _, p := range []account.Provider{account.ProviderBuild, account.ProviderConsole} {
		if _, ok := s.providers.Responses(p); !ok {
			continue
		}
		q := s.providers.QuotaMode(p, thinkingRecoveryModel)
		cs, err := s.selector.loadCandidates(ctx, p, 0, thinkingRecoveryModel, q, now, false)
		if err != nil {
			return nil, err
		}
		health := s.selector.routingHealthSnapshot(p, now)
		consumed := s.selector.quotaConsumptionSnapshot(p)
		var consoleReady map[uint64]bool
		if p == account.ProviderConsole {
			ids, err := s.pool.store.ConsolePoolInspectionIDs(ctx)
			if err != nil {
				return nil, err
			}
			consoleReady = make(map[uint64]bool, len(ids))
			for _, id := range ids {
				consoleReady[id] = true
			}
		}
		for _, c := range cs {
			v := applyHealthSnapshot(c.Credential, health)
			if !v.Enabled || v.AuthStatus != account.AuthStatusActive ||
				p == account.ProviderConsole && !consoleReady[v.ID] ||
				p == account.ProviderBuild && (!continuationAccount(v) || !v.ExpiresAt.After(now.Add(thinkingRecoveryTimeout))) ||
				!s.selector.candidateSupportsModel(p, thinkingRecoveryModel, q, c) ||
				!modelBlockedUntil(c, now, false).IsZero() || candidateEgressLeaseCooling(c, v, now) ||
				v.CooldownUntil != nil && v.CooldownUntil.After(now) || s.selector.awaitingThinkingRecovery(&v, now) ||
				c.QuotaRecovery != nil && c.QuotaRecovery.Status != account.QuotaRecoveryStatusActive ||
				c.Billing != nil && c.Billing.IsExhausted(v.MinimumRemaining) || quotaWindowExhausted(c, consumed) {
				continue
			}
			if _, limited := s.activeTeamModelRateLimit(v, thinkingRecoveryModel, now); limited {
				continue
			}
			values = append(values, account.PoolInspection{Provider: p, AccountID: v.ID})
		}
	}
	return values, nil
}

func inspectionLoadLimit(c settings.PoolInspectionConfig, load int) int {
	if !c.Enabled || load >= c.HighLoad {
		return 0
	}
	capacity := c.NormalConcurrency
	if load == 0 {
		capacity = c.IdleConcurrency
	} else if load <= c.LowLoad {
		capacity = c.LowConcurrency
	}
	return capacity
}

func inspectionCapacity(c settings.PoolInspectionConfig, load, healthy, total int) int {
	capacity := inspectionLoadLimit(c, load)
	if total == 0 || capacity == 0 {
		return 0
	}
	switch {
	case healthy*100 >= max(50, c.TargetPercent)*total:
		return 1
	case healthy*100 >= c.TargetPercent*total:
		return (capacity + 1) / 2
	}
	return capacity
}

type inspectionRanksKey struct{}
type inspectionRanks map[uint64]int

// The published map is immutable. Do not use a stale snapshot indefinitely
// if scanning stops because of a database error or sustained high load.
func (p *poolInspector) rankTools(ctx context.Context) context.Context {
	if p == nil {
		return ctx
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.status.Mode != "cooldown" || !p.status.Enabled || len(p.ranks) == 0 || p.status.UpdatedAt == nil ||
		time.Since(*p.status.UpdatedAt) > max(continuationWindow, 2*time.Duration(p.cfg.TickSeconds)*time.Second) {
		return ctx
	}
	return context.WithValue(ctx, inspectionRanksKey{}, p.ranks)
}

func inspectionPlan(c settings.PoolInspectionConfig, now time.Time, candidates, records []account.PoolInspection, skip map[uint64]time.Time, status *PoolInspectionStatus) ([]account.PoolInspection, inspectionRanks) {
	ranks := make(inspectionRanks, len(records))
	byID := make(map[uint64]account.PoolInspection, len(records))
	for _, r := range records {
		byID[r.AccountID] = r
	}
	status.Eligible = len(candidates)
	status.Target = (status.Eligible*c.TargetPercent + 99) / 100
	status.UpdatedAt = &now
	var queues [2][]account.PoolInspection
	for _, r := range candidates {
		if prev, ok := byID[r.AccountID]; ok && prev.Provider == r.Provider {
			r = prev
		}
		hours := c.HealthyHours
		if r.Passes >= 2 {
			hours = c.ExcellentHours
		}
		switch {
		case r.Failures > 0:
			ranks[r.AccountID] = -1
			status.Suspect++
			if now.Before(r.LastProbe.Add(time.Duration(c.SuspectHours) * time.Hour)) {
				continue
			}
		case r.Passes > 0 && now.Before(r.LastPass.Add(time.Duration(hours)*time.Hour)):
			ranks[r.AccountID] = 1
			status.Healthy++
			if r.Passes >= 2 {
				status.Excellent++
			}
			continue
		default:
			status.Unknown++
			if now.Before(r.LastProbe.Add(continuationWindow)) {
				continue
			}
		}
		if r.LeaseUntil.After(now) || skip[r.AccountID].After(now) {
			continue
		}
		i := 0
		if r.Provider == account.ProviderConsole {
			i = 1
		}
		queues[i] = append(queues[i], r)
	}
	// Interleave providers even when their IDs were imported in large blocks.
	// Recheck due suspects, then unseen accounts, then oldest results.
	for _, q := range queues {
		sort.Slice(q, func(i, j int) bool {
			a, b := q[i], q[j]
			if (a.Failures > 0) != (b.Failures > 0) {
				return a.Failures > 0
			}
			if !a.LastProbe.Equal(b.LastProbe) {
				return a.LastProbe.Before(b.LastProbe)
			}
			return a.AccountID < b.AccountID
		})
	}
	status.Due = len(queues[0]) + len(queues[1])
	due := make([]account.PoolInspection, 0, status.Due)
	for i := 0; i < max(len(queues[0]), len(queues[1])); i++ {
		for j := 0; j < 2; j++ {
			q := queues[(j+status.Used)%2]
			if i < len(q) {
				due = append(due, q[i])
			}
		}
	}
	return due, ranks
}
