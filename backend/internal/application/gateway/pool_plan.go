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
	Fresh           int        `json:"fresh"`
	Reviewing       int        `json:"reviewing"`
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

// The configured lifetime still bounds eligibility and routine rechecks.
// Prefer a recent, verified result over an older pass of either grade.
const (
	inspectionValid          = 1
	inspectionFresh          = 2
	inspectionFreshExcellent = 3
	inspectionConfirmed      = 4
	inspectionSampleStride   = 8
	// One active coding session, a parallel tool branch and a spare.
	consoleReserveTarget = 3
)

func inspectionLifetime(c settings.PoolInspectionConfig, r account.PoolInspection) time.Duration {
	if r.Passes >= 2 {
		return time.Duration(c.ExcellentHours) * time.Hour
	}
	return time.Duration(c.HealthyHours) * time.Hour
}

// The signal only narrows the extra priority window. A low passing
// result retains its full healthy lifetime and may be sampled sooner.
func inspectionReviewAfter(r account.PoolInspection, lifetime time.Duration) time.Duration {
	window := lifetime / 4
	switch r.Signal {
	case account.InspectionDrop:
		return min(window, continuationWindow)
	case account.InspectionHigh:
		return min(window, time.Hour)
	case account.InspectionRepeatedHigh, account.InspectionLow:
		return min(window, 2*time.Hour)
	}
	return window
}

func inspectionPassRank(r account.PoolInspection, reviewDue bool) int {
	switch {
	case reviewDue || r.Signal == account.InspectionLow || r.Signal == account.InspectionDrop:
		return inspectionValid
	case r.Signal == account.InspectionRepeatedHigh && r.Passes >= 2:
		return inspectionConfirmed
	case r.Passes >= 2:
		return inspectionFreshExcellent
	default:
		return inspectionFresh
	}
}

// Apply only to a newly built, unpublished snapshot. A pending business
// check is a reason to withhold a bonus, never a failed inventory answer.
func (ranks inspectionRanks) withholdPending(pending []uint64, status *PoolInspectionStatus) {
	for _, id := range pending {
		if ranks[id] >= inspectionFresh {
			status.Fresh--
		}
		if ranks[id] > 0 {
			status.Reviewing++
			delete(ranks, id)
		}
	}
}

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

func inspectionPlan(c settings.PoolInspectionConfig, now time.Time, candidates, records []account.PoolInspection, skip map[uint64]time.Time, status *PoolInspectionStatus, resuming bool) ([]account.PoolInspection, inspectionRanks) {
	ranks := make(inspectionRanks, len(records))
	byID := make(map[uint64]account.PoolInspection, len(records))
	for _, r := range records {
		byID[r.AccountID] = r
	}
	status.Eligible = len(candidates)
	status.Target = (status.Eligible*c.TargetPercent + 99) / 100
	status.UpdatedAt = &now
	var queues, samples [2][]account.PoolInspection
	freshConsole := 0
	for _, r := range candidates {
		if prev, ok := byID[r.AccountID]; ok && prev.Provider == r.Provider {
			r = prev
		}
		i := 0
		if r.Provider == account.ProviderConsole {
			i = 1
		}
		lifetime := inspectionLifetime(c, r)
		free := !r.LeaseUntil.After(now) && !skip[r.AccountID].After(now)
		switch {
		case r.Failures > 0:
			ranks[r.AccountID] = -1
			status.Suspect++
			wait := time.Duration(c.SuspectHours) * time.Hour
			if r.Signal == account.InspectionDrop {
				wait = min(wait, continuationWindow)
			}
			if now.Before(r.LastProbe.Add(wait)) {
				continue
			}
		case r.Passes > 0 && !r.LastPass.IsZero() && now.Before(r.LastPass.Add(lifetime)):
			status.Healthy++
			if r.Passes >= 2 {
				status.Excellent++
			}
			reviewDue := !now.Before(r.LastPass.Add(inspectionReviewAfter(r, lifetime)))
			ranks[r.AccountID] = inspectionPassRank(r, reviewDue)
			if ranks[r.AccountID] >= inspectionFresh {
				status.Fresh++
				if r.Provider == account.ProviderConsole {
					freshConsole++
				}
			}
			// At most one early sample per pass. A drop enters the priority
			// queue even if there is no sample slot in the next batch.
			if !reviewDue || !free || !r.LastProbe.Equal(r.LastPass) {
				continue
			}
			if r.Signal != account.InspectionDrop {
				samples[i] = append(samples[i], r)
				continue
			}
		default:
			status.Unknown++
			if now.Before(r.LastProbe.Add(continuationWindow)) {
				continue
			}
		}
		if !free {
			continue
		}
		queues[i] = append(queues[i], r)
	}
	// Interleave providers even when their IDs were imported in large blocks.
	// Recheck drops and due suspects, then unseen accounts and oldest results.
	for _, q := range queues {
		sort.Slice(q, func(i, j int) bool {
			a, b := q[i], q[j]
			if (a.Signal == account.InspectionDrop) != (b.Signal == account.InspectionDrop) {
				return a.Signal == account.InspectionDrop
			}
			if (a.Failures > 0) != (b.Failures > 0) {
				return a.Failures > 0
			}
			if !a.LastProbe.Equal(b.LastProbe) {
				return a.LastProbe.Before(b.LastProbe)
			}
			return a.AccountID < b.AccountID
		})
	}
	due := make([]account.PoolInspection, 0, len(queues[0])+len(queues[1]))
	for i := 0; i < max(len(queues[0]), len(queues[1])); i++ {
		for j := 0; j < 2; j++ {
			q := queues[(j+status.Used)%2]
			if i < len(q) {
				due = append(due, q[i])
			}
		}
	}
	// A single pass can be spent by concurrent requests. Give an eligible
	// Console recheck the first slot during restart, then only at stride
	// boundaries. Keep the ordinary queue and all admission limits intact.
	if status.Mode == "cooldown" && freshConsole < consoleReserveTarget && (resuming || status.Used%inspectionSampleStride == 0) {
		if r, ok := reserveConsoleSample(samples[1]); ok {
			due = append([]account.PoolInspection{r}, due...)
			status.Due = len(due)
			return due, ranks
		}
	}
	due = interleavePassSamples(due, samples, status.Used, c.IdleConcurrency, now)
	status.Due = len(due)
	return due, ranks
}

func reserveConsoleSample(samples []account.PoolInspection) (account.PoolInspection, bool) {
	var best account.PoolInspection
	for _, r := range samples {
		if r.Signal == account.InspectionLow {
			continue
		}
		if r.Passes > best.Passes || r.Passes == best.Passes && r.LastPass.After(best.LastPass) {
			best = r
		}
	}
	return best, best.Passes > 0
}

// Reserve occasional positions in the existing budget, not a new worker.
// Rotate the sample provider independently: the stride itself is even.
func interleavePassSamples(due []account.PoolInspection, samples [2][]account.PoolInspection, used, capacity int, now time.Time) []account.PoolInspection {
	slot := inspectionSampleStride - 1 - used%inspectionSampleStride
	// An idle queue cannot advance the stride. Allow one due sample
	// when there is no regular work to displace.
	if len(due) == 0 {
		slot = 0
	}
	if slot >= capacity || slot > len(due) || len(samples[0])+len(samples[1]) == 0 {
		return due
	}
	for _, q := range samples {
		sort.Slice(q, func(i, j int) bool {
			if !q[i].LastPass.Equal(q[j].LastPass) {
				return q[i].LastPass.Before(q[j].LastPass)
			}
			return q[i].AccountID < q[j].AccountID
		})
	}
	// Only the first batch can be dispatched before the next scan.
	for ; slot <= len(due) && slot < capacity; slot += inspectionSampleStride {
		i := (used + slot) / inspectionSampleStride % 2
		if len(samples[i]) == 0 {
			i = 1 - i
		}
		if len(samples[i]) == 0 {
			break
		}
		// Reserve alternate pairs of sample slots for a first high that
		// can still be corroborated. Keep oldest-first slots for every
		// provider even with a steady backlog of high results.
		q := samples[i]
		pick := 0
		if (used+slot)/inspectionSampleStride%4 < 2 {
			for j, r := range q {
				if r.Signal == account.InspectionHigh && r.Signal.CanConfirm(now.Sub(r.LastPass)) {
					pick = j
					break
				}
			}
		}
		due = append(due, account.PoolInspection{})
		copy(due[slot+1:], due[slot:])
		due[slot] = q[pick]
		samples[i] = append(q[:pick], q[pick+1:]...)
	}
	return due
}
