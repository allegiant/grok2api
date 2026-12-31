package gateway

import (
	"context"
	"maps"
	"sort"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/domain/settings"
)

// Test results include accounts in recovery. Scheduling counters only include candidates.
// Leave the snapshot time unset until both providers have been read.
type PoolInspectionStatus struct {
	Enabled         bool       `json:"enabled"`
	Mode            string     `json:"mode"`
	Load            int        `json:"load"`
	Concurrency     int        `json:"concurrency"`
	Running         int        `json:"running"`
	RecoveryDue     *int       `json:"recoveryDue,omitempty"`
	RecoveryRunning int        `json:"recoveryRunning"`
	TestAvailable   int        `json:"testAvailable"`
	TestUnavailable int        `json:"testUnavailable"`
	CodingPassed    int        `json:"codingPassed"`
	CodingFailed    int        `json:"codingFailed"`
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

func (s *Service) inspectionCandidates(ctx context.Context, now time.Time) ([]account.PoolInspection, []uint64, error) {
	var values []account.PoolInspection
	var uncached []uint64
	for _, p := range []account.Provider{account.ProviderBuild, account.ProviderConsole} {
		adapter, ok := s.providers.Responses(p)
		if !ok {
			continue
		}
		_, canLookup := adapter.(consoleInspectionKeyReader)
		q := s.providers.QuotaMode(p, thinkingRecoveryModel)
		cs, err := s.selector.loadCandidates(ctx, p, 0, thinkingRecoveryModel, q, now, false)
		if err != nil {
			return nil, nil, err
		}
		health := s.selector.routingHealthSnapshot(p, now)
		consumed := s.selector.quotaConsumptionSnapshot(p)
		var consoleReady map[uint64]bool
		if p == account.ProviderConsole {
			ids, err := s.pool.store.ConsolePoolInspectionIDs(ctx)
			if err != nil {
				return nil, nil, err
			}
			consoleReady = make(map[uint64]bool, len(ids))
			for _, id := range ids {
				consoleReady[id] = true
			}
		}
		for _, c := range cs {
			v := applyHealthSnapshot(c.Credential, health)
			if !v.Enabled || v.AuthStatus != account.AuthStatusActive ||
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
			if p == account.ProviderConsole && !consoleReady[v.ID] {
				if canLookup {
					uncached = append(uncached, v.ID)
				}
				continue
			}
			values = append(values, account.PoolInspection{Provider: p, AccountID: v.ID})
		}
	}
	return values, uncached, nil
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
type codingGradesKey struct{}
type inspectionRanks map[uint64]int

// Freshness guards routing across providers. It is not a separate test result.
const (
	inspectionValid        = 1
	inspectionFresh        = 2
	inspectionRepeated     = 3
	inspectionFirstTool    = 3
	inspectionBothTools    = 4
	inspectionSampleStride = 8
	// One active coding session, a parallel tool branch and a spare.
	consoleReserveTarget = 3
)

func inspectionLifetime(c settings.PoolInspectionConfig, r account.PoolInspection) time.Duration {
	if r.Passes >= 2 {
		return time.Duration(c.ExcellentHours) * time.Hour
	}
	return time.Duration(c.HealthyHours) * time.Hour
}

// A continuation hold comes from a confirmed wrong answer. It can outlive
// the inspection row or overlap it, so prefer the hold and count each ID once.
func (st *PoolInspectionStatus) countTestResults(c settings.PoolInspectionConfig, now time.Time, records []account.PoolInspection, heldIDs []uint64) {
	held := make(map[uint64]bool, len(heldIDs))
	for _, id := range heldIDs {
		held[id] = true
	}
	st.TestAvailable, st.TestUnavailable = 0, len(held)
	for _, r := range records {
		if held[r.AccountID] {
			continue
		}
		switch r.Verdict() {
		case account.InspectionUnavailable:
			st.TestUnavailable++
		case account.InspectionAvailable:
			if now.Before(r.LastPass.Add(inspectionLifetime(c, r))) {
				st.TestAvailable++
			}
		}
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

// Only recently verified candidates already eligible for a routing bonus
// can receive the extra preference. Failures reset the consecutive pass count.
func (ranks inspectionRanks) forToolHistory(records []account.PoolInspection) inspectionRanks {
	out := maps.Clone(ranks)
	for _, row := range records {
		if row.Passes >= 2 && row.Failures == 0 && ranks[row.AccountID] == inspectionFresh {
			out[row.AccountID] = inspectionRepeated
		}
	}
	return out
}

func (p *poolInspector) rankTools(ctx context.Context) context.Context {
	return p.rankToolHistory(ctx, false)
}

// The published map is immutable. Do not use a stale snapshot indefinitely
// if scanning stops because of a database error or sustained high load.
func (p *poolInspector) rankToolHistory(ctx context.Context, long bool) context.Context {
	return p.rankRequest(ctx, qualityRequest{longToolHistory: long})
}

func (p *poolInspector) rankRequest(ctx context.Context, request qualityRequest) context.Context {
	if p == nil {
		return ctx
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.status.Mode != "cooldown" || !p.status.Enabled || p.status.UpdatedAt == nil ||
		time.Since(*p.status.UpdatedAt) > max(continuationWindow, 2*time.Duration(p.cfg.TickSeconds)*time.Second) {
		return ctx
	}
	ranks := p.ranks
	// Repeated inventory passes cannot establish coding proficiency. Keep
	// the base freshness and let coding grades and reserves decide ties.
	if request.firstAutoTool && p.firstToolRanks != nil {
		ranks = p.firstToolRanks
	} else if request.longToolHistory && !request.coding && p.historyRanks != nil {
		ranks = p.historyRanks
	}
	if len(ranks) == 0 {
		return ctx
	}
	// A proactive probe may already be running when a new request arrives.
	// Withdraw positive preferences only, leaving bindings and fallback
	// capacity intact. Never mutate a snapshot held by another request.
	cloned := false
	for id := range p.running {
		if ranks[id] > 0 {
			if !cloned {
				ranks = maps.Clone(ranks)
				cloned = true
			}
			delete(ranks, id)
		}
	}
	// Publish one effective rank to normal selection, retries, quota checks
	// and turn reservations. Never promote an account under review. A recent
	// task failure ranks below untested peers but does not remove capacity.
	if request.useTaskGrades() && len(p.coding) > 0 {
		if !cloned {
			ranks = maps.Clone(ranks)
		}
		for id, pass := range p.coding {
			if !pass {
				ranks[id] = -1
			} else if ranks[id] > 0 {
				ranks[id] = inspectionCoding
			}
		}
		ctx = context.WithValue(ctx, codingGradesKey{}, p.coding)
	}
	return context.WithValue(ctx, inspectionRanksKey{}, ranks)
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
		free := !r.LeaseUntil.After(now) && !skip[r.AccountID].After(now) && now.Sub(r.FirstToolProbeAt) >= continuationWindow
		switch {
		case r.Failures > 0:
			ranks[r.AccountID] = -1
			status.Suspect++
			wait := time.Duration(c.SuspectHours) * time.Hour
			if now.Before(r.LastProbe.Add(wait)) {
				continue
			}
		case r.Passes > 0 && !r.LastPass.IsZero() && now.Before(r.LastPass.Add(lifetime)):
			status.Healthy++
			if r.Passes >= 2 {
				status.Excellent++
			}
			reviewDue := !now.Before(r.LastPass.Add(min(lifetime/4, 2*time.Hour)))
			ranks[r.AccountID] = inspectionValid
			if !reviewDue {
				ranks[r.AccountID] = inspectionFresh
				status.Fresh++
				if r.Provider == account.ProviderConsole {
					freshConsole++
				}
			}
			// At most one early sample per pass.
			if reviewDue && free && r.LastProbe.Equal(r.LastPass) {
				samples[i] = append(samples[i], r)
			}
			continue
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
	// Recheck due failures, then unseen accounts and oldest results.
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
	due = interleavePassSamples(due, samples, status.Used, c.IdleConcurrency)
	status.Due = len(due)
	return due, ranks
}

func reserveConsoleSample(samples []account.PoolInspection) (account.PoolInspection, bool) {
	var best account.PoolInspection
	for _, r := range samples {
		if r.Passes > best.Passes || r.Passes == best.Passes && r.LastPass.After(best.LastPass) {
			best = r
		}
	}
	return best, best.Passes > 0
}

// Reserve occasional positions in the existing budget, not a new worker.
// Rotate the sample provider independently: the stride itself is even.
func interleavePassSamples(due []account.PoolInspection, samples [2][]account.PoolInspection, used, capacity int) []account.PoolInspection {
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
		q := samples[i]
		due = append(due, account.PoolInspection{})
		copy(due[slot+1:], due[slot:])
		due[slot] = q[0]
		samples[i] = q[1:]
	}
	return due
}
