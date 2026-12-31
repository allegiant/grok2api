package gateway

import (
	"context"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/domain/settings"
)

type poolInspectionStore interface {
	ConsolePoolInspectionIDs(context.Context) ([]uint64, error)
	CacheInspectionConsoleKey(context.Context, account.Credential, string) (bool, error)
	PoolInspections(context.Context, time.Time) ([]account.PoolInspection, int, time.Time, error)
	ClaimPoolInspection(context.Context, account.PoolInspection, time.Time, time.Time, int, int) (bool, error)
	FinishPoolInspection(context.Context, account.PoolInspection, time.Time) (bool, error)
	RecordPoolInspectionPass(context.Context, uint64, account.Provider, time.Time) error
	PoolRecoveryIDs(context.Context) ([]uint64, error)
	PendingContinuationRecoveries(context.Context, string, time.Time) (int, error)
	ClaimPoolContinuationRecovery(context.Context, string, time.Time, time.Time, int) (account.ContinuationRecovery, bool, error)
	PausePoolInspections(context.Context, time.Time) error
}

type poolInspector struct {
	store              poolInspectionStore
	load               func() int
	wake               chan struct{}
	workers            sync.WaitGroup
	mu                 sync.Mutex
	cfg                settings.PoolInspectionConfig
	status             PoolInspectionStatus
	ranks              inspectionRanks
	historyRanks       inspectionRanks
	firstToolRanks     inspectionRanks
	firstToolRunning   bool
	nextFirstTool      time.Time
	nextFirstProvider  account.Provider
	coding             map[uint64]bool
	codingRunning      bool
	nextCoding         time.Time
	nextCodingProvider account.Provider
	running            map[uint64]context.CancelFunc
	borrowed           int // reserved, including claims currently in progress
	recovering         int // claimed jobs, including the independent recovery worker
	recent             map[uint64]time.Time
	unavailable        map[uint64]time.Time
	stalled            map[uint64]time.Time
	keyLookupActive    bool
	keyCursor          uint64
	nextKeyLookup      time.Time
	keyRetry           map[uint64]time.Time
}

// ConfigurePoolInspection is startup-only. Routing and admission need no
// database reads or probes on behalf of an individual client.
func (s *Service) ConfigurePoolInspection(cfg settings.PoolInspectionConfig, load func() int) {
	p := &poolInspector{load: load, wake: make(chan struct{}, 1), running: make(map[uint64]context.CancelFunc), recent: make(map[uint64]time.Time), unavailable: make(map[uint64]time.Time)}
	if s.selector != nil {
		p.store, _ = s.selector.accounts.(poolInspectionStore)
	}
	s.pool = p
	s.UpdatePoolInspection(cfg)
}

func (s *Service) UpdatePoolInspection(cfg settings.PoolInspectionConfig) {
	p := s.pool
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.cfg == cfg && p.status.Mode != "" {
		return
	}
	p.cfg = cfg
	p.ranks = nil
	p.historyRanks = nil
	p.firstToolRanks = nil
	p.coding = nil
	mode := "off"
	if s.continuationCheck != nil {
		mode = "verify"
		if s.continuationCheck.cooldown {
			mode = "cooldown"
		}
	}
	p.status = PoolInspectionStatus{Mode: mode, Enabled: cfg.Enabled && mode != "off", Budget: cfg.DailyBudget, Reason: "starting", PausedUntil: p.status.PausedUntil}
	if !p.status.Enabled {
		p.status.Reason = "disabled"
		clear(p.recent)
		clear(p.stalled)
		for _, cancel := range p.running {
			cancel()
		}
	}
	select {
	case p.wake <- struct{}{}:
	default:
	}
}

// A summary stall removes only the routing bonus. The account remains
// eligible for independent verification.
func (p *poolInspector) flagStalledTurn(id uint64, now time.Time) {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.status.Enabled || p.status.Mode != "cooldown" {
		return
	}
	if p.stalled == nil {
		p.stalled = make(map[uint64]time.Time)
	}
	p.stalled[id] = now
	delete(p.recent, id)
	p.withdrawBonusLocked(id)
}

// A queued review can start between scans. Withdraw the positive scores
// from new plans immediately without changing an existing lease or session.
func (p *poolInspector) pendingReview(id uint64) {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.status.Enabled && p.status.Mode == "cooldown" {
		p.withdrawBonusLocked(id)
	}
}

func (p *poolInspector) withdrawBonusLocked(id uint64) {
	if p.firstToolRanks[id] > 0 {
		p.firstToolRanks = maps.Clone(p.firstToolRanks)
		delete(p.firstToolRanks, id)
	}
	if p.ranks[id] > 0 {
		p.ranks = maps.Clone(p.ranks)
		p.ranks.withholdPending([]uint64{id}, &p.status)
		p.historyRanks = maps.Clone(p.historyRanks)
		delete(p.historyRanks, id)
	}
}

// Called with p.mu held before publishing each new ranking snapshot. Keep
// the penalty through a full queue or an inconclusive check, bounded by the
// existing review window. An older positive sample cannot clear it.
func (p *poolInspector) applyStalls(now time.Time, records []account.PoolInspection, ranks inspectionRanks, st *PoolInspectionStatus) {
	if len(p.stalled) == 0 {
		return
	}
	for _, r := range records {
		if at, ok := p.stalled[r.AccountID]; ok && r.LastPass.After(at) {
			delete(p.stalled, r.AccountID)
		}
	}
	for id, at := range p.stalled {
		if !now.Before(at.Add(continuationWindow)) {
			delete(p.stalled, id)
			continue
		}
		ranks.withholdPending([]uint64{id}, st)
	}
}

func (s *Service) PoolInspectionStatus() PoolInspectionStatus {
	if s == nil || s.pool == nil {
		return PoolInspectionStatus{Mode: "off", Reason: "disabled"}
	}
	p := s.pool
	p.mu.Lock()
	defer p.mu.Unlock()
	out := p.status
	out.Running = len(p.running)
	out.RecoveryRunning = p.recovering
	out.Load = p.load()
	return out
}

// A metered continuation with a live summary and a tool call can defer
// routine sampling. Never use ungraded client arguments to clear a failure.
func (p *poolInspector) deferRoutine(id uint64, now time.Time) {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.status.Enabled && len(p.recent) < 100000 {
		p.recent[id] = now
	}
}

func (p *poolInspector) recordPass(ctx context.Context, t continuationTarget) {
	if p == nil || p.store == nil {
		return
	}
	p.mu.Lock()
	enabled := p.status.Enabled
	p.mu.Unlock()
	if enabled {
		ctx, cancel := context.WithTimeout(ctx, finalizationTimeout)
		defer cancel()
		if err := p.store.RecordPoolInspectionPass(ctx, t.id, t.provider, time.Now().UTC()); err != nil {
			p.fail()
		}
	}
}

func (p *poolInspector) fail() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.status.Enabled {
		p.status.Reason = "error"
		p.status.Concurrency = 0
	}
}

func (s *Service) RunPoolInspection(ctx context.Context) error {
	p := s.pool
	if p == nil {
		<-ctx.Done()
		return ctx.Err()
	}
	defer p.workers.Wait()
	timer := time.NewTimer(time.Hour)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-p.wake:
		case <-timer.C:
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		wait := s.inspectPool(ctx, time.Now().UTC())
		timer.Reset(wait)
	}
}

func (s *Service) inspectPool(ctx context.Context, now time.Time) time.Duration {
	p := s.pool
	p.mu.Lock()
	c, prev := p.cfg, p.status
	if !prev.Enabled {
		p.mu.Unlock()
		return time.Hour
	}
	interval := time.Duration(c.TickSeconds) * time.Second
	if p.load() >= c.HighLoad {
		p.status.Reason, p.status.Concurrency = "busy", 0
		p.mu.Unlock()
		return interval
	}
	p.mu.Unlock()
	if p.store == nil {
		p.fail()
		return interval
	}
	scanCtx, cancel := context.WithTimeout(ctx, finalizationTimeout)
	defer cancel()
	records, used, pause, err := p.store.PoolInspections(scanCtx, now)
	if err != nil {
		s.logger.Warn("pool_inspection_read_failed", "error", err)
		p.fail()
		return interval
	}
	cs, uncached, err := s.inspectionCandidates(scanCtx, now)
	if err != nil {
		s.logger.Warn("pool_inspection_candidates_failed", "error", err)
		p.fail()
		return interval
	}

	skip := make(map[uint64]time.Time)
	m := s.continuationCheck
	m.mu.Lock()
	for id, h := range m.history {
		if h.pending != nil {
			skip[id] = now.Add(continuationWindow)
		} else if h.retryAt.After(now) {
			skip[id] = h.retryAt
		}
	}
	m.mu.Unlock()
	p.mu.Lock()
	for _, r := range records {
		if r.RetryAt.After(now) {
			skip[r.AccountID] = r.RetryAt
		}
		// Live traffic cannot supersede a known test result.
		if r.Verdict() != "" {
			delete(p.recent, r.AccountID)
		}
	}
	for id, at := range p.recent {
		until := at.Add(time.Duration(c.HealthyHours) * time.Hour)
		if !until.After(now) {
			delete(p.recent, id)
		} else {
			skip[id] = until
		}
	}
	for id, until := range p.unavailable {
		if !until.After(now) {
			delete(p.unavailable, id)
		} else {
			skip[id] = until
		}
	}
	for id := range p.running {
		skip[id] = now.Add(thinkingRecoveryTimeout)
	}
	lookupID := p.consoleLookupCandidate(now, uncached, skip)
	if lookupID != 0 {
		cs = append(cs, account.PoolInspection{AccountID: lookupID, Provider: account.ProviderConsole})
	}
	p.mu.Unlock()
	st := PoolInspectionStatus{Mode: prev.Mode, Enabled: true, Budget: c.DailyBudget, Used: used, Reason: "ready"}
	var held []uint64
	if m.cooldown {
		held, err = p.store.PoolRecoveryIDs(scanCtx)
		if err != nil {
			s.logger.Warn("pool_inspection_recoveries_failed", "error", err)
			p.fail()
			return interval
		}
		pending, err := p.store.PendingContinuationRecoveries(scanCtx, thinkingRecoveryModel, now)
		if err != nil {
			s.logger.Warn("pool_inspection_recovery_count_failed", "error", err)
			p.fail()
			return interval
		}
		st.RecoveryDue = &pending
	}
	st.countTestResults(c, now, records, held)
	resuming := !pause.IsZero() && !pause.After(now) && now.Before(pause.Add(account.InspectionResumeWindow))
	due, ranks := inspectionPlan(c, now, cs, records, skip, &st, resuming)
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.cfg != c || ctx.Err() != nil {
		return interval
	}
	// Re-read pending jobs under the publication lock. Enqueuers release
	// m.mu before calling pendingReview, so a slow scan cannot restore a
	// bonus just withdrawn by a foreground request.
	var pendingReviews []uint64
	m.mu.Lock()
	for id, h := range m.history {
		if h.pending != nil && now.Before(h.retryAt) {
			pendingReviews = append(pendingReviews, id)
		}
	}
	m.mu.Unlock()
	ranks.withholdPending(pendingReviews, &st)
	p.applyStalls(now, records, ranks, &st)
	if t := p.status.PausedUntil; t != nil && t.After(pause) {
		pause = *t
	}
	if pause.After(now) {
		st.PausedUntil = &pause
	}
	st.Load = p.load()
	p.coding = codingPlan(c, now, records, ranks, &st)
	// Recovery remains independent of the proactive budget. Lend idle
	// slots before starting new probes, never preempt work already in flight.
	limit := inspectionLoadLimit(c, st.Load)
	if resuming {
		limit = min(limit, 1)
	} else if st.PausedUntil == nil && st.RecoveryDue != nil && *st.RecoveryDue > 0 {
		s.lendInspectionSlots(ctx, limit, *st.RecoveryDue)
	}
	var codingID, firstToolID uint64
	capacity := min(inspectionCapacity(c, st.Load, st.Healthy, st.Eligible), max(0, limit-p.borrowed))
	available := min(capacity-len(p.running), c.DailyBudget-used)
	// Recovery has already reserved its workers. A continuous backlog must
	// not veto the independent inspection capacity left above.
	if slot := codingSlot(due, available, used, ranks); slot >= 0 && st.Load == 0 && !resuming && st.PausedUntil == nil &&
		!p.codingRunning && !now.Before(p.nextCoding) {
		if review, ok := s.selector.nextCodingCheck(now, records, due, skip, p, ranks); ok {
			codingID = review.AccountID
			due = slices.Insert(due, slot, review)
			st.Due = len(due)
		}
	}
	if st.Mode == "cooldown" && st.Load == 0 && !resuming && st.PausedUntil == nil {
		if slot, review := p.firstToolSlot(now, available, due, records, ranks, skip, lookupID); slot >= 0 {
			firstToolID = review.AccountID
			if slot == len(due) || due[slot].AccountID != firstToolID {
				due = slices.Insert(due, slot, review)
				st.Due = len(due)
			}
		}
	}
	switch {
	case st.PausedUntil != nil:
		st.Reason = "paused"
	case used >= c.DailyBudget:
		st.Reason = "budget"
	case st.Load >= c.HighLoad:
		st.Reason = "busy"
	case len(cs) == 0:
		st.Reason = "empty"
	case len(due) == 0:
		st.Reason = "waiting"
	default:
		st.Concurrency = capacity
		parallel := st.Concurrency + p.borrowed
		n := min(available, len(due))
		for i := 0; i < n; i++ {
			item := due[i]
			lookup := item.AccountID == lookupID
			if lookup {
				if st.Load != 0 || p.keyLookupActive || now.Before(p.nextKeyLookup) {
					continue
				}
				p.keyLookupActive = true
				p.nextKeyLookup = now.Add(30 * time.Second)
			}
			coding := item.AccountID == codingID
			firstTool := item.AccountID == firstToolID
			if firstTool {
				p.firstToolRunning = true
			}
			timeout := thinkingRecoveryTimeout
			if coding {
				p.codingRunning = true
				timeout = codingProbeTimeout
				p.nextCodingProvider = account.ProviderBuild
				if item.Provider == account.ProviderBuild {
					p.nextCodingProvider = account.ProviderConsole
				}
			}
			longSample := !coding && !firstTool && (resuming || i == 0 && used%inspectionSampleStride == 0 && st.Mode == "cooldown" && item.Provider == account.ProviderConsole)
			job, cancelJob := context.WithTimeout(ctx, timeout)
			p.running[item.AccountID] = cancelJob
			p.workers.Go(func() {
				defer func() {
					cancelJob()
					p.mu.Lock()
					delete(p.running, item.AccountID)
					if firstTool {
						p.firstToolRunning = false
					}
					if coding {
						p.codingRunning = false
						// Give inventory scans a chance even if a slow check occupied the only slot.
						p.nextCoding = time.Now().Add(max(2*time.Minute, inspectionSampleStride*interval))
					}
					if lookup {
						p.keyLookupActive = false
					}
					p.mu.Unlock()
					if recover() != nil {
						s.logger.Error("pool_inspection_worker_failed", "account_id", item.AccountID)
						p.fail()
					}
				}()
				s.runPoolProbe(job, item, c, parallel, poolProbeOptions{longSample: longSample, lookup: lookup, coding: coding, firstTool: firstTool})
			})
		}
	}
	p.status = st
	p.ranks = ranks
	p.historyRanks = ranks.forToolHistory(records)
	p.firstToolRanks = ranks.forFirstTool(c, now, cs, records)
	for _, id := range pendingReviews {
		if p.firstToolRanks[id] > 0 {
			delete(p.firstToolRanks, id)
		}
	}
	for id := range p.stalled {
		if p.firstToolRanks[id] > 0 {
			delete(p.firstToolRanks, id)
		}
	}
	// Refill more often while the reserve is critically low, without
	// exceeding the load cap or holding any client response.
	if st.Reason == "ready" && st.Healthy*100 < c.LowPercent*st.Eligible {
		return max(5*time.Second, interval/2)
	}
	return interval
}
