package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"sync"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/domain/audit"
	"github.com/chenyme/grok2api/backend/internal/domain/clientkey"
	"github.com/chenyme/grok2api/backend/internal/infra/provider"
	"github.com/chenyme/grok2api/backend/internal/pkg/neterror"
	"github.com/chenyme/grok2api/backend/internal/pkg/resultcache"
)

const (
	continuationWindow = 15 * time.Minute
	consoleReviewIdle  = time.Minute
	shortTextWindow    = 200 * time.Millisecond
	shortTextMinOutput = 800
	shortTextMaxTokens = 16
)

type continuationSample struct {
	invalid, tool, incomplete, firstTurn     bool
	metered, streamedSummary, shortFollowup  bool
	buildRequired, requiredOnly, outputLimit bool
	watchShortText, shortReasonedText        bool
	textRunes                                int
	finalInputTokens                         int64
}

type continuationSignal string

const (
	withSummary            continuationSignal = "summary"
	withoutSummary         continuationSignal = "no_summary"
	shortFollowupStop      continuationSignal = "short_tool_followup_stop"
	zeroTool               continuationSignal = "zero_reasoning_tool"
	missingFunction        continuationSignal = "missing_required_function"
	cappedFunction         continuationSignal = "required_function_output_limit"
	reasoningStall         continuationSignal = "reasoning_stall"
	textWithoutSummary     continuationSignal = "text_no_summary"
	textWithSummary        continuationSignal = "text_summary"
	repeatedMissingSummary continuationSignal = "repeated_missing_summary"
	shortReasonedText      continuationSignal = "short_reasoned_text"
)

func (signal continuationSignal) needsCorroboration() bool {
	return signal == repeatedMissingSummary || signal == shortReasonedText || signal.stoppedTurn()
}

func (signal continuationSignal) stoppedTurn() bool {
	return signal == shortFollowupStop
}

type continuationTarget struct {
	provider  account.Provider
	id, route uint64
	quota     string
	scope     clientkey.AccountScope
}
type continuationHistory struct {
	last       time.Time
	responseID string
	textAt     time.Time
	textID     string
	shortAt    time.Time
	shortID    string
	retryAt    time.Time
	pending    *continuationJob
	handoff    *handoffEvidence
}

// Never combine a filtered turn with ordinary account quality signals.
type handoffEvidence struct {
	key        reasoningRouteKey
	route      uint64
	results    int
	filtered   int
	responseID string
	at         time.Time
	job        *continuationJob
}
type continuationJob struct {
	target    continuationTarget
	at        time.Time
	idleSince time.Time
	signal    continuationSignal
	started   bool // Protected by continuationMonitor.mu. The trigger is immutable after claim.
}
type continuationMonitor struct {
	mu       sync.Mutex
	history  map[uint64]continuationHistory
	stalls   *resultcache.Cache[string, stalledTurn]
	queue    chan *continuationJob
	cooldown bool
}

// ConfigureContinuationCheck configures background reviews at startup.
func (s *Service) ConfigureContinuationCheck(mode string) {
	if s.selector != nil && s.selector.accounts != nil {
		s.selector.accounts.SetContinuationRecoveryEnabled(mode == "cooldown")
	}
	if mode != "verify" && mode != "cooldown" {
		s.continuationCheck = nil
		return
	}
	s.continuationCheck = &continuationMonitor{
		history:  make(map[uint64]continuationHistory),
		queue:    make(chan *continuationJob, 8),
		cooldown: mode == "cooldown",
		stalls:   resultcache.New[string, stalledTurn](2048, continuationWindow),
	}
}

func continuationAccount(c account.Credential) bool {
	switch c.Provider {
	case account.ProviderBuild:
		return !c.BuildAPIFallback && c.BuildRouteMode != account.BuildRouteXAI && c.BuildBotFlagSource == 0
	case account.ProviderConsole:
		return c.ConsoleAPIKeyID != ""
	}
	return false
}

// Console may save its first key during ForwardResponse. Only use a key
// persisted for the same credential. Never provision a key from the monitor.
func (s *Service) withCachedConsoleKey(ctx context.Context, c account.Credential) account.Credential {
	if c.Provider != account.ProviderConsole || c.ConsoleAPIKeyID != "" {
		return c
	}
	material, err := s.selector.accounts.GetCredentialMaterial(ctx, c.ID, c.Provider)
	if err == nil {
		if current, ok := material.ApplyTo(c); ok && current.EncryptedAccessToken == c.EncryptedAccessToken {
			c.ConsoleAPIKeyID = current.ConsoleAPIKeyID
		}
	}
	return c
}

// An incomplete answer cannot be graded. Only recheck when Build spent
// substantial output on text despite an explicit client function choice.
// Never count partial arguments, refusals or transport errors as tool misses.
func (s *Service) observeCappedFunction(t *qualityTail, c account.Credential, route uint64, quota string, scope clientkey.AccountScope) {
	t.mu.Lock()
	defer t.mu.Unlock()
	st := t.state
	if c.Provider != account.ProviderBuild || !st.continuation.outputLimit || st.continuation.invalid ||
		st.completed || !st.terminal || st.responseID == "" || len(st.responseID) > 256 ||
		!st.hasVisibleText || max(st.visibleRunes, st.aggregateRunes) < 256 ||
		st.toolCall || st.clientToolOutput || st.nonTextOutput {
		return
	}
	s.noteContinuation(continuationTarget{c.Provider, c.ID, route, quota, scope}, st.responseID, cappedFunction)
}

func (st *qualityScanState) zeroWithoutReasoningEvidence() bool {
	return st.finalZeroReasoningOutput != nil && st.reasoningTokens == 0 && st.encryptedBytes == 0 &&
		!st.hasReasoningDelta && !st.hasReasoningSnapshot && !st.continuation.streamedSummary
}

// A prior owner's opaque history can stay in every request until the next
// reasoned turn. Only a verified change of owner and advancing tool results
// can request an independent probe. Never retry or grade the client's work.
func (s *Service) observeFilteredHandoff(t *qualityTail, target continuationTarget, key reasoningRouteKey, results, filtered int) {
	now := time.Now()
	owner, ok := s.reasoningRoutes.Get(key, now)
	if !ok || owner == target.id || owner == 0 {
		return
	}
	t.mu.Lock()
	st := t.state
	id := st.responseID
	valid := st.completed && !st.continuation.invalid && st.continuation.metered && id != "" && len(id) <= 256
	zero := st.continuation.tool && !st.nonTextOutput && st.zeroWithoutReasoningEvidence()
	recovered := st.reasoningTokens > 0 || st.continuation.streamedSummary
	t.mu.Unlock()
	if valid && (zero || recovered) && s.continuationCheck.observeHandoff(now, target, key, results, filtered, id, recovered) {
		s.pool.pendingReview(target.id)
		s.logger.Info("continuation_check_queued", "account_id", target.id, "provider", target.provider,
			"signal", zeroTool, "filtered_handoff", true)
	}
}

func (m *continuationMonitor) observeHandoff(now time.Time, t continuationTarget, key reasoningRouteKey, results, filtered int, id string, recovered bool) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	h, exists := m.history[t.id]
	e := h.handoff
	same := e != nil && e.key == key && e.route == t.route
	if recovered {
		if same && results > e.results && id != e.responseID {
			// Never cancel a different check, including an upgraded job.
			if e.job != nil && h.pending == e.job && e.job.signal == zeroTool {
				h.pending = nil
			}
			h.handoff = nil
			m.history[t.id] = h
		}
		return false
	}
	if !exists && len(m.history) >= 4096 || h.pending != nil || now.Before(h.retryAt) {
		return false
	}
	if !same || now.Sub(e.at) >= continuationWindow {
		h.handoff = &handoffEvidence{key: key, route: t.route, results: results, responseID: id, at: now}
		m.history[t.id] = h
		return false
	}
	if results <= e.results || id == e.responseID || len(m.queue) >= cap(m.queue)/2 {
		return false
	}
	e.results, e.filtered, e.responseID = results, filtered, id
	return m.enqueueLocked(now, t, zeroTool, &h, e)
}

func (s *Service) observeContinuation(t *qualityTail, c account.Credential, route uint64, quota string, scope clientkey.AccountScope) {
	t.mu.Lock()
	defer t.mu.Unlock()
	st := t.state
	if !st.completed || st.continuation.invalid || !st.continuation.metered || st.responseID == "" || len(st.responseID) > 256 {
		return
	}
	signal := withoutSummary
	zero := st.zeroWithoutReasoningEvidence()
	switch {
	case st.awaitToolChoice && st.completedTextOnly &&
		!st.toolCall && !st.clientToolOutput && !st.nonTextOutput:
		// An explicit function requirement is independent of reasoning evidence.
		signal = missingFunction
	case st.continuation.shortReasonedText && !st.awaitToolChoice && !st.toolCall && !st.clientToolOutput &&
		!st.nonTextOutput && !st.otherOutput && !st.hasReasoningDelta && !st.hasReasoningSnapshot:
		signal = shortReasonedText
	case st.continuation.requiredOnly:
		// A summary on a turn observed only for short answers must not
		// clear unrelated tool checks.
		if st.continuation.watchShortText && st.continuation.streamedSummary {
			s.continuationCheck.clearShortText(c.ID)
		}
		return
	case st.continuation.shortFollowup && st.continuation.textRunes > 0 && st.continuation.textRunes < 256 &&
		zero && !st.nonTextOutput && !st.toolCall && !st.clientToolOutput && !st.awaitToolChoice:
		// A short status answer can be legitimate. The background check
		// uses independent data and never runs the user's tools.
		signal = shortFollowupStop
	case st.continuation.streamedSummary && st.continuation.firstTurn:
		signal = textWithSummary
	case !st.awaitToolChoice && st.continuation.textRunes >= 256 && !st.nonTextOutput &&
		!st.toolCall && !st.clientToolOutput && !st.continuation.streamedSummary:
		// Short answers, refusals and mixed output are not weak evidence.
		// Only count the completed message once, regardless of delta boundaries.
		signal = textWithoutSummary
	case st.continuation.firstTurn:
		// A new user follow-up can itself produce the first of two
		// zero-reasoning Build calls. Do not probe on that call alone.
		if c.Provider != account.ProviderBuild || !st.continuation.shortFollowup || !st.continuation.tool || st.nonTextOutput || !zero {
			return
		}
		signal = zeroTool
	case st.continuation.streamedSummary:
		signal = withSummary
	case !st.continuation.tool || st.nonTextOutput:
		return
	case zero:
		signal = zeroTool
	}
	target := continuationTarget{c.Provider, c.ID, route, quota, scope}
	if signal == withSummary && st.continuation.tool {
		s.pool.deferRoutine(c.ID, time.Now())
	}
	s.noteContinuation(target, st.responseID, signal)
}

func (m *continuationMonitor) clearShortText(id uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	h, ok := m.history[id]
	if !ok {
		return
	}
	h.shortAt, h.shortID = time.Time{}, ""
	if h.pending != nil && h.pending.signal == shortReasonedText {
		h.pending = nil
	}
	m.history[id] = h
}

func (s *Service) noteContinuation(target continuationTarget, responseID string, signal continuationSignal) {
	if s.continuationCheck.observe(time.Now(), target, responseID, signal) {
		s.pool.pendingReview(target.id)
		if signal == textWithoutSummary || signal == withoutSummary {
			signal = repeatedMissingSummary
		}
		s.logger.Info("continuation_check_queued", "account_id", target.id, "provider", target.provider, "signal", signal)
	}
}

// Keep identifiers and timestamps only. A subsequent summary invalidates
// queued and in-flight checks. Never block a stream on a full queue.
func (m *continuationMonitor) observe(now time.Time, t continuationTarget, responseID string, signal continuationSignal) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	h, exists := m.history[t.id]
	if signal == withSummary || signal == textWithSummary {
		if exists {
			// A first-turn answer can invalidate weak evidence, never a
			// missing required call or a confirmed zero-reasoning trigger.
			if signal == textWithSummary && h.pending != nil && !h.pending.signal.needsCorroboration() {
				return false
			}
			m.history[t.id] = continuationHistory{retryAt: h.retryAt}
		}
		return false
	}
	if !exists && len(m.history) >= 4096 {
		return false
	}
	if h.responseID == responseID || h.textID == responseID || h.shortID == responseID {
		return false
	}
	repeat := !h.last.IsZero() && now.Sub(h.last) <= continuationWindow
	strong := signal == missingFunction || signal == cappedFunction || signal == reasoningStall ||
		signal == zeroTool && (t.provider == account.ProviderConsole || repeat)
	if now.Before(h.retryAt) {
		// Upgrade a waiting job in place without consuming a second probe.
		if j := h.pending; j != nil && !j.started {
			// A zero-reasoning tool on retry must not postpone a review
			// that was already queued for stopping before the required work.
			console := t.provider == account.ProviderConsole
			upgrade := strong && j.signal.needsCorroboration() && !(console && signal == zeroTool)
			expedite := console && j.signal == zeroTool && signal != zeroTool && (strong || signal.stoppedTurn())
			if upgrade || expedite {
				j.signal, j.target = signal, t
			}
		}
		return false
	}
	if signal == shortReasonedText {
		// A concise answer may be exactly what the client requested. Never
		// combine this weak observation with a different kind of evidence.
		repeated := !h.shortAt.IsZero() && now.Sub(h.shortAt) <= continuationWindow
		h.shortAt, h.shortID = now, responseID
		if !repeated {
			m.history[t.id] = h
			return false
		}
	} else if signal == textWithoutSummary {
		repeat = !h.textAt.IsZero() && now.Sub(h.textAt) <= continuationWindow
		h.textAt, h.textID = now, responseID
	} else {
		h.last, h.responseID = now, responseID
	}
	if repeat && (signal == textWithoutSummary || signal == withoutSummary) {
		signal = repeatedMissingSummary
	}
	// Console is stateless and consecutive turns can land on different accounts.
	// Never borrow a previous turn's evidence from another account.
	// Reserve half of the bounded queue for explicit failures.
	if (strong || signal.needsCorroboration() && len(m.queue) < cap(m.queue)/2) && h.pending == nil {
		return m.enqueueLocked(now, t, signal, &h, nil)
	}
	m.history[t.id] = h
	return false
}

func (m *continuationMonitor) enqueueLocked(now time.Time, t continuationTarget, signal continuationSignal, h *continuationHistory, handoff *handoffEvidence) bool {
	j := &continuationJob{target: t, at: now, idleSince: now, signal: signal}
	select {
	case m.queue <- j:
		h.pending, h.handoff = j, handoff
		if handoff != nil {
			handoff.job = j
		}
		h.retryAt = now.Add(continuationWindow)
	default:
	}
	m.history[t.id] = *h
	return h.pending == j
}

func (m *continuationMonitor) current(j *continuationJob, finish bool) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	h := m.history[j.target.id]
	if h.pending != j {
		return false
	}
	current := time.Since(j.at) < continuationWindow
	if finish || !current {
		m.history[j.target.id] = continuationHistory{retryAt: h.retryAt}
	} else {
		j.started = true
	}
	return current
}

// Track foreground completion separately from the original evidence timestamp.
// Continued activity must never extend the lifetime of a pending check.
func (m *continuationMonitor) consoleActivity(id uint64, now time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if j := m.history[id].pending; j != nil && !j.started && j.signal == zeroTool && j.idleSince.Before(now) {
		j.idleSince = now
	}
}

// A metered tool call can be correct with zero reasoning. Give the next client
// turn the slot and the balance before spending either on a generated probe.
func (s *Service) waitForConsoleIdle(ctx context.Context, j *continuationJob, now time.Time) bool {
	m := s.continuationCheck
	m.mu.Lock()
	id := j.target.id
	wait := j.target.provider == account.ProviderConsole && j.signal == zeroTool &&
		m.history[id].pending == j && now.Sub(j.at) < continuationWindow
	recent := now.Sub(j.idleSince) < consoleReviewIdle
	m.mu.Unlock()
	if !wait || recent {
		return wait
	}
	active, err := s.selector.concurrency.Current(ctx, accountConcurrencyKey(id))
	m.mu.Lock()
	defer m.mu.Unlock()
	// A foreground turn may have finished while the limiter was queried.
	return m.history[id].pending == j && j.signal == zeroTool &&
		(err != nil || active > 0 || now.Sub(j.idleSince) < consoleReviewIdle)
}

func (s *Service) RunContinuationCheck(ctx context.Context) error {
	m := s.continuationCheck
	if m == nil {
		<-ctx.Done()
		return ctx.Err()
	}
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	// Keep deferred reviews bounded and off the live queue. No sleeping
	// workers or per-account timers, and unrelated checks can run immediately.
	waiting := make([]*continuationJob, 0, cap(m.queue))
	recheck := time.NewTicker(5 * time.Second)
	defer recheck.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case now := <-ticker.C:
			m.mu.Lock()
			for id, h := range m.history {
				if !now.Before(h.retryAt) && now.Sub(h.last) > continuationWindow &&
					now.Sub(h.textAt) > continuationWindow && now.Sub(h.shortAt) > continuationWindow &&
					(h.handoff == nil || now.Sub(h.handoff.at) > continuationWindow) {
					delete(m.history, id)
				}
			}
			m.mu.Unlock()
		case <-recheck.C:
			// Admit at most one idle review per tick. A batch of slow probes
			// must not monopolize the worker ahead of explicit failures.
			for i, j := range waiting {
				if len(m.queue) != 0 {
					break
				}
				if !s.waitForConsoleIdle(ctx, j, time.Now()) {
					waiting = append(waiting[:i], waiting[i+1:]...)
					s.runContinuationJob(ctx, j)
					break
				}
			}
		case j := <-m.queue:
			if !s.waitForConsoleIdle(ctx, j, time.Now()) {
				s.runContinuationJob(ctx, j)
			} else if len(waiting) < cap(waiting) {
				waiting = append(waiting, j)
			} else {
				m.current(j, true)
			}
		}
	}
}

func (s *Service) runContinuationJob(ctx context.Context, j *continuationJob) {
	m := s.continuationCheck
	if !m.current(j, false) || ctx.Err() != nil {
		return
	}
	queueWait := time.Since(j.at)
	check, attempts := s.verifyContinuation(ctx, j.target, j)
	result, usage := check.outcome, check.usage
	current := m.current(j, true)
	if current && result == probePassed {
		s.pool.recordPass(ctx, j.target)
	}
	s.logger.Info("continuation_check_result", "account_id", j.target.id, "provider", j.target.provider,
		"signal", j.signal, "outcome", result, "attempts", attempts, "current", current, "queue_wait_ms", queueWait.Milliseconds(),
		"input_tokens", usage.InputTokens, "output_tokens", usage.OutputTokens, "reasoning_tokens", usage.ReasoningTokens,
		"reasoning_tokens_reported", usage.ReasoningTokensReported, probeCost(usage), check.inventoryDetail())
	if current && ctx.Err() == nil && m.cooldown {
		s.holdContinuation(ctx, j.target, result)
	}
}

func probeCost(usage Usage) slog.Attr {
	if !usage.Reported || usage.CostInUSDTicks <= 0 {
		return slog.Attr{}
	}
	return slog.Int64("cost_in_usd_ticks", usage.CostInUSDTicks)
}

type continuationResult struct {
	outcome          probeOutcome
	usage            Usage
	retryAt          time.Time
	inventoryFailure string
}

func (r continuationResult) inventoryDetail() slog.Attr {
	if r.inventoryFailure == "" {
		return slog.Attr{}
	}
	return slog.String("inventory_failure", r.inventoryFailure)
}

// A timed-out background request is not a wrong answer. Keep it separate
// from unavailable leases, shutdown, quota errors and ungradable replies.
const probeReviewTimeout probeOutcome = "review_timeout"

// A nil job denotes a claimed, persisted recovery. Each question gets its
// own timeout. Shutdown and any shorter caller deadline still apply to both.
func (s *Service) verifyContinuation(ctx context.Context, t continuationTarget, job *continuationJob) (continuationResult, int) {
	mode := pinnedContinuationCheck
	if job == nil {
		mode = pinnedContinuationRecovery
	}
	started := time.Now()
	var signal continuationSignal
	if job != nil {
		signal = job.signal
	}
	result, retry := s.probeContinuation(ctx, t, mode, signal)
	if !retry || ctx.Err() != nil || job != nil && !s.continuationCheck.current(job, false) {
		return result, 1
	}
	s.logger.Info("continuation_check_retry", "account_id", t.id, "provider", t.provider, "recovery", job == nil,
		"first_attempt_ms", time.Since(started).Milliseconds(), "retry_timeout_ms", thinkingRecoveryTimeout.Milliseconds(),
		"outcome", result.outcome, "input_tokens", result.usage.InputTokens, "output_tokens", result.usage.OutputTokens, "reasoning_tokens", result.usage.ReasoningTokens,
		"reasoning_tokens_reported", result.usage.ReasoningTokensReported, probeCost(result.usage))
	result, _ = s.probeContinuation(ctx, t, mode, signal)
	return result, 2
}

// Dedicated selector lease, no client data, no fallback account or replay.
// The probe consumes upstream quota, never the triggering client's balance.
func (s *Service) probeContinuation(parent context.Context, t continuationTarget, mode pinnedMode, signal continuationSignal) (continuationResult, bool) {
	ctx, cancel := context.WithTimeout(parent, thinkingRecoveryTimeout)
	defer cancel()
	fail := continuationResult{outcome: probeInconclusive}
	adapter, ok := s.providers.Responses(t.provider)
	if !ok {
		return fail, false
	}
	lease, err := s.selector.acquirePinned(ctx, t.provider, t.id, t.route, thinkingRecoveryModel, t.quota, true, mode, t.scope)
	if err != nil {
		return fail, false
	}
	defer lease.Release()
	c := lease.Credential
	if lease.QuotaProbe || c.ID != t.id || c.Provider != t.provider || !continuationAccount(c) {
		return fail, false
	}
	if c.Provider == account.ProviderBuild {
		if !c.ExpiresAt.After(time.Now().Add(thinkingRecoveryTimeout)) {
			return fail, false
		}
		c.BuildRouteMode = account.BuildRouteBuild
	}
	seed := rand.Uint64()
	fixed := signal == repeatedMissingSummary
	if fixed {
		seed = inventoryReferenceSeed
	}
	body, want := generateInventory(seed, 650, signal.stoppedTurn())
	id := newAuditEventID()
	monitorLimits := mode == pinnedContinuationRecovery && s.pool.inspectionEnabled()
	resp, err := adapter.ForwardResponse(ctx, provider.ResponseResourceRequest{
		RequestID: id, IdempotencyID: id, Method: http.MethodPost, Path: "/responses", Model: thinkingRecoveryModel, Credential: c,
		Operation: string(audit.OperationResponses), Body: body, Streaming: true, NormalizeBody: true, ClientFunctionsOnly: true,
		SingleAttempt: monitorLimits,
	})
	if resp != nil && resp.Body != nil {
		defer resp.Body.Close()
	}
	timedOut := func(err error) bool {
		return parent.Err() == nil && (ctx.Err() == context.DeadlineExceeded ||
			errors.Is(err, context.DeadlineExceeded) || errors.Is(err, neterror.ErrUpstreamStreamIdleTimeout))
	}
	limitResult := func(limits inspectionBackoff) continuationResult {
		if !limits.pauseUntil.IsZero() {
			s.pauseInspectionOnRecoveryLimit(ctx, limits.pauseUntil)
		}
		return continuationResult{outcome: limits.outcome(), retryAt: limits.paymentUntil}
	}
	if monitorLimits {
		if limits := inspectionLimit(resp, err); limits.outcome() != "" {
			return limitResult(limits), false
		}
	}
	if err != nil || resp == nil || resp.Body == nil || resp.StatusCode != http.StatusOK || resp.RecoveredPrimaryFailure != nil || len(resp.RecoveredAttempts) > 0 {
		if timedOut(err) && resp == nil && provider.ErrorHTTPStatusOrZero(err) == 0 {
			fail.outcome = probeReviewTimeout
		}
		return fail, false
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, qualityProbeMaxStreamBytes+1))
	if monitorLimits {
		if limits := inspectionStreamLimit(raw, resp.Header); limits.outcome() != "" {
			return limitResult(limits), false
		}
	}
	if err != nil || len(raw) > qualityProbeMaxStreamBytes || ctx.Err() != nil {
		if timedOut(err) && len(raw) <= qualityProbeMaxStreamBytes {
			// A slow close after a terminal frame (including an upstream
			// error) does not indicate a stalled review.
			st := qualityScanState{protocol: qualityProtocolResponses}
			ObserveQualityChunk(&st, raw)
			ObserveQualityChunk(&st, []byte{'\n'})
			if !st.terminal && inspectionStreamLimit(raw, resp.Header).outcome() == "" {
				fail.outcome = probeReviewTimeout
			}
		}
		return fail, false
	}
	sample := &continuationSample{}
	var result continuationResult
	grade, usage, retry := scanGeneratedProbe(raw, sample, 25000, inventoryGrader(body, want, &result.inventoryFailure))
	result.outcome, result.usage = grade, usage
	s.recordConsoleSpend(newFinalizationBudget(string(audit.OperationResponses), string(c.Provider)), c, t.quota, usage)
	if !fixed {
		return result, retry
	}
	result.outcome = referenceOutcome(grade, usage, sample.streamedSummary)
	s.logger.Info("continuation_reference_result", "account_id", t.id, "provider", t.provider,
		"streamed_summary", sample.streamedSummary, "input_tokens", usage.InputTokens,
		"reference_low_input", usage.InputTokens == inventoryReferenceLowInput, "task_grade", grade, "outcome", result.outcome, result.inventoryDetail())
	// Never apply a reference token count to a randomized second question.
	if result.outcome != probeWrongTool {
		result.inventoryFailure = ""
	}
	return result, false
}

// Only a metered task with a clean terminal event can request a second
// opinion. A broken stream or an upstream error must never trigger a retry.
func scanGeneratedInventory(raw, generated []byte, want map[string]inventoryAnswer, sample *continuationSample, minimum int64) (probeOutcome, Usage, bool) {
	return scanGeneratedProbe(raw, sample, minimum, inventoryGrader(generated, want, nil))
}

type probeGrader func([]qualityResponsesOutputItem, bool) probeOutcome

func inventoryGrader(generated []byte, want map[string]inventoryAnswer, failure *string) probeGrader {
	return func(items []qualityResponsesOutputItem, toolCall bool) probeOutcome {
		result, reason := gradeInventory(items, want, toolCall)
		if result == probeInconclusive && toolCall && len(generated) > 0 && replayedInventory(items, generated) {
			result, reason = probeWrongTool, "replayed_batch"
		}
		if failure != nil {
			*failure = reason
		}
		return result
	}
}

func scanGeneratedProbe(raw []byte, sample *continuationSample, minimum int64, grade probeGrader) (probeOutcome, Usage, bool) {
	state := qualityScanState{protocol: qualityProtocolResponses, continuation: sample}
	ObserveQualityChunk(&state, raw)
	ObserveQualityChunk(&state, []byte{'\n'})
	usage := state.usage
	if state.continuation.invalid || usage.InputTokens < minimum || usage.OutputTokens <= 0 || usage.ResponseModel != thinkingRecoveryModel {
		return probeInconclusive, usage, false
	}
	if !state.completed {
		return probeInconclusive, usage, state.continuation.incomplete
	}
	if !sample.metered || sample.finalInputTokens < minimum {
		// Metadata in earlier events cannot substitute for final metering.
		return probeInconclusive, usage, false
	}
	items, _, ok := verificationOutput(raw)
	if !ok {
		return probeInconclusive, usage, false
	}
	result := grade(items, state.toolCall)
	return result, usage, result == probeInconclusive
}

// Accept correct arguments even if usage reports no reasoning.
// Use only fixed reason codes. Never log generated or returned field values.
func gradeInventory(items []qualityResponsesOutputItem, want map[string]inventoryAnswer, toolCall bool) (probeOutcome, string) {
	names := map[string]bool{}
	ids := map[string]bool{}
	hits := 0
	text := false
	for _, v := range items {
		if v.Status != "" && v.Status != "completed" {
			return probeInconclusive, ""
		}
		switch v.Type {
		case "reasoning":
		case "message":
			if v.Role != "assistant" {
				return probeInconclusive, ""
			}
			for _, p := range v.Content {
				if p.Type != "output_text" {
					return probeInconclusive, ""
				}
				if p.Text != "" {
					text = true
				}
			}
		case "function_call":
			w, found := want[v.Name]
			if !found || v.CallID == "" || ids[v.CallID] || names[v.Name] || v.Arguments == nil {
				return probeInconclusive, ""
			}
			names[v.Name] = true
			ids[v.CallID] = true
			var args string
			if json.Unmarshal(*v.Arguments, &args) != nil {
				return probeInconclusive, ""
			}
			got, valid := parseInventoryAnswer(args)
			// Only continuation tasks have older batches that require
			// separate replay verification before grading a mismatch.
			if !valid || len(want) > 1 && (got.Batch != w.Batch || got.Row != w.Row) {
				return probeInconclusive, ""
			}
			if got == w {
				hits++
			}
		default:
			return probeInconclusive, ""
		}
	}
	if len(want) > 0 && len(names) == len(want) {
		if hits == len(want) {
			return probePassed, ""
		}
		if hits <= 1 {
			return probeWrongTool, "argument_mismatch"
		}
	}
	if len(names) == 0 && text && !toolCall {
		return probeWrongTool, "text_only"
	}
	return probeInconclusive, ""
}
