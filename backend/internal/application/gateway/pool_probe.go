package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/domain/audit"
	"github.com/chenyme/grok2api/backend/internal/domain/settings"
	infraegress "github.com/chenyme/grok2api/backend/internal/infra/egress"
	"github.com/chenyme/grok2api/backend/internal/infra/provider"
)

func (p *poolInspector) canStart(c settings.PoolInspectionConfig) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.cfg == c && p.status.Enabled && p.status.Reason == "ready" &&
		len(p.running)+p.borrowed <= inspectionLoadLimit(c, p.load()) &&
		len(p.running) <= inspectionCapacity(c, p.load(), p.status.Healthy, p.status.Eligible)
}

func (p *poolInspector) pause(until time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.status.PausedUntil == nil || until.After(*p.status.PausedUntil) {
		p.status.PausedUntil = &until
	}
	if p.status.Enabled {
		p.status.Reason = "paused"
		p.status.Concurrency = 0
	}
	for _, cancel := range p.running {
		cancel()
	}
}

type poolProbeOptions struct {
	longSample, lookup, coding, firstTool bool
}

func (s *Service) runPoolProbe(ctx context.Context, item account.PoolInspection, cfg settings.PoolInspectionConfig, parallel int, opts poolProbeOptions) {
	coding, lookup := opts.coding, opts.lookup
	p := s.pool
	timeout := thinkingRecoveryTimeout
	if coding {
		timeout = codingProbeTimeout
	}
	t := continuationTarget{provider: item.Provider, id: item.AccountID, quota: s.providers.QuotaMode(item.Provider, thinkingRecoveryModel)}
	adapter, ok := s.providers.Responses(item.Provider)
	if !ok || !p.canStart(cfg) {
		return
	}
	lease, err := s.selector.acquirePinned(ctx, t.provider, t.id, 0, thinkingRecoveryModel, t.quota, true, pinnedPoolInspection, t.scope)
	if lease != nil {
		defer lease.Release()
	}
	if err != nil || lease == nil || lease.QuotaProbe || lease.Credential.ID != t.id || lease.Credential.Provider != t.provider ||
		(!continuationAccount(lease.Credential) && !(lookup && t.provider == account.ProviderConsole)) {
		// Do not let a busy or unhydrated account starve later IDs.
		p.mu.Lock()
		p.unavailable[t.id] = time.Now().Add(time.Minute)
		p.mu.Unlock()
		return
	}
	cred := lease.Credential
	if _, limited := s.activeTeamModelRateLimit(cred, thinkingRecoveryModel, time.Now()); limited {
		return
	}
	if cred.Provider == account.ProviderBuild {
		if !cred.ExpiresAt.After(time.Now().Add(timeout)) {
			return
		}
		cred.BuildRouteMode = account.BuildRouteBuild
	}
	m := s.continuationCheck
	m.mu.Lock()
	h := m.history[t.id]
	m.mu.Unlock()
	if h.pending != nil || h.retryAt.After(time.Now()) || ctx.Err() != nil || !p.canStart(cfg) {
		return
	}
	confirmFailure := item.Failures > 0
	long := confirmFailure || opts.longSample && item.Passes > 0
	rows, minimum := 48, int64(1000)
	if long {
		rows, minimum = 650, 25000
	}
	var body []byte
	var grade probeGrader
	var codingReason, inventoryReason string
	if opts.firstTool {
		body, grade = firstToolProbe(rand.Uint64())
		minimum = 1
	} else if coding {
		var answer codingAnswer
		body, answer = codingProbe(rand.Uint64())
		grade, minimum = answer.grader(&codingReason), 400
	} else {
		var want map[string]inventoryAnswer
		body, want = inventoryProbeWithRows(rand.Uint64(), rows)
		grade = inventoryGrader(body, want, &inventoryReason)
	}
	now := time.Now().UTC()
	previousResult := item.Verdict()
	previousPasses, previousAge := item.Passes, int64(-1)
	early := false
	if previousPasses > 0 && !item.LastPass.IsZero() {
		previousAge = int64(now.Sub(item.LastPass) / time.Second)
		early = !confirmFailure && now.Before(item.LastPass.Add(inspectionLifetime(cfg, item)))
	}
	until := now.Add(timeout + time.Minute)
	claimed, err := p.store.ClaimPoolInspection(ctx, item, now, until, cfg.DailyBudget, parallel)
	if err != nil {
		if ctx.Err() == nil {
			p.fail()
			s.logger.Warn("pool_inspection_claim_failed", "error", err)
		}
		return
	}
	if !claimed {
		return
	}
	item.LeaseUntil = until
	p.mu.Lock()
	p.status.Used++
	p.mu.Unlock()

	var limits inspectionBackoff
	outcome, usage := probeInconclusive, Usage{}
	sent := false
	defer func() {
		pause := limits.pauseUntil
		item.RetryAt = limits.paymentUntil
		if !pause.IsZero() {
			p.pause(pause)
		}
		final, cancel := context.WithTimeout(context.WithoutCancel(ctx), finalizationTimeout)
		defer cancel()
		changed, err := p.store.FinishPoolInspection(final, item, pause)
		if err != nil {
			s.logger.Warn("pool_inspection_finish_failed", "account_id", t.id, "error", err)
			p.fail()
			return
		}
		if !sent && changed {
			p.mu.Lock()
			p.status.Used = max(0, p.status.Used-1)
			p.mu.Unlock()
		}
		if sent {
			var detail slog.Attr
			if outcome == probeWrongTool && codingReason != "" {
				detail = slog.String("coding_failure", codingReason)
			} else if outcome == probeWrongTool && inventoryReason != "" {
				detail = slog.String("inventory_failure", inventoryReason)
			}
			s.logger.Info("pool_inspection_result", "account_id", t.id, "provider", t.provider, "long", long, "coding", coding, "first_tool", opts.firstTool, "outcome", outcome,
				"previous_result", previousResult, "result", item.Verdict(),
				"early", early, "previous_passes", previousPasses, "previous_pass_age_s", previousAge,
				"current", changed, "passes", item.Passes, "failures", item.Failures, "paused", !pause.IsZero(),
				"input_tokens", usage.InputTokens, "output_tokens", usage.OutputTokens, "reasoning_tokens", usage.ReasoningTokens,
				"reasoning_tokens_reported", usage.ReasoningTokensReported, probeCost(usage), detail)
		}
		if !coding && !opts.firstTool && changed && ctx.Err() == nil && m.cooldown && confirmFailure && outcome == probeWrongTool {
			s.holdContinuation(final, t, outcome)
		}
	}()
	if ctx.Err() != nil || !p.canStart(cfg) || (coding || opts.firstTool) && p.load() != 0 {
		return
	}
	if lookup {
		if p.load() != 0 {
			return
		}
		ctx = infraegress.WithoutBrowserRefresh(ctx)
		var ready bool
		ready, limits = s.prepareConsoleInspection(ctx, adapter, &cred)
		if !ready || ctx.Err() != nil || p.load() != 0 || !p.canStart(cfg) {
			return
		}
	}
	sent = true
	if opts.firstTool {
		item.FirstToolProbeAt = now
		p.mu.Lock()
		p.nextFirstTool = now.Add(max(2*time.Minute, 24*time.Hour/time.Duration(max(1, cfg.DailyBudget/inspectionSampleStride))))
		p.nextFirstProvider = account.ProviderConsole
		if item.Provider == account.ProviderConsole {
			p.nextFirstProvider = account.ProviderBuild
		}
		p.mu.Unlock()
	} else if coding {
		item.CodingProbeAt = now
	} else {
		item.LastProbe = now
	}
	outcome, usage, limits = sendPoolProbe(ctx, adapter, cred, body, grade, minimum)
	s.recordConsoleSpend(newFinalizationBudget(string(audit.OperationResponses), string(cred.Provider)), cred, t.quota, usage)
	if ctx.Err() != nil {
		outcome = probeInconclusive
	}
	if opts.firstTool {
		if outcome == probePassed || outcome == probeWrongTool {
			item.FirstToolPassed = outcome == probePassed
			item.FirstToolResultAt = now
		}
	} else if coding {
		if outcome == probePassed || outcome == probeWrongTool {
			item.CodingPassed = outcome == probePassed
			item.CodingResultAt = now
		}
	} else {
		applyInspectionResult(&item, outcome)
	}
}

// Transport failures, limits and incomplete answers cannot change a verdict.
func applyInspectionResult(item *account.PoolInspection, outcome probeOutcome) {
	switch outcome {
	case probePassed:
		item.LastPass = item.LastProbe
		item.Passes++
		item.Failures = 0
	case probeWrongTool:
		item.Passes = 0
		item.Failures++
	}
}

// Exactly one generated Responses call. No client data, fallback or replay.
func sendPoolProbe(ctx context.Context, adapter provider.ResponseAdapter, cred account.Credential, body []byte, grade probeGrader, minimum int64) (probeOutcome, Usage, inspectionBackoff) {
	id := newAuditEventID()
	resp, err := adapter.ForwardResponse(ctx, provider.ResponseResourceRequest{
		RequestID: id, IdempotencyID: id, Method: http.MethodPost, Path: "/responses", Model: thinkingRecoveryModel, Credential: cred,
		Operation: string(audit.OperationResponses), Body: body, Streaming: true, NormalizeBody: true, ClientFunctionsOnly: true, SingleAttempt: true,
	})
	if resp != nil && resp.Body != nil {
		defer resp.Body.Close()
	}
	limits := inspectionLimit(resp, err)
	if limit := limits.outcome(); limit != "" {
		return limit, Usage{}, limits
	}
	if err != nil || resp == nil || resp.Body == nil || resp.StatusCode != http.StatusOK || resp.RecoveredPrimaryFailure != nil || len(resp.RecoveredAttempts) > 0 {
		return probeInconclusive, Usage{}, limits
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, qualityProbeMaxStreamBytes+1))
	limits = inspectionStreamLimit(raw, resp.Header)
	if limit := limits.outcome(); limit != "" {
		return limit, Usage{}, limits
	}
	if err != nil || len(raw) > qualityProbeMaxStreamBytes || ctx.Err() != nil {
		return probeInconclusive, Usage{}, limits
	}
	outcome, usage, _ := scanGeneratedProbe(raw, &continuationSample{}, minimum, grade)
	return outcome, usage, limits
}

// A payment rejection belongs to one account. Keep a separate deadline
// for rate limits so that a mixed response cannot hide a shared pause.
type inspectionBackoff struct {
	paymentUntil time.Time
	pauseUntil   time.Time
}

func (b *inspectionBackoff) observe(status int, retryAfter time.Duration) {
	now := time.Now().UTC()
	switch status {
	case http.StatusPaymentRequired:
		if until := now.Add(max(defaultFreeQuotaRecoveryPause, retryAfter)); until.After(b.paymentUntil) {
			b.paymentUntil = until
		}
	case http.StatusTooManyRequests:
		if until := now.Add(max(continuationWindow, retryAfter)); until.After(b.pauseUntil) {
			b.pauseUntil = until
		}
	}
}

func (b inspectionBackoff) outcome() probeOutcome {
	if !b.paymentUntil.IsZero() {
		return probeRecoveryPayment
	}
	if !b.pauseUntil.IsZero() {
		return probeRecoveryLimited
	}
	return ""
}

func inspectionLimit(resp *provider.Response, err error) inspectionBackoff {
	var limits inspectionBackoff
	limits.observe(provider.ErrorHTTPStatusOrZero(err), provider.ErrorRetryAfter(err))
	if resp != nil {
		check := func(status int, h http.Header) {
			limits.observe(status, parseRetryAfter(h.Get("Retry-After"), time.Now()))
		}
		check(resp.StatusCode, resp.Header)
		if d := resp.RecoveredPrimaryFailure; d != nil {
			check(d.StatusCode, d.Header)
		}
		for _, a := range resp.RecoveredAttempts {
			check(a.Diagnostic.StatusCode, a.Diagnostic.Header)
		}
	}
	return limits
}

func inspectionStreamLimit(raw []byte, header http.Header) inspectionBackoff {
	// Providers vary between numeric and string codes. A textual "failed"
	// status must not prevent decoding the other structured fields.
	type failure struct {
		Status     any
		StatusCode any `json:"status_code"`
		Code       any
	}
	var limits inspectionBackoff
	delay := parseRetryAfter(header.Get("Retry-After"), time.Now())
	for line := range bytes.Lines(raw) {
		data, ok := bytes.CutPrefix(bytes.TrimSpace(line), []byte("data:"))
		if !ok || (!bytes.Contains(data, []byte("error")) && !bytes.Contains(data, []byte("response.failed"))) {
			continue
		}
		var e struct {
			failure
			Type     string
			Error    failure
			Response struct{ Error failure }
		}
		if json.Unmarshal(data, &e) != nil || (e.Type != "error" && e.Type != "response.failed") {
			continue
		}
		for _, f := range []failure{e.failure, e.Error, e.Response.Error} {
			for _, code := range []any{f.Status, f.StatusCode, f.Code} {
				switch code {
				case float64(402), "402", "insufficient_quota", "payment_required":
					limits.observe(http.StatusPaymentRequired, delay)
				case float64(429), "429", "rate_limit_exceeded":
					limits.observe(http.StatusTooManyRequests, delay)
				}
			}
		}
	}
	return limits
}
