package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"math/rand/v2"
	"net/http"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/domain/audit"
	"github.com/chenyme/grok2api/backend/internal/domain/settings"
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

func (s *Service) runPoolProbe(ctx context.Context, item account.PoolInspection, cfg settings.PoolInspectionConfig, parallel int, longSample bool) {
	p := s.pool
	t := continuationTarget{provider: item.Provider, id: item.AccountID, quota: s.providers.QuotaMode(item.Provider, thinkingRecoveryModel)}
	adapter, ok := s.providers.Responses(item.Provider)
	if !ok || !p.canStart(cfg) {
		return
	}
	lease, err := s.selector.acquirePinned(ctx, t.provider, t.id, 0, thinkingRecoveryModel, t.quota, true, pinnedContinuationCheck, t.scope)
	if lease != nil {
		defer lease.Release()
	}
	if err != nil || lease == nil || lease.QuotaProbe || lease.Credential.ID != t.id || lease.Credential.Provider != t.provider ||
		!continuationAccount(lease.Credential) {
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
		if !cred.ExpiresAt.After(time.Now().Add(thinkingRecoveryTimeout)) {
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
	long := confirmFailure || longSample && item.Passes > 0
	rows, minimum := 48, int64(1000)
	if long {
		rows, minimum = 650, 25000
	}
	body, want := inventoryProbeWithRows(rand.Uint64(), rows)
	now := time.Now().UTC()
	previousSignal := item.Signal
	previousPasses, previousAge := item.Passes, int64(-1)
	early := false
	if previousPasses > 0 && !item.LastPass.IsZero() {
		previousAge = int64(now.Sub(item.LastPass) / time.Second)
		early = !confirmFailure && now.Before(item.LastPass.Add(inspectionLifetime(cfg, item)))
	}
	until := now.Add(thinkingRecoveryTimeout + time.Minute)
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

	var pause time.Time
	outcome, usage := probeInconclusive, Usage{}
	sent := false
	defer func() {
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
			s.logger.Info("pool_inspection_result", "account_id", t.id, "provider", t.provider, "long", long, "outcome", outcome,
				"previous_signal", previousSignal, "signal", item.Signal,
				"early", early, "previous_passes", previousPasses, "previous_pass_age_s", previousAge,
				"current", changed, "passes", item.Passes, "failures", item.Failures, "paused", !pause.IsZero(),
				"input_tokens", usage.InputTokens, "output_tokens", usage.OutputTokens, "reasoning_tokens", usage.ReasoningTokens)
		}
		if changed && ctx.Err() == nil && m.cooldown && confirmFailure && outcome == probeWrongTool {
			s.coolContinuation(final, t)
		}
	}()
	if ctx.Err() != nil || !p.canStart(cfg) {
		return
	}
	sent = true
	item.LastProbe = now
	outcome, usage, pause = sendPoolProbe(ctx, adapter, cred, body, want, minimum)
	if ctx.Err() != nil {
		outcome = probeInconclusive
	}
	applyInspectionResult(&item, long, outcome, usage.InputTokens)
}

// Calibrated only for inventoryProbeWithRows (48 or 650 rows per table).
// Six past ticket answers can each contribute one extra token. A changed
// template or tokenizer must be recalibrated. Never apply to client traffic.
func inventorySignal(provider account.Provider, long bool, tokens int64) account.InspectionSignal {
	var high int64
	switch provider {
	case account.ProviderBuild:
		high = 4340
	case account.ProviderConsole:
		high = 4354
	default:
		return ""
	}
	if long {
		tokens -= 28896 // 602 additional rows per warehouse
	}
	switch {
	case tokens >= 3303 && tokens <= 3309:
		return account.InspectionLow
	case tokens >= high && tokens <= high+6:
		return account.InspectionHigh
	default:
		return ""
	}
}

// Only a graded result may change the signal. A detected drop can hasten
// confirmation of a wrong answer, but never establishes a failure itself.
func applyInspectionResult(item *account.PoolInspection, long bool, outcome probeOutcome, tokens int64) {
	measured := inventorySignal(item.Provider, long, tokens)
	next := item.Signal.Next(measured, item.LastProbe.Sub(item.LastPass))
	switch outcome {
	case probePassed:
		item.Signal = next
		item.LastPass = item.LastProbe
		item.Passes++
		item.Failures = 0
	case probeWrongTool:
		item.Signal = ""
		if next == account.InspectionDrop {
			item.Signal = next
		}
		item.Passes = 0
		item.Failures++
	}
}

// Exactly one generated Responses call. No client data, fallback or replay.
func sendPoolProbe(ctx context.Context, adapter provider.ResponseAdapter, cred account.Credential, body []byte, want map[string]inventoryAnswer, minimum int64) (probeOutcome, Usage, time.Time) {
	id := newAuditEventID()
	resp, err := adapter.ForwardResponse(ctx, provider.ResponseResourceRequest{
		RequestID: id, IdempotencyID: id, Method: http.MethodPost, Path: "/responses", Model: thinkingRecoveryModel, Credential: cred,
		Operation: string(audit.OperationResponses), Body: body, Streaming: true, NormalizeBody: true, ClientFunctionsOnly: true, SingleAttempt: true,
	})
	if resp != nil && resp.Body != nil {
		defer resp.Body.Close()
	}
	pause := inspectionRetryTime(resp)
	if err != nil || resp == nil || resp.Body == nil || resp.StatusCode != http.StatusOK || resp.RecoveredPrimaryFailure != nil || len(resp.RecoveredAttempts) > 0 {
		return probeInconclusive, Usage{}, pause
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, qualityProbeMaxStreamBytes+1))
	if inspectionStreamLimited(raw) {
		return probeInconclusive, Usage{}, time.Now().UTC().Add(continuationWindow)
	}
	if err != nil || len(raw) > qualityProbeMaxStreamBytes || ctx.Err() != nil {
		return probeInconclusive, Usage{}, pause
	}
	outcome, usage, _ := scanGeneratedInventory(raw, body, want, &continuationSample{}, minimum)
	return outcome, usage, pause
}

func inspectionRetryTime(resp *provider.Response) time.Time {
	var pause time.Time
	if resp != nil {
		check := func(status int, h http.Header) {
			if status == http.StatusPaymentRequired || status == http.StatusTooManyRequests {
				now := time.Now().UTC()
				until := now.Add(max(continuationWindow, parseRetryAfter(h.Get("Retry-After"), now)))
				if until.After(pause) {
					pause = until
				}
			}
		}
		check(resp.StatusCode, resp.Header)
		if d := resp.RecoveredPrimaryFailure; d != nil {
			check(d.StatusCode, d.Header)
		}
		for _, a := range resp.RecoveredAttempts {
			check(a.Diagnostic.StatusCode, a.Diagnostic.Header)
		}
	}
	return pause
}

func inspectionStreamLimited(raw []byte) bool {
	type failure struct {
		Status     int
		StatusCode int `json:"status_code"`
		Code       string
	}
	limited := func(f failure) bool {
		return f.Status == 402 || f.Status == 429 || f.StatusCode == 402 || f.StatusCode == 429 || f.Code == "429" || f.Code == "402" ||
			f.Code == "rate_limit_exceeded" || f.Code == "insufficient_quota" || f.Code == "payment_required"
	}
	for line := range bytes.Lines(raw) {
		data, ok := bytes.CutPrefix(bytes.TrimSpace(line), []byte("data:"))
		if !ok || !bytes.Contains(data, []byte("error")) {
			continue
		}
		var e struct {
			failure
			Type     string
			Error    failure
			Response struct{ Error failure }
		}
		if json.Unmarshal(data, &e) == nil && (e.Type == "error" || e.Type == "response.failed") && (limited(e.failure) || limited(e.Error) || limited(e.Response.Error)) {
			return true
		}
	}
	return false
}
