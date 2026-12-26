package gateway

import (
	"context"
	"encoding/json"
	"io"
	"math/rand/v2"
	"net/http"
	"sync"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/domain/audit"
	"github.com/chenyme/grok2api/backend/internal/domain/clientkey"
	"github.com/chenyme/grok2api/backend/internal/infra/provider"
	"github.com/chenyme/grok2api/backend/internal/repository"
)

const continuationWindow = 15 * time.Minute

type continuationSample struct{ invalid, tool, incomplete bool }
type continuationTarget struct {
	provider  account.Provider
	id, route uint64
	quota     string
	scope     clientkey.AccountScope
}
type continuationHistory struct {
	last       time.Time
	responseID string
	retryAt    time.Time
	pending    *continuationJob
}
type continuationJob struct {
	target continuationTarget
	at     time.Time
}
type continuationMonitor struct {
	mu       sync.Mutex
	history  map[uint64]continuationHistory
	queue    chan *continuationJob
	cooldown bool
}

// ConfigureContinuationCheck is startup-only. It never enables stream holding,
// an internal client key, or the legacy retry/disable policy.
func (s *Service) ConfigureContinuationCheck(mode string) {
	if mode != "verify" && mode != "cooldown" {
		return
	}
	s.continuationCheck = &continuationMonitor{history: make(map[uint64]continuationHistory), queue: make(chan *continuationJob, 8), cooldown: mode == "cooldown"}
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

func (s *Service) observeContinuation(t *qualityTail, c account.Credential, route uint64, quota string, scope clientkey.AccountScope) {
	t.mu.Lock()
	defer t.mu.Unlock()
	st := t.state
	if !st.completed || st.continuation.invalid || st.responseID == "" || len(st.responseID) > 256 {
		return
	}
	plain := st.hasReasoningDelta || st.hasReasoningSnapshot
	if !plain && !st.continuation.tool {
		return
	}
	target := continuationTarget{c.Provider, c.ID, route, quota, scope}
	if s.continuationCheck.observe(time.Now(), target, st.responseID, plain, st.finalZeroReasoningOutput != nil && st.reasoningTokens == 0 && st.encryptedBytes == 0) {
		s.logger.Info("continuation_check_queued", "account_id", c.ID, "provider", c.Provider)
	}
}

// Keep identifiers and timestamps only. A subsequent summary invalidates
// queued and in-flight checks. Never block a stream on a full queue.
func (m *continuationMonitor) observe(now time.Time, t continuationTarget, responseID string, plain, zero bool) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	h, exists := m.history[t.id]
	if plain {
		if exists {
			m.history[t.id] = continuationHistory{retryAt: h.retryAt}
		}
		return false
	}
	if !exists && len(m.history) >= 4096 {
		return false
	}
	if h.responseID == responseID || now.Before(h.retryAt) {
		return false
	}
	repeat := !h.last.IsZero() && now.Sub(h.last) <= continuationWindow
	h.last = now
	h.responseID = responseID
	// Console is stateless and consecutive turns can land on different accounts.
	// Never borrow a previous turn's evidence from another account.
	if zero && (t.provider == account.ProviderConsole || repeat) && h.pending == nil {
		j := &continuationJob{target: t, at: now}
		select {
		case m.queue <- j:
			h.pending = j
			h.retryAt = now.Add(continuationWindow)
			m.history[t.id] = h
			return true
		default:
		}
	}
	m.history[t.id] = h
	return false
}

func (m *continuationMonitor) current(j *continuationJob, finish bool) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	h := m.history[j.target.id]
	if h.pending != j {
		return false
	}
	if finish {
		m.history[j.target.id] = continuationHistory{retryAt: h.retryAt}
	}
	return time.Since(j.at) < continuationWindow
}

func (s *Service) RunContinuationCheck(ctx context.Context) error {
	m := s.continuationCheck
	if m == nil {
		<-ctx.Done()
		return ctx.Err()
	}
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case now := <-ticker.C:
			m.mu.Lock()
			for id, h := range m.history {
				if !now.Before(h.retryAt) && now.Sub(h.last) > continuationWindow {
					delete(m.history, id)
				}
			}
			m.mu.Unlock()
		case j := <-m.queue:
			s.runContinuationJob(ctx, j)
		}
	}
}

func (s *Service) runContinuationJob(ctx context.Context, j *continuationJob) {
	m := s.continuationCheck
	if !m.current(j, false) || ctx.Err() != nil {
		return
	}
	// Share the worker's original time budget. Each probe acquires a fresh
	// lease on this account and generates a new independent inventory task.
	probeCtx, cancel := context.WithTimeout(ctx, thinkingRecoveryTimeout)
	defer cancel()
	attempts := 1
	result, usage, retry := s.probeContinuation(probeCtx, j.target)
	if retry && probeCtx.Err() == nil && m.current(j, false) {
		s.logger.Info("continuation_check_retry", "account_id", j.target.id, "provider", j.target.provider,
			"outcome", result, "input_tokens", usage.InputTokens, "output_tokens", usage.OutputTokens, "reasoning_tokens", usage.ReasoningTokens)
		attempts++
		result, usage, _ = s.probeContinuation(probeCtx, j.target)
	}
	current := m.current(j, true)
	s.logger.Info("continuation_check_result", "account_id", j.target.id, "provider", j.target.provider,
		"outcome", result, "attempts", attempts, "current", current, "input_tokens", usage.InputTokens, "output_tokens", usage.OutputTokens, "reasoning_tokens", usage.ReasoningTokens)
	if current && ctx.Err() == nil && m.cooldown && result == probeWrongTool {
		s.coolContinuation(ctx, j.target)
	}
}

func (s *Service) coolContinuation(ctx context.Context, t continuationTarget) {
	now := time.Now().UTC()
	until := now.Add(continuationWindow)
	ctx, cancel := context.WithTimeout(ctx, finalizationTimeout)
	defer cancel()
	err := s.selector.accounts.UpsertModelQuotaBlock(ctx, account.ModelQuotaBlock{
		AccountID: t.id, UpstreamModel: thinkingRecoveryModel, Reason: "continuation_tool_failed", CooldownUntil: until, UpdatedAt: now,
	})
	if err != nil {
		s.logger.Warn("continuation_cooldown_failed", "account_id", t.id, "error", err)
		return
	}
	s.selector.ApplyInvalidation(repository.InvalidationEvent{
		Kind: repository.InvalidationAccountModelQuotaChanged, Provider: t.provider, AccountID: t.id, UpstreamModel: thinkingRecoveryModel,
	})
	s.logger.Warn("continuation_cooldown", "account_id", t.id, "model", thinkingRecoveryModel, "until", until)
}

// Dedicated selector lease, no client data, no fallback account or replay.
// The probe consumes upstream quota, never the triggering client's balance.
func (s *Service) probeContinuation(ctx context.Context, t continuationTarget) (probeOutcome, Usage, bool) {
	fail := probeInconclusive
	adapter, ok := s.providers.Responses(t.provider)
	if !ok {
		return fail, Usage{}, false
	}
	lease, err := s.selector.acquirePinned(ctx, t.provider, t.id, t.route, thinkingRecoveryModel, t.quota, true, pinnedContinuationCheck, t.scope)
	if err != nil {
		return fail, Usage{}, false
	}
	defer lease.Release()
	c := lease.Credential
	if lease.QuotaProbe || c.ID != t.id || c.Provider != t.provider || !continuationAccount(c) {
		return fail, Usage{}, false
	}
	if c.Provider == account.ProviderBuild {
		if !c.ExpiresAt.After(time.Now().Add(thinkingRecoveryTimeout)) {
			return fail, Usage{}, false
		}
		c.BuildRouteMode = account.BuildRouteBuild
	}
	body, want := inventoryProbe(rand.Uint64())
	id := newAuditEventID()
	resp, err := adapter.ForwardResponse(ctx, provider.ResponseResourceRequest{
		RequestID: id, IdempotencyID: id, Method: http.MethodPost, Path: "/responses", Model: thinkingRecoveryModel, Credential: c,
		Operation: string(audit.OperationResponses), Body: body, Streaming: true, NormalizeBody: true, ClientFunctionsOnly: true,
	})
	if resp != nil && resp.Body != nil {
		defer resp.Body.Close()
	}
	if err != nil || resp == nil || resp.Body == nil || resp.StatusCode != http.StatusOK || resp.RecoveredPrimaryFailure != nil || len(resp.RecoveredAttempts) > 0 {
		return fail, Usage{}, false
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, qualityProbeMaxStreamBytes+1))
	if err != nil || len(raw) > qualityProbeMaxStreamBytes || ctx.Err() != nil {
		return fail, Usage{}, false
	}
	return checkInventory(raw, want)
}

// Only a metered task with a clean terminal event can request a second
// opinion. A broken stream or an upstream error must never trigger a retry.
func checkInventory(raw []byte, want map[string]inventoryAnswer) (probeOutcome, Usage, bool) {
	state := qualityScanState{protocol: qualityProtocolResponses, continuation: &continuationSample{}}
	ObserveQualityChunk(&state, raw)
	ObserveQualityChunk(&state, []byte{'\n'})
	usage := state.usage
	if state.continuation.invalid || usage.InputTokens < 25000 || usage.OutputTokens <= 0 || usage.ResponseModel != thinkingRecoveryModel {
		return probeInconclusive, usage, false
	}
	if !state.completed {
		return probeInconclusive, usage, state.continuation.incomplete
	}
	items, _, ok := verificationOutput(raw)
	if !ok {
		return probeInconclusive, usage, false
	}
	result := gradeInventory(items, want, state.toolCall)
	return result, usage, result == probeInconclusive
}

// Accept correct arguments even if usage reports no reasoning.
func gradeInventory(items []qualityResponsesOutputItem, want map[string]inventoryAnswer, toolCall bool) probeOutcome {
	names := map[string]bool{}
	ids := map[string]bool{}
	hits := 0
	text := false
	for _, v := range items {
		if v.Status != "" && v.Status != "completed" {
			return probeInconclusive
		}
		switch v.Type {
		case "reasoning":
		case "message":
			if v.Role != "assistant" {
				return probeInconclusive
			}
			for _, p := range v.Content {
				if p.Type != "output_text" {
					return probeInconclusive
				}
				if p.Text != "" {
					text = true
				}
			}
		case "function_call":
			w, found := want[v.Name]
			if !found || v.CallID == "" || ids[v.CallID] || names[v.Name] || v.Arguments == nil {
				return probeInconclusive
			}
			names[v.Name] = true
			ids[v.CallID] = true
			var args string
			var got inventoryAnswer
			if json.Unmarshal(*v.Arguments, &args) != nil || json.Unmarshal([]byte(args), &got) != nil || got.Batch != w.Batch || got.Row != w.Row || got.Units <= 0 {
				return probeInconclusive
			}
			if got == w {
				hits++
			}
		default:
			return probeInconclusive
		}
	}
	if len(names) == 3 {
		if hits == 3 {
			return probePassed
		}
		if hits <= 1 {
			return probeWrongTool
		}
	}
	if len(names) == 0 && text && !toolCall {
		return probeWrongTool
	}
	return probeInconclusive
}
