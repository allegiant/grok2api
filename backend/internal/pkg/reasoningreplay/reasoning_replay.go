package reasoningreplay

import (
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"sync/atomic"
	"time"

	"github.com/chenyme/grok2api/backend/internal/repository"
)

const (
	minReplayEncryptedDecodedLen = 50
	minReplayEncryptedEntropy    = 0.85
	maxReplayEncryptedLen        = 8 << 20
	maxReplayCaptureBytes        = 8 << 20
	maxReplayTurnGroups          = 64
	defaultReasoningReplayTTL    = time.Hour
)

// Config 控制服务端推理回放缓存。
type Config struct {
	Enabled bool
	TTL     time.Duration
}

// ReasoningReplay 封装存储与 body 注入/抽取。
type ReasoningReplay struct {
	store  repository.ReasoningReplayRepository
	cfg    atomic.Pointer[Config]
	logger *slog.Logger
	now    func() time.Time
}

func New(store repository.ReasoningReplayRepository, cfg Config, logger *slog.Logger) *ReasoningReplay {
	if logger == nil {
		logger = slog.Default()
	}
	replay := &ReasoningReplay{store: store, logger: logger, now: time.Now}
	replay.UpdateConfig(cfg)
	return replay
}

func (r *ReasoningReplay) UpdateConfig(cfg Config) {
	if r == nil {
		return
	}
	if cfg.TTL <= 0 {
		cfg.TTL = defaultReasoningReplayTTL
	}
	r.cfg.Store(&cfg)
}

func (r *ReasoningReplay) Enabled() bool {
	if r == nil || r.store == nil {
		return false
	}
	cfg := r.cfg.Load()
	return cfg != nil && cfg.Enabled
}

// ApplyDiagnostics describes only the replay structure; it never contains
// reasoning ciphertext, prompts, tool arguments, or tool results.
type ApplyDiagnostics struct {
	Enabled       bool
	CacheHit      bool
	CachedItems   int
	CachedGroups  int
	InjectedItems int
	Reason        string
}

// Apply 将缓存的上一轮 output items 注入 Responses body.input。
func (r *ReasoningReplay) Apply(ctx context.Context, model, sessionKey string, body []byte) []byte {
	updated, _ := r.ApplyWithDiagnostics(ctx, model, sessionKey, body)
	return updated
}

// ApplyWithDiagnostics is the diagnostic form of Apply. The returned metadata
// is intentionally limited to counts and fixed reason labels so callers can
// log the outbound request shape without exposing replay contents.
func (r *ReasoningReplay) ApplyWithDiagnostics(ctx context.Context, model, sessionKey string, body []byte) ([]byte, ApplyDiagnostics) {
	return r.apply(ctx, model, sessionKey, body, false)
}

// ApplyAnchoredWithDiagnostics requires matching assistant or tool history.
// Clients that send complete histories may reuse a session for unrelated turns.
func (r *ReasoningReplay) ApplyAnchoredWithDiagnostics(ctx context.Context, model, sessionKey string, body []byte) ([]byte, ApplyDiagnostics) {
	return r.apply(ctx, model, sessionKey, body, true)
}

func (r *ReasoningReplay) apply(ctx context.Context, model, sessionKey string, body []byte, requireAnchor bool) ([]byte, ApplyDiagnostics) {
	diagnostics := ApplyDiagnostics{}
	if r == nil || r.store == nil || strings.TrimSpace(sessionKey) == "" || strings.TrimSpace(model) == "" || len(body) == 0 {
		diagnostics.Reason = "unavailable"
		return body, diagnostics
	}
	cfg := r.cfg.Load()
	if cfg == nil || !cfg.Enabled {
		diagnostics.Reason = "disabled"
		return body, diagnostics
	}
	diagnostics.Enabled = true
	if previousResponseIDPresent(body) {
		diagnostics.Reason = "previous_response_id"
		r.logger.Debug("reasoning_replay_miss", "reason", diagnostics.Reason, "model", model)
		return body, diagnostics
	}
	items, ok, err := r.store.Get(ctx, model, sessionKey, r.now().UTC(), cfg.TTL)
	if err != nil {
		diagnostics.Reason = "store_error"
		r.logger.Warn("reasoning_replay_get_failed", "model", model, "error", err)
		return body, diagnostics
	}
	if !ok || len(items) == 0 {
		diagnostics.Reason = "not_found"
		r.logger.Debug("reasoning_replay_miss", "reason", diagnostics.Reason, "model", model)
		return body, diagnostics
	}
	diagnostics.CachedItems = len(items)
	diagnostics.CachedGroups = len(splitReplayTurnGroups(items))
	updated, injected, reason := applyReplayItemsToBody(body, items, requireAnchor)
	diagnostics.InjectedItems = injected
	if injected == 0 {
		diagnostics.Reason = reason
		r.logger.Debug("reasoning_replay_miss", "reason", diagnostics.Reason, "model", model)
		return body, diagnostics
	}
	diagnostics.CacheHit = true
	r.logger.Debug("reasoning_replay_hit", "model", model, "injected", injected)
	return updated, diagnostics
}

// StoreFromCompleted 从完整 Responses JSON 写入回放缓存。
func hasToolCallReplayItem(items [][]byte) bool {
	for _, item := range items {
		var typed struct {
			Type string `json:"type"`
		}
		if json.Unmarshal(item, &typed) == nil && (strings.TrimSpace(typed.Type) == "function_call" || strings.TrimSpace(typed.Type) == "custom_tool_call") {
			return true
		}
	}
	return false
}

func hasEncryptedReasoningReplayItem(items [][]byte) bool {
	for _, item := range items {
		var typed struct {
			Type             string `json:"type"`
			EncryptedContent string `json:"encrypted_content"`
		}
		if json.Unmarshal(item, &typed) == nil && strings.TrimSpace(typed.Type) == "reasoning" && strings.TrimSpace(typed.EncryptedContent) != "" {
			return true
		}
	}
	return false
}

func (r *ReasoningReplay) StoreFromCompleted(ctx context.Context, model, sessionKey string, payload []byte) {
	if r == nil || r.store == nil || strings.TrimSpace(sessionKey) == "" || strings.TrimSpace(model) == "" {
		return
	}
	cfg := r.cfg.Load()
	if cfg == nil || !cfg.Enabled {
		return
	}
	items, complete := extractReplayItemsFromPayload(payload)
	if !complete {
		r.logger.Debug("reasoning_replay_store_skipped", "model", model, "reason", "incomplete_payload")
		return
	}
	now := r.now().UTC()
	existing, _, _ := r.store.Get(ctx, model, sessionKey, now, cfg.TTL)
	normalized, ok := normalizeReplayItems(items)
	// A client tool call without encrypted reasoning is not a replayable
	// reasoning turn. In particular, do not cache a zero-reasoning tool decision
	// that the quality guard may reject before the client ever executes it.
	// A reused ID must still retire the prior turn with that ID.
	if ok && hasToolCallReplayItem(normalized) && !hasEncryptedReasoningReplayItem(normalized) && !replayGroupOverlap(existing, normalized) {
		r.logger.Debug("reasoning_replay_store_skipped", "model", model, "reason", "tool_without_reasoning")
		return
	}
	merged := mergeReplayTurnGroups(existing, normalized, ok, maxReplayTurnGroups)
	if len(merged) == 0 {
		if err := r.store.Delete(ctx, model, sessionKey); err != nil {
			r.logger.Warn("reasoning_replay_delete_failed", "model", model, "reason", "no_anchor", "error", err)
		} else {
			r.logger.Debug("reasoning_replay_delete", "model", model, "reason", "no_anchor")
		}
		return
	}
	expiresAt := now.Add(cfg.TTL)
	if err := r.store.Set(ctx, model, sessionKey, merged, expiresAt); err != nil {
		r.logger.Warn("reasoning_replay_store_failed", "model", model, "error", err)
		return
	}
	r.logger.Debug("reasoning_replay_store", "model", model, "items", len(merged))
}

// Clear 删除指定会话的回放缓存（compact 成功等）。
func (r *ReasoningReplay) Clear(ctx context.Context, model, sessionKey string) {
	if !r.Enabled() || strings.TrimSpace(sessionKey) == "" || strings.TrimSpace(model) == "" {
		return
	}
	if err := r.store.Delete(ctx, model, sessionKey); err != nil {
		r.logger.Warn("reasoning_replay_delete_failed", "model", model, "error", err)
		return
	}
	r.logger.Debug("reasoning_replay_delete", "model", model, "reason", "explicit")
}
