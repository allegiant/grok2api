package gateway

import (
	"context"
	"io"
	"sync"
	"time"

	accountdomain "github.com/chenyme/grok2api/backend/internal/domain/account"
)

const (
	qualityTextWindow            = 2 * time.Second
	qualityBurstReasoning  int64 = 80
	qualityUsageOnlyRule         = "unverified_reasoning_usage"
	qualitySmallCipherRule       = "insufficient_reasoning_cipher"
	qualityZeroCipherRule        = "cipher_zero_reasoning"
	qualityCipherBurstRule       = "encrypted_reasoning_burst"
	qualityRatioBurstRule        = "reasoning_ratio_burst"
)

// These are reasons to verify a Build account, never to permanently disable it.
func (o qualityObservation) needsVerification() bool {
	switch o.rule {
	case qualityUsageOnlyRule, qualitySmallCipherRule, qualityZeroCipherRule, qualityCipherBurstRule, qualityRatioBurstRule:
		return true
	}
	return false
}

// Only the unconsumed suffix passes through this reader. A late anomaly can
// trigger a probe, but cannot replace bytes already delivered to the client.
type qualityTail struct {
	io.ReadCloser
	mu    sync.Mutex
	state *qualityScanState
}

func (t *qualityTail) Read(p []byte) (int, error) {
	n, err := t.ReadCloser.Read(p)
	t.mu.Lock()
	if n > 0 {
		ObserveQualityChunk(t.state, p[:n])
	}
	if err == io.EOF && len(t.state.pending) > 0 {
		ObserveQualityChunk(t.state, []byte{'\n'})
	}
	t.mu.Unlock()
	return n, err
}

func (t *qualityTail) finalObservation(cfg QualityRetryRuntime) qualityObservation {
	t.mu.Lock()
	defer t.mu.Unlock()
	sig := t.state.signals()
	if !sig.Completed || !sig.UsageReported {
		return qualityObservation{}
	}
	_, obs := t.state.classify(sig, cfg)
	return obs
}

// A timing or billing discrepancy is weaker than a confirmed missing-thinking
// strike. Isolate briefly for an independent check, even with autoDisable on.
func (s *Service) scheduleQualityVerification(ctx context.Context, requestID string, c accountdomain.Credential, obs qualityObservation) {
	if !obs.needsVerification() || !obs.hasCompletedText() || c.Provider != accountdomain.ProviderBuild {
		return
	}
	if s.thinkingRecoveryKey.Load() == 0 {
		s.logger.Warn("quality_verification_unavailable", "request_id", requestID, "account_id", c.ID, "quality", obs)
		return
	}
	writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), finalizationTimeout)
	defer cancel()
	// The successful response header has already cleared any expired failure.
	// Condition the write on that clean state, not a stale lease snapshot.
	c.LastError, c.FailureCount, c.CooldownUntil = "", 0, nil
	until := time.Now().UTC().Add(time.Minute)
	queued, err := s.selector.updateThinkingVerification(writeCtx, c, &until)
	s.logger.Info("quality_verification_requested", "request_id", requestID, "account_id", c.ID, "quality", obs, "queued", queued, "error", err)
}

// checkTextReasoning runs before the ordinary release rules. A nonempty
// rule is a decision. Never measure a burst from the first packet alone:
// until completion a short clock means the answer might still be streaming.
func checkTextReasoning(sig QualityStreamSignals, minOutput int64) (QualityVerdict, string) {
	if sig.ToolCall || sig.MixedOutput || sig.OtherOutput {
		return "", ""
	}
	plain := sig.HasReasoningDelta || sig.HasReasoningSnapshot
	evidence := plain || sig.HasThinking
	if !sig.Terminal {
		if !evidence && sig.ReasoningTokens > 0 && sig.VisibleTokens > 0 {
			if sig.HoldExpired {
				return QualityWithhold, "observation_timeout"
			}
			return QualityWait, "awaiting_reasoning_evidence"
		}
		// With genuine evidence we can hand off a sustained stream without
		// buffering the entire answer. Late usage is checked at finalization.
		if evidence && (!sig.HasTextTiming || sig.VisibleTokens == 0 || sig.VisibleFlushMS < qualityTextWindow.Milliseconds()) {
			return QualityWait, "observing_reasoning"
		}
		return "", ""
	}
	if sig.VisibleTokens == 0 {
		return "", ""
	}
	if !evidence && sig.ReasoningTokens > 0 {
		if sig.EncryptedBytes > 0 {
			return QualityWithhold, qualitySmallCipherRule
		}
		// Tiny replies below both thresholds follow the ordinary short-text
		// policy. A positive usage field does not count as reasoning evidence.
		if sig.VisibleTokens < minOutput && sig.ReasoningTokens < qualityBurstReasoning {
			return "", ""
		}
		return QualityWithhold, qualityUsageOnlyRule
	}
	if !sig.Completed {
		return "", ""
	}
	if !plain && sig.HasThinking && sig.EncryptedBytes > 0 && sig.ExplicitZeroReasoning && sig.VisibleTokens >= minOutput {
		return QualityWithhold, qualityZeroCipherRule
	}
	if !sig.UsageReported || !sig.HasTextTiming || sig.VisibleFlushMS < 0 ||
		sig.VisibleFlushMS >= qualityTextWindow.Milliseconds() || sig.ReasoningTokens < qualityBurstReasoning {
		return "", ""
	}
	// A one-token answer to a hard question can legitimately arrive in one
	// frame. Apply the timing test only when there was enough text to time.
	if sig.VisibleTokens < minOutput && (sig.OutputTokens < sig.ReasoningTokens || sig.OutputTokens-sig.ReasoningTokens < minOutput) {
		return "", ""
	}
	if !plain {
		return QualityWithhold, qualityCipherBurstRule
	}
	// ceil(0.8 * output), without multiplying untrusted token counts.
	if sig.OutputTokens >= sig.ReasoningTokens && sig.ReasoningTokens >= sig.OutputTokens-sig.OutputTokens/5 {
		return QualityWithhold, qualityRatioBurstRule
	}
	return "", ""
}
