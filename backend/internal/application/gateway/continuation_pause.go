package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"net/http"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/audit"
)

// Only a failed tool-result turn is paused. Keep tracking separate from
// account health: an observation timeout is not proof of zero reasoning.
const continuationPauseTTL = 3 * time.Minute

type continuationKey struct {
	session string // explicit replay key scoped to client key, provider and model
	body    [sha256.Size]byte
}

// Preserve opaque inputs and large JSON integers. Request and idempotency
// headers may change independently of the submitted turn.
func continuationFingerprint(session string, body []byte) (continuationKey, bool) {
	if session == "" {
		return continuationKey{}, false
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.UseNumber()
	var request map[string]any
	if decoder.Decode(&request) != nil || request == nil {
		return continuationKey{}, false
	}
	normalized, err := json.Marshal(request)
	if err != nil {
		return continuationKey{}, false
	}
	return continuationKey{session: session, body: sha256.Sum256(normalized)}, true
}

type continuationAttempt struct {
	key      continuationKey
	failures map[uint64]struct{}
}

func (s *Service) beginContinuation(ctx context.Context, base audit.Record, started time.Time, session string, body []byte) (*continuationAttempt, error) {
	key, ok := continuationFingerprint(session, body)
	if !ok {
		return nil, nil
	}
	now := time.Now()
	until, paused := s.continuationPauses.Get(key, now)
	if !paused {
		return &continuationAttempt{key: key, failures: make(map[uint64]struct{})}, nil
	}
	// Do not extend the window on a hit or attribute it to an upstream account.
	remaining := until.Sub(now)
	base.StatusCode = http.StatusServiceUnavailable
	base.ErrorCode = "quality_continuation_paused"
	base.CreatedAt = now.UTC()
	base.DurationMS = now.Sub(started).Milliseconds()
	writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), finalizationTimeout)
	defer cancel()
	if err := s.audits.Create(writeCtx, base); err != nil {
		s.logger.Error("request_usage_write_failed", "event_id", base.EventID, "request_id", base.RequestID, "error", err)
	}
	s.logger.Info(base.ErrorCode, "request_id", base.RequestID, "retry_after_ms", remaining.Milliseconds())
	return nil, &UpstreamFailure{
		HTTPStatus: base.StatusCode, Code: ErrorQualityDegraded, RetryAfter: remaining,
		PublicMessage: "相同工具结果连续未通过质量检查，请稍后重试或提交新的工具结果",
	}
}

func (s *Service) noteContinuationFailure(turn *continuationAttempt, accountID uint64, observation qualityObservation, action QualityRetryAction, failure *UpstreamFailure, requestID string) {
	if turn == nil || (!observation.isConfirmedContinuationFailure() && observation.rule != "observation_timeout") {
		return
	}
	turn.failures[accountID] = struct{}{}
	if action != QualityActionReject || len(turn.failures) < 2 {
		return
	}
	now := time.Now()
	s.continuationPauses.Set(turn.key, now.Add(continuationPauseTTL), now)
	failure.RetryAfter = continuationPauseTTL
	s.logger.Info("quality_continuation_pause_started", "request_id", requestID, "accounts", len(turn.failures), "pause", continuationPauseTTL.String())
}
