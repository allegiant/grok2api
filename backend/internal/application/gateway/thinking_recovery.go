package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"time"

	clientkeydomain "github.com/chenyme/grok2api/backend/internal/domain/clientkey"
	"github.com/chenyme/grok2api/backend/internal/infra/security"
)

const (
	thinkingRecoveryModel   = "grok-4.7"
	thinkingRecoveryBatch   = 4
	thinkingRecoveryTimeout = 40 * time.Second
	// Two arithmetic steps, so a healthy high-effort reply has to reason.
	// The final answer is 14. A one-word prompt can skip reasoning on a good account.
	thinkingRecoveryPrompt = "Three numbers are 12, 7, and 9. Add the two largest, then subtract the smallest. Reply with only the final number."
)

func responseShowsReasoning(body []byte) bool {
	return bytes.Contains(body, []byte(`"type":"response.reasoning`))
}

// SetThinkingRecoveryKey selects the internal identity used to attribute probes.

func (s *Service) SetThinkingRecoveryKey(id uint64) {
	if s == nil {
		return
	}
	s.thinkingRecoveryKey.Store(id)
}

// RunThinkingRecovery probes cooled missing-thinking accounts one small batch
// at a time. A reply with reasoning returns the account to user traffic.
func (s *Service) RunThinkingRecovery(ctx context.Context) error {
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	for {
		s.recoverThinkingAccounts(ctx)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func (s *Service) recoverThinkingAccounts(ctx context.Context) {
	if s == nil || s.accounts == nil || s.clientKeys == nil || !s.qualityRetryConfig().Enabled {
		return
	}
	keyID := s.thinkingRecoveryKey.Load()
	if keyID == 0 || ctx.Err() != nil {
		return
	}
	listCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	ids, err := s.accounts.ListThinkingRecoveryIDs(listCtx, time.Now().UTC(), thinkingRecoveryBatch)
	cancel()
	if err != nil {
		if ctx.Err() == nil && s.logger != nil {
			s.logger.Warn("thinking_recovery_list_failed", "error", err)
		}
		return
	}
	if len(ids) == 0 {
		return
	}
	key, err := s.clientKeys.Get(ctx, keyID)
	if err != nil {
		if ctx.Err() == nil && s.logger != nil {
			s.logger.Warn("thinking_recovery_identity_failed", "error", err)
		}
		return
	}
	for _, id := range ids {
		if ctx.Err() != nil {
			return
		}
		s.probeThinkingAccount(ctx, key, id)
	}
}

func (s *Service) probeThinkingAccount(ctx context.Context, key clientkeydomain.Key, accountID uint64) {
	probeCtx, cancel := context.WithTimeout(ctx, thinkingRecoveryTimeout)
	defer cancel()
	token, err := security.NewOpaqueToken(8)
	if err != nil {
		return
	}
	body, err := json.Marshal(map[string]any{
		"model":             thinkingRecoveryModel,
		"input":             thinkingRecoveryPrompt,
		"stream":            true,
		"max_output_tokens": 256,
		"reasoning":         map[string]string{"effort": "high"},
	})
	if err != nil {
		return
	}
	result, err := s.CreateResponse(probeCtx, Input{
		RequestID: "thinkrec_" + token, ClientKey: key, PublicModel: thinkingRecoveryModel,
		Body: body, Streaming: true, ThinkingRecovery: true, ForcedAccountID: accountID,
		skipQualityHold: true,
	})
	if err != nil || result == nil {
		s.finishThinkingProbe(probeCtx, accountID, false)
		if s.logger != nil && ctx.Err() == nil {
			s.logger.Info("thinking_recovery_failed", "account_id", accountID, "error", err)
		}
		return
	}
	defer result.Body.Close()
	captured, _ := io.ReadAll(io.LimitReader(result.Body, 1<<20))
	restored := result.StatusCode >= 200 && result.StatusCode < 300 && responseShowsReasoning(captured)
	s.finishThinkingProbe(probeCtx, accountID, restored)
}

func (s *Service) finishThinkingProbe(ctx context.Context, accountID uint64, restore bool) {
	if s == nil || s.accounts == nil || s.selector == nil {
		return
	}
	view, err := s.accounts.Get(ctx, accountID)
	if err != nil {
		return
	}
	if restore {
		if err := s.selector.clearMissingThinking(ctx, view.Credential); err != nil {
			if s.logger != nil {
				s.logger.Warn("thinking_recovery_clear_failed", "account_id", accountID, "error", err)
			}
			return
		}
		if s.logger != nil {
			s.logger.Info("thinking_recovery_restored", "account_id", accountID)
		}
		return
	}
	if _, err := s.selector.markMissingThinking(ctx, view.Credential, s.qualityRetryConfig().AccountCooldown, false); err != nil && s.logger != nil {
		s.logger.Warn("thinking_recovery_recool_failed", "account_id", accountID, "error", err)
	}
}
