package gateway

import (
	"context"
	"encoding/json"
	"math/rand/v2"
	"time"

	clientkeydomain "github.com/chenyme/grok2api/backend/internal/domain/clientkey"
)

const (
	thinkingRecoveryModel   = "grok-4.7"
	thinkingRecoveryBatch   = 4
	thinkingRecoveryTimeout = 60 * time.Second
	thinkingRecoveryPrompt  = "Call add exactly once with a=12 and b=9. Return only the tool call, without any text."
)

func thinkingRecoveryRequestBody() ([]byte, error) {
	return json.Marshal(map[string]any{
		"model":             thinkingRecoveryModel,
		"input":             thinkingRecoveryPrompt,
		"stream":            true,
		"store":             false,
		"max_output_tokens": 1024,
		"include":           []string{"reasoning.encrypted_content"},
		"reasoning":         map[string]string{"effort": "xhigh"},
		"tools": []map[string]any{{
			"type":        "function",
			"name":        "add",
			"description": "Add two integers and return the sum.",
			"parameters": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"a": map[string]string{"type": "integer"},
					"b": map[string]string{"type": "integer"},
				},
				"required":             []string{"a", "b"},
				"additionalProperties": false,
			},
		}},
	})
}

// SetThinkingRecoveryKey selects the internal identity used to attribute probes.
func (s *Service) SetThinkingRecoveryKey(id uint64) {
	if s == nil {
		return
	}
	s.thinkingRecoveryKey.Store(id)
}

// RunThinkingRecovery probes cooled missing-thinking accounts one small batch
// at a time. Both independent checks must pass before restoring an account.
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
	if ctx.Err() != nil {
		return
	}
	keyID := s.thinkingRecoveryKey.Load()
	if keyID == 0 {
		// Request quality checks may have been enabled after startup.
		initCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		key, err := s.clientKeys.EnsureQualityGuardIdentity(initCtx, true)
		cancel()
		if err != nil {
			if s.logger != nil {
				s.logger.Warn("thinking_recovery_identity_failed", "error", err)
			}
			return
		}
		keyID = key.ID
		s.SetThinkingRecoveryKey(keyID)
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
	if err != nil || !key.IsAvailable(time.Now().UTC()) {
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
	// Unpredictability is not required. Vary the arithmetic to avoid a fixed
	// marker or cached greeting passing the capability check.
	s.verifyThinkingAccount(ctx, key, accountID, 31+rand.IntN(60), 11+rand.IntN(19))
}

func (s *Service) finishThinkingProbe(ctx context.Context, accountID uint64, outcome probeOutcome) {
	if s == nil || s.accounts == nil || s.selector == nil {
		return
	}
	// Use the worker's context, not an expired per-request deadline.
	ctx, cancel := context.WithTimeout(ctx, finalizationTimeout)
	defer cancel()
	credential, err := s.selector.accounts.Get(ctx, accountID)
	if err != nil || !eligibleForVerification(credential) {
		return
	}
	var until *time.Time
	if outcome != probePassed {
		cooldown := s.qualityRetryConfig().AccountCooldown
		if outcome == probeInconclusive {
			cooldown = qualityObservationPause
		}
		next := time.Now().UTC().Add(cooldown)
		until = &next
	}
	changed, err := s.selector.updateThinkingVerification(ctx, credential, until)
	if s.logger == nil {
		return
	}
	if err != nil {
		s.logger.Warn("thinking_recovery_update_failed", "account_id", accountID, "error", err)
	} else if changed && outcome == probePassed {
		s.logger.Info("thinking_recovery_restored", "account_id", accountID)
	} else if changed {
		s.logger.Info("thinking_recovery_deferred", "account_id", accountID, "outcome", string(outcome), "until", until)
	}
}
