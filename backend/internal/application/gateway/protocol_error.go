package gateway

import (
	"context"
	"errors"
	"time"

	"golang.org/x/net/http2"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
)

const peerProtocolErrorCode = "upstream_http2_protocol_error"

// Both Go transports expose the typed stream error through errors.As.
// Only its peer-reset cause is private. Do not match upstream response text.
func isPeerProtocolReset(err error) bool {
	var reset http2.StreamError
	return errors.As(err, &reset) && reset.Code == http2.ErrCodeProtocol &&
		reset.Cause != nil && reset.Cause.Error() == "received from peer" && !errors.Is(err, context.Canceled)
}

// Use the configured account cooldown once, without adding a thinking
// strike, disabling the account or incrementing the failure counter.
func (s *Service) recordProtocolCooldown(ctx context.Context, requestID string, credential account.Credential, duration time.Duration, stage string) error {
	if err := s.selector.pauseAccount(ctx, credential, duration, peerProtocolErrorCode); err != nil {
		return err
	}
	s.logger.Warn("build_protocol_error_cooldown", "request_id", requestID, "account_id", credential.ID, "stage", stage, "cooldown", duration.String())
	return nil
}
