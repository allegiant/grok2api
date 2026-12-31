package gateway

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/chenyme/grok2api/backend/internal/infra/provider"
	"github.com/chenyme/grok2api/backend/internal/infra/security"
	"github.com/chenyme/grok2api/backend/internal/pkg/neterror"
)

// Leave the original stream and its error available if no safe retry is
// possible. Only pay for a second history inspection after a real timeout.
func (s *Service) reserveIdleResume(ctx context.Context, input Input, q qualityRequest, session *selectionSession,
	excluded map[uint64]bool, resp *provider.Response, filtered int) (*accountLease, string) {
	if input.GuardHeartbeat == nil || resp.StatusCode != http.StatusOK || resp.Body == nil ||
		resp.RecoveredPrimaryFailure != nil || len(resp.RecoveredAttempts) != 0 ||
		!session.hasAvailableCandidate(excluded, false) {
		return nil, ""
	}
	var idle bool
	resp.Body, idle = readResumePrefix(ctx, resp.Body, input.GuardHeartbeat)
	if !idle || deliveryRetryScope(input, q, filtered) != retryOtherAccount {
		return nil, ""
	}
	key, err := security.NewOpaqueToken(18)
	if err != nil || ctx.Err() != nil {
		return nil, ""
	}
	lease := s.reserveDeliverySwitch(ctx, session, q, excluded)
	if lease == nil || ctx.Err() != nil {
		lease.Release()
		return nil, ""
	}
	return lease, key
}

// Wait only through the comment prefix. Even a lifecycle event can publish
// a response ID, so hand off immediately at its first byte. The caller may
// switch accounts only if the provider timed out before any such byte.
func readResumePrefix(ctx context.Context, body io.ReadCloser, heartbeat func() error) (io.ReadCloser, bool) {
	pump := newQualityReadPump(body)
	tick := time.NewTicker(15 * time.Second)
	defer tick.Stop()
	var prefix bytes.Buffer
	var comment bool
	comments := 0
	for {
		select {
		case <-ctx.Done():
			_ = pump.Close()
			pump.finalErr = ctx.Err()
			return pump, false
		case <-tick.C:
			if err := heartbeat(); err != nil {
				_ = pump.Close()
				pump.finalErr = err
				return pump, false
			}
		case part, ok := <-pump.results:
			if !ok {
				return newPrefixReplay(&prefix, pump), false
			}
			pump.finalErr = part.err
			prefix.Write(part.data)
			if prefix.Len() > 4096 {
				return newPrefixReplay(&prefix, pump), false
			}
			for _, b := range part.data {
				switch {
				case b == '\r' || b == '\n':
					if comment {
						comments++
					}
					comment = false
				case comment:
				case b == ':':
					comment = true
				default:
					return newPrefixReplay(&prefix, pump), false
				}
			}
			if part.err != nil {
				var timeout *neterror.IdleTimeoutError
				return newPrefixReplay(&prefix, pump), !comment && comments >= 2 &&
					errors.As(part.err, &timeout) && timeout.HeartbeatOnly && !timeout.DataObserved && ctx.Err() == nil
			}
		}
	}
}
