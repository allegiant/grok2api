package gateway

import (
	"context"
	"errors"
	"io"
	"net/http"
	"sync"
	"time"

	"github.com/chenyme/grok2api/backend/internal/infra/provider"
)

const firstOutputTimeoutCode = "upstream_first_output_timeout"

var errFirstOutputTimeout = errors.New(firstOutputTimeoutCode)

// Closing the Build adapter's pipe alone need not wake a blocked upstream
// HTTP read. Cancel this physical request only, never the replacement.
type firstOutputBody struct {
	io.ReadCloser
	cancel context.CancelFunc
}

func (b *firstOutputBody) Close() error {
	b.cancel()
	return b.ReadCloser.Close()
}

type responseForwarder func(context.Context, provider.ResponseResourceRequest) (*provider.Response, error)

// Count connection and response header latency in the same budget as SSE
// metadata. A fixed request context deadline would also kill valid long replies.
func (s *Service) forwardUntilFirstOutput(ctx context.Context, req provider.ResponseResourceRequest, send responseForwarder) (*provider.Response, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	start := time.Now()
	limit := s.continuationCheck.firstOutputTimeout
	warnAt := limit / 2
	warn := sync.OnceFunc(func() {
		if ctx.Err() == nil {
			s.logger.Warn("first_output_slow", "request_id", req.RequestID, "provider", req.Credential.Provider,
				"account_id", req.Credential.ID, "elapsed_ms", time.Since(start).Milliseconds())
		}
	})
	callCtx, cancel := context.WithCancel(ctx)
	warning := time.AfterFunc(warnAt, warn)
	deadline := time.AfterFunc(limit, cancel)
	resp, err := send(callCtx, req)
	expired := !deadline.Stop()
	warning.Stop()
	if ctx.Err() != nil || expired || err != nil || resp == nil || resp.Body == nil {
		cancel()
		if resp != nil && resp.Body != nil {
			_ = resp.Body.Close()
		}
		if ctx.Err() != nil || expired {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			warn()
			return nil, errFirstOutputTimeout
		}
		return resp, err
	}
	resp.Body = &firstOutputBody{ReadCloser: resp.Body, cancel: cancel}
	if resp.StatusCode != http.StatusOK || resp.RecoveredPrimaryFailure != nil || len(resp.RecoveredAttempts) != 0 {
		return resp, nil
	}
	elapsed := time.Since(start)
	if elapsed >= warnAt {
		warn()
	}
	body, expired := awaitFirstOutput(ctx, resp.Body, warnAt-elapsed, limit-elapsed, warn)
	if ctx.Err() != nil {
		if body != nil {
			_ = body.Close()
		}
		return nil, ctx.Err()
	}
	if expired {
		return resp, errFirstOutputTimeout
	}
	resp.Body = body
	return resp, nil
}
