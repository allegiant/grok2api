package cli

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptrace"
	"sync"
	"time"

	"github.com/chenyme/grok2api/backend/internal/infra/provider"
	"github.com/chenyme/grok2api/backend/internal/pkg/neterror"
)

// Offsets are relative to the start of one HTTP call. A missing callback
// stays at -1: some transports don't expose all net/http trace hooks.
type responsesHTTPTrace struct {
	mu                              sync.Mutex
	started                         time.Time
	connections, writes             int
	readyMS, writtenMS, firstByteMS int64
	reused                          bool
}

func traceResponsesHTTP(req *http.Request) (*http.Request, *responsesHTTPTrace) {
	t := &responsesHTTPTrace{started: time.Now(), readyMS: -1, writtenMS: -1, firstByteMS: -1}
	hooks := &httptrace.ClientTrace{
		GotConn: func(info httptrace.GotConnInfo) {
			t.mu.Lock()
			defer t.mu.Unlock()
			t.connections++
			t.readyMS = time.Since(t.started).Milliseconds()
			t.reused = info.Reused
		},
		WroteRequest: func(info httptrace.WroteRequestInfo) {
			t.mu.Lock()
			defer t.mu.Unlock()
			t.writes++
			if info.Err == nil {
				t.writtenMS = time.Since(t.started).Milliseconds()
			}
		},
		GotFirstResponseByte: func() {
			t.mu.Lock()
			defer t.mu.Unlock()
			if t.firstByteMS < 0 {
				t.firstByteMS = time.Since(t.started).Milliseconds()
			}
		},
	}
	return req.WithContext(httptrace.WithClientTrace(req.Context(), hooks)), t
}

func (t *responsesHTTPTrace) log(logger *slog.Logger, request provider.ResponseResourceRequest, plane string, resp *http.Response, err error) {
	// Hooks may run after Do returns. Snapshot under the same lock and never
	// retain a connection, address, header, URL or the transport's error text.
	t.mu.Lock()
	elapsed := time.Since(t.started).Milliseconds()
	ready, written, first := t.readyMS, t.writtenMS, t.firstByteMS
	connections, writes, reused := t.connections, t.writes, t.reused
	t.mu.Unlock()
	status := 0
	if resp != nil {
		status = resp.StatusCode
	}
	logger.Info("responses_upstream_timing", "request_id", request.RequestID, "account_id", request.Credential.ID,
		"quality_attempt", request.QualityAttempt, "plane", plane, "status_code", status, "transport_error", err != nil,
		"connections", connections, "reused", reused, "write_attempts", writes, "connection_ready_ms", ready,
		"request_written_ms", written, "first_response_byte_ms", first, "http_elapsed_ms", elapsed)
}

func responsesStreamEnd(err error) string {
	switch {
	case err == nil:
		return "closed"
	case err == io.EOF:
		return "eof"
	case errors.Is(err, io.ErrUnexpectedEOF):
		return "unexpected_eof"
	case neterror.IsUpstreamStreamIdleTimeout(err):
		return "idle_timeout"
	case errors.Is(err, context.DeadlineExceeded):
		return "deadline"
	case errors.Is(err, context.Canceled):
		return "canceled"
	default:
		return "read_error"
	}
}
