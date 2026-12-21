package gateway

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"golang.org/x/net/http2"
)

func peerResetForTest() error {
	return http2.StreamError{StreamID: 1, Code: http2.ErrCodeProtocol, Cause: errors.New("received from peer")}
}

func TestBuildProtocolErrorImmediateCooldown(t *testing.T) {
	reset := peerResetForTest()
	transport := &url.Error{Op: "Post", URL: "https://private.invalid/", Err: &url.Error{Op: "Post", URL: "https://private.invalid/", Err: reset}}
	broken := func() io.ReadCloser {
		return io.NopCloser(io.MultiReader(strings.NewReader(sse(`data: {"type":"response.created","response":{"id":"test"}}`)), iotest.ErrReader(reset)))
	}
	for _, tc := range []struct {
		name    string
		first   scriptedBuildResponse
		refresh bool
		stage   string
	}{
		{"before headers", scriptedBuildResponse{err: transport}, false, "transport"},
		{"after refresh", scriptedBuildResponse{err: transport}, true, "transport"},
		{"pre delivery", scriptedBuildResponse{status: 200, stream: broken(), reasoningEffort: "xhigh"}, false, "response_stream"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newQualityAttemptFixture(t, tc.first, continuationReply(true))
			f.adapter.responses[f.credentials[1].ID] = append(f.adapter.responses[f.credentials[1].ID], continuationReply(true))
			const cooldown = 24 * time.Hour
			f.service.UpdateQualityRetry(QualityRetryRuntime{Enabled: true, MaxAttempts: 2, OnExhausted: qualityRetryFailClosed, AccountCooldown: cooldown, AutoDisable: true})
			var logs strings.Builder
			f.service.SetLogger(slog.New(slog.NewJSONHandler(&logs, nil)))
			id := f.credentials[0].ID
			start := time.Now()
			want := 2
			if tc.refresh {
				f.adapter.responses[id] = append([]scriptedBuildResponse{{status: http.StatusUnauthorized, body: `{"error":"expired"}`}}, f.adapter.responses[id]...)
				want++
			}
			input := Input{RequestID: "protocol-test", PublicModel: "grok-4.7", ClientKey: f.key, Body: []byte(toolHistory + `]}`), Streaming: true}
			result, err := f.service.CreateResponse(t.Context(), input)
			if err != nil {
				t.Fatal(err)
			}
			wire, err := io.ReadAll(result.Body)
			result.Finalize(Usage{Reported: true, ReasoningTokens: 5, OutputTokens: 50}, "", "")
			result.Body.Close()
			if err != nil || !strings.Contains(string(wire), "549") {
				t.Fatal("missing replacement")
			}
			ids := f.adapter.Attempts()
			if len(ids) != want || ids[0] != id || ids[want-1] != f.credentials[1].ID {
				t.Fatalf("attempts=%v", ids)
			}
			failed, err := f.accounts.Get(t.Context(), id)
			if err != nil {
				t.Fatal(err)
			}
			if !failed.Enabled || failed.FailureCount != 0 || failed.LastError != "upstream_http2_protocol_error" || failed.CooldownUntil == nil || failed.CooldownUntil.Before(start.Add(cooldown-time.Second)) || failed.CooldownUntil.After(time.Now().Add(cooldown+time.Second)) {
				t.Fatalf("enabled=%v count=%d marker=%q until=%v", failed.Enabled, failed.FailureCount, failed.LastError, failed.CooldownUntil)
			}
			if strings.Count(logs.String(), "build_protocol_error_cooldown") != 1 || strings.Contains(logs.String(), "private.invalid") {
				t.Fatal("missing, duplicate or unsafe log")
			}
			rows, _, err := f.audits.List(t.Context(), 0, 10)
			if err != nil || len(rows) == 0 {
				t.Fatal("missing audit")
			}
			rec, err := f.audits.Get(t.Context(), rows[0].ID)
			if err != nil || len(rec.Attempts) != want-1 || rec.Attempts[want-2].Stage != tc.stage {
				t.Fatalf("audit attempts=%d err=%v", len(rec.Attempts), err)
			}
			if tc.stage == "response_stream" && rec.Attempts[want-2].TransportError != peerProtocolErrorCode {
				t.Fatal("pre-delivery reset not identified in audit")
			}
			input.RequestID = "after-protocol"
			next, err := f.service.CreateResponse(t.Context(), input)
			if err != nil {
				t.Fatal(err)
			}
			next.Finalize(Usage{Reported: true, ReasoningTokens: 5, OutputTokens: 50}, "", "")
			next.Body.Close()
			ids = f.adapter.Attempts()
			if len(ids) != want+1 || ids[want] != f.credentials[1].ID {
				t.Fatalf("cooled account was selected again: %v", ids)
			}
		})
	}
}

func TestBuildProtocolErrorInDeliveredBody(t *testing.T) {
	f := newQualityAttemptFixture(t, scriptedBuildResponse{status: 200, stream: io.NopCloser(iotest.ErrReader(peerResetForTest()))})
	const cooldown = 97 * time.Minute
	f.service.UpdateQualityRetry(QualityRetryRuntime{AccountCooldown: cooldown})
	start := time.Now()
	r, err := f.service.CreateResponse(t.Context(), Input{RequestID: "post", PublicModel: "grok-4.7", ClientKey: f.key, Streaming: true, Body: []byte(toolHistory + `]}`)})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = io.ReadAll(r.Body); err == nil {
		t.Fatal("read succeeded")
	}
	r.Finalize(Usage{OutputObserved: true}, "", "upstream_stream_interrupted")
	r.Body.Close()
	c, err := f.accounts.Get(t.Context(), f.credentials[0].ID)
	if err != nil || c.CooldownUntil == nil || c.CooldownUntil.Before(start.Add(cooldown-time.Second)) || c.CooldownUntil.After(time.Now().Add(cooldown+time.Second)) || c.LastError != "upstream_http2_protocol_error" || !c.Enabled {
		t.Fatalf("marker=%q until=%v err=%v", c.LastError, c.CooldownUntil, err)
	}
}

func TestBuildProtocolErrorExcludesOrdinaryFailures(t *testing.T) {
	for _, e := range []error{
		context.Canceled, io.ErrUnexpectedEOF, errors.New("PROTOCOL_ERROR"), errors.New(peerResetForTest().Error()),
		http2.ConnectionError(http2.ErrCodeProtocol),
		http2.StreamError{StreamID: 1, Code: http2.ErrCodeCancel, Cause: errors.New("received from peer")},
		http2.StreamError{StreamID: 3, Code: http2.ErrCodeProtocol, Cause: errors.New("local error")},
		fmt.Errorf("canceled: %w: %w", context.Canceled, peerResetForTest()),
	} {
		t.Run(e.Error(), func(t *testing.T) {
			f := newQualityAttemptFixture(t, scriptedBuildResponse{err: e})
			f.service.UpdateQualityRetry(QualityRetryRuntime{Enabled: true, MaxAttempts: 1, AccountCooldown: 24 * time.Hour})
			start := time.Now()
			_, err := f.service.CreateResponse(t.Context(), Input{RequestID: "no-protocol", PublicModel: "grok-4.7", ClientKey: f.key, Streaming: true, Body: []byte(toolHistory + `]}`)})
			if err == nil {
				t.Fatal("expected failure")
			}
			c, err := f.accounts.Get(t.Context(), f.credentials[0].ID)
			if err != nil || !c.Enabled || c.FailureCount != 0 {
				t.Fatal("unexpected account change")
			}
			if errors.Is(e, context.Canceled) {
				if c.CooldownUntil != nil {
					t.Fatal("cancellation penalized")
				}
			} else if c.CooldownUntil == nil || c.CooldownUntil.Before(start.Add(softNetworkCooldown-time.Second)) || c.CooldownUntil.After(time.Now().Add(softNetworkCooldown+time.Second)) {
				t.Fatalf("unexpected network cooldown %v", c.CooldownUntil)
			}
		})
	}
}

func TestBuildProtocolErrorFinalizationRequiresUpstreamReadFailure(t *testing.T) {
	for _, canceled := range []bool{false, true} {
		f := newQualityAttemptFixture(t, scriptedBuildResponse{status: 200, stream: io.NopCloser(iotest.ErrReader(peerResetForTest()))})
		f.service.UpdateQualityRetry(QualityRetryRuntime{AccountCooldown: 24 * time.Hour})
		r, err := f.service.CreateResponse(t.Context(), Input{RequestID: "unrelated", PublicModel: "grok-4.7", ClientKey: f.key, Streaming: true, Body: []byte(toolHistory + `]}`)})
		if err != nil {
			t.Fatal(err)
		}
		code := "stream_interrupted"
		if canceled {
			_, _ = io.ReadAll(r.Body)
			code = "client_stream_interrupted"
		}
		r.Finalize(Usage{}, "", code)
		r.Body.Close()
		c, err := f.accounts.Get(t.Context(), f.credentials[0].ID)
		if err != nil || c.CooldownUntil != nil || !c.Enabled {
			t.Fatal("downstream failure penalized account")
		}
	}
}
