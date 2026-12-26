package cli

import (
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"strings"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"time"

	"github.com/chenyme/grok2api/backend/internal/infra/provider"
	"github.com/chenyme/grok2api/backend/internal/pkg/neterror"
)

func readTimingLog(t *testing.T, logs *strings.Builder) map[string]any {
	t.Helper()
	var record map[string]any
	if strings.Contains(logs.String(), "private_") || json.Unmarshal([]byte(logs.String()), &record) != nil {
		t.Fatal("expected one redacted timing record")
	}
	return record
}

func TestResponsesTimingTracksOneHTTPCall(t *testing.T) {
	const private = "private_body"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, err := io.ReadAll(r.Body)
		if err != nil || string(b) != private || r.Header.Get("Authorization") != "Bearer private_token" {
			t.Error("tracing changed request")
		}
		time.Sleep(15 * time.Millisecond)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: [DONE]\n\n")
	}))
	defer srv.Close()
	a := NewAdapter(Config{BaseURL: srv.URL}, nil)
	a.http = srv.Client()
	var logs strings.Builder
	a.SetLogger(slog.New(slog.NewJSONHandler(&logs, nil)))
	req := provider.ResponseResourceRequest{RequestID: "timing", QualityAttempt: 2, Method: http.MethodPost, Path: "/responses", Streaming: true, Operation: "responses"}
	var observed atomic.Bool
	ctx := httptrace.WithClientTrace(t.Context(), &httptrace.ClientTrace{GotFirstResponseByte: func() { observed.Store(true) }})
	call := a.doResponseRequest(ctx, req, "private_token", []byte(private), srv.URL)
	if call.err != nil {
		t.Fatal(call.err)
	}
	wire, err := io.ReadAll(call.response.Body)
	call.response.Body.Close()
	if err != nil || string(wire) != "data: [DONE]\n\n" || !observed.Load() {
		t.Fatal("trace replaced the parent hook or changed the response")
	}
	rec := readTimingLog(t, &logs)
	if rec["msg"] != "responses_upstream_timing" || rec["connections"] != float64(1) || rec["write_attempts"] != float64(1) || rec["status_code"] != float64(200) || rec["quality_attempt"] != float64(2) {
		t.Fatalf("unexpected HTTP timing %v", rec)
	}
	ready, written, first, elapsed := rec["connection_ready_ms"].(float64), rec["request_written_ms"].(float64), rec["first_response_byte_ms"].(float64), rec["http_elapsed_ms"].(float64)
	if ready < 0 || written < ready || first < 10 || elapsed < first {
		t.Fatalf("incorrect phase timing %v", rec)
	}
}

func TestResponsesTimingMissingHooksAndLateCallback(t *testing.T) {
	a := NewAdapter(Config{}, nil)
	var logs strings.Builder
	a.SetLogger(slog.New(slog.NewJSONHandler(&logs, nil)))
	var trace *httptrace.ClientTrace
	a.http.Transport = roundTripFunc(func(req *http.Request) (*http.Response, error) {
		trace = httptrace.ContextClientTrace(req.Context())
		return nil, errors.New("private_transport_error")
	})
	req := provider.ResponseResourceRequest{Method: http.MethodPost, Path: "/responses", Streaming: true, Operation: "responses"}
	call := a.doResponseRequest(t.Context(), req, "private_token", nil, "https://private_host.invalid")
	if call.err == nil || trace == nil {
		t.Fatal("missing trace or error")
	}
	trace.WroteRequest(httptrace.WroteRequestInfo{})
	rec := readTimingLog(t, &logs)
	if rec["transport_error"] != true || rec["first_response_byte_ms"] != float64(-1) || rec["request_written_ms"] != float64(-1) || rec["connection_ready_ms"] != float64(-1) {
		t.Fatalf("inferred missing callbacks %v", rec)
	}
}

func TestResponsesStreamTimingAndFailure(t *testing.T) {
	const stream = ": heartbeat\n\ndata: {\"type\":\"response.output_item.added\",\"item\":{\"type\":\"reasoning\",\"id\":\"private_item\"}}\n\ndata: {\"type\":\"response.function_call_arguments.delta\",\"delta\":\"private_arguments\"}\n\n"
	for _, tc := range []struct {
		name string
		err  error
		end  string
	}{
		{"EOF", io.EOF, "eof"},
		{"unexpected EOF", io.ErrUnexpectedEOF, "unexpected_eof"},
		{"idle", neterror.ErrUpstreamStreamIdleTimeout, "idle_timeout"},
		{"read failure", errors.New("private_read_detail"), "read_error"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var logs strings.Builder
			body := io.NopCloser(io.MultiReader(iotest.OneByteReader(strings.NewReader(stream)), iotest.ErrReader(tc.err)))
			r := wrapResponsesOutputShape(body, slog.New(slog.NewJSONHandler(&logs, nil)), provider.ResponseResourceRequest{}, 200, nil)
			b, err := io.ReadAll(r)
			r.Close()
			if string(b) != stream || (tc.err == io.EOF && err != nil) || (tc.err != io.EOF && !errors.Is(err, tc.err)) {
				t.Fatalf("stream changed, err=%v", err)
			}
			rec := readTimingLog(t, &logs)
			if rec["stream_complete"] != false || rec["stream_end"] != tc.end || rec["stream_bytes"] != float64(len(stream)) || rec["data_events"] != float64(2) || rec["first_text_delta_ms"] != float64(-1) {
				t.Fatalf("unexpected stream snapshot %v", rec)
			}
			previous := float64(0)
			for _, field := range []string{"first_read_ms", "first_data_ms", "first_reasoning_event_ms", "first_tool_event_ms", "stream_elapsed_ms"} {
				current := rec[field].(float64)
				if current < previous {
					t.Fatalf("missing or out of order %s in %v", field, rec)
				}
				previous = current
			}
		})
	}
}

func TestResponsesReasoningStreamEvidence(t *testing.T) {
	const comments = ": one\n\n: two\r\n\r\n"
	const item = `data: {"type":"response.output_item.added","item":{"type":"reasoning","id":"private_id"}}` + "\n\n"
	const empty = `data: {"type":"response.reasoning_summary_text.delta","delta":" \n "}` + "\n\n"
	const summary = `data: {"type":"response.reasoning_summary_text.delta","delta":"private_summary"}` + "\n\n"
	const text = `data: {"type":"response.reasoning_text.delta","delta":"private_text"}` + "\n\n"
	const encrypted = `data: {"type":"response.output_item.done","item":{"type":"reasoning","encrypted_content":"private_cipher","summary":[]}}` + "\n\n"
	const snapshot = `data: {"type":"response.completed","response":{"output":[{"type":"reasoning","summary":[{"type":"summary_text","text":"private_snapshot"}]}]}}`
	for _, tc := range []struct {
		name, stream                       string
		comments, summaries, texts         int
		item, encrypted, snapshot, skipped bool
	}{
		{"encrypted only", comments + item + ": later\n\n" + empty + encrypted, 2, 0, 0, true, true, false, false},
		{"actual deltas", item + summary + empty + summary + text + encrypted + snapshot, 0, 2, 1, true, true, true, false},
		{"snapshot only", snapshot, 0, 0, 0, true, false, true, false},
		{"delta only", text, 0, 0, 1, false, false, false, false},
		{"malformed", comments + "data: not-json\n\n", 2, 0, 0, false, false, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var logs strings.Builder
			logger := slog.New(slog.NewJSONHandler(&logs, nil))
			source := io.NopCloser(iotest.OneByteReader(strings.NewReader(tc.stream)))
			r := wrapResponsesOutputShape(source, logger, provider.ResponseResourceRequest{}, 200, nil)
			b, err := io.ReadAll(r)
			r.Close()
			if err != nil || string(b) != tc.stream {
				t.Fatal("diagnostics changed response")
			}
			rec := readTimingLog(t, &logs)
			if rec["sse_comments_before_data"] != float64(tc.comments) || rec["reasoning_summary_deltas"] != float64(tc.summaries) ||
				rec["reasoning_text_deltas"] != float64(tc.texts) || rec["reasoning_item_has_summary"] != tc.snapshot ||
				rec["reasoning_item_has_encrypted_content"] != tc.encrypted || rec["diagnostic_events_skipped"] != tc.skipped {
				t.Fatalf("unexpected evidence: %v", rec)
			}
			for field, want := range map[string]bool{
				"first_reasoning_item_ms": tc.item, "first_reasoning_summary_delta_ms": tc.summaries > 0, "first_reasoning_text_delta_ms": tc.texts > 0,
			} {
				ms, ok := rec[field].(float64)
				if !ok || want && ms < 0 || !want && ms != -1 {
					t.Errorf("%s = %v, want present=%t", field, rec[field], want)
				}
			}
		})
	}
}
