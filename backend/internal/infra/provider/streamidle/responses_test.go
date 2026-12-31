package streamidle

import (
	"errors"
	"fmt"
	"io"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/chenyme/grok2api/backend/internal/pkg/neterror"
)

func TestResponsesHeartbeatBudget(t *testing.T) {
	const beat = ": keepalive\r\n\r\n"
	const summary = "data: {\"type\":\"response.reasoning_summary_text.delta\",\"delta\":\"new\"}\n\n"
	const text = "data: {\"type\":\"response.output_text.delta\",\"delta\":\"y\"}\n\n"
	const tool = "data: {\"type\":\"response.function_call_arguments.delta\",\"delta\":\"x\"}\n\n"
	for _, tc := range []struct {
		name    string
		chunks  []string
		limited []bool
	}{
		{"heartbeat", []string{beat, beat, beat, summary, beat, beat, text, beat + beat}, []bool{false, true, true, false, false, true, false, false}},
		{"partial event", []string{beat + beat + "data: "}, []bool{false}},
		{"tool", []string{summary, beat + beat, tool, beat + beat}, []bool{false, true, false, false}},
		{"lifecycle", []string{"data: {\"type\":\"response.created\"}\n\n", beat + beat}, []bool{false, false}},
		{"private event", []string{beat + "event: response.doom_loop_check\n\n" + beat}, []bool{false}},
		{"partial after limit", []string{beat + beat, "data: {"}, []bool{true, true}},
		{"active summaries", []string{summary, beat, summary, beat, summary, beat}, []bool{false, false, false, false, false, false}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var src strings.Reader
			r := WrapResponsesWithOptions(io.NopCloser(&src), 5*time.Minute, nil, ResponsesOptions{
				GuardSummaryOnly: true, HeartbeatIdle: 2 * time.Minute,
			}).(*semanticIdleReadCloser)
			defer r.Close()
			for i, chunk := range tc.chunks {
				src.Reset(chunk)
				if n, err := r.Read(make([]byte, 512)); err != nil || n != len(chunk) {
					t.Fatalf("read %d = %d %v", i, n, err)
				}
				want := 5 * time.Minute
				if tc.limited[i] {
					want = 2 * time.Minute
				}
				if r.heartbeatLimited != tc.limited[i] || r.remaining > want || r.remaining < want-time.Minute {
					t.Fatalf("read %d limited=%v remaining=%v want near %v", i, r.heartbeatLimited, r.remaining, want)
				}
				var timeout *neterror.IdleTimeoutError
				onlyComments := errors.As(r.idleErrorLocked(), &timeout) && timeout.HeartbeatOnly
				wantOnly := tc.name == "heartbeat" && (i == 1 || i == 2) || tc.name == "partial after limit" && i == 0
				if onlyComments != wantOnly {
					t.Fatalf("read %d only comments = %v, want %v", i, onlyComments, wantOnly)
				}
			}
		})
	}
	for _, opt := range []ResponsesOptions{{HeartbeatIdle: time.Second}, {GuardSummaryOnly: true}, {GuardSummaryOnly: true, HeartbeatIdle: 2 * time.Minute}} {
		r := WrapResponsesWithOptions(io.NopCloser(strings.NewReader(beat+beat)), time.Minute, nil, opt).(*semanticIdleReadCloser)
		if _, err := r.Read(make([]byte, 512)); err != nil || r.heartbeatLimited || r.heartbeatIdle != 0 {
			t.Fatalf("unexpected limit opts=%+v err=%v", opt, err)
		}
		r.Close()
	}
}

func TestResponsesHeartbeatTimeout(t *testing.T) {
	reader, writer := io.Pipe()
	defer writer.Close()
	body := WrapResponsesWithOptions(reader, 5*time.Second, nil, ResponsesOptions{GuardSummaryOnly: true, HeartbeatIdle: 60 * time.Millisecond})
	defer body.Close()
	done := make(chan error, 1)
	go func() {
		_, err := io.Copy(io.Discard, body)
		done <- err
	}()
	if _, err := io.WriteString(writer, ": ping\n\n: ping\n\n"); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		var timeout *neterror.IdleTimeoutError
		if !errors.Is(err, neterror.ErrUpstreamStreamIdleTimeout) || !errors.As(err, &timeout) || !timeout.HeartbeatOnly {
			t.Fatalf("got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("heartbeat limit did not interrupt stalled read")
	}
}

func TestResponsesSemanticIdleIgnoresNonGeneratedEvents(t *testing.T) {
	tests := []struct {
		name  string
		chunk string
	}{
		{name: "keepalive comment", chunk: ": keep-alive\n\n"},
		{name: "doom loop control", chunk: "event: response.doom_loop_check\ndata: {\"type\":\"response.doom_loop_check\"}\n\n"},
		{name: "lifecycle event", chunk: "event: response.in_progress\ndata: {\"type\":\"response.in_progress\"}\n\n"},
		{name: "empty generated delta", chunk: "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"\"}\n\n"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			reader, writer := io.Pipe()
			body := WrapResponses(reader, 60*time.Millisecond, nil)
			readDone := make(chan error, 1)
			go func() {
				_, err := io.Copy(io.Discard, body)
				readDone <- err
			}()
			writeDone := make(chan struct{})
			go func() {
				defer close(writeDone)
				defer writer.Close()
				for {
					if _, err := io.WriteString(writer, test.chunk); err != nil {
						return
					}
					time.Sleep(10 * time.Millisecond)
				}
			}()

			select {
			case err := <-readDone:
				if !errors.Is(err, neterror.ErrUpstreamStreamIdleTimeout) {
					t.Fatalf("body read error = %v, want ErrUpstreamStreamIdleTimeout", err)
				}
			case <-time.After(time.Second):
				t.Fatal("semantic idle timeout did not interrupt the stream")
			}
			<-writeDone
		})
	}
}

func TestResponsesSemanticIdleResetsOnGeneratedDelta(t *testing.T) {
	reader, writer := io.Pipe()
	body := WrapResponses(reader, 300*time.Millisecond, nil)
	readDone := make(chan error, 1)
	go func() {
		_, err := io.Copy(io.Discard, body)
		readDone <- err
	}()

	chunk := "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"x\"}\n\n"
	if _, err := io.WriteString(writer, chunk); err != nil {
		t.Fatal(err)
	}
	time.Sleep(180 * time.Millisecond)
	if _, err := io.WriteString(writer, chunk); err != nil {
		t.Fatal(err)
	}
	time.Sleep(180 * time.Millisecond)
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}

	select {
	case err := <-readDone:
		if err != nil {
			t.Fatalf("body read error = %v, want nil", err)
		}
	case <-time.After(time.Second):
		t.Fatal("generated deltas did not keep the stream alive")
	}
}

func TestResponsesSemanticIdleResetsOnGeneratedOutputItem(t *testing.T) {
	reader, writer := io.Pipe()
	body := WrapResponses(reader, 300*time.Millisecond, nil)
	readDone := make(chan error, 1)
	go func() {
		_, err := io.Copy(io.Discard, body)
		readDone <- err
	}()

	time.Sleep(180 * time.Millisecond)
	searchStarted := "event: response.output_item.added\ndata: {\"type\":\"response.output_item.added\",\"item\":{\"id\":\"ws_1\",\"type\":\"web_search_call\",\"status\":\"in_progress\",\"action\":{\"type\":\"search\",\"query\":\"current docs\"}}}\n\n"
	if _, err := io.WriteString(writer, searchStarted); err != nil {
		t.Fatal(err)
	}
	time.Sleep(180 * time.Millisecond)
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}

	select {
	case err := <-readDone:
		if err != nil {
			t.Fatalf("body read error = %v, want nil", err)
		}
	case <-time.After(time.Second):
		t.Fatal("generated output item did not keep the stream alive")
	}
}

func TestResponsesSSEActivityDetectorRecognizesSplitGeneratedEvents(t *testing.T) {
	for kind := range generatedDeltaEvents {
		t.Run(kind, func(t *testing.T) {
			var detector sseActivityDetector
			event := fmt.Sprintf("event: %s\r\ndata: {\"type\":%q,\"delta\":\"x\"}\r\n\r\n", kind, kind)
			active := false
			for index := range event {
				active = detector.Observe([]byte(event[index:index+1])) || active
			}
			if !active {
				t.Fatal("split generated event was not recognized")
			}
		})
	}
}

func TestResponsesSSEActivityDetectorRequiresJSONGeneratedEvent(t *testing.T) {
	var detector sseActivityDetector
	if detector.Observe([]byte("event: response.output_text.delta\ndata: not-json\n\n")) {
		t.Fatal("malformed event unexpectedly counted as generated activity")
	}
	if detector.Observe([]byte(": keep-alive\n\n")) {
		t.Fatal("keepalive unexpectedly counted as generated activity")
	}
	if detector.Observe([]byte("event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"\"}\n\n")) {
		t.Fatal("empty delta unexpectedly counted as generated activity")
	}
	if detector.Observe([]byte("event: response.output_item.added\ndata: {\"type\":\"response.output_item.added\",\"item\":{\"type\":\"web_search_call\"}}\n\n")) {
		t.Fatal("unidentified output item unexpectedly counted as generated activity")
	}
	if detector.Observe([]byte("event: response.output_item.added\ndata: {\"type\":\"response.output_item.added\",\"item\":{\"type\":\"web_search_call\",\"status\":\"in_progress\"}}\n\n")) {
		t.Fatal("anonymous output item unexpectedly counted as generated activity")
	}
	if detector.Observe([]byte("event: response.output_item.added\ndata: {\"type\":\"response.output_item.added\",\"item\":{\"id\":\"control_1\",\"type\":\"private_control\"}}\n\n")) {
		t.Fatal("unknown output item unexpectedly counted as generated activity")
	}
}

func TestResponsesSSEActivityDetectorRecognizesGeneratedOutputItems(t *testing.T) {
	tests := []string{
		`{"type":"response.output_item.added","item":{"id":"ws_1","type":"web_search_call","status":"in_progress"}}`,
		`{"type":"response.output_item.added","item":{"id":"reasoning_1","type":"reasoning"}}`,
		`{"type":"response.output_item.done","item":{"call_id":"call_1","type":"function_call","name":"lookup","status":"completed"}}`,
	}
	for _, payload := range tests {
		var detector sseActivityDetector
		if !detector.Observe([]byte("data: " + payload + "\n\n")) {
			t.Fatalf("generated output item was not recognized: %s", payload)
		}
	}
}

func TestResponsesSemanticIdlePausesWhileNotReading(t *testing.T) {
	reader, writer := io.Pipe()
	body := WrapResponses(reader, 60*time.Millisecond, nil)
	chunk := "event: response.reasoning_summary_text.delta\ndata: {\"type\":\"response.reasoning_summary_text.delta\",\"delta\":\"x\"}\n\n"
	writeErr := make(chan error, 2)
	go func() {
		_, err := io.WriteString(writer, chunk)
		writeErr <- err
	}()
	buf := make([]byte, len(chunk))
	n, err := body.Read(buf)
	if err != nil || n != len(chunk) {
		t.Fatalf("first read n=%d err=%v", n, err)
	}
	if err := <-writeErr; err != nil {
		t.Fatal(err)
	}
	time.Sleep(150 * time.Millisecond)
	if body.(*semanticIdleReadCloser).TimedOut() {
		t.Fatal("idle timer fired while nobody was reading upstream")
	}
	go func() {
		_, err := io.WriteString(writer, chunk)
		writeErr <- err
		_ = writer.Close()
	}()
	n, err = body.Read(buf)
	if err != nil || n != len(chunk) {
		t.Fatalf("resume read n=%d err=%v", n, err)
	}
	if err := <-writeErr; err != nil {
		t.Fatal(err)
	}
	if _, err := io.Copy(io.Discard, body); err != nil {
		t.Fatal(err)
	}
}

func TestResponsesSemanticIdleKeepalivesStillTimeoutWhileReading(t *testing.T) {
	reader, writer := io.Pipe()
	body := WrapResponses(reader, 60*time.Millisecond, nil)
	readDone := make(chan error, 1)
	go func() {
		_, err := io.Copy(io.Discard, body)
		readDone <- err
	}()
	go func() {
		defer writer.Close()
		for {
			if _, err := io.WriteString(writer, ": keep-alive\n\n"); err != nil {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
	}()
	select {
	case err := <-readDone:
		if !errors.Is(err, neterror.ErrUpstreamStreamIdleTimeout) {
			t.Fatalf("body read error = %v, want ErrUpstreamStreamIdleTimeout", err)
		}
	case <-time.After(time.Second):
		t.Fatal("keepalives while reading did not idle-timeout")
	}
}

func TestResponsesSemanticIdleIgnoresStaleTimerCallbackAfterActivityReset(t *testing.T) {
	inner := &countingReadCloser{Reader: strings.NewReader("")}
	body := WrapResponses(inner, time.Second, nil).(*semanticIdleReadCloser)

	body.mu.Lock()
	body.readers = 1
	body.remaining = time.Second
	body.clockStart = time.Now()
	body.timer = time.AfterFunc(time.Hour, body.timeout)
	body.mu.Unlock()

	// Simulate an expired AfterFunc callback from the previous deadline arriving
	// after useful output has already refreshed clockStart and remaining.
	body.timeout()
	if body.TimedOut() {
		t.Fatal("stale timer callback timed out the refreshed read deadline")
	}

	body.mu.Lock()
	body.readers = 0
	body.stopClockLocked()
	body.mu.Unlock()
	if err := body.Close(); err != nil {
		t.Fatal(err)
	}
	if got := inner.closes.Load(); got != 1 {
		t.Fatalf("inner Close calls = %d, want 1", got)
	}
}

func TestResponsesSemanticIdleStopsAfterEOFOrClose(t *testing.T) {
	t.Run("EOF", func(t *testing.T) {
		inner := &countingReadCloser{Reader: strings.NewReader("done")}
		body := WrapResponses(inner, 20*time.Millisecond, nil).(*semanticIdleReadCloser)
		if _, err := io.ReadAll(body); err != nil {
			t.Fatal(err)
		}
		time.Sleep(40 * time.Millisecond)
		if body.TimedOut() {
			t.Fatal("timer fired after EOF")
		}
		if err := body.Close(); err != nil {
			t.Fatal(err)
		}
		if got := inner.closes.Load(); got != 1 {
			t.Fatalf("inner Close calls = %d, want 1", got)
		}
	})

	t.Run("Close", func(t *testing.T) {
		inner := &countingReadCloser{Reader: strings.NewReader("")}
		body := WrapResponses(inner, 20*time.Millisecond, nil).(*semanticIdleReadCloser)
		if err := body.Close(); err != nil {
			t.Fatal(err)
		}
		if err := body.Close(); err != nil {
			t.Fatal(err)
		}
		time.Sleep(40 * time.Millisecond)
		if body.TimedOut() {
			t.Fatal("timer fired after Close")
		}
		if got := inner.closes.Load(); got != 1 {
			t.Fatalf("inner Close calls = %d, want 1", got)
		}
	})
}

type countingReadCloser struct {
	io.Reader
	closes atomic.Int32
}

func (r *countingReadCloser) Close() error {
	r.closes.Add(1)
	return nil
}
