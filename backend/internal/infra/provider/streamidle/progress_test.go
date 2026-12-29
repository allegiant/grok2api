package streamidle

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"syscall"
	"testing"
	"testing/iotest"
	"time"

	"github.com/bogdanfinn/fhttp/http2"
	"github.com/chenyme/grok2api/backend/internal/pkg/neterror"
)

func TestResponsesProgressReadFailureCategories(t *testing.T) {
	for _, tc := range []struct {
		err  error
		kind string
	}{
		{http2.GoAwayError{DebugData: "private"}, "http2_goaway"},
		{http2.StreamError{Code: http2.ErrCodeCancel, Cause: errors.New("private")}, "http2_stream_error"},
		{&net.OpError{Op: "private", Err: syscall.ECONNRESET}, "connection_reset"},
		{os.ErrDeadlineExceeded, "network_timeout"},
		{io.ErrClosedPipe, "closed"},
		{errors.New("private"), "other"},
	} {
		t.Run(tc.kind, func(t *testing.T) {
			var state string
			var got ResponsesProgress
			report := func(s string, p ResponsesProgress) { state, got = s, p }
			broken := fmt.Errorf("private: %w", tc.err)
			body := WrapResponsesWithOptions(io.NopCloser(iotest.ErrReader(broken)), time.Minute, nil, ResponsesOptions{Report: report})
			defer body.Close()
			_, err := io.ReadAll(body)
			raw, marshalErr := json.Marshal(got)
			if err != broken || state != "read_error" || got.ReadFailure != tc.kind || marshalErr != nil || strings.Contains(string(raw), "private") {
				t.Fatalf("read error preserved=%t state=%q category=%q", err == broken, state, got.ReadFailure)
			}
		})
	}
}

func TestResponsesProgressSplitEvents(t *testing.T) {
	input := strings.Join([]string{
		": secret",
		"data: {\"type\":\"response.created\"}",
		"data: {\"type\":\"response.output_item.added\",\"item\":{\"type\":\"reasoning\",\"id\":\"secret\"}}",
		"data: {\"type\":\"response.reasoning_summary_text.delta\",\"delta\":\"secret\"}",
		"data: {\"type\":\"response.reasoning_text.delta\",\"delta\":\"abc\"}",
		"event: response.output_text.delta\r\ndata: {\"delta\":\" \"}",
		"data: {\"type\":\"response.output_item.added\",\"item\":{\"type\":\"function_call\",\"name\":\"secret\"}}",
		"data: {\"type\":\"response.function_call_arguments.delta\",\"delta\":\"secret\"}",
		"data: {\"type\":\"response.custom_tool_call_input.delta\",\"delta\":\"x\"}",
		"data: {\"type\":\"response.output_item.done\",\"item\":{\"type\":\"function_call\",\"id\":\"secret\"}}",
		"data: {\"type\":\"secret\",\"delta\":\"secret\"}",
		"data: secret",
		"data: {\"type\":\"response.completed\"}",
		"data: [DONE]", "",
	}, "\r\n\r\n")
	var reports []ResponsesProgress
	var states []string
	body := WrapResponsesWithOptions(io.NopCloser(iotest.OneByteReader(strings.NewReader(input))), time.Minute, nil, ResponsesOptions{Report: func(state string, p ResponsesProgress) {
		states = append(states, state)
		reports = append(reports, p)
	}})
	body.(*semanticIdleReadCloser).detector.progress.start = time.Now().Add(-61 * time.Second)
	data, err := io.ReadAll(body)
	body.Close()
	if err != nil || string(data) != input || strings.Join(states, ",") != "reading,eof" || reports[0].Bytes != 1 {
		t.Fatalf("unexpected stream: %v states=%v", err, states)
	}
	out := reports[1]
	if out.Terminal != "response.completed" || !out.Done || out.Comments != 1 || out.DataEvents != 13 || out.Skipped != 1 ||
		out.ProgressEvents != 8 || out.Summary.Count != 1 || out.Reasoning.Bytes != 3 || out.Text.Blank != 1 || out.Tool.Count != 2 ||
		out.Tool.Bytes != 7 || out.ToolItems != 1 || out.ItemsDone != 1 || out.ReasoningItems != 1 || out.FirstProgressMS < 60000 ||
		out.LastProgress != "response.output_item.done" || out.Bytes != int64(len(input)) {
		t.Fatalf("bad counts: %+v", out)
	}
	raw, err := json.Marshal(reports)
	if err != nil || strings.Contains(string(raw), "secret") {
		t.Fatal("unsafe report")
	}
}

func TestResponsesProgressDistinguishesActiveDeadlineAndIdle(t *testing.T) {
	for _, active := range []bool{true, false} {
		t.Run(fmt.Sprint(active), func(t *testing.T) {
			reader, writer := io.Pipe()
			var reports []ResponsesProgress
			var states []string
			body := WrapResponsesWithOptions(reader, 300*time.Millisecond, nil, ResponsesOptions{Report: func(state string, p ResponsesProgress) {
				states = append(states, state)
				reports = append(reports, p)
			}})
			defer body.Close()
			go func() {
				defer writer.CloseWithError(context.DeadlineExceeded)
				for i := 0; i < 10; i++ {
					raw := ": heartbeat\n\n"
					if active {
						raw += "data: {\"type\":\"response.reasoning_summary_text.delta\",\"delta\":\"ping\"}\n\n"
					}
					if _, err := io.WriteString(writer, raw); err != nil {
						return
					}
					time.Sleep(50 * time.Millisecond)
				}
			}()
			_, err := io.Copy(io.Discard, body)
			body.Close()
			if len(reports) != 1 || reports[0].Terminal != "" || reports[0].Comments < 1 {
				t.Fatalf("reports: %+v", reports)
			}
			if active {
				if !errors.Is(err, context.DeadlineExceeded) || states[0] != "deadline" || reports[0].Summary.Count != 10 ||
					reports[0].LastProgressMS < 300 || reports[0].ReadMS < 300 || reports[0].Tool.Count != 0 {
					t.Fatalf("expected live summary until deadline: %v %v %+v", err, states, reports)
				}
			} else if !errors.Is(err, neterror.ErrUpstreamStreamIdleTimeout) || states[0] != "idle_timeout" || reports[0].ProgressEvents != 0 {
				t.Fatalf("expected idle: %v %v %+v", err, states, reports)
			}
		})
	}
}

func TestIdleExhaustedBetweenReadsReportsBeforeClose(t *testing.T) {
	const comment = ": heartbeat\n\n"
	var states []string
	inner := &countingReadCloser{Reader: strings.NewReader(comment + comment)}
	r := WrapResponsesWithOptions(inner, time.Minute, nil, ResponsesOptions{Report: func(state string, p ResponsesProgress) {
		if p.Comments != 1 || p.ProgressEvents != 0 {
			t.Fatalf("wrong progress: %+v", p)
		}
		states = append(states, state)
	}}).(*semanticIdleReadCloser)
	buf := make([]byte, len(comment))
	if n, err := r.Read(buf); n != len(buf) || err != nil {
		t.Fatalf("initial read n=%d err=%v", n, err)
	}
	// A heartbeat can win the race with the timer, leaving no idle time
	// for the next read. Callers inspect diagnostics as soon as Read fails.
	r.mu.Lock()
	r.remaining = 0
	r.mu.Unlock()
	for range 2 {
		if n, err := r.Read(buf); n != 0 || !errors.Is(err, neterror.ErrUpstreamStreamIdleTimeout) {
			t.Fatalf("unexpected read n=%d err=%v", n, err)
		}
		if strings.Join(states, ",") != "idle_timeout" {
			t.Fatalf("missing or duplicate report before Close: %v", states)
		}
	}
	r.Close()
	if inner.closes.Load() != 1 || len(states) != 1 {
		t.Fatalf("closes=%d reports=%v", inner.closes.Load(), states)
	}
}

func TestSummaryRepeatsAcrossChunksAreDiagnosticOnly(t *testing.T) {
	const first = "Long private example about correcting the price formula"
	const second = "这是另一段仅用于测试的文字，不能被记录到日志"
	var progress progressTracker
	progress.start = time.Now()
	for _, delta := range []string{first[:10], first[10:] + ". " + second, "。ok!\n" + first + ".", second + "。", first + " changed."} {
		progress.event("response.reasoning_summary_text.delta", "", delta, true)
	}
	if progress.SummarySentences != 5 || progress.RepeatedSentences != 2 || progress.MaxRepeatedRun != 2 || progress.Summary.Count != 5 {
		t.Fatalf("unexpected snapshot: %+v", progress.ResponsesProgress)
	}
	raw, err := json.Marshal(progress.ResponsesProgress)
	if err != nil || strings.Contains(string(raw), "private") || strings.Contains(string(raw), "测试") || strings.Contains(string(raw), "hash") {
		t.Fatal("summary text or fingerprint leaked")
	}
	for i := 0; i < 256; i++ {
		progress.event("response.reasoning_summary_text.delta", "", fmt.Sprintf("A long enough sentence with unique ending %d.", i), true)
	}
	progress.event("response.reasoning_summary_text.delta", "", first+".", true)
	if progress.RepeatedSentences != 2 {
		t.Fatal("old fingerprint was not evicted")
	}
}

func TestResponsesLoopTruncatesCoalescedTerminalAndStaysFailed(t *testing.T) {
	const chunk = "data: {\"type\":\"response.output_text.delta\",\"delta\":\"a\"}\n\n"
	const tail = "data: {\"type\":\"response.completed\"}\n\n"
	var states []string
	body := WrapResponsesWithOptions(io.NopCloser(strings.NewReader(chunk+tail)), time.Minute, nil, ResponsesOptions{
		CheckDelta: func(kind, delta string) error { return neterror.ErrUpstreamOutputLoop },
		Report:     func(state string, p ResponsesProgress) { states = append(states, state) },
	})
	defer body.Close()
	buf := make([]byte, 1024)
	n, err := body.Read(buf)
	if string(buf[:n]) != chunk || !errors.Is(err, neterror.ErrUpstreamOutputLoop) {
		t.Fatalf("read %d: %v", n, err)
	}
	if n, err = body.Read(buf); n != 0 || !errors.Is(err, neterror.ErrUpstreamOutputLoop) {
		t.Fatalf("retry read %d: %v", n, err)
	}
	body.Close()
	if strings.Join(states, ",") != "output_loop" {
		t.Fatalf("states %v", states)
	}
}
