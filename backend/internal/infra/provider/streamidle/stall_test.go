package streamidle

import (
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/chenyme/grok2api/backend/internal/pkg/neterror"
)

func summaryFrames(count, size int) string {
	var b strings.Builder
	for i := 0; i < count; i++ {
		width := size / count
		if i < size%count {
			width++
		}
		fmt.Fprintf(&b, "data: {\"type\":\"response.reasoning_summary_text.delta\",\"delta\":\"%04d%s\"}\n\n", i, strings.Repeat("a", width-4))
	}
	return b.String()
}

func TestReasoningStallSnapshots(t *testing.T) {
	// Reconstruct observed counters, never the original text. Long successful
	// streams are intentionally represented alongside both stalled attempts.
	for _, tc := range []struct {
		name               string
		secs, events, size int
		want               bool
	}{
		{"console first before", 121, 84, 8386, false},
		{"console first", 184, 136, 13562, true},
		{"console retry before", 121, 152, 14166, false},
		{"console retry", 182, 210, 19849, true},
		{"successful before tools", 260, 105, 16046, false},
		{"successful at end", 366, 119, 17294, false},
		{"too few bytes", 350, 200, 12287, false},
		{"short wait despite many events", 179, 300, 44000, false},
		{"boundary", 180, 128, 12288, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			frames := summaryFrames(tc.events, tc.size)
			inner := &countingReadCloser{Reader: strings.NewReader(frames)}
			var states []string
			r := WrapResponsesWithOptions(inner, time.Minute, nil, ResponsesOptions{GuardSummaryOnly: true, Report: func(state string, p ResponsesProgress) { states = append(states, state) }}).(*semanticIdleReadCloser)
			r.detector.progress.readWait = time.Duration(tc.secs) * time.Second
			r.detector.progress.start = time.Now().Add(-11 * time.Minute)
			buf := make([]byte, len(frames))
			n, err := r.Read(buf)
			if n != len(frames) || string(buf) != frames || errors.Is(err, neterror.ErrReasoningStall) != tc.want || (!tc.want && err != nil) {
				t.Fatalf("read n=%d err=%v", n, err)
			}
			if tc.want {
				if r.TimedOut() || inner.closes.Load() != 1 {
					t.Fatal("must close the upstream once without attributing idle")
				}
				if n, err = r.Read(buf); n != 0 || !errors.Is(err, neterror.ErrReasoningStall) {
					t.Fatal("lost terminal cause")
				}
			}
			r.Close()
			if inner.closes.Load() != 1 || tc.want && strings.Join(states, ",") != "reasoning_stall" {
				t.Fatalf("close or report: %v", states)
			}
		})
	}
}

func TestReasoningStallRealProgressWins(t *testing.T) {
	frames := summaryFrames(128, 16000)
	for _, event := range []string{
		`{"type":"response.output_text.delta","delta":"ok"}`,
		`{"type":"response.refusal.delta","delta":"no"}`,
		`{"type":"response.output_item.added","item":{"type":"function_call","id":"t"}}`,
		`{"type":"response.function_call_arguments.delta","delta":"{"}`,
		`{"type":"response.custom_tool_call_input.delta","delta":"a"}`,
		`{"type":"response.output_item.done","item":{"type":"web_search_call","id":"t"}}`,
		`{"type":"response.file_search_call.searching"}`,
		`{"type":"response.completed"}`, `{"type":"response.failed"}`, `{"type":"response.incomplete"}`, "[DONE]", "unparseable",
	} {
		// Include events coalesced after the threshold-crossing summary.
		input := frames + "data: " + event + "\n\n" + frames
		r := WrapResponsesWithOptions(io.NopCloser(strings.NewReader(input)), time.Minute, nil, ResponsesOptions{GuardSummaryOnly: true}).(*semanticIdleReadCloser)
		r.detector.progress.readWait = 5 * time.Minute
		b := make([]byte, len(input))
		n, err := r.Read(b[:len(input)-len(frames)])
		if err != nil {
			t.Fatalf("coalesced %s: %v", event, err)
		}
		m, err := r.Read(b[n:])
		r.Close()
		if err != nil || n+m != len(input) || string(b) != input {
			t.Fatalf("after %s: %v", event, err)
		}
	}
}

func TestReasoningStallSplitBoundary(t *testing.T) {
	frames := summaryFrames(128, 16000)
	for _, tool := range []bool{true, false} {
		tail := summaryFrames(2, 256)
		if tool {
			tail = "data: {\"type\":\"response.function_call_arguments.delta\",\"delta\":\"{}\"}\n\n" + tail
		}
		r := WrapResponsesWithOptions(io.NopCloser(strings.NewReader(frames+tail)), time.Minute, nil, ResponsesOptions{GuardSummaryOnly: true}).(*semanticIdleReadCloser)
		r.detector.progress.readWait = 3 * time.Minute
		buf := make([]byte, len(frames)+10)
		if _, err := r.Read(buf); err != nil {
			t.Fatalf("premature failure %v", err)
		}
		_, err := r.Read(buf[:strings.Index(tail, "\n\n")+2])
		r.Close()
		if tool && err != nil || !tool && !errors.Is(err, neterror.ErrReasoningStall) {
			t.Fatalf("tool=%t err=%v", tool, err)
		}
	}
}

func TestReasoningStallOptInAndBlanks(t *testing.T) {
	frames := summaryFrames(127, 18000) + strings.Repeat("data: {\"type\":\"response.reasoning_summary_text.delta\",\"delta\":\"  \"}\n\n", 5)
	for _, enabled := range []bool{true, false} {
		input := frames
		if !enabled {
			input += frames
		}
		r := WrapResponsesWithOptions(io.NopCloser(strings.NewReader(input)), time.Minute, nil, ResponsesOptions{GuardSummaryOnly: enabled, Report: func(string, ResponsesProgress) {}}).(*semanticIdleReadCloser)
		r.detector.progress.readWait = 5 * time.Minute
		b, err := io.ReadAll(r)
		r.Close()
		if err != nil || string(b) != input {
			t.Fatalf("enabled=%t err=%v", enabled, err)
		}
	}
}
