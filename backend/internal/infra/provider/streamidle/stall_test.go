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
		{"console first", 184, 136, 13562, false},
		{"console first later", 307, 257, 24116, true},
		{"console retry before", 121, 152, 14166, false},
		{"console retry", 182, 210, 19849, false},
		{"console retry later", 304, 346, 32043, true},
		{"recent first", 180, 208, 17863, false},
		{"recent second", 182, 191, 17432, false},
		{"recent third", 192, 128, 14980, false},
		{"successful before tools", 260, 105, 16046, false},
		{"successful at end", 366, 119, 17294, false},
		{"too few bytes", 350, 200, 12287, false},
		{"short wait despite many events", 179, 300, 44000, false},
		{"before fallback", 299, 128, 12288, false},
		{"boundary", 300, 128, 12288, true},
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
				if r.detector.progress.StallReason != "summary_budget" {
					t.Fatal("missing budget cause")
				}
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
		`{"type":"response.reasoning_text.delta","delta":"progress"}`,
		`{"type":"response.reasoning_text.done"}`,
		`{"type":"response.output_item.done","item":{"type":"reasoning","id":"r"}}`,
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
		r.detector.progress.readWait = 5 * time.Minute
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

// The next transport read can contain the first useful output. A large
// summary alone at three minutes must not prevent a late tool from running.
func TestSummaryFollowedByLateTool(t *testing.T) {
	frames := summaryFrames(208, 17863)
	tail := "data: {\"type\":\"response.function_call_arguments.delta\",\"delta\":\"{}\"}\n\ndata: {\"type\":\"response.completed\"}\n\n"
	r := WrapResponsesWithOptions(io.NopCloser(strings.NewReader(frames+tail)), time.Minute, nil, ResponsesOptions{GuardSummaryOnly: true}).(*semanticIdleReadCloser)
	defer r.Close()
	r.detector.progress.readWait = 181 * time.Second
	buf := make([]byte, len(frames))
	if n, err := r.Read(buf); err != nil || n != len(frames) || string(buf) != frames {
		t.Fatalf("cut off before next read: %d %v", n, err)
	}
	r.detector.progress.readWait = 272 * time.Second
	got, err := io.ReadAll(r)
	if err != nil || string(got) != tail {
		t.Fatalf("lost late tool: %q %v", got, err)
	}
}

func TestSummaryCycleBeforeBudget(t *testing.T) {
	const frame = "data: {\"type\":\"response.reasoning_summary_text.delta\",\"delta\":%q}\n\n"
	const tool = "data: {\"type\":\"response.output_item.added\",\"item\":{\"type\":\"function_call\",\"id\":\"t\"}}\n\n"
	for _, tc := range []struct {
		name          string
		period, count int
		short         bool
		tail          string
		want          bool
	}{
		{"single", 1, 12, false, "", true},
		{"alternating", 2, 12, false, "", true},
		{"three", 3, 12, false, "", true},
		{"four", 4, 12, false, "", true},
		{"too short", 4, 11, false, "", false},
		{"variable list", 1, 20, true, "", false},
		{"coalesced tool", 2, 12, false, tool, false},
		{"coalesced end", 2, 12, false, "data: [DONE]\n\n", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var buf strings.Builder
			for i := 0; i < tc.count; i++ {
				s := fmt.Sprintf("Long test sentence explaining action number %d.", i%tc.period)
				if tc.short {
					s += fmt.Sprintf(" Step %d.", i)
				}
				cut := i%10 + 1
				fmt.Fprintf(&buf, frame, s[:cut])
				fmt.Fprintf(&buf, frame, s[cut:])
			}
			buf.WriteString(tc.tail)
			input := buf.String()
			r := WrapResponsesWithOptions(io.NopCloser(strings.NewReader(input)), time.Minute, nil, ResponsesOptions{GuardSummaryOnly: true}).(*semanticIdleReadCloser)
			defer r.Close()
			r.detector.progress.readWait = 20 * time.Second
			b := make([]byte, len(input))
			n, err := r.Read(b)
			if n != len(input) || string(b) != input || errors.Is(err, neterror.ErrReasoningStall) != tc.want || (!tc.want && err != nil) || (r.detector.progress.StallReason == "sentence_cycle") != tc.want {
				t.Fatalf("n=%d err=%v progress=%+v", n, err, r.detector.progress.ResponsesProgress)
			}
		})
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
