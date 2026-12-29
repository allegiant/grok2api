package streamidle

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"testing/iotest"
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

func TestLongSummarySnapshotsAreDiagnosticOnly(t *testing.T) {
	// Reconstruct observed counters with synthetic deltas. The last column
	// marks the old cutoff, never a reason to interrupt the stream.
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
		{"console before retry", 381, 128, 26794, true},
		{"build before text", 361, 48, 7938, false},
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
			if n != len(frames) || string(buf) != frames || err != nil {
				t.Fatalf("read n=%d err=%v", n, err)
			}
			p := r.detector.progress
			if (p.LongSummaryOnlyMS > 0) != tc.want || p.StallReason != "" || r.TimedOut() || inner.closes.Load() != 0 {
				t.Fatalf("unexpected summary state: %+v", p.ResponsesProgress)
			}
			r.Close()
			if inner.closes.Load() != 1 || strings.Join(states, ",") != "reading,closed" {
				t.Fatalf("close or report: %v", states)
			}
		})
	}
}

func cycleFrames() string {
	return strings.Repeat("data: {\"type\":\"response.reasoning_summary_text.delta\",\"delta\":\"A repeated sentence that is long enough to detect.\"}\n\n", 12)
}

func TestReasoningStallRealProgressWins(t *testing.T) {
	frames := cycleFrames()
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
	frames := cycleFrames()
	for _, tool := range []bool{true, false} {
		tail := cycleFrames()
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

func TestFilteredToolResumeLateResult(t *testing.T) {
	// The 14:14 Console stream was cut off here with no repeated sentences.
	// Simulate a later tool or answer on a different transport read.
	for _, kind := range []string{"response.function_call_arguments.delta", "response.output_text.delta"} {
		t.Run(kind, func(t *testing.T) {
			start := summaryFrames(70, 11462)
			tail := fmt.Sprintf("data: {\"type\":%q,\"delta\":\"{}\"}\n\ndata: {\"type\":\"response.completed\"}\n\n", kind)
			r := WrapResponsesWithOptions(io.NopCloser(strings.NewReader(start+tail)), 2*time.Minute, nil, ResponsesOptions{
				GuardSummaryOnly: true, FilteredResume: true,
			}).(*semanticIdleReadCloser)
			defer r.Close()
			p := r.detector.progress
			p.readWait = 120493 * time.Millisecond
			buf := make([]byte, len(start))
			if n, err := r.Read(buf); err != nil || n != len(buf) || string(buf) != start {
				t.Fatalf("lost filtered resume after %d summaries: %v", p.Summary.Count, err)
			}
			if p.ResumeSummaryMS < 120493 {
				t.Fatalf("missing resume diagnostic: %+v", p.ResponsesProgress)
			}
			got, err := io.ReadAll(r)
			if err != nil || string(got) != tail || p.Terminal != "response.completed" || p.StallReason != "" ||
				p.Text.Count+p.Tool.Count != 1 {
				t.Fatalf("lost result: %+v %v", p.ResponsesProgress, err)
			}
		})
	}
}

func TestFilteredToolResumeSummaryDiagnostic(t *testing.T) {
	const text = "data: {\"type\":\"response.output_text.delta\",\"delta\":\"html\"}\n\n"
	const tool = "data: {\"type\":\"response.output_item.added\",\"item\":{\"type\":\"function_call\",\"id\":\"x\"}}\n\n"
	const blank = "data: {\"type\":\"response.reasoning_summary_text.delta\",\"delta\":\"   \"}\n\n"
	for _, tc := range []struct {
		name                  string
		seconds, events, size int
		tail                  string
		marked                bool
	}{
		{"11:40 snapshot", 62, 42, 5522, "", false},
		{"11:41 snapshot", 123, 86, 10295, "", true},
		{"10:10 snapshot", 123, 140, 12824, "", true},
		{"13:06 after tool results", 60, 50, 4962, "", false},
		{"13:07 after tool results", 120, 126, 11065, "", true},
		{"14:14 filtered resume", 120, 70, 11462, "", true},
		{"later successful tool timing", 121, 71, 9074, "", true},
		{"boundary", 120, 64, 8192, "", true},
		{"not enough upstream time", 119, 128, 24000, "", false},
		{"not enough events", 180, 63, 10000, blank, false},
		{"not enough bytes", 180, 80, 8191, blank, false},
		{"real text", 180, 80, 11000, text, false},
		{"tool", 180, 80, 11000, tool, false},
		{"terminal", 180, 80, 11000, "data: [DONE]\n\n", false},
		{"unknown", 180, 80, 11000, "data: invalid\n\n", false},
		{"guard off", 180, 80, 11000, "", false},
		{"ordinary turn", 305, 161, 22430, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := summaryFrames(tc.events, tc.size) + tc.tail
			inner := &countingReadCloser{Reader: strings.NewReader(input)}
			var final ResponsesProgress
			r := WrapResponsesWithOptions(inner, time.Minute, nil, ResponsesOptions{
				GuardSummaryOnly: tc.name != "guard off", FilteredResume: tc.name != "ordinary turn",
				Report: func(_ string, p ResponsesProgress) { final = p },
			}).(*semanticIdleReadCloser)
			defer r.Close()
			r.detector.progress.readWait = time.Duration(tc.seconds) * time.Second
			r.detector.progress.start = time.Now().Add(-11 * time.Minute)
			buf := make([]byte, len(input))
			n, err := r.Read(buf)
			if n != len(input) || string(buf) != input || err != nil || r.TimedOut() ||
				final.StallReason != "" || (final.ResumeSummaryMS > 0) != tc.marked || inner.closes.Load() != 0 {
				t.Fatalf("read=%d err=%v progress=%+v", n, err, final)
			}
		})
	}
}

func TestFilteredToolResumeSplitToolWins(t *testing.T) {
	frames := summaryFrames(86, 10295)
	tool := "data: {\"type\":\"response.function_call_arguments.delta\",\"delta\":\"{}\"}\n\n"
	r := WrapResponsesWithOptions(io.NopCloser(strings.NewReader(frames+tool)), time.Minute, nil, ResponsesOptions{
		GuardSummaryOnly: true, FilteredResume: true,
	}).(*semanticIdleReadCloser)
	defer r.Close()
	r.detector.progress.readWait = 123 * time.Second
	buf := make([]byte, len(frames)+10)
	n, err := r.Read(buf)
	if n != len(buf) || err != nil {
		t.Fatalf("first read=%d err=%v", n, err)
	}
	b, err := io.ReadAll(r)
	if err != nil || string(b) != tool[10:] || r.detector.progress.Tool.Count != 1 {
		t.Fatalf("lost tool %q %v", b, err)
	}
}

func TestSummaryFollowedByLateOutput(t *testing.T) {
	for _, kind := range []string{"response.function_call_arguments.delta", "response.output_text.delta"} {
		t.Run(kind, func(t *testing.T) {
			frames := summaryFrames(128, 26794)
			tail := summaryFrames(4, 600) + fmt.Sprintf("data: {\"type\":%q,\"delta\":\"{}\"}\n\ndata: {\"type\":\"response.completed\"}\n\n", kind)
			var final ResponsesProgress
			r := WrapResponsesWithOptions(io.NopCloser(strings.NewReader(frames+tail)), time.Minute, nil, ResponsesOptions{
				GuardSummaryOnly: true, Report: func(_ string, p ResponsesProgress) { final = p },
			}).(*semanticIdleReadCloser)
			defer r.Close()
			r.detector.progress.readWait = 381 * time.Second
			buf := make([]byte, len(frames))
			if n, err := r.Read(buf); err != nil || n != len(frames) || string(buf) != frames {
				t.Fatalf("cut off before next read: %d %v", n, err)
			}
			r.detector.progress.readWait = 420 * time.Second
			got, err := io.ReadAll(r)
			if err != nil || string(got) != tail || final.Terminal != "response.completed" || final.StallReason != "" ||
				final.LongSummaryOnlyMS < 381000 || final.LongSummaryOnlyMS >= 420000 || final.Text.Count+final.Tool.Count != 1 {
				t.Fatalf("lost late output: %+v %v", final, err)
			}
		})
	}
}

func TestSummaryCycle(t *testing.T) {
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
			if tc.name == "single" {
				r.detector.progress.FilteredResume = true
				r.detector.progress.readWait = 381 * time.Second
			}
			b := make([]byte, len(input))
			n, err := r.Read(b)
			if n != len(input) || string(b) != input || errors.Is(err, neterror.ErrReasoningStall) != tc.want || (!tc.want && err != nil) || (r.detector.progress.StallReason == "sentence_cycle") != tc.want {
				t.Fatalf("n=%d err=%v progress=%+v", n, err, r.detector.progress.ResponsesProgress)
			}
			if tc.want {
				if n, err = r.Read(b); n != 0 || !errors.Is(err, neterror.ErrReasoningStall) || r.TimedOut() {
					t.Fatalf("lost cycle error on next read: %v", err)
				}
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
		if err != nil || string(b) != input || r.detector.progress.LongSummaryOnlyMS != 0 {
			t.Fatalf("enabled=%t err=%v", enabled, err)
		}
	}
}

func TestBlankSummaryCannotResetGuardedIdleClock(t *testing.T) {
	p := &progressTracker{guardSummaryOnly: true, start: time.Now()}
	d := sseActivityDetector{progress: p}
	blank := []byte("data: {\"type\":\"response.reasoning_summary_text.delta\",\"delta\":\"  \"}\n\n")
	if d.Observe(blank) || p.ProgressEvents != 0 || p.Summary.Blank != 1 || p.summaryOnly() {
		t.Fatalf("blank looked active: %+v", p.ResponsesProgress)
	}
	if !d.Observe([]byte(summaryFrames(1, 40))) || d.Observe(blank) || p.ProgressEvents != 1 || p.Summary.Count != 3 {
		t.Fatalf("summary progress lost: %+v", p.ResponsesProgress)
	}
}

func TestOnlyProviderDeadlineAfterSummariesTriggersStall(t *testing.T) {
	const text = "data: {\"type\":\"response.output_text.delta\",\"delta\":\"answer\"}\n\n"
	const tool = "data: {\"type\":\"response.output_item.added\",\"item\":{\"type\":\"function_call\",\"id\":\"t\"}}\n\n"
	summaries := summaryFrames(3, 64)
	for _, tc := range []struct {
		name, input string
		want        bool
	}{
		{"only summaries", summaries, true},
		{"parent deadline", summaries, false},
		{"disabled", summaries, false},
		{"heartbeat", ": ping\n\n", false},
		{"blank", "data: {\"type\":\"response.reasoning_summary_text.delta\",\"delta\":\"  \"}\n\n", false},
		{"split", summaries + text[:12], false},
		{"unknown", summaries + "data: invalid\n\n", false},
		{"tool", summaries + tool, false},
		{"text", summaries + text, false},
		{"terminal", summaries + "data: {\"type\":\"response.completed\"}\n\n", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := io.MultiReader(strings.NewReader(tc.input), iotest.ErrReader(context.DeadlineExceeded))
			var final ResponsesProgress
			r := WrapResponsesWithOptions(io.NopCloser(body), time.Minute, nil, ResponsesOptions{
				GuardSummaryOnly:         tc.name != "disabled",
				FilteredResume:           true,
				ProviderDeadlineExceeded: func() bool { return tc.name != "parent deadline" },
				Report:                   func(_ string, p ResponsesProgress) { final = p },
			})
			defer r.Close()
			b, err := io.ReadAll(r)
			if !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, neterror.ErrReasoningStall) != tc.want ||
				(final.StallReason == "summary_deadline") != tc.want || string(b) != tc.input {
				t.Fatalf("read err=%v progress=%+v", err, final)
			}
		})
	}
}
