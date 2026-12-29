package streamidle

import (
	"context"
	"errors"
	"hash/maphash"
	"io"
	"net"
	"strings"
	"syscall"
	"time"

	"github.com/bogdanfinn/fhttp/http2"
	"github.com/chenyme/grok2api/backend/internal/pkg/neterror"
)

// ResponsesProgress is a cumulative snapshot of the upstream SSE stream.
// Only fixed categories, counters and offsets from the response headers leave
// the detector. Never retain event IDs, arguments, text or upstream errors.
type ResponsesProgress struct {
	ElapsedMS         int64       `json:"elapsed_ms"`
	ReadMS            int64       `json:"read_ms"`
	Bytes             int64       `json:"bytes"`
	Comments          int         `json:"comments"`
	DataEvents        int         `json:"data_events"`
	Skipped           int         `json:"skipped"`
	ProgressEvents    int         `json:"progress_events"`
	FirstProgressMS   int64       `json:"first_progress_ms"`
	LastProgressMS    int64       `json:"last_progress_ms"`
	LastProgress      string      `json:"last_progress"`
	SummarySentences  int         `json:"summary_sentences"`
	RepeatedSentences int         `json:"repeated_sentences"`
	MaxRepeatedRun    int         `json:"max_repeated_run"`
	LongSummaryOnlyMS int64       `json:"long_summary_only_ms,omitempty"`
	FilteredResume    bool        `json:"filtered_tool_resume,omitempty"`
	ResumeSummaryMS   int64       `json:"resume_summary_only_ms,omitempty"`
	StallReason       string      `json:"stall_reason,omitempty"`
	ReadFailure       string      `json:"read_failure,omitempty"`
	Summary           DeltaCounts `json:"summary"`
	Reasoning         DeltaCounts `json:"reasoning"`
	Text              DeltaCounts `json:"text"`
	Tool              DeltaCounts `json:"tool"`
	Refusal           DeltaCounts `json:"refusal"`
	ReasoningItems    int         `json:"reasoning_items"`
	ToolItems         int         `json:"tool_items"`
	OtherItems        int         `json:"other_items"`
	ItemsDone         int         `json:"items_done"`
	Terminal          string      `json:"terminal"`
	Done              bool        `json:"done"`
}

type DeltaCounts struct {
	Count   int   `json:"count"`
	Bytes   int64 `json:"bytes"`
	Blank   int   `json:"blank,omitempty"`
	FirstMS int64 `json:"first_ms,omitempty"`
	LastMS  int64 `json:"last_ms,omitempty"`
}

type progressTracker struct {
	ResponsesProgress
	guardSummaryOnly bool
	stallDeferred    bool
	summaryBytes     int64
	start            time.Time
	sentences        *summaryRepeats
	readWait         time.Duration
	next             time.Duration
	report           func(string, ResponsesProgress)
}

func (p *progressTracker) summaryOnly() bool {
	return p != nil && p.guardSummaryOnly && p.Terminal == "" && !p.Done && p.Skipped == 0 && p.Summary.Count > p.Summary.Blank
}

// Check after a complete read so a coalesced tool or terminal event wins.
// These time and volume thresholds are diagnostic only. Even a filtered
// resume can deliver a valid tool call after several minutes of summaries.
func (p *progressTracker) summaryStallReason() string {
	if !p.summaryOnly() {
		return ""
	}
	events := p.Summary.Count - p.Summary.Blank
	if p.LongSummaryOnlyMS == 0 && p.readWait >= 5*time.Minute && events >= 128 && p.summaryBytes >= 12<<10 {
		p.LongSummaryOnlyMS = p.readWait.Milliseconds()
	}
	if p.FilteredResume && p.ResumeSummaryMS == 0 && p.readWait >= 2*time.Minute && events >= 64 && p.summaryBytes >= 8<<10 {
		p.ResumeSummaryMS = p.readWait.Milliseconds()
	}
	if events >= 3 && p.sentences != nil && p.sentences.cycling(p.SummarySentences) {
		return "sentence_cycle"
	}
	return ""
}

// event records diagnostics and reports whether to reset the idle clock.
func (p *progressTracker) event(kind, item, delta string, active bool) bool {
	if p.guardSummaryOnly {
		switch kind {
		case "response.reasoning_summary_text.delta":
			p.summaryBytes += int64(len(strings.TrimSpace(delta)))
		case "response.output_item.added":
			p.guardSummaryOnly = item == "reasoning"
		case "response.reasoning_text.delta", "response.output_text.delta", "response.refusal.delta", "response.function_call_arguments.delta", "response.custom_tool_call_input.delta":
			p.guardSummaryOnly = strings.TrimSpace(delta) == ""
		case "response.output_item.done", "response.reasoning_text.done", "response.output_text.done", "response.refusal.done", "response.function_call_arguments.done", "response.custom_tool_call_input.done", "response.content_part.added", "response.content_part.done":
			p.guardSummaryOnly = false
		default:
			// Hosted tools may report activity before their output item.
			if strings.Contains(kind, "_call.") {
				p.guardSummaryOnly = false
			}
		}
	}
	switch kind {
	case "response.completed", "response.done", "response.incomplete", "response.failed", "error":
		p.Terminal = kind
	case "response.output_item.done":
		p.ItemsDone++
	case "response.output_item.added":
		switch item {
		case "reasoning":
			p.ReasoningItems++
		case "custom_tool_call", "function_call":
			p.ToolItems++
		default:
			p.OtherItems++
		}
	}
	if !active {
		return false
	}
	ms := time.Since(p.start).Milliseconds()
	var d *DeltaCounts
	switch kind {
	case "response.reasoning_summary_text.delta":
		d = &p.Summary
		if p.sentences == nil {
			p.sentences = &summaryRepeats{}
		}
		p.sentences.observe(delta, &p.ResponsesProgress)
	case "response.reasoning_text.delta":
		d = &p.Reasoning
	case "response.output_text.delta":
		d = &p.Text
	case "response.function_call_arguments.delta", "response.custom_tool_call_input.delta":
		d = &p.Tool
	case "response.refusal.delta":
		d = &p.Refusal
	}
	if d != nil {
		if d.Count == 0 {
			d.FirstMS = ms
		}
		d.LastMS = ms
		d.Count++
		d.Bytes += int64(len(delta))
		if strings.TrimSpace(delta) == "" {
			d.Blank++
			// Keep the byte and event counts without treating whitespace
			// alone as progress during the guarded summary-only phase.
			if p.guardSummaryOnly && d == &p.Summary {
				return false
			}
		}
	}
	if p.ProgressEvents == 0 {
		p.FirstProgressMS = ms
	}
	p.ProgressEvents++
	p.LastProgressMS = ms
	// active comes only from the detector's allow-listed event types.
	p.LastProgress = kind
	return true
}

// Compare complete summary sentences across SSE boundaries. Keep only
// process-local fingerprints for the last 256 long sentences. Scattered
// repetitions and the cumulative repeat count are diagnostic only.
type summaryRepeats struct {
	hash        maphash.Hash
	size, run   int
	consecutive int
	recent      [256]uint64
}

// Require a suffix of twelve consecutive long sentences in exactly the
// same order (at least three cycles). A list with changing short entries
// between recurring headings must not qualify.
func (s *summaryRepeats) cycling(count int) bool {
	const window = 12
	if s.consecutive < window || s.run < 8 {
		return false
	}
	for _, period := range [...]int{1, 2, 3, 4} {
		match := true
		for i := count - window + period; i < count; i++ {
			if s.recent[i%len(s.recent)] != s.recent[(i-period)%len(s.recent)] {
				match = false
				break
			}
		}
		if match {
			return true
		}
	}
	return false
}

func (s *summaryRepeats) add(text string) {
	if s.size == 0 {
		text = strings.TrimLeft(text, " \t\r")
	}
	s.hash.WriteString(text)
	s.size += len(text)
}

func (s *summaryRepeats) observe(delta string, p *ResponsesProgress) {
	start := 0
	for i, ch := range delta {
		switch ch {
		case '.', '!', '?', '。', '！', '？', '\n':
			s.add(delta[start:i])
			start = i + len(string(ch))
			if s.size >= 32 {
				s.consecutive++
				key := s.hash.Sum64()
				seen := false
				for _, k := range s.recent[:min(p.SummarySentences, len(s.recent))] {
					if k == key {
						seen = true
						break
					}
				}
				s.recent[p.SummarySentences%len(s.recent)] = key
				p.SummarySentences++
				if seen {
					p.RepeatedSentences++
					s.run++
					p.MaxRepeatedRun = max(p.MaxRepeatedRun, s.run)
				} else {
					s.run = 0
				}
			} else if s.size > 0 {
				s.consecutive = 0
			}
			s.hash.Reset()
			s.size = 0
		}
	}
	s.add(delta[start:])
}

// Emit only fixed categories. Peer debug data and network error strings can
// carry addresses, arbitrary content or credentials.
func readFailureKind(err error) string {
	var goAway http2.GoAwayError
	var stream http2.StreamError
	var network net.Error
	switch {
	case errors.As(err, &goAway):
		return "http2_goaway"
	case errors.As(err, &stream):
		return "http2_stream_error"
	case errors.Is(err, io.ErrUnexpectedEOF):
		return "unexpected_eof"
	case errors.Is(err, syscall.ECONNRESET):
		return "connection_reset"
	case errors.Is(err, net.ErrClosed), errors.Is(err, io.ErrClosedPipe):
		return "closed"
	case errors.As(err, &network) && network.Timeout():
		return "network_timeout"
	default:
		return "other"
	}
}

// Take an immutable snapshot under the reader lock. Emit it after unlocking,
// on the next read per minute and once at end, without a reporting goroutine.
func (p *progressTracker) snapshot(err error, timeout, closed bool) func() {
	if p == nil || p.report == nil {
		return nil
	}
	elapsed := time.Since(p.start)
	var state string
	switch {
	case timeout:
		state = "idle_timeout"
	case errors.Is(err, neterror.ErrReasoningStall):
		state = "reasoning_stall"
	case neterror.IsUpstreamOutputLoop(err):
		state = "output_loop"
	case errors.Is(err, context.DeadlineExceeded):
		state = "deadline"
	case errors.Is(err, context.Canceled):
		state = "canceled"
	case err == io.EOF:
		state = "eof"
	case err != nil:
		state = "read_error"
	case closed:
		state = "closed"
	case elapsed >= p.next:
		state = "reading"
	default:
		return nil
	}
	out, emit := p.ResponsesProgress, p.report
	if state == "read_error" {
		out.ReadFailure = readFailureKind(err)
	}
	out.ElapsedMS = elapsed.Milliseconds()
	out.ReadMS = p.readWait.Milliseconds()
	if state == "reading" {
		p.next = elapsed + time.Minute
	} else {
		p.report = nil
	}
	return func() { emit(state, out) }
}
