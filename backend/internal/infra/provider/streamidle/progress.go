package streamidle

import (
	"context"
	"errors"
	"io"
	"strings"
	"time"
)

// ResponsesProgress is a cumulative snapshot of the upstream SSE stream.
// Only fixed categories, counters and offsets from the response headers leave
// the detector. Never retain event IDs, arguments, text or upstream errors.
type ResponsesProgress struct {
	ElapsedMS       int64       `json:"elapsed_ms"`
	ReadMS          int64       `json:"read_ms"`
	Bytes           int64       `json:"bytes"`
	Comments        int         `json:"comments"`
	DataEvents      int         `json:"data_events"`
	Skipped         int         `json:"skipped"`
	ProgressEvents  int         `json:"progress_events"`
	FirstProgressMS int64       `json:"first_progress_ms"`
	LastProgressMS  int64       `json:"last_progress_ms"`
	LastProgress    string      `json:"last_progress"`
	Summary         DeltaCounts `json:"summary"`
	Reasoning       DeltaCounts `json:"reasoning"`
	Text            DeltaCounts `json:"text"`
	Tool            DeltaCounts `json:"tool"`
	Refusal         DeltaCounts `json:"refusal"`
	ReasoningItems  int         `json:"reasoning_items"`
	ToolItems       int         `json:"tool_items"`
	OtherItems      int         `json:"other_items"`
	ItemsDone       int         `json:"items_done"`
	Terminal        string      `json:"terminal"`
	Done            bool        `json:"done"`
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
	start    time.Time
	readWait time.Duration
	next     time.Duration
	report   func(string, ResponsesProgress)
}

func (p *progressTracker) event(kind, item, delta string, active bool) {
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
		return
	}
	ms := time.Since(p.start).Milliseconds()
	if p.ProgressEvents == 0 {
		p.FirstProgressMS = ms
	}
	p.ProgressEvents++
	p.LastProgressMS = ms
	// active comes only from the detector's allow-listed event types.
	p.LastProgress = kind
	var d *DeltaCounts
	switch kind {
	case "response.reasoning_summary_text.delta":
		d = &p.Summary
	case "response.reasoning_text.delta":
		d = &p.Reasoning
	case "response.output_text.delta":
		d = &p.Text
	case "response.function_call_arguments.delta", "response.custom_tool_call_input.delta":
		d = &p.Tool
	case "response.refusal.delta":
		d = &p.Refusal
	default:
		return
	}
	if d.Count == 0 {
		d.FirstMS = ms
	}
	d.LastMS = ms
	d.Count++
	d.Bytes += int64(len(delta))
	if strings.TrimSpace(delta) == "" {
		d.Blank++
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
	out.ElapsedMS = elapsed.Milliseconds()
	out.ReadMS = p.readWait.Milliseconds()
	if state == "reading" {
		p.next = elapsed + time.Minute
	} else {
		p.report = nil
	}
	return func() { emit(state, out) }
}
