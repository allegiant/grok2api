package streamidle

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"sync"
	"time"

	"github.com/chenyme/grok2api/backend/internal/pkg/neterror"
)

// MaxResponsesEventBytes bounds the SSE detector and the Build response rewriter.
const MaxResponsesEventBytes = 8 << 20

var generatedDeltaEvents = map[string]struct{}{
	"response.output_text.delta":             {},
	"response.reasoning_summary_text.delta":  {},
	"response.reasoning_text.delta":          {},
	"response.refusal.delta":                 {},
	"response.function_call_arguments.delta": {},
	"response.custom_tool_call_input.delta":  {},
}

var generatedOutputItemTypes = map[string]struct{}{
	"code_interpreter_call": {},
	"custom_tool_call":      {},
	"file_search_call":      {},
	"function_call":         {},
	"image_generation_call": {},
	"mcp_call":              {},
	"mcp_approval_request":  {},
	"mcp_approval_response": {},
	"mcp_list_tools":        {},
	"message":               {},
	"reasoning":             {},
	"shell_call":            {},
	"web_search_call":       {},
}

// semanticIdleReadCloser measures useful generated output rather than raw
// transport bytes, so SSE keepalives and control events cannot keep a
// stalled generation alive indefinitely.
//
// The idle clock runs only while Read is waiting on upstream. Downstream
// backpressure (for example ConvertResponseStream blocked on an unbuffered
// io.Pipe write) must not look like an upstream stall; the client write
// deadline covers that case.
type semanticIdleReadCloser struct {
	inner  io.ReadCloser
	cancel context.CancelCauseFunc
	idle   time.Duration
	timer  *time.Timer

	mu                 sync.Mutex
	detector           sseActivityDetector
	finished           bool
	timedOut           bool
	readers            int
	remaining          time.Duration
	clockStart         time.Time
	heartbeatIdle      time.Duration
	heartbeatLimited   bool
	commentsAtProgress int

	providerDeadlineExceeded func() bool

	closeOnce sync.Once
	closeErr  error
}

// WrapResponses enforces a progress deadline while reading a Responses SSE
// stream. A non-nil cancel interrupts any blocked transport read on timeout.
func WrapResponses(body io.ReadCloser, idle time.Duration, cancel context.CancelCauseFunc) io.ReadCloser {
	return WrapResponsesWithOptions(body, idle, cancel, ResponsesOptions{})
}

type ResponsesOptions struct {
	// Optional shorter idle budget for repeated keepalives before any answer or tool.
	HeartbeatIdle    time.Duration
	Report           func(string, ResponsesProgress)
	CheckDelta       func(kind, delta string) error
	GuardSummaryOnly bool
	FilteredResume   bool
	// Only the provider's own total request deadline qualifies, never an
	// earlier parent deadline, client cancellation or transport timeout.
	ProviderDeadlineExceeded func() bool
}

// WrapResponsesWithOptions shares one parser for progress, idle and loop detection.
func WrapResponsesWithOptions(body io.ReadCloser, idle time.Duration, cancel context.CancelCauseFunc, opts ResponsesOptions) io.ReadCloser {
	if body == nil || idle <= 0 {
		return body
	}
	r := &semanticIdleReadCloser{inner: body, idle: idle, remaining: idle, cancel: cancel}
	if opts.GuardSummaryOnly && opts.HeartbeatIdle > 0 && opts.HeartbeatIdle < idle {
		r.heartbeatIdle = opts.HeartbeatIdle
	}
	r.providerDeadlineExceeded = opts.ProviderDeadlineExceeded
	r.detector.checkDelta = opts.CheckDelta
	if opts.Report != nil || opts.GuardSummaryOnly {
		r.detector.progress = &progressTracker{start: time.Now(), next: time.Minute, report: opts.Report, guardSummaryOnly: opts.GuardSummaryOnly}
		r.detector.progress.FilteredResume = opts.GuardSummaryOnly && opts.FilteredResume
	}
	return r
}

func (r *semanticIdleReadCloser) timeout() {
	r.mu.Lock()
	if r.finished || r.readers == 0 {
		r.mu.Unlock()
		return
	}
	// Reset on an expired AfterFunc timer schedules a new callback without
	// waiting for the old callback to finish. If that old callback reaches this
	// lock after useful output reset the clock, keep the refreshed deadline
	// instead of timing out the next Read.
	if !r.clockStart.IsZero() {
		elapsed := time.Since(r.clockStart)
		if elapsed < r.remaining {
			if r.timer != nil {
				r.timer.Reset(r.remaining - elapsed)
			}
			r.mu.Unlock()
			return
		}
	}
	r.finished = true
	r.timedOut = true
	r.clockStart = time.Time{}
	r.mu.Unlock()
	_ = r.closeInner()
}

func (r *semanticIdleReadCloser) startClockLocked() {
	if r.finished || r.readers == 0 {
		return
	}
	if r.remaining <= 0 {
		r.finished = true
		r.timedOut = true
		return
	}
	r.clockStart = time.Now()
	if r.timer == nil {
		r.timer = time.AfterFunc(r.remaining, r.timeout)
		return
	}
	r.timer.Reset(r.remaining)
}

func (r *semanticIdleReadCloser) stopClockLocked() {
	if r.timer != nil {
		r.timer.Stop()
	}
	if r.clockStart.IsZero() {
		return
	}
	elapsed := time.Since(r.clockStart)
	r.clockStart = time.Time{}
	if r.remaining > elapsed {
		r.remaining -= elapsed
	} else {
		r.remaining = 0
	}
}

// Downstream SSE normalization can drop control events and partial frames.
// A timeout is replayable only when the original wire had complete comments
// and nothing else. A read racing with the timeout is ambiguous.
func (r *semanticIdleReadCloser) idleErrorLocked() error {
	d := &r.detector
	if p := d.progress; p != nil && p.guardSummaryOnly && p.Comments >= 2 && p.Skipped == 0 &&
		!d.nonComment && !d.partialEvent() && !d.overLimit {
		return &neterror.IdleTimeoutError{HeartbeatOnly: true}
	}
	return neterror.ErrUpstreamStreamIdleTimeout
}

func (r *semanticIdleReadCloser) Read(buffer []byte) (int, error) {
	r.mu.Lock()
	if r.timedOut {
		err := r.idleErrorLocked()
		r.mu.Unlock()
		return 0, err
	}
	if err := r.detector.loopErr; err != nil {
		r.mu.Unlock()
		return 0, err
	}
	r.readers++
	if r.readers == 1 {
		r.startClockLocked()
		if r.timedOut {
			r.readers--
			// The previous read consumed the remaining idle time before
			// the timer fired. Report here just as for a blocked read.
			emit := r.detector.progress.snapshot(nil, true, false)
			err := r.idleErrorLocked()
			r.mu.Unlock()
			_ = r.closeInner()
			if emit != nil {
				emit()
			}
			return 0, err
		}
	}
	p := r.detector.progress
	var readStart time.Time
	if p != nil {
		readStart = time.Now()
	}
	r.mu.Unlock()

	n, err := r.inner.Read(buffer)

	r.mu.Lock()
	if p != nil {
		p.Bytes += int64(n)
		p.readWait += time.Since(readStart)
	}
	if n > 0 && !r.finished && r.detector.Observe(buffer[:n]) {
		// Allow a partial next event to become a tool or text. Defer at most
		// one active read, even if every transport chunk splits an event.
		if reason := p.summaryStallReason(); reason != "" && err == nil {
			if p.stallDeferred || !r.detector.partialEvent() {
				p.StallReason = reason
				r.detector.loopErr = neterror.ErrReasoningStall
			} else {
				p.stallDeferred = true
			}
		} else if p != nil {
			p.stallDeferred = false
		}
		r.remaining = r.idle
		if r.heartbeatIdle > 0 {
			r.commentsAtProgress = p.Comments
			r.heartbeatLimited = false
		}
		if r.readers > 0 && !r.finished {
			r.clockStart = time.Now()
			if r.timer != nil {
				r.timer.Reset(r.remaining)
			}
		}
	} else if n > 0 && err == nil && !r.finished && r.heartbeatIdle > 0 && !r.heartbeatLimited &&
		p.guardSummaryOnly && p.Skipped == 0 && p.Terminal == "" && !p.Done &&
		(!r.detector.nonComment || p.summaryOnly()) && p.Comments-r.commentsAtProgress >= 2 && !r.detector.partialEvent() {
		// Measure from the previous useful event, not the second keepalive.
		// The normal clock still excludes time spent writing to the client.
		r.heartbeatLimited = true
		r.remaining = max(0, r.remaining-(r.idle-r.heartbeatIdle))
	}
	// Only classify a deadline that already interrupted the read. Keep the
	// original error and let the gateway review/reroute a summary-only turn.
	if !r.finished && r.detector.loopErr == nil && errors.Is(err, context.DeadlineExceeded) &&
		p.summaryOnly() && !r.detector.partialEvent() &&
		r.providerDeadlineExceeded != nil && r.providerDeadlineExceeded() {
		p.StallReason = "summary_deadline"
		r.detector.loopErr = errors.Join(neterror.ErrReasoningStall, err)
	}
	loopErr := r.detector.loopErr
	if loopErr != nil {
		// Exact repetition stops at the offending delta. Sentence cycles are
		// checked after parsing the read. Never forward an unparsed tail.
		n -= len(r.detector.pending)
		r.detector.pending = nil
		err = loopErr
	}
	if err != nil && !r.finished {
		r.finished = true
		r.stopClockLocked()
	}
	if r.readers > 0 {
		r.readers--
	}
	if r.readers == 0 && !r.finished {
		r.stopClockLocked()
	}
	timedOut := r.timedOut
	if timedOut {
		if n > 0 {
			r.detector.nonComment = true
		}
		err = r.idleErrorLocked()
	}
	emit := p.snapshot(err, timedOut, false)
	r.mu.Unlock()
	if loopErr != nil {
		_ = r.closeInner()
	}
	if emit != nil {
		emit()
	}

	return n, err
}

func (r *semanticIdleReadCloser) Close() error {
	r.mu.Lock()
	if !r.finished {
		r.finished = true
		r.stopClockLocked()
	}
	emit := r.detector.progress.snapshot(nil, r.timedOut, true)
	r.mu.Unlock()
	err := r.closeInner()
	if emit != nil {
		emit()
	}
	return err
}

func (r *semanticIdleReadCloser) closeInner() error {
	r.closeOnce.Do(func() {
		if r.cancel != nil && r.TimedOut() {
			r.cancel(neterror.ErrUpstreamStreamIdleTimeout)
		}
		r.closeErr = r.inner.Close()
	})
	return r.closeErr
}

func (r *semanticIdleReadCloser) TimedOut() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.timedOut
}

// sseActivityDetector incrementally parses SSE framing without modifying
// the bytes returned to downstream response wrappers.
type sseActivityDetector struct {
	checkDelta func(string, string) error
	loopErr    error
	progress   *progressTracker
	pending    []byte
	eventName  string
	data       []byte
	eventBytes int
	overLimit  bool
	firstLine  bool
	nonComment bool
}

func (d *sseActivityDetector) partialEvent() bool {
	return len(d.pending) != 0 || d.eventBytes != 0
}

func (d *sseActivityDetector) Observe(chunk []byte) bool {
	if len(chunk) == 0 {
		return false
	}
	d.pending = append(d.pending, chunk...)
	active := false
	for {
		newline := bytes.IndexByte(d.pending, '\n')
		if newline < 0 {
			break
		}
		line := d.pending[:newline]
		d.pending = d.pending[newline+1:]
		line = bytes.TrimSuffix(line, []byte{'\r'})
		if !d.firstLine {
			line = bytes.TrimPrefix(line, []byte("\xef\xbb\xbf"))
			d.firstLine = true
		}
		if len(line) == 0 {
			active = d.finishEvent() || active
			if d.loopErr != nil {
				return false
			}
			continue
		}
		d.observeLine(line)
	}
	if len(d.pending)+d.eventBytes > MaxResponsesEventBytes {
		d.pending = nil
		d.overLimit = true
	}
	return active
}

func (d *sseActivityDetector) observeLine(line []byte) {
	if len(line) > 0 && (line[0] != ':' || bytes.IndexByte(line, '\r') >= 0) {
		d.nonComment = true
	}
	d.eventBytes += len(line)
	if d.eventBytes > MaxResponsesEventBytes {
		d.overLimit = true
		d.eventName = ""
		d.data = nil
		return
	}
	if d.overLimit || len(line) == 0 {
		return
	}
	if line[0] == ':' {
		if d.progress != nil {
			d.progress.Comments++
		}
		return
	}
	field, value, found := bytes.Cut(line, []byte{':'})
	if found && len(value) > 0 && value[0] == ' ' {
		value = value[1:]
	}
	switch string(field) {
	case "event":
		d.eventName = string(value)
	case "data":
		if len(d.data) > 0 {
			d.data = append(d.data, '\n')
		}
		d.data = append(d.data, value...)
	}
}

func (d *sseActivityDetector) finishEvent() bool {
	active := false
	p := d.progress
	if p != nil {
		if d.overLimit {
			p.Skipped++
		} else if len(d.data) > 0 {
			p.DataEvents++
		}
	}
	if !d.overLimit && len(d.data) > 0 {
		var payload struct {
			Type  string `json:"type"`
			Delta string `json:"delta"`
			Item  struct {
				ID     string `json:"id"`
				Type   string `json:"type"`
				CallID string `json:"call_id"`
				Name   string `json:"name"`
			} `json:"item"`
		}
		if json.Unmarshal(d.data, &payload) == nil {
			kind := strings.TrimSpace(payload.Type)
			if kind == "" {
				kind = strings.TrimSpace(d.eventName)
			}
			if _, generatedDelta := generatedDeltaEvents[kind]; generatedDelta {
				active = payload.Delta != ""
				if active && d.checkDelta != nil {
					d.loopErr = d.checkDelta(kind, payload.Delta)
				}
			} else if kind == "response.output_item.added" || kind == "response.output_item.done" {
				itemType := strings.TrimSpace(payload.Item.Type)
				_, generatedItem := generatedOutputItemTypes[itemType]
				active = generatedItem && (strings.TrimSpace(payload.Item.ID) != "" ||
					strings.TrimSpace(payload.Item.CallID) != "" || strings.TrimSpace(payload.Item.Name) != "")
			}
			if p != nil {
				active = p.event(kind, strings.TrimSpace(payload.Item.Type), payload.Delta, active)
			}
		} else if p != nil {
			if bytes.Equal(bytes.TrimSpace(d.data), []byte("[DONE]")) {
				p.Done = true
			} else {
				p.Skipped++
			}
		}
	}
	d.eventName = ""
	d.data = nil
	d.eventBytes = 0
	d.overLimit = false
	return active
}
