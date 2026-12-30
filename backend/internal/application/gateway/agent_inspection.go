package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"time"
)

// Inspect the Responses wire format before protocol conversion. The
// verification gate can reject a report but never authorizes a retry.
type agentInspection struct {
	ctx          context.Context
	startedAt    time.Time
	stream, peek bool
	verify       bool
	blockZero    bool
	guardOnly    bool
	localShell   bool
	heartbeat    func() error
	summary      deliverySummary
	blocked      continuationSignal
	retrySafe    bool
	blockErr     error
	zeroToolCall bool
	sample       continuationSample
	monitor      *qualityTail
	missed       bool
	textTool     bool
	usage        Usage
	responseID   string
}

func (a *agentInspection) scan() *qualityScanState {
	sample := a.sample
	return &qualityScanState{protocol: qualityProtocolResponses, continuation: &sample, localShell: a.localShell}
}

func (a *agentInspection) wrap(body io.ReadCloser) io.ReadCloser {
	if body == nil || a.guardOnly && !a.blockZero && !a.verify {
		return body
	}
	state := a.scan()
	state.verifyReport = a.verify
	state.strictUsage = a.blockZero
	if a.peek || a.verify || a.blockZero || !a.stream {
		body = a.inspect(body, state)
	}
	if a.guardOnly || a.blocked != "" {
		return body
	}
	// Conversion may start reading before the adapter returns. Never mutate
	// monitor state from the selection goroutine after publishing it.
	if a.stream {
		state = a.scan()
	}
	a.monitor = &qualityTail{ReadCloser: body, state: state}
	if a.stream {
		return a.monitor
	}
	return body
}

const agentPrefixLimit = 96 << 10
const verificationPrefixLimit = 1 << 20
const agentRetryWindow = 30 * time.Second

// Report only what the gateway observed. A completed call does not prove
// correct arguments or execution by the client. Never log the arguments.
func agentRetryOutcome(t *qualityTail, delivered bool) string {
	if !delivered {
		return "delivery_failed"
	}
	if t == nil {
		return "unconfirmed"
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	st := t.state
	switch {
	case !st.completed || st.continuation == nil || st.continuation.invalid:
		return "unconfirmed"
	case st.completedClientTool:
		return "tool_call"
	case st.toolCall || st.clientToolOutput || st.nonTextOutput || st.otherOutput:
		return "unconfirmed"
	case st.continuation.textTool:
		return "tool_as_text"
	case st.continuation.finding != "":
		return string(st.continuation.finding)
	case st.continuation.missedAction:
		return "repeated_promise"
	case st.continuation.textRunes > 0:
		return "text_only"
	default:
		return "unconfirmed"
	}
}

// The short peek may stop early. A delivery guard waits for a terminal
// verdict, including tool arguments when explicit zero usage is blocked.
func (a *agentInspection) inspect(body io.ReadCloser, st *qualityScanState) io.ReadCloser {
	pump := newQualityReadPump(body)
	var buf bytes.Buffer
	start := a.startedAt
	if start.IsZero() {
		start = time.Now()
	}
	deadline := start.Add(agentRetryWindow)
	initial := 12 * time.Second
	limit, wait := agentPrefixLimit, 800*time.Millisecond
	required := a.verify || a.blockZero
	if st.continuation.agentTools.editFeedback {
		// Long CLI sessions may echo the tool catalog in the SSE prefix.
		// First text can also arrive late. Keep the original request
		// deadline and the short wait once visible text starts.
		limit, wait = 384<<10, 2*time.Second
		initial = agentRetryWindow
	}
	if required {
		limit = verificationPrefixLimit
		if a.blockZero {
			limit = usageGuardLimit
		}
	} else if a.peek {
		initial = min(initial, time.Until(deadline))
		if initial <= 0 {
			return newPrefixReplay(&buf, pump)
		}
	}
	timer := time.NewTimer(initial)
	defer timer.Stop()
	var pulse <-chan time.Time
	if required {
		timer.Stop()
		if a.stream && a.heartbeat != nil {
			ticker := time.NewTicker(15 * time.Second)
			defer ticker.Stop()
			pulse = ticker.C
		}
	}
	shortWait := false
	for {
		select {
		case <-pulse:
			if err := a.heartbeat(); err != nil {
				a.blocked, a.blockErr = guardInterrupted, err
				return pump
			}
		case <-a.ctx.Done():
			if required {
				a.blocked, a.blockErr = guardInterrupted, a.ctx.Err()
				return pump
			}
			return newPrefixReplay(&buf, pump)
		case <-timer.C:
			return newPrefixReplay(&buf, pump)
		case part, ok := <-pump.results:
			if !ok {
				return newPrefixReplay(&buf, pump)
			}
			pump.finalErr = part.err
			if required && buf.Len()+len(part.data) > limit {
				a.blocked = guardLimit
				return pump
			}
			buf.Write(part.data)
			if part.err != nil && part.err != io.EOF {
				if required {
					a.blocked, a.blockErr = guardInterrupted, part.err
					return pump
				}
				return newPrefixReplay(&buf, pump)
			}
			if !required && buf.Len() >= limit {
				return newPrefixReplay(&buf, pump)
			}
			if a.stream {
				ObserveQualityChunk(st, part.data)
				if part.err == io.EOF && len(st.pending) > 0 {
					ObserveQualityChunk(st, []byte{'\n'})
				}
			} else {
				if part.err == nil {
					continue
				}
				if !json.Valid(buf.Bytes()) {
					if required {
						a.blocked, a.blockErr = guardInterrupted, io.ErrUnexpectedEOF
						return pump
					}
					return newPrefixReplay(&buf, pump)
				}
				event := append([]byte(`{"type":"response.completed","response":`), buf.Bytes()...)
				observeQualityResponses(st, append(event, '}'))
			}
			mixed := st.toolCall || st.nonTextOutput || st.clientToolOutput || st.otherOutput
			if required {
				if !a.blockZero && mixed {
					return newPrefixReplay(&buf, pump)
				}
				if !st.terminal && part.err == nil {
					if a.summary.send != nil && !st.continuation.invalid {
						if err := a.summary.advance(buf.Bytes()); err != nil {
							a.blocked, a.blockErr = guardInterrupted, err
							return pump
						}
					}
					continue
				}
				if a.checkDelivery(st, mixed) {
					return pump
				}
			}
			if st.continuation.invalid || mixed {
				return newPrefixReplay(&buf, pump)
			}
			if max(st.visibleRunes, st.aggregateRunes) >= st.continuation.agentTools.textLimit() {
				return newPrefixReplay(&buf, pump)
			}
			// A summary is live output even if the terminal event happens to
			// arrive in the same read. An opaque item alone has no displayable
			// text and may be immediately followed by a tool written as prose.
			if a.stream && (st.hasReasoningDelta || st.hasReasoningSnapshot) {
				return newPrefixReplay(&buf, pump)
			}
			reasoned := st.encryptedBytes > 0 || st.hasReasoningDelta || st.hasReasoningSnapshot || st.reasoningTokens > 0
			if reasoned && (st.continuation.agentTools.editFeedback || len(st.continuation.agentTools.pairs) == 0 && !st.continuation.agentTools.namedAction) {
				return newPrefixReplay(&buf, pump)
			}
			if st.terminal || part.err != nil {
				// A reasoning count cannot turn plain text into a function call.
				// Keep the explicit zero requirement for ordinary promises.
				if a.peek && st.completed && st.continuation.missedAction &&
					(st.continuation.unfulfilledCall() || !reasoned && st.finalZeroReasoningOutput != nil) &&
					st.responseID != "" && len(st.responseID) <= 256 && len(bytes.TrimSpace(st.pending)) == 0 {
					a.missed, a.usage, a.responseID = true, st.usage, st.responseID
					a.textTool = st.continuation.textTool
				}
				return newPrefixReplay(&buf, pump)
			}
			if !shortWait && (st.hasVisibleText || reasoned) {
				shortWait = true
				if a.peek {
					wait = min(wait, time.Until(deadline))
				}
				timer.Reset(wait)
			}
		}
	}
}
