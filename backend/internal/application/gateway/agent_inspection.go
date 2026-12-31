package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"time"
)

// Inspect the Responses wire format before protocol conversion.
type agentInspection struct {
	ctx          context.Context
	stream       bool
	blockZero    bool
	burstOnly    bool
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
	usage        Usage
	responseID   string
}

func (a *agentInspection) scan() *qualityScanState {
	sample := a.sample
	return &qualityScanState{protocol: qualityProtocolResponses, continuation: &sample, localShell: a.localShell}
}

func (a *agentInspection) wrap(body io.ReadCloser) io.ReadCloser {
	if body == nil || a.guardOnly && !a.blockZero {
		return body
	}
	state := a.scan()
	state.strictUsage = a.blockZero
	if a.blockZero && a.burstOnly && a.stream {
		body = a.inspectBurst(body, state)
	} else if a.blockZero || !a.stream {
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

const nonStreamObservationLimit = 96 << 10

// Report only what the gateway observed. A completed call does not prove
// correct arguments or execution by the client. Never log the arguments.
func toolHandoffOutcome(t *qualityTail, delivered bool) string {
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
	case st.continuation.textRunes > 0:
		return "text_only"
	default:
		return "unconfirmed"
	}
}

// Streaming responses enter this buffer only for the explicit usage guard.
// Non-streaming compatibility responses can be observed before conversion.
func (a *agentInspection) inspect(body io.ReadCloser, st *qualityScanState) io.ReadCloser {
	pump := newQualityReadPump(body)
	var buf bytes.Buffer
	var pulse, timeout <-chan time.Time
	if !a.blockZero {
		timer := time.NewTimer(12 * time.Second)
		defer timer.Stop()
		timeout = timer.C
	} else if a.stream && a.heartbeat != nil {
		ticker := time.NewTicker(15 * time.Second)
		defer ticker.Stop()
		pulse = ticker.C
	}
	for {
		select {
		case <-pulse:
			if err := a.heartbeat(); err != nil {
				a.blocked, a.blockErr = guardInterrupted, err
				return pump
			}
		case <-a.ctx.Done():
			if a.blockZero {
				a.blocked, a.blockErr = guardInterrupted, a.ctx.Err()
				return pump
			}
			return newPrefixReplay(&buf, pump)
		case <-timeout:
			return newPrefixReplay(&buf, pump)
		case part, ok := <-pump.results:
			if !ok {
				return newPrefixReplay(&buf, pump)
			}
			pump.finalErr = part.err
			if a.blockZero && buf.Len()+len(part.data) > usageGuardLimit {
				a.blocked = guardLimit
				return pump
			}
			buf.Write(part.data)
			if part.err != nil && part.err != io.EOF {
				if a.blockZero {
					a.blocked, a.blockErr = guardInterrupted, part.err
					return pump
				}
				return newPrefixReplay(&buf, pump)
			}
			if !a.blockZero && buf.Len() >= nonStreamObservationLimit {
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
					if a.blockZero {
						a.blocked, a.blockErr = guardInterrupted, io.ErrUnexpectedEOF
						return pump
					}
					return newPrefixReplay(&buf, pump)
				}
				event := append([]byte(`{"type":"response.completed","response":`), buf.Bytes()...)
				observeQualityResponses(st, append(event, '}'))
			}
			if a.blockZero {
				if !st.terminal && part.err == nil {
					if a.summary.send != nil && !st.continuation.invalid {
						if err := a.summary.advance(buf.Bytes()); err != nil {
							a.blocked, a.blockErr = guardInterrupted, err
							return pump
						}
					}
					continue
				}
				if a.checkDelivery(st) {
					return pump
				}
			}
			return newPrefixReplay(&buf, pump)
		}
	}
}
