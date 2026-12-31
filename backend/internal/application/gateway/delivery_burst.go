package gateway

import (
	"bytes"
	"io"
	"time"
)

// This measures arrival at the gateway, never model generation speed. Once
// the first output has been released, the original stream owns the turn.
const zeroBurstWindow = time.Millisecond

func (a *agentInspection) inspectBurst(body io.ReadCloser, st *qualityScanState) io.ReadCloser {
	pump := newQualityReadPump(body)
	var buf bytes.Buffer
	var pulse, limit <-chan time.Time
	var deadline time.Time
	if a.heartbeat != nil {
		tick := time.NewTicker(15 * time.Second)
		defer tick.Stop()
		pulse = tick.C
	}
	replay := func() io.ReadCloser { return newPrefixReplay(&buf, pump) }
	for {
		select {
		case <-a.ctx.Done():
			a.blocked, a.blockErr = guardInterrupted, a.ctx.Err()
			return pump
		case <-pulse:
			if err := a.heartbeat(); err != nil {
				a.blocked, a.blockErr = guardInterrupted, err
				return pump
			}
		case <-limit:
			return replay()
		case part, ok := <-pump.results:
			if !ok {
				return replay()
			}
			now := time.Now()
			pump.finalErr = part.err
			buf.Write(part.data)
			if (!deadline.IsZero() && now.After(deadline)) || buf.Len() > nonStreamObservationLimit ||
				(part.err != nil && part.err != io.EOF) {
				return replay()
			}
			ObserveQualityChunk(st, part.data)
			if part.err == io.EOF && len(st.pending) > 0 {
				ObserveQualityChunk(st, []byte{'\n'})
			}
			// Don't wait for usage behind a live summary or hold server
			// actions, refusals, malformed events or unsupported output.
			if st.continuation.invalid || st.nonTextOutput || st.otherOutput {
				return replay()
			}
			if st.terminal || part.err == io.EOF {
				if st.completed && st.validCompletion && st.finalZeroReasoningOutput != nil &&
					*st.finalZeroReasoningOutput > 0 && (st.completedClientTool || st.hasVisibleText) && a.checkDelivery(st) {
					return pump
				}
				return replay()
			}
			if st.hasReasoningDelta || st.hasReasoningSnapshot {
				return replay()
			}
			// Creation, keepalives and other control frames do not start
			// the clock. A terminal-only answer has a zero-width window.
			if deadline.IsZero() && (st.hasVisibleText || st.clientToolOutput) {
				deadline = now.Add(zeroBurstWindow)
				// The endpoint is inclusive. Don't race an on-time completion
				// against the timer at exactly the same instant.
				timer := time.NewTimer(time.Until(deadline.Add(time.Nanosecond)))
				defer timer.Stop()
				limit = timer.C
			}
		}
	}
}
