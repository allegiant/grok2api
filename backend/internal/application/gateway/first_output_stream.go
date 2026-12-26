package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"time"
)

// This prefix only covers metadata preceding the first generated event. If
// the peer sends anything unexpected, hand the stream to its normal consumer.
const firstOutputPrefixLimit = 256 << 10

// awaitFirstOutput observes native Responses SSE before committing any bytes
// to the client. Deadlines are absolute: upstream keepalives never renew them.
func awaitFirstOutput(ctx context.Context, body io.ReadCloser, warnAfter, switchAfter time.Duration, onWarn func()) (io.ReadCloser, bool) {
	if body == nil {
		return nil, false
	}
	warn := time.NewTimer(warnAfter)
	defer warn.Stop()
	deadline := time.NewTimer(switchAfter)
	defer deadline.Stop()

	pump := newQualityReadPump(body)
	var held bytes.Buffer
	var events firstOutputEvents
	deliver := func() (io.ReadCloser, bool) { return newPrefixReplay(&held, pump), false }
	consume := func(r qualityReadResult) bool {
		// A Read may carry both a final chunk and an error. The prefix supplies
		// the chunk, and the pump must still return that error on its next Read.
		pump.finalErr = r.err
		held.Write(r.data)
		return r.err != nil || held.Len() >= firstOutputPrefixLimit || events.observe(r.data)
	}
	for {
		select {
		case <-ctx.Done():
			_ = pump.Close()
			pump.finalErr = ctx.Err()
			return deliver()
		case <-warn.C:
			if ctx.Err() == nil && onWarn != nil {
				onWarn()
			}
		case <-deadline.C:
			// Prioritize a ready result over the deadline. A partial event could
			// already be a tool call and is not safe to replay on another account.
			select {
			case r := <-pump.results:
				if consume(r) {
					return deliver()
				}
			default:
			}
			if events.partial() {
				return deliver()
			}
			_ = pump.Close()
			if ctx.Err() != nil {
				pump.finalErr = ctx.Err()
				return deliver()
			}
			return nil, true
		case r := <-pump.results:
			if consume(r) {
				return deliver()
			}
		}
	}
}

type firstOutputEvents struct {
	line, data []byte
	event      string
	cr         bool
}

func (s *firstOutputEvents) partial() bool {
	return len(s.data) > 0 || s.event != "" || len(s.line) > 0 && s.line[0] != ':'
}

// Frame before classification; JSON may span data lines, and a transport
// read need not coincide with a line, UTF-8 boundary or CRLF pair.
func (s *firstOutputEvents) observe(chunk []byte) bool {
	for _, b := range chunk {
		if s.cr && b == '\n' {
			s.cr = false
			continue
		}
		s.cr = b == '\r'
		if !s.cr && b != '\n' {
			s.line = append(s.line, b)
			continue
		}
		line := bytes.TrimPrefix(s.line, []byte("\xef\xbb\xbf"))
		s.line = s.line[:0]
		if len(line) == 0 {
			if len(s.data) > 0 && s.generated(s.data) {
				return true
			}
			s.event = ""
			s.data = s.data[:0]
			continue
		}
		if line[0] == ':' {
			continue
		}
		field, value, _ := bytes.Cut(line, []byte(":"))
		value = bytes.TrimSpace(value)
		switch string(field) {
		case "id", "retry":
		case "event":
			s.event = string(value)
		case "data":
			// Some upstreams send single-line JSON without blank separators.
			if len(s.data) == 0 && (json.Valid(value) || bytes.Equal(value, []byte("[DONE]"))) {
				if s.generated(value) {
					return true
				}
				s.event = ""
				continue
			}
			s.data = append(s.data, value...)
			s.data = append(s.data, '\n')
		default:
			return true
		}
	}
	return false
}

func (s *firstOutputEvents) generated(payload []byte) bool {
	// Native events normally carry type in the payload. Use the SSE event
	// field when it is the only source, without changing the replayed bytes.
	if s.event != "" && s.event != "message" {
		var obj map[string]json.RawMessage
		if json.Unmarshal(payload, &obj) != nil || obj == nil {
			return true
		}
		if raw, ok := obj["type"]; ok {
			var name string
			if json.Unmarshal(raw, &name) != nil || name != s.event {
				return true
			}
		} else {
			obj["type"], _ = json.Marshal(s.event)
			payload, _ = json.Marshal(obj)
		}
	}
	var st qualityScanState
	observeQualityResponses(&st, payload)
	return st.terminal || st.hasReasoningDelta || st.hasReasoningSnapshot || st.hasVisibleText ||
		st.clientToolOutput || st.toolCall || st.nonTextOutput || st.otherOutput
}
