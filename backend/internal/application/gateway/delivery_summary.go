package gateway

import (
	"bytes"
	"encoding/json"
	"strings"
)

// Only a contiguous prefix of native Responses events can be sent ahead of
// the verdict. Once any other event appears, retain it and everything after
// it in order. Offsets refer to the existing hold buffer, never to TCP reads.
type deliverySummary struct {
	send                   func([]byte) error
	sent, frame, line, pos int
	stopped                bool
}

func (s *deliverySummary) advance(buf []byte) error {
	end := s.sent
	for !s.stopped && s.pos < len(buf) {
		i := bytes.IndexByte(buf[s.pos:], '\n')
		if i < 0 {
			s.pos = len(buf)
			break
		}
		s.pos += i + 1
		blank := s.pos-s.line == 1 || s.pos-s.line == 2 && buf[s.line] == '\r'
		s.line = s.pos
		if !blank {
			continue
		}
		safe, visible := publicSummaryFrame(buf[s.frame:s.pos])
		s.frame = s.pos
		if !safe {
			s.stopped = true
			break
		}
		if visible {
			end = s.pos
		}
	}
	if end == s.sent {
		return nil
	}
	if err := s.send(buf[s.sent:end]); err != nil {
		return err
	}
	s.sent = end
	return nil
}

// Require a single, unambiguous data line. Never publish an item merely
// because the same read also contained a public summary delta.
func publicSummaryFrame(frame []byte) (safe, visible bool) {
	var name, data []byte
	for line := range bytes.SplitSeq(frame, []byte("\n")) {
		line = bytes.TrimSuffix(line, []byte("\r"))
		if bytes.IndexByte(line, '\r') >= 0 {
			return false, false
		}
		switch {
		case len(line) == 0 || line[0] == ':', bytes.HasPrefix(line, []byte("id:")), bytes.HasPrefix(line, []byte("retry:")):
		case name == nil && bytes.HasPrefix(line, []byte("event:")):
			name = bytes.TrimSpace(line[6:])
		case data == nil && bytes.HasPrefix(line, []byte("data:")):
			data = bytes.TrimSpace(line[5:])
		default:
			return false, false
		}
	}
	if data == nil {
		return len(name) == 0, false
	}
	var e struct {
		Type        string
		Delta, Text string
		Response    *struct {
			Output     []json.RawMessage
			OutputText string `json:"output_text"`
		}
		Item             *qualityResponsesOutputItem
		Part             *qualityResponsesContent
		Arguments, Input json.RawMessage
		EncryptedContent string `json:"encrypted_content"`
	}
	if json.Unmarshal(data, &e) != nil || len(name) > 0 && string(name) != e.Type ||
		e.Arguments != nil || e.Input != nil || e.EncryptedContent != "" {
		return false, false
	}
	if e.Response != nil && (len(e.Response.Output) != 0 || e.Response.OutputText != "") {
		return false, false
	}
	if it := e.Item; it != nil && (it.Type != "reasoning" || it.Arguments != nil || it.Input != nil || it.EncryptedContent != "" ||
		len(it.Content) > 0 || it.CallID != "" || it.Name != "" || it.Execution != nil || it.Environment != nil ||
		len(it.Summary) > 0 && string(it.Summary) != "null" && string(it.Summary) != "[]") {
		return false, false
	}
	if e.Part != nil && (e.Part.Type != "summary_text" || e.Part.Refusal != "") {
		return false, false
	}
	switch e.Type {
	case "response.created", "response.queued", "response.in_progress", "ping":
		return e.Item == nil && e.Part == nil && e.Text == "" && e.Delta == "", false
	case "response.output_item.added":
		return e.Item != nil && e.Part == nil && e.Text == "" && e.Delta == "", false
	case "response.reasoning_summary_part.added", "response.reasoning_summary_part.done":
		return e.Part != nil, false
	case "response.reasoning_summary_text.delta":
		return true, strings.TrimSpace(e.Delta) != ""
	case "response.reasoning_summary_text.done":
		return true, strings.TrimSpace(e.Text) != ""
	default:
		return false, false
	}
}
