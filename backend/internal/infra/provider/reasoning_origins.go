package provider

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
)

// Separate physical inference planes even when they share a credential.
// Use only server-side identity, never client metadata.
func ReasoningOwner(c account.Credential, plane string) string {
	if team := strings.TrimSpace(c.TeamID); team != "" {
		return plane + ":team:" + team
	}
	if c.ID == 0 {
		return ""
	}
	return fmt.Sprintf("%s:account:%d:%s", plane, c.ID, c.UserID)
}

// Bounded, process-local provenance for opaque items supplied by a client.
// Retain only fingerprints. After eviction or restart an unverified item
// cannot be forwarded to a different team on the strength of a session ID.
type ReasoningOrigins struct {
	mu    sync.Mutex
	known map[[32]byte]struct{}
	ring  [][32]byte
	next  int
}

const maxOrigins = 32768
const maxReasoningEvent = 8 << 20

func (o *ReasoningOrigins) matches(owner, encrypted string, record bool) bool {
	if owner == "" || encrypted == "" {
		return false
	}
	key := sha256.Sum256([]byte(owner + "\x00" + encrypted))
	o.mu.Lock()
	defer o.mu.Unlock()
	_, ok := o.known[key]
	if !record || ok {
		return ok
	}
	if o.known == nil {
		o.known = make(map[[32]byte]struct{})
	}
	if len(o.ring) < maxOrigins {
		o.ring = append(o.ring, key)
	} else {
		delete(o.known, o.ring[o.next])
		o.ring[o.next] = key
		o.next = (o.next + 1) % maxOrigins
	}
	o.known[key] = struct{}{}
	return true
}

type reasoningItem struct {
	Type      string
	Encrypted string `json:"encrypted_content"`
	Summary   json.RawMessage
}

// IsClientToolResult marks the same history boundary for both providers
// and for Build retries after an upstream reasoning decode error.
func IsClientToolResult(kind, callID string) bool {
	return (kind == "function_call_output" || kind == "custom_tool_call_output") && strings.TrimSpace(callID) != ""
}

// A real tool result supersedes planning notes before it. Ignore nested
// tool-shaped data and keep any later, unfinished text turn independent.
func lastClientToolResult(input []json.RawMessage) int {
	for i := len(input) - 1; i >= 0; i-- {
		if !bytes.Contains(input[i], []byte("_call_output")) {
			continue
		}
		var item struct {
			Type   string
			CallID string `json:"call_id"`
		}
		if json.Unmarshal(input[i], &item) == nil && IsClientToolResult(item.Type, item.CallID) {
			return i
		}
	}
	return -1
}

// Filter only opaque reasoning. Preserve call IDs, tool arguments, outputs,
// ordinary messages, numeric precision and upstream compaction items.
func (r ResponseResourceRequest) FilterReasoningHistory(body []byte, owner string, logger *slog.Logger) []byte {
	if r.NormalizedMetadata != nil {
		// A fallback on a different plane re-evaluates the original history.
		r.NormalizedMetadata.FilteredReasoning = 0
		r.NormalizedMetadata.FilteredToolReasoning = 0
	}
	if r.ReasoningOrigins == nil || !bytes.Contains(body, []byte(`"encrypted_content"`)) {
		return body
	}
	var payload map[string]json.RawMessage
	var input []json.RawMessage
	if json.Unmarshal(body, &payload) != nil || json.Unmarshal(payload["input"], &input) != nil {
		return body
	}
	kept := input[:0]
	removed, summarized := 0, 0
	lastResult, skipped, skippedBytes := -1, 0, 0
	for i, raw := range input {
		var item reasoningItem
		if !bytes.Contains(raw, []byte(`"encrypted_content"`)) || json.Unmarshal(raw, &item) != nil || item.Type != "reasoning" || item.Encrypted == "" || r.ReasoningOrigins.matches(owner, item.Encrypted, false) {
			kept = append(kept, raw)
			continue
		}
		if removed == 0 {
			lastResult = lastClientToolResult(input)
		}
		removed++
		if i < lastResult && r.NormalizedMetadata != nil {
			r.NormalizedMetadata.FilteredToolReasoning++
		}
		var parts []string
		var summary []struct{ Text string }
		_ = json.Unmarshal(item.Summary, &summary)
		for _, s := range summary {
			if t := strings.TrimSpace(s.Text); t != "" {
				parts = append(parts, t)
			}
		}
		if len(parts) > 0 {
			// Do not turn unverified plans into extra assistant replies in
			// completed tool history. Forward the actual calls and results.
			if i < lastResult {
				skipped++
				for _, part := range parts {
					skippedBytes += len(part)
				}
				continue
			}
			summarized++
			message, _ := json.Marshal(map[string]string{"role": "assistant", "type": "message", "content": "Prior model reasoning summary:\n" + strings.Join(parts, "\n")})
			kept = append(kept, message)
		}
	}
	if removed == 0 {
		return body
	}
	if r.NormalizedMetadata != nil {
		r.NormalizedMetadata.FilteredReasoning = removed
	}
	if logger != nil {
		logger.Info("reasoning_history_filtered", "request_id", r.RequestID, "account_id", r.Credential.ID,
			"removed", removed, "summaries_kept", summarized,
			"tool_summaries_skipped", skipped, "tool_summary_bytes_skipped", skippedBytes)
	}
	payload["input"], _ = json.Marshal(kept)
	result, _ := json.Marshal(payload)
	return result
}

// ReasoningTrace tracks only the last opaque item on one physical response.
// A routing hint is never proof of ownership for FilterReasoningHistory.
type ReasoningTrace struct {
	last atomic.Pointer[[32]byte]
}

func (t *ReasoningTrace) Last() *[32]byte {
	if t == nil {
		return nil
	}
	return t.last.Load()
}

func (r ResponseResourceRequest) ObserveReasoning(body io.ReadCloser, owner string) io.ReadCloser {
	return r.ReasoningOrigins.observe(body, owner, r.Streaming, r.ReasoningTrace)
}

// Observe upstream output before protocol conversion. Streaming reads never
// wait for another chunk. Only a single SSE line is retained at a time.
func (o *ReasoningOrigins) Observe(body io.ReadCloser, owner string, stream bool) io.ReadCloser {
	return o.observe(body, owner, stream, nil)
}

func (o *ReasoningOrigins) observe(body io.ReadCloser, owner string, stream bool, trace *ReasoningTrace) io.ReadCloser {
	if o == nil || owner == "" || body == nil {
		return body
	}
	return &originReader{ReadCloser: body, origins: o, owner: owner, stream: stream, trace: trace}
}

type originReader struct {
	io.ReadCloser
	origins *ReasoningOrigins
	trace   *ReasoningTrace
	owner   string
	stream  bool
	buf     []byte
	skip    bool
}

func (b *originReader) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	data := p[:n]
	for len(data) > 0 {
		line, rest, end := data, []byte(nil), false
		if b.stream {
			line, rest, end = bytes.Cut(data, []byte{'\n'})
		}
		if len(b.buf)+len(line) > maxReasoningEvent {
			b.skip = true
		}
		if !b.skip {
			b.buf = append(b.buf, line...)
		}
		if end {
			b.finish()
		}
		data = rest
	}
	if err == io.EOF && len(b.buf) > 0 {
		b.finish()
	}
	return n, err
}

func (b *originReader) finish() {
	data := bytes.TrimSpace(b.buf)
	skip := b.skip
	b.buf, b.skip = b.buf[:0], false
	if skip || !bytes.Contains(data, []byte(`"encrypted_content"`)) {
		return
	}
	var result struct{ Output []reasoningItem }
	if b.stream {
		raw, ok := bytes.CutPrefix(data, []byte("data:"))
		if !ok {
			return
		}
		var event struct {
			Type     string
			Item     reasoningItem
			Response struct{ Output []reasoningItem }
		}
		if json.Unmarshal(raw, &event) != nil {
			return
		}
		switch event.Type {
		case "response.output_item.done":
			result.Output = []reasoningItem{event.Item}
		case "response.completed":
			result = event.Response
		default:
			return
		}
	} else if json.Unmarshal(data, &result) != nil {
		return
	}
	for _, item := range result.Output {
		if item.Type == "reasoning" && item.Encrypted != "" {
			b.origins.matches(b.owner, item.Encrypted, true)
			if b.trace != nil {
				key := sha256.Sum256([]byte(item.Encrypted))
				b.trace.last.Store(&key)
			}
		}
	}
}
