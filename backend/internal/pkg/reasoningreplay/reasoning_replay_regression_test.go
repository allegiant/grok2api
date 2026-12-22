package reasoningreplay

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/chenyme/grok2api/backend/internal/infra/runtime/memory"
)

func TestStoreSkipsZeroReasoningToolDecision(t *testing.T) {
	replay := New(memory.NewReasoningReplayStore(16), Config{Enabled: true, TTL: time.Hour}, nil)
	replay.StoreFromCompleted(context.Background(), "grok-4.7", "zero-tool", []byte(`{"output":[{"type":"function_call","call_id":"bad_call","name":"lookup","arguments":"{}"}]}`))

	_, diagnostics := replay.ApplyWithDiagnostics(context.Background(), "grok-4.7", "zero-tool", []byte(`{"input":[{"type":"message","role":"user","content":"next"}]}`))
	if diagnostics.CacheHit || diagnostics.CachedItems != 0 || diagnostics.Reason != "not_found" {
		t.Fatalf("zero-reasoning tool decision was cached: %+v", diagnostics)
	}
}

func TestReplaySkipsUnmatchedHistory(t *testing.T) {
	const (
		call    = `{"type":"function_call","call_id":"next","name":"lookup","arguments":"{}"}`
		message = `{"type":"message","role":"assistant","content":[{"type":"output_text","text":"cached answer"}]}`
		history = `{"type":"function_call","call_id":"prior","name":"lookup","arguments":"{}"},
			{"type":"function_call_output","call_id":"prior","output":"done"}`
	)
	for _, tc := range []struct {
		name, cached, input string
	}{
		{"repeated request after tool call", call, history},
		{"repeated request after text", message, history},
		{"different result ID", call, `{"type":"function_call_output","call_id":"prior","output":"done"}`},
		{"custom tool history", message, `{"type":"custom_tool_call","call_id":"prior","name":"search","input":"q"}`},
		{"custom tool result", call, `{"type":"custom_tool_call_output","call_id":"prior","output":"done"}`},
		{"unrelated assistant", call, `{"role":"assistant","content":"other answer"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			replay := New(memory.NewReasoningReplayStore(16), Config{Enabled: true}, nil)
			replay.StoreFromCompleted(t.Context(), "grok-4.7", "repeat", []byte(`{"output":[
				{"type":"reasoning","encrypted_content":"`+validEncrypted(1)+`"},`+tc.cached+`]}`))
			body := []byte(`{"input":[{"role":"user","content":"lookup"},` + tc.input + `]}`)
			got, d := replay.ApplyWithDiagnostics(t.Context(), "grok-4.7", "repeat", body)
			if !bytes.Equal(got, body) || d.CachedGroups != 1 || d.CachedItems != 2 || d.CacheHit || d.InjectedItems != 0 || d.Reason != "filtered" {
				t.Fatalf("unmatched replay changed request or diagnostics: %+v", d)
			}
		})
	}
}

func TestReplayKeepsMatchingToolHistoryAcrossTurns(t *testing.T) {
	replay := New(memory.NewReasoningReplayStore(16), Config{Enabled: true}, nil)
	const tool = `{"type":"function_call","call_id":"match","name":"lookup","arguments":"{}"}`
	enc := validEncrypted(1)
	replay.StoreFromCompleted(t.Context(), "grok-4.7", "history", []byte(`{"output":[
		{"type":"reasoning","encrypted_content":"`+enc+`"},`+tool+`]}`))
	body := []byte(`{"input":[{"role":"user","content":"lookup"},` + tool + `,
		{"type":"function_call_output","call_id":"match","output":"done"}]}`)
	for groups := 1; groups <= 2; groups++ {
		if groups == 2 {
			replay.StoreFromCompleted(t.Context(), "grok-4.7", "history", []byte(`{"output":[
				{"type":"reasoning","encrypted_content":"`+validEncrypted(2)+`"},
				{"type":"message","role":"assistant","content":[{"type":"output_text","text":"later answer"}]}]}`))
		}
		got, d := replay.ApplyWithDiagnostics(t.Context(), "grok-4.7", "history", body)
		if d.CachedGroups != groups || !d.CacheHit || d.InjectedItems != 1 {
			t.Fatalf("wrong replay for %d groups: %+v", groups, d)
		}
		var result struct {
			Input []map[string]any `json:"input"`
		}
		if err := json.Unmarshal(got, &result); err != nil {
			t.Fatal(err)
		}
		items := result.Input
		if len(items) != 4 || items[0]["role"] != "user" || items[1]["encrypted_content"] != enc ||
			items[2]["type"] != "function_call" || items[3]["type"] != "function_call_output" {
			t.Fatalf("misplaced reasoning for %d groups", groups)
		}
		again, d := replay.ApplyWithDiagnostics(t.Context(), "grok-4.7", "history", got)
		if !bytes.Equal(got, again) || d.CacheHit || d.InjectedItems != 0 {
			t.Fatalf("replayed an existing item: %+v", d)
		}
	}
}
