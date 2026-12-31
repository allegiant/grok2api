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

func TestReplayRetiresOnlyReusedCallWithoutProof(t *testing.T) {
	r := New(memory.NewReasoningReplayStore(16), Config{Enabled: true}, nil)
	for i, id := range []string{"keep", "reuse"} {
		r.StoreFromCompleted(t.Context(), "grok-4.7", "same", []byte(`{"output":[{"type":"reasoning","encrypted_content":"`+validEncrypted(byte(i+1))+`"},{"type":"function_call","call_id":"`+id+`","name":"old","arguments":"{}"}]}`))
	}
	r.StoreFromCompleted(t.Context(), "grok-4.7", "same", []byte(`{"output":[{"type":"function_call","call_id":"toolu_reuse","name":"other","arguments":"{}"}]}`))
	for _, id := range []string{"reuse", "keep"} {
		body := []byte(`{"input":[{"type":"function_call_output","call_id":"` + id + `","output":"done"}]}`)
		got, d := r.ApplyWithDiagnostics(t.Context(), "grok-4.7", "same", body)
		if id == "reuse" && !bytes.Equal(got, body) || id == "keep" && d.InjectedItems != 2 {
			t.Errorf("wrong replay for %s: %+v", id, d)
		}
	}
}

func TestReplaySkipsUnfinishedEnvelopes(t *testing.T) {
	for _, status := range []string{`"status":"incomplete"`, `"status":"failed"`, `"error":{"code":"stalled"}`} {
		r := New(memory.NewReasoningReplayStore(16), Config{Enabled: true}, nil)
		r.StoreFromCompleted(t.Context(), "grok-4.7", "same", []byte(`{"response":{`+status+`,"output":[{"type":"reasoning","encrypted_content":"`+validEncrypted(1)+`"},{"type":"function_call","call_id":"id","name":"lookup","arguments":"{}"}]}}`))
		_, d := r.ApplyWithDiagnostics(t.Context(), "grok-4.7", "same", []byte(`{"input":[{"type":"function_call_output","call_id":"id","output":"done"}]}`))
		if d.CachedItems != 0 {
			t.Errorf("unfinished envelope stored: %s", status)
		}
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
		{"same ID different function", call, `{"type":"function_call","call_id":"next","name":"write","arguments":"{}"}`},
		{"same ID different arguments", call, `{"type":"function_call","call_id":"toolu_next","name":"lookup","arguments":"{\"row\":2}"}`},
		{"same ID different tool kind", call, `{"type":"custom_tool_call_output","call_id":"next","output":"done"}`},
		{"same ID different custom input", `{"type":"custom_tool_call","call_id":"next","name":"patch","input":"a"}`,
			`{"type":"custom_tool_call","call_id":"next","name":"patch","input":"b"}`},
		{"custom tool history", message, `{"type":"custom_tool_call","call_id":"prior","name":"search","input":"q"}`},
		{"custom tool result", call, `{"type":"custom_tool_call_output","call_id":"prior","output":"done"}`},
		{"unrelated assistant", call, `{"role":"assistant","content":"other answer"}`},
		{"ambiguous assistant text", message, message + `,{"role":"user","content":"next"},` + message},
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

func TestReplayChecksEveryParallelCall(t *testing.T) {
	const first = `{"type":"function_call","call_id":"a","name":"read","arguments":"{}"}`
	const second = `{"type":"function_call","call_id":"b","name":"lookup","arguments":"{\"id\":9007199254740993,\"row\":2.0}"}`
	group := [][]byte{[]byte(`{"type":"reasoning","encrypted_content":"` + validEncrypted(1) + `"}`), []byte(first), []byte(second)}
	for _, tc := range []struct {
		id   string
		want int
	}{
		{"9007199254740993", 1},
		{"9007199254740992", 0},
	} {
		body := []byte(`{"input":[` + first + `,{"type":"function_call","call_id":"b","name":"lookup","arguments":"{ \"row\": 2, \"id\": ` + tc.id + `}"}]}`)
		got, injected, _ := applyReplayItemsToBody(body, group, true)
		if injected != tc.want || (tc.want == 0 && !bytes.Equal(got, body)) {
			t.Fatalf("id %s: injected %d, want %d", tc.id, injected, tc.want)
		}
	}
}

func TestReplayDoesNotStackDifferentReasoningOnClientHistory(t *testing.T) {
	const (
		call    = `{"type":"function_call","call_id":"same","name":"lookup","arguments":"{}"}`
		message = `{"type":"message","role":"assistant","content":[{"type":"output_text","text":"checking"}]}`
	)
	for _, anchor := range []string{call, message, message + "," + call} {
		replay := New(memory.NewReasoningReplayStore(16), Config{Enabled: true}, nil)
		replay.StoreFromCompleted(t.Context(), "grok-4.7", "client", []byte(`{"output":[
			{"type":"reasoning","encrypted_content":"`+validEncrypted(1)+`"},`+anchor+`]}`))
		body := []byte(`{"input":[{"type":"reasoning","encrypted_content":"` + validEncrypted(2) + `"},` + anchor + `]}`)
		got, d := replay.ApplyWithDiagnostics(t.Context(), "grok-4.7", "client", body)
		if !bytes.Equal(got, body) || d.InjectedItems != 0 || d.CachedGroups != 1 {
			t.Errorf("stacked cached reasoning on %s: %+v", anchor, d)
		}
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
