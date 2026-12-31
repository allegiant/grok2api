package provider

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
)

func TestReasoningOriginBoundaries(t *testing.T) {
	a := account.Credential{ID: 1, TeamID: "a"}
	same := account.Credential{ID: 2, TeamID: "a"}
	b := account.Credential{ID: 3, TeamID: "b"}
	plain := account.Credential{ID: 4}
	if ReasoningOwner(a, "build") != ReasoningOwner(same, "build") || ReasoningOwner(a, "build") == ReasoningOwner(a, "xai") ||
		ReasoningOwner(plain, "build") == ReasoningOwner(account.Credential{ID: 5}, "build") || ReasoningOwner(account.Credential{}, "build") != "" {
		t.Fatal("invalid ownership boundary")
	}
	for _, plane := range []string{"build", "console"} {
		t.Run(plane, func(t *testing.T) {
			req := ResponseResourceRequest{ReasoningOrigins: &ReasoningOrigins{}}
			read := func(c account.Credential, s string, stream bool) {
				t.Helper()
				reader := req.ReasoningOrigins.Observe(io.NopCloser(iotest.OneByteReader(strings.NewReader(s))), ReasoningOwner(c, plane), stream)
				got, err := io.ReadAll(reader)
				if err != nil || string(got) != s || reader.Close() != nil {
					t.Fatal("response changed")
				}
			}
			read(a, `{"output":[{"type":"reasoning","encrypted_content":"alpha"}]}`, false)
			read(b, "data: "+`{"type":"response.completed","response":{"output":[{"type":"reasoning","encrypted_content":"beta"}]}}`+"\r\n\r\n", true)
			read(plain, "data: "+`{"type":"response.output_item.done","item":{"type":"reasoning","encrypted_content":"gamma"}}`+"\n", true)
			body := []byte(`{"input":[{"type":"reasoning","encrypted_content":"alpha","summary":[{"text":"note"}]},{"type":"reasoning","encrypted_content":"beta"},{"type":"reasoning","encrypted_content":"gamma"},{"type":"reasoning","encrypted_content":"foreign","summary":"bad"},{"type":"message","role":"user","content":"hello"},{"type":"function_call","call_id":"c","arguments":"{}","name":"test"},{"type":"function_call_output","call_id":"c","output":"done"},{"type":"compaction","encrypted_content":"keep"}],"meta":9007199254740993}`)
			for _, tc := range []struct {
				c    account.Credential
				want string
			}{{a, "alpha"}, {same, "alpha"}, {b, "beta"}, {plain, "gamma"}, {account.Credential{ID: 7}, ""}} {
				var logs bytes.Buffer
				got := req.FilterReasoningHistory(body, ReasoningOwner(tc.c, plane), slog.New(slog.NewJSONHandler(&logs, nil)))
				wantRemoved, wantSkipped := 3, 1
				if tc.want == "" {
					wantRemoved = 4
				}
				if tc.want == "alpha" {
					wantSkipped = 0 // Still in its original item, not converted to text.
				}
				var entry struct {
					Removed   int `json:"removed"`
					Summaries int `json:"summaries_kept"`
					Skipped   int `json:"tool_summaries_skipped"`
				}
				if json.Unmarshal(logs.Bytes(), &entry) != nil || entry.Removed != wantRemoved || entry.Summaries != 0 || entry.Skipped != wantSkipped ||
					strings.Contains(logs.String(), "alpha") || strings.Contains(logs.String(), "note") {
					t.Fatalf("unexpected filtering diagnostic: %s", logs.String())
				}
				var env struct {
					Input []map[string]any
					Meta  int64
				}
				if err := json.Unmarshal(got, &env); err != nil || env.Meta != 9007199254740993 {
					t.Fatal("invalid output")
				}
				var owner string
				wantItems := 4
				if tc.want != "" {
					wantItems++
				}
				if len(env.Input) != wantItems {
					t.Fatalf("got %d input items, want %d", len(env.Input), wantItems)
				}
				for _, it := range env.Input {
					if it["type"] == "reasoning" {
						if owner != "" {
							t.Fatal("retained foreign reasoning")
						}
						owner, _ = it["encrypted_content"].(string)
					}
				}
				last := env.Input[len(env.Input)-4:]
				if owner != tc.want || bytes.Contains(got, []byte("note")) != (tc.want == "alpha") || last[0]["content"] != "hello" || last[1]["call_id"] != "c" || last[1]["arguments"] != "{}" || last[2]["call_id"] != "c" || last[2]["output"] != "done" || last[3]["encrypted_content"] != "keep" {
					t.Fatalf("unexpected history %s", got)
				}
			}
			known := []byte(`{"input": [ {"type":"reasoning","encrypted_content":"alpha"} ]}`)
			if !bytes.Equal(req.FilterReasoningHistory(known, ReasoningOwner(a, plane), nil), known) {
				t.Fatal("rewrote matching input")
			}
			if bytes.Contains(req.FilterReasoningHistory(known, ReasoningOwner(a, "xai"), nil), []byte("alpha")) {
				t.Fatal("changed plane retained opaque item")
			}
		})
	}
}

func TestUnverifiedSummaryBeforeToolResult(t *testing.T) {
	meta := &NormalizedRequestMetadata{}
	req := ResponseResourceRequest{ReasoningOrigins: &ReasoningOrigins{}, NormalizedMetadata: meta}
	plan := strings.Repeat("旧计划", 1700)
	old := `{"type":"reasoning","encrypted_content":"old","summary":[{"type":"summary_text","text":"` + plan + `"}]}`
	const recent = `{"type":"reasoning","encrypted_content":"latest","summary":[{"type":"summary_text","text":"unfinished work"}]}`
	const assistant = `{"type":"message","role":"assistant","content":"real response"}`
	const user = `{"type":"message","role":"user","content":"继续"}`
	for _, kind := range []string{"function_call", "custom_tool_call"} {
		t.Run(kind, func(t *testing.T) {
			call := `{"type":"` + kind + `","call_id":"c","name":"check","arguments":"{}"}`
			if kind == "custom_tool_call" {
				call = `{"type":"custom_tool_call","call_id":"c","name":"check","input":"test"}`
			}
			result := `{"type":"` + kind + `_output","call_id":"c","output":"error"}`
			history := []string{user}
			for i := 0; i < 14; i++ {
				history = append(history, old)
			}
			history = append(history, assistant, call, result, recent, user)
			body := []byte(`{"input":[` + strings.Join(history, ",") + `]}`)
			var logs bytes.Buffer
			got := req.FilterReasoningHistory(body, "console:team:b", slog.New(slog.NewJSONHandler(&logs, nil)))
			if meta.FilteredReasoning != 15 || meta.FilteredToolReasoning != 14 {
				t.Fatalf("lost reasoning counts: %+v", meta)
			}
			var parsed struct{ Input []json.RawMessage }
			if err := json.Unmarshal(got, &parsed); err != nil || len(parsed.Input) != 6 ||
				string(parsed.Input[0]) != user || string(parsed.Input[1]) != assistant ||
				string(parsed.Input[2]) != call || string(parsed.Input[3]) != result ||
				!bytes.Contains(parsed.Input[4], []byte("unfinished work")) || string(parsed.Input[5]) != user ||
				bytes.Contains(got, []byte("encrypted_content")) || bytes.Contains(got, []byte("旧计划")) {
				t.Fatalf("unexpected handoff: %d items, %d bytes", len(parsed.Input), len(got))
			}
			var diag struct {
				Skipped int `json:"tool_summaries_skipped"`
				Bytes   int `json:"tool_summary_bytes_skipped"`
				Kept    int `json:"summaries_kept"`
			}
			if json.Unmarshal(logs.Bytes(), &diag) != nil || diag.Skipped != 14 || diag.Bytes != 14*len(plan) || diag.Kept != 1 {
				t.Fatalf("unexpected diagnostic: %s", logs.String())
			}
		})
	}
	// Text or nested data resembling an output must not affect non-tool history.
	ordinary := []byte(`{"input":[` + old + `,{"role":"user","content":"function_call_output","metadata":{"type":"function_call_output","call_id":"c"}}]}`)
	got := req.FilterReasoningHistory(ordinary, "build:team:a", nil)
	if meta.FilteredReasoning != 1 || meta.FilteredToolReasoning != 0 {
		t.Fatalf("ordinary chat inherited tool count: %+v", meta)
	}
	req.FilterReasoningHistory([]byte(`{"input":"hello"}`), "build:team:b", nil)
	if meta.FilteredReasoning != 0 || meta.FilteredToolReasoning != 0 {
		t.Fatalf("later attempt inherited lost history: %+v", meta)
	}
	if !bytes.Contains(got, []byte(plan)) || bytes.Contains(got, []byte("encrypted_content")) {
		t.Fatal("lost readable summary outside tool history or retained opaque reasoning")
	}
}
