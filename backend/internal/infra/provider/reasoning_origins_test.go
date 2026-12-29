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
				wantRemoved, wantSummaries := 3, 1
				if tc.want == "" {
					wantRemoved = 4
				}
				if tc.want == "alpha" {
					wantSummaries = 0 // Still in its original item, not converted to text.
				}
				var entry struct {
					Removed   int `json:"removed"`
					Summaries int `json:"summaries_kept"`
				}
				if json.Unmarshal(logs.Bytes(), &entry) != nil || entry.Removed != wantRemoved || entry.Summaries != wantSummaries ||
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
				if len(env.Input) < 5 {
					t.Fatal("lost input")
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
				if owner != tc.want || !bytes.Contains(got, []byte("note")) || last[0]["content"] != "hello" || last[1]["call_id"] != "c" || last[1]["arguments"] != "{}" || last[2]["call_id"] != "c" || last[2]["output"] != "done" || last[3]["encrypted_content"] != "keep" {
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
