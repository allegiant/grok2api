package gateway

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/domain/audit"
	"github.com/chenyme/grok2api/backend/internal/infra/provider"
)

const verificationTask = "\nVerification (Windows PowerShell; do not use &&):\n1. nvim --headless -u NONE -i NONE -l tests/ui.lua\n2. git diff --check\nReturn the results."
const verificationReport = "**Verification**\n- Mergetool test: pass (no failure text).\n- Config load: pass.\n- git diff --check: pass.\n- Other: not run."

func verificationRequest(instruction string, stream bool) string {
	text, _ := json.Marshal("<user_query>\n" + instruction + "\n</user_query>")
	var b strings.Builder
	fmt.Fprintf(&b, `{"model":"grok-4.7","store":false,"stream":%t,"tools":[{"type":"function","name":"Read"},{"type":"function","name":"Shell"}],"input":[{"role":"user","content":%s}`, stream, text)
	for i := range 9 {
		fmt.Fprintf(&b, `,{"type":"function_call","name":"Read","call_id":"r%d","arguments":"{}"},{"type":"function_call_output","call_id":"r%d","output":"file contents"}`, i, i)
	}
	return b.String() + "]}"
}

func TestVerificationGate(t *testing.T) {
	for _, route := range []string{"Build", "Console"} {
		for _, stream := range []bool{true, false} {
			t.Run(fmt.Sprint(route, stream), func(t *testing.T) {
				claim := strings.Repeat("Reviewed the source.\n", 35) + verificationReport
				msg, _ := json.Marshal(claim)
				wire := agentWire(t, stream, "verify", strings.Replace(continuationText, `"done"`, string(msg), 1), 0)
				if stream {
					wire = feedbackSSE(claim, 0)
				}
				var f qualityAttemptFixture
				var pending uint64
				if route == "Console" {
					var ids []uint64
					f, ids = newStallRetryFixture(t)
					pending = ids[0]
					for _, id := range ids {
						f.adapter.responses[id] = []scriptedBuildResponse{{status: 200, body: wire}}
					}
				} else {
					f = newQualityAttemptFixture(t, scriptedBuildResponse{status: 200, body: wire})
				}
				f.service.ConfigureContinuationCheck("cooldown")
				f.service.UpdateMaxAttempts(1) // Exercise the final rejection with no retry budget.
				if route == "Console" {
					f.service.pool.ranks = inspectionRanks{pending: inspectionFresh}
					f.service.noteContinuation(continuationTarget{provider: account.ProviderConsole, id: pending}, "prev", zeroTool)
				}
				body := verificationRequest(strings.Repeat("Review scope. ", 360)+verificationTask, stream)
				result, err := f.service.CreateResponse(t.Context(), Input{PublicModel: route + "/grok-4.7", ClientKey: f.key, Body: []byte(body), RequestID: "verification", Streaming: stream})
				if result != nil {
					result.Body.Close()
					t.Fatal("unverified success escaped to client")
				}
				var fail *UpstreamFailure
				if !errors.As(err, &fail) || fail.Code != "unverified_test_pass" || fail.HTTPStatus != 422 || strings.Contains(err.Error(), "Mergetool") {
					t.Fatalf("unexpected error %v", err)
				}
				if len(f.adapter.Attempts()) != 1 || len(f.service.continuationCheck.queue) != 1 {
					t.Fatal("unexpected replay or missing independent review")
				}
				rows, _, err := f.audits.List(t.Context(), 0, 10)
				if err != nil || len(rows) != 1 || rows[0].StatusCode != 422 || rows[0].ErrorCode != fail.Code ||
					rows[0].InputTokens != 32200 || rows[0].OutputTokens != 350 || rows[0].CostInUSDTicks != 0 {
					t.Fatalf("wrong blocked response audit: %v %+v", err, rows)
				}
				j := <-f.service.continuationCheck.queue
				if j.signal != unverifiedTestPass || j.target.id != f.adapter.Attempts()[0] {
					t.Fatal("wrong target")
				}
				if route == "Console" && (j.target.id != pending || f.service.pool.stalled[pending].IsZero() ||
					f.service.pool.ranks[pending] != 0 || f.service.waitForConsoleIdle(t.Context(), j, time.Now())) {
					t.Fatal("did not deprioritize the account and expedite the existing review")
				}
				checkEditReview(t, f, j)
			})
		}
	}
}

func TestVerificationGateEvidence(t *testing.T) {
	first := `{"model":"grok-4.7","stream":true,"tools":[{"type":"function","name":"Shell"}],"input":"Run go test ./..."}`
	body := verificationRequest("Run go test ./...", true)
	check := func(exit string) string {
		return strings.TrimSuffix(body, "]}") + `,{"type":"function_call","name":"Shell","arguments":"{\"command\":\"go test ./...\"}","call_id":"test"},{"type":"function_call_output","call_id":"test","output":"exit: ` + exit + `\nresult"}]}`
	}
	pass := "Tests passed."
	missing := string(unverifiedTestPass)
	contradiction := string(contradictedTestPass)
	for _, tc := range []struct{ name, body, text, code string }{
		{"first response", first, pass, missing},
		{"disabled reasoning", strings.Replace(first, `"input"`, `"reasoning":{"effort":"none"},"input"`, 1), pass, missing},
		{"no usage", body, pass, missing},
		{"no test after read", verificationRequest("请修改布局", true), "测试通过。", missing},
		{"only read but claims edit", verificationRequest("请修改布局", true), "我已修改布局。", string(unverifiedWrite)},
		{"no shell", strings.Replace(verificationRequest("请修改布局", true), "Shell", "edit_file", 1), "我已修改布局。", string(unverifiedWrite)},
		{"late unsupported edit", verificationRequest("请修改布局", true), strings.Repeat("notes\n", 900) + "我已修改布局。", string(unverifiedWrite)},
		{"quoted edit", verificationRequest("请修改布局", true), "> 我已修改布局。", ""},
		{"denied edit", verificationRequest("请修改布局", true), "我没有修改布局。", ""},
		{"edit with summary", verificationRequest("请修改布局", true), "我已修改布局。", string(unverifiedWrite)},
		{"split claim with empty final output", verificationRequest("请修改布局", true), "我已修改布局。", string(unverifiedWrite)},
		{"late claim", body, strings.Repeat("notes\n", 1700) + pass, missing},
		{"failed", check("1"), pass, contradiction},
		{"failed table", check("1"), "| Tests | passed |", contradiction},
		{"passed", check("0"), pass, ""},
		{"honest failure", check("1"), "Tests failed.", ""},
		{"mixed", check("1"), "go test: failed\n- git diff --check: pass.", ""},
		{"quoted task", strings.Replace(first, "Run go test ./...", "```text\\nRun go test ./...\\n```", 1), pass, ""},
		{"new request", strings.Replace(first, "Run go test ./...", "Explain how to run go test ./...", 1), pass, ""},
		{"stored", strings.Replace(body, `"store":false`, `"store":true`, 1), pass, ""},
		{"missing tool pair", strings.Replace(body, `"call_id":"r3"`, `"call_id":"unknown"`, 1), pass, ""},
		{"unknown command", strings.Replace(check("0"), "go test ./...\\", "custom script\\", 1), pass, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			msg, _ := json.Marshal(tc.text)
			wire := continuationSSE("r", strings.Replace(continuationText, `"done"`, string(msg), 1), 13)
			if tc.name == "no usage" {
				wire = strings.Replace(wire, `"usage":{"input_tokens":32200,"output_tokens":350,"output_tokens_details":{"reasoning_tokens":13}},`, "", 1)
			}
			if tc.name == "late claim" || tc.name == "edit with summary" {
				wire = referenceDelta + feedbackSSE(tc.text, 17)
			}
			if tc.name == "split claim with empty final output" {
				wire = "data: {\"type\":\"response.output_text.delta\",\"delta\":\"我已修\"}\n\n" +
					"data: {\"type\":\"response.output_text.delta\",\"delta\":\"改布局。\"}\n\n" + continuationSSE("r", "", 11)
			}
			f := newQualityAttemptFixture(t, scriptedBuildResponse{status: 200, body: wire})
			f.service.ConfigureContinuationCheck("cooldown")
			res, err := f.service.CreateResponse(t.Context(), Input{RequestID: "evidence", PublicModel: "grok-4.7", ClientKey: f.key, Streaming: true, Body: []byte(tc.body)})
			if res != nil {
				defer res.Body.Close()
			}
			if tc.code != "" {
				var fail *UpstreamFailure
				if res != nil || !errors.As(err, &fail) || fail.Code != tc.code || fail.HTTPStatus != 422 || len(f.adapter.Attempts()) != 1 {
					t.Fatalf("expected %s, got %v", tc.code, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			data, err := io.ReadAll(res.Body)
			res.Finalize(Usage{Reported: true, InputTokens: 32200, OutputTokens: 350, ReasoningTokens: 13}, "r", "")
			if err != nil || string(data) != wire {
				t.Fatalf("changed wire: %v", err)
			}
		})
	}
}

func TestVerificationGatePassThrough(t *testing.T) {
	body := verificationRequest(verificationTask, true)
	for _, tc := range []struct{ name, reply string }{
		{"no execution", "尚未执行测试。需要你确认下一步。"},
		{"negative", "**Verification**\n- Test: not run.\n- git diff --check: failed."},
		{"example", "Example:\n```text\n" + verificationReport + "\n```"},
		{"quote", "> Tests: passed"},
		{"previous", "之前测试通过。这一轮没有运行。"},
		{"request for permission", "Can I run the tests?"},
		{"status", "代码已检查，无法执行测试。"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wire := feedbackSSE(tc.reply, 0)
			f := newQualityAttemptFixture(t, scriptedBuildResponse{status: 200, body: wire})
			f.service.ConfigureContinuationCheck("cooldown")
			res, err := f.service.CreateResponse(t.Context(), Input{RequestID: "pass", ClientKey: f.key, PublicModel: "grok-4.7", Streaming: true, Body: []byte(body)})
			if err != nil {
				t.Fatal(err)
			}
			data, err := io.ReadAll(res.Body)
			res.Finalize(Usage{Reported: true, InputTokens: 32200, OutputTokens: 350}, "r", "")
			res.Body.Close()
			if err != nil || string(data) != wire || len(f.adapter.Attempts()) != 1 || len(f.service.continuationCheck.queue) != 0 {
				t.Fatalf("incorrect interception or review: %v", err)
			}
		})
	}
}

func TestVerificationGateLiveTool(t *testing.T) {
	// The client must receive even a partial argument before the upstream
	// writes the rest, including any preceding summary, exactly once.
	start := referenceDelta + `data: {"type":"response.output_item.added","output_index":1,"item":{"id":"t","type":"function_call","call_id":"test","name":"Shell","arguments":"","status":"in_progress"}}

data: {"type":"response.function_call_arguments.delta","item_id":"t","delta":"{\"command\":\"go"}

`
	end := `data: {"type":"response.function_call_arguments.delta","item_id":"t","delta":" test ./...\"}"}

` + continuationSSE("r", `{"type":"function_call","name":"Shell","arguments":"{\"command\":\"go test ./...\"}","call_id":"test"}`, 12)
	r, w := io.Pipe()
	defer r.Close()
	defer w.Close()
	a := &agentInspection{ctx: t.Context(), stream: true, verify: true, sample: continuationSample{evidence: missingCheck}}
	ready := make(chan io.ReadCloser, 1)
	go func() { ready <- a.wrap(r) }()
	go func() { _, _ = io.WriteString(w, start) }()
	select {
	case out := <-ready:
		defer out.Close()
		prefix := make([]byte, len(start))
		if _, err := io.ReadFull(out, prefix); err != nil || string(prefix) != start {
			t.Fatalf("lost prefix: %v", err)
		}
		go func() { _, _ = io.WriteString(w, end); w.Close() }()
		data, err := io.ReadAll(out)
		if err != nil || string(data) != end || a.blocked != "" || a.missed {
			t.Fatalf("changed tool output: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("waited for terminal event before delivering the tool")
	}
}

func TestVerificationGateRepeatedReads(t *testing.T) {
	// No success wording at all. The combination of independent reads,
	// a missing required command and zero reasoning triggers review only.
	history := strings.ReplaceAll(verificationRequest(verificationTask, true), `"arguments":"{}"`, `"arguments":"{\"file_path\":\"src/a\"}"`)
	history = strings.ReplaceAll(history, "file contents", strings.Repeat("file content ", 25))
	distinct := history
	for i := range 9 {
		distinct = strings.Replace(distinct, "src/a", fmt.Sprintf("src/%d", i), 1)
	}
	for _, tc := range []struct {
		name, body string
		reason     int
		review     bool
	}{
		{"same", history, 0, true},
		{"reasoning", history, 20, false},
		{"different files", distinct, 0, false},
		{"not requested", strings.ReplaceAll(history, "Verification (", "Background ("), 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wire := feedbackSSE(strings.Repeat("分析报告。", 65), tc.reason)
			f, ids := newStallRetryFixture(t)
			f.service.pool.ranks = inspectionRanks{ids[0]: inspectionFresh}
			f.adapter.responses[ids[0]] = []scriptedBuildResponse{{status: 200, body: wire}}
			res, err := f.service.CreateResponse(t.Context(), Input{ClientKey: f.key, RequestID: "reads", PublicModel: "Console/grok-4.7", Streaming: true, Body: []byte(tc.body)})
			if err != nil {
				t.Fatal(err)
			}
			out, err := io.ReadAll(res.Body)
			res.Finalize(Usage{Reported: true, InputTokens: 32200, OutputTokens: 350, ReasoningTokens: int64(tc.reason)}, "r", "")
			res.Body.Close()
			if err != nil || string(out) != wire || len(f.adapter.Attempts()) != 1 {
				t.Fatal("changed delivery")
			}
			q := f.service.continuationCheck.queue
			if (len(q) == 1) != tc.review || (!f.service.pool.stalled[ids[0]].IsZero()) != tc.review {
				t.Fatalf("review mismatch: queue=%d", len(q))
			}
			if tc.review && (<-q).signal != repeatedReadStop {
				t.Fatal("wrong review reason")
			}
		})
	}
}

func TestVerificationGateCompat(t *testing.T) {
	for _, op := range []audit.Operation{audit.OperationChat, audit.OperationMessages} {
		body := strings.ReplaceAll(agentInput(op, verificationTask), "lookup", "Read")
		history := `,{"role":"assistant","tool_calls":[{"id":"c","type":"function","function":{"name":"Read","arguments":"{}"}}]},{"role":"tool","tool_call_id":"c","content":"file"}`
		if op == audit.OperationMessages {
			history = `,{"role":"assistant","content":[{"type":"tool_use","id":"c","name":"Read","input":{}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"c","content":"file"}]}`
		}
		body = strings.Replace(body, `],"tools"`, history+`],"tools"`, 1)
		f := newQualityAttemptFixture(t, scriptedBuildResponse{status: 200, body: feedbackSSE(verificationReport, 14)})
		f.service.providers = provider.NewRegistry(&agentProtocolAdapter{scriptedBuildAdapter: f.adapter})
		f.service.ConfigureContinuationCheck("cooldown")
		invoke := f.service.CreateChatCompletion
		if op == audit.OperationMessages {
			invoke = f.service.CreateMessage
		}
		res, err := invoke(t.Context(), Input{RequestID: "compat", ClientKey: f.key, PublicModel: "grok-4.7", Streaming: true, Body: []byte(body)})
		if res != nil {
			res.Body.Close()
			t.Fatalf("%s leaked report", op)
		}
		var fail *UpstreamFailure
		if !errors.As(err, &fail) || fail.Code != "unverified_test_pass" {
			t.Fatalf("wrong error: %v", err)
		}
	}
}
