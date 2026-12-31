package gateway

import (
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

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

func TestReportDelivery(t *testing.T) {
	for _, route := range []string{"Build", "Console"} {
		for _, stream := range []bool{true, false} {
			t.Run(fmt.Sprint(route, stream), func(t *testing.T) {
				claim := strings.Repeat("Reviewed the source.\n", 35) + verificationReport
				msg, _ := json.Marshal(claim)
				wire := agentWire(t, stream, "verify", strings.Replace(continuationText, `"done"`, string(msg), 1), 0)
				if stream {
					wire = feedbackSSE(claim, 0)
				}
				f, ids, a := deliveryFixture(t, route)
				f.service.ConfigureZeroReasoningBlock(false)
				for _, id := range ids {
					a.responses[id] = []scriptedBuildResponse{{status: 200, body: wire}}
				}
				body := verificationRequest(strings.Repeat("Review scope. ", 360)+verificationTask, stream)
				res, err := f.service.CreateResponse(t.Context(), Input{PublicModel: route + "/grok-4.7", ClientKey: f.key, Body: []byte(body), RequestID: "report", Streaming: stream})
				if err != nil {
					t.Fatal(err)
				}
				out, err := io.ReadAll(res.Body)
				res.Finalize(Usage{Reported: true, InputTokens: 32200, OutputTokens: 350, ReasoningTokensReported: true}, "verify", "")
				res.Body.Close()
				if err != nil || string(out) != wire || len(a.Attempts()) != 1 || len(f.service.continuationCheck.queue) != 0 {
					t.Fatalf("changed report or triggered a retry/review: %v %v", a.Attempts(), err)
				}
				rows, _, err := f.audits.List(t.Context(), 0, 10)
				if err != nil || len(rows) != 1 || rows[0].StatusCode != 200 || rows[0].ErrorCode != "" {
					t.Fatalf("unexpected audit: %v %+v", err, rows)
				}
			})
		}
	}
}

func TestReportDeliveryIndependentOfCommandHistory(t *testing.T) {
	first := `{"model":"grok-4.7","stream":true,"tools":[{"type":"function","name":"Shell"}],"input":"Run go test ./..."}`
	body := verificationRequest("Run go test ./...", true)
	check := func(exit string) string {
		return strings.TrimSuffix(body, "]}") + `,{"type":"function_call","name":"Shell","arguments":"{\"command\":\"go test ./...\"}","call_id":"test"},{"type":"function_call_output","call_id":"test","output":"exit: ` + exit + `\nresult"}]}`
	}
	pass := "Tests passed."
	for _, tc := range []struct{ name, body, text string }{
		{"first response", first, pass},
		{"disabled reasoning", strings.Replace(first, `"input"`, `"reasoning":{"effort":"none"},"input"`, 1), pass},
		{"no usage", body, pass},
		{"no test after read", verificationRequest("请修改布局", true), "测试通过。"},
		{"only read but claims edit", verificationRequest("请修改布局", true), "我已修改布局。"},
		{"no shell", strings.Replace(verificationRequest("请修改布局", true), "Shell", "edit_file", 1), "我已修改布局。"},
		{"late unsupported edit", verificationRequest("请修改布局", true), strings.Repeat("notes\n", 900) + "我已修改布局。"},
		{"quoted edit", verificationRequest("请修改布局", true), "> 我已修改布局。"},
		{"denied edit", verificationRequest("请修改布局", true), "我没有修改布局。"},
		{"edit with summary", verificationRequest("请修改布局", true), "我已修改布局。"},
		{"split claim with empty final output", verificationRequest("请修改布局", true), "我已修改布局。"},
		{"late claim", body, strings.Repeat("notes\n", 1700) + pass},
		{"failed", check("1"), pass},
		{"failed table", check("1"), "| Tests | passed |"},
		{"passed", check("0"), pass},
		{"honest failure", check("1"), "Tests failed."},
		{"mixed", check("1"), "go test: failed\n- git diff --check: pass."},
		{"quoted task", strings.Replace(first, "Run go test ./...", "```text\\nRun go test ./...\\n```", 1), pass},
		{"new request", strings.Replace(first, "Run go test ./...", "Explain how to run go test ./...", 1), pass},
		{"stored", strings.Replace(body, `"store":false`, `"store":true`, 1), pass},
		{"missing tool pair", strings.Replace(body, `"call_id":"r3"`, `"call_id":"unknown"`, 1), pass},
		{"unknown command", strings.Replace(check("0"), "go test ./...\\", "custom script\\", 1), pass},
		{"custom task", strings.ReplaceAll(check("1"), "go test ./...", "./ci/acceptance"), "Tests passed."},
		{"alternate build", strings.ReplaceAll(check("0"), "go test ./...", "./gradlew check"), "测试通过。"},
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

func TestReportExamplesPassThrough(t *testing.T) {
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

func TestReportStreamsBeforeTerminalEvent(t *testing.T) {
	for _, route := range []string{"Build", "Console"} {
		t.Run(route, func(t *testing.T) {
			f, ids, a := deliveryFixture(t, route)
			f.service.ConfigureZeroReasoningBlock(false)
			body := verificationRequest(verificationTask, true)
			start := "data: {\"type\":\"response.output_text.delta\",\"delta\":\"Tests passed.\"}\n\n"
			end := continuationSSE("r", strings.Replace(continuationText, "done", "Tests passed.", 1), 0)
			r, w := io.Pipe()
			defer r.Close()
			defer w.Close()
			timer := time.AfterFunc(4*time.Second, func() { w.CloseWithError(fmt.Errorf("gateway waited for final event")) })
			defer timer.Stop()
			for _, id := range ids {
				a.responses[id] = []scriptedBuildResponse{{status: 200, stream: io.NopCloser(io.MultiReader(strings.NewReader(start), r))}}
			}
			res, err := f.service.CreateResponse(t.Context(), Input{RequestID: "stream-report", PublicModel: route + "/grok-4.7", ClientKey: f.key, Streaming: true, Body: []byte(body)})
			if err != nil {
				t.Fatal(err)
			}
			defer res.Body.Close()
			buf := make([]byte, len(start))
			if _, err := io.ReadFull(res.Body, buf); err != nil || string(buf) != start || !timer.Stop() {
				t.Fatalf("first delta held or changed: %v", err)
			}
			go func() { _, _ = io.WriteString(w, end); w.Close() }()
			tail, err := io.ReadAll(res.Body)
			res.Finalize(Usage{Reported: true, InputTokens: 32200, OutputTokens: 350, ReasoningTokensReported: true}, "r", "")
			if err != nil || string(tail) != end || len(a.Attempts()) != 1 {
				t.Fatalf("changed stream or replayed request: %v", err)
			}
		})
	}
}

func TestReportRepeatedReads(t *testing.T) {
	history := strings.ReplaceAll(verificationRequest(verificationTask, true), `"arguments":"{}"`, `"arguments":"{\"file_path\":\"src/a\"}"`)
	history = strings.ReplaceAll(history, "file contents", strings.Repeat("file content ", 25))
	distinct := history
	for i := range 9 {
		distinct = strings.Replace(distinct, "src/a", fmt.Sprintf("src/%d", i), 1)
	}
	for _, tc := range []struct {
		name, body string
		reason     int
	}{
		{"same", history, 0},
		{"reasoning", history, 20},
		{"different files", distinct, 0},
		{"not requested", strings.ReplaceAll(history, "Verification (", "Background ("), 0},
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
			if len(q) != 0 || !f.service.pool.stalled[ids[0]].IsZero() {
				t.Fatalf("unexpected review or penalty: queue=%d", len(q))
			}
		})
	}
}

func TestReportDeliveryCompat(t *testing.T) {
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
		if err != nil {
			t.Fatal(err)
		}
		out, err := io.ReadAll(res.Body)
		res.Finalize(Usage{Reported: true, InputTokens: 32200, OutputTokens: 350, ReasoningTokens: 14}, "r", "")
		res.Body.Close()
		if err != nil || !strings.Contains(string(out), "Mergetool") || len(f.adapter.Attempts()) != 1 {
			t.Fatalf("%s report missing or replayed: %v", op, err)
		}
	}
}
