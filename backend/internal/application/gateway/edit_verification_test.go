package gateway

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/domain/audit"
	"github.com/chenyme/grok2api/backend/internal/domain/clientkey"
)

func editedTurn() string {
	history := strings.TrimSuffix(toolHandoffBody(701), "]}")
	history = strings.Replace(history, `"tools":[`, `"tools":[{"type":"function","name":"StrReplace"},`, 1)
	// A retired tool in the distant past prevents relying on complete replay.
	history = strings.Replace(history, `"name":"lookup","call_id":"id0"`, `"name":"old_lookup","call_id":"id0"`, 1)
	var b strings.Builder
	b.WriteString(history)
	b.WriteString(`,{"role":"assistant","content":"Done."},{"role":"user","content":"还是有大问题"},{"type":"reasoning"},{"role":"assistant","content":"正在修改。"}`)
	for i := range 7 {
		fmt.Fprintf(&b, `,{"type":"function_call","name":"StrReplace","call_id":"e%d","arguments":"{}"}`, i)
	}
	for i := range 7 {
		fmt.Fprintf(&b, `,{"type":"function_call_output","call_id":"e%d","output":"The file panel.lua has been updated successfully."}`, i)
	}
	return b.String() + "]}"
}

const layoutTestClaim = "```\nClose   Accept and Finish   Resolve Manually\n```\n\n左右键直接跳过。测试通过。\n\n请重启编辑器。"

func TestEditVerificationMonitor(t *testing.T) {
	claim := strings.Repeat("布局说明。", 45) + "\n" + layoutTestClaim
	wire := strings.NewReplacer(`"input_tokens":32200`, `"input_tokens":246717,"input_tokens_details":{"cached_tokens":128}`,
		`"output_tokens":350`, `"output_tokens":91`).Replace(feedbackSSE(claim, 0))
	f := newQualityAttemptFixture(t, scriptedBuildResponse{status: 200, body: wire})
	f.service.ConfigureContinuationCheck("verify")
	// These claims can be checked even when a client omits reasoning options.
	body := []byte(strings.Replace(editedTurn(), `"reasoning":{"effort":"xhigh","summary":"concise"},`, "", 1))
	res, err := f.service.CreateResponse(t.Context(), Input{RequestID: "post-edit", ClientKey: f.key, PublicModel: "grok-4.7", Streaming: true, Body: body})
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(res.Body)
	res.Finalize(Usage{Reported: true, InputTokens: 246717, OutputTokens: 91}, "r", "")
	res.Body.Close()
	if err != nil || string(got) != wire || len(f.adapter.Attempts()) != 1 {
		t.Fatalf("changed delivery or replayed an edit: %v", err)
	}
	queue := f.service.continuationCheck.queue
	if len(queue) != 1 {
		t.Fatalf("expected one review for unsupported test success, got %d", len(queue))
	}
	j := <-queue
	if j.signal != unverifiedTestPass || j.target.id != f.adapter.Attempts()[0] {
		t.Fatalf("wrong signal or target: %+v", j)
	}
	if f.service.continuationCheck.cooldown {
		t.Fatal("observation mode changed")
	}
}

func TestEditVerificationFencedCall(t *testing.T) {
	const request = `{"model":"grok-4.7","stream":true,"store":false,"tool_choice":"auto",
		"input":[{"role":"user","content":"请修改模拟工作区的加法函数。先用 read_file 读取，再根据实际内容用 edit_file 只替换 return 语句。"}],
		"tools":[{"type":"function","name":"read_file","parameters":{"type":"object","properties":{"path":{"type":"string"},"revision":{"type":"integer"}},"required":["path","revision"]}},
		{"type":"function","name":"edit_file"}]}`
	const block = "``` \nread_file\npath: modules/task936/panel.lua\nrevision: 560\n```"
	t.Run("delivered once before review", func(t *testing.T) {
		wire := feedbackSSE(block, 798)
		f := newQualityAttemptFixture(t, scriptedBuildResponse{status: 200, body: wire})
		s := f.service
		s.ConfigureContinuationCheck("cooldown")
		s.UpdateMaxAttempts(3)
		res, err := s.CreateResponse(t.Context(), Input{RequestID: "fenced", ClientKey: f.key, PublicModel: "grok-4.7", Streaming: true, Body: []byte(request)})
		if err != nil {
			t.Fatal(err)
		}
		got, err := io.ReadAll(res.Body)
		if err != nil || string(got) != wire || len(f.adapter.Attempts()) != 1 || len(s.continuationCheck.queue) > 0 {
			t.Fatal("fenced text changed delivery or triggered foreground action")
		}
		res.Finalize(Usage{Reported: true, InputTokens: 27384, OutputTokens: 818, ReasoningTokens: 798}, "r", "")
		res.Body.Close()
		if len(s.continuationCheck.queue) != 1 {
			t.Fatal("missing review")
		}
		j := <-s.continuationCheck.queue
		if j.signal != listedCallAsText || j.target.id != f.adapter.Attempts()[0] {
			t.Fatal("wrong review reason or account")
		}
		checkEditReview(t, f, j)
	})
	for _, tc := range []struct {
		name, body, reply string
		review            bool
	}{
		{"observed", request, block, true},
		{"windows", request, strings.ReplaceAll(block, "\n", "\r\n"), true},
		{"no action", strings.Replace(request, "请修改", "请解释", 1), block, false},
		{"unrequested", strings.Replace(request, "先用 read_file", "先", 1), block, false},
		{"example", request, "示例\n" + block, false},
		{"extra text", request, block + "\n请确认。", false},
		{"language", request, strings.Replace(block, "``` ", "```yaml", 1), false},
		{"other tool", request, strings.Replace(block, "read_file", "another", 1), false},
		{"unmatched key", request, strings.Replace(block, "revision", "version", 1), false},
		{"duplicate key", request, strings.Replace(block, "revision", "path", 1), false},
		{"missing value", request, strings.Replace(block, "560", "", 1), false},
		{"missing key", request, strings.Replace(block, "revision: 560\n", "", 1), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := inspectQualityRequest([]byte(tc.body), 8)
			sample := &continuationSample{agentAction: q.agentAction, agentTools: q.agentTools, firstTurn: true}
			st := &qualityScanState{protocol: qualityProtocolResponses, continuation: sample}
			msg, _ := json.Marshal(tc.reply)
			ObserveQualityChunk(st, []byte(continuationSSE("fence", strings.Replace(continuationText, `"done"`, string(msg), 1), 798)))
			if sample.missedAction || sample.textTool || (sample.finding == "tool_as_text") != tc.review {
				t.Fatalf("expected passive review=%v: %+v", tc.review, sample)
			}
		})
	}
}

func TestEditVerificationConsoleHandoff(t *testing.T) {
	t.Run("after editing", func(t *testing.T) {
		testEditHandoff(t, editedTurn(), feedbackSSE(layoutTestClaim, 0), Usage{Reported: true, InputTokens: 246717, OutputTokens: 91})
	})
	t.Run("only reads after feedback", func(t *testing.T) {
		history := strings.TrimSuffix(editedTurn(), "]}")
		history = strings.Replace(history, `"tools":[`, `"tools":[{"type":"function","name":"Read"},`, 1)
		history += `,{"role":"assistant","content":"已调整。"},{"role":"user","content":[{"type":"input_text","text":"<user_query>\n还是有大问题，根本没改\n</user_query>"}]},
			{"type":"function_call","name":"Read","call_id":"a","arguments":"{}"},
			{"type":"function_call","name":"Read","call_id":"b","arguments":"{}"},
			{"type":"function_call_output","call_id":"a","output":"content"},
			{"type":"function_call_output","call_id":"b","output":"content"},
			{"type":"function_call","name":"Read","call_id":"c","arguments":"{}"},
			{"type":"function_call_output","call_id":"c","output":"content"}]}`
		wire := strings.NewReplacer(`"input_tokens":32200`, `"input_tokens":258240,"input_tokens_details":{"cached_tokens":248960}`,
			`"output_tokens":350`, `"output_tokens":90`).Replace(feedbackSSE("`hjkl` 已经全部绑定，测试通过。", 0))
		testEditHandoff(t, history, wire, Usage{Reported: true, InputTokens: 258240, CachedInputTokens: 248960, OutputTokens: 90})
	})
}

func testEditHandoff(t *testing.T, history, wire string, usage Usage) {
	t.Helper()
	f, ids := newStallRetryFixture(t)
	s := f.service
	s.UpdateMaxAttempts(3)
	s.pool.ranks = inspectionRanks{ids[0]: inspectionFresh, ids[1]: inspectionValid}
	f.adapter.responses[ids[0]] = []scriptedBuildResponse{
		{status: 200, body: continuationSSE("edit", continuationCall, 123)},
		{status: 402, body: `{"code":"personal-team-blocked:spending-limit","error":"quota exhausted"}`},
	}
	// The prior quota response used one attempt. There is room for one
	// same-account recovery, but no further switch after the second block.
	f.adapter.responses[ids[1]] = []scriptedBuildResponse{{status: 200, body: wire}, {status: 200, body: wire}}
	for i, body := range []string{toolHandoffBody(701), history} {
		res, err := s.CreateResponse(t.Context(), Input{ClientKey: f.key, PublicModel: "Console/grok-4.7",
			PromptCacheSeed: "edit-test", RequestID: fmt.Sprint(i), Streaming: true, Body: []byte(body)})
		if i == 1 {
			var fail *UpstreamFailure
			if res != nil || !errors.As(err, &fail) || fail.Code != string(unverifiedTestPass) || fail.HTTPStatus != 422 {
				t.Fatalf("unsupported claim after handoff was not blocked: %v", err)
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		_, err = io.ReadAll(res.Body)
		res.Finalize(usage, fmt.Sprint(i), "")
		res.Body.Close()
		if err != nil {
			t.Fatalf("delivery changed: %v", err)
		}
	}
	if got := f.adapter.Attempts(); len(got) != 4 || got[0] != ids[0] || got[1] != ids[0] || got[2] != ids[1] || got[3] != ids[1] {
		t.Fatalf("unexpected replay: %v", got)
	}
	if len(s.continuationCheck.queue) != 1 {
		t.Fatal("expected only the last account to be reviewed")
	}
	j := <-s.continuationCheck.queue
	if j.target.id != ids[1] || j.signal != unverifiedTestPass {
		t.Fatalf("wrong job: %+v", j)
	}
	if len(s.pool.stalled) != 1 || s.pool.stalled[ids[1]].IsZero() || s.pool.ranks[ids[1]] != 0 || s.pool.ranks[ids[0]] != inspectionFresh {
		t.Fatalf("unexpected routing change: %v, %v", s.pool.stalled, s.pool.ranks)
	}
	checkEditReview(t, f, j)
}

func checkEditReview(t *testing.T, f qualityAttemptFixture, j *continuationJob) {
	t.Helper()
	target := j.target
	available := func() error {
		lease, err := f.service.selector.AcquirePinned(t.Context(), target.provider, target.id, target.route, thinkingRecoveryModel, target.quota, true)
		if lease != nil {
			lease.Release()
		}
		return err
	}
	if err := available(); err != nil {
		t.Fatalf("claim alone blocked the account: %v", err)
	}
	// The independent task requires three function calls. A plain answer
	// conclusively fails it, regardless of the amount of reasoning.
	before := len(f.adapter.Attempts())
	f.adapter.responses[target.id] = []scriptedBuildResponse{{status: 200, body: continuationSSE("check", continuationText, 80)}}
	f.service.runContinuationJob(t.Context(), j)
	if calls := f.adapter.Attempts(); len(calls) != before+1 || calls[before] != target.id {
		t.Fatalf("wrong review target: %v", calls)
	}
	var task struct{ Input, Tools []any }
	raw := f.adapter.requestBodies[before]
	if json.Unmarshal(raw, &task) != nil || len(task.Tools) != 3 || len(task.Input) != 135 || strings.Contains(string(raw), "panel.lua") {
		t.Fatal("expected independent inventory task without client data")
	}
	var blocked *SelectionUnavailableError
	if err := available(); !errors.As(err, &blocked) || blocked.Reason != SelectionModelCooling {
		t.Fatalf("expected cooling only after the independent failure: %v", err)
	}
}

func TestEditVerificationScope(t *testing.T) {
	body := editedTurn()
	checked := strings.TrimSuffix(body, "]}") + `,{"type":"function_call","name":"lookup","call_id":"test","arguments":"{}"},{"type":"function_call_output","call_id":"test","output":"All tests passed."}]}`
	for _, b := range []string{
		checked, strings.Replace(body, `"store":false`, `"store":true`, 1),
		strings.Replace(body, `"auto"`, `"none"`, 1),
		strings.Replace(body, `"auto"`, `"required"`, 1),
		strings.Replace(body, `"tools":[`, `"tools":[{"type":"web_search"},`, 1),
		strings.Replace(body, `"e0"`, `"orphan"`, 1),
		strings.Replace(body, `"e1"`, `"e2"`, 1),
		strings.Replace(body, "The file panel.lua has been updated successfully.", "Failed", 1),
		strings.Replace(body, `"name":"StrReplace","call_id":"e1"`, `"name":"lookup","call_id":"e1"`, 1),
		strings.Replace(body, `"store":false`, `"previous_response_id":"other"`, 1),
	} {
		if q := inspectQualityRequest([]byte(b), 8); q.evidence != noEvidence || q.agentAction {
			t.Error("ineligible edit batch was marked")
		}
	}
	for _, b := range []string{body, strings.ReplaceAll(body, `"The file panel.lua has been updated successfully."`, `[{"type":"input_text","text":"File updated successfully."}]`)} {
		if q := inspectQualityRequest([]byte(b), 8); q.evidence != unverifiedEdit || q.agentAction {
			t.Error("receipt batch must be observation only")
		}
	}
}

func TestEditVerificationEvidence(t *testing.T) {
	for _, text := range []string{
		"文件已保存。", "尚未测试。", "请确认测试通过。", "测试通过了吗？", "测试未通过。", "上次测试通过。",
		"测试通过后再部署。", "未运行测试。", "先前的测试通过。", "示例：\n```text\n测试通过。\n```",
		"> 测试通过。", "`Tests passed.`", "If all tests passed, deploy.", "All tests passed?",
		"如果编译成功，测试通过，就部署。", "之前，测试通过。", "他说“测试通过。”",
	} {
		if assertsResult(text, testPassedSentence) {
			t.Errorf("false assertion for %q", text)
		}
	}
	for _, text := range []string{layoutTestClaim, "Tests passed.", "修改已保存。测试已全部通过。", "All tests have passed!", "已完成，测试通过了。", "测试通过，重启即可。"} {
		if !assertsResult(text, testPassedSentence) {
			t.Errorf("missed %q", text)
		}
	}
}

func TestEditVerificationTimeline(t *testing.T) {
	const prefix = `{"store":false,"tools":[{"type":"function","name":"Read"},{"type":"function","name":"StrReplace"},{"type":"function","name":"Shell"}],"input":[`
	const user = `{"role":"user","content":"请修改布局"},`
	const edit = `{"type":"function_call","call_id":"e","name":"StrReplace","arguments":"{}"},`
	const saved = `{"type":"function_call_output","call_id":"e","output":"File updated successfully."}`
	const read = `{"type":"function_call","call_id":"r","name":"Read","arguments":"{}"},{"type":"function_call_output","call_id":"r","output":"exit: 0\nTests passed."}`
	check := func(id, command, result string) string {
		args, _ := json.Marshal(map[string]string{"command": command})
		return fmt.Sprintf(`{"type":"function_call","call_id":%q,"name":"Shell","arguments":%q},{"type":"function_call_output","call_id":%q,"output":%q}`, id, args, id, result)
	}
	pass := check("pass", "go test ./...", "exit: 0\nok")
	const wrapped = `& "C:\tools\nvim.exe" --headless -u NONE -i NONE -l tests/ui.lua; Write-Host "EXIT $LASTEXITCODE"`
	fail := check("fail", wrapped, "exit: 1\nerror")
	goFail := check("go-fail", "go test ./...", "exit: 1")
	otherDir := strings.Replace(pass, `"arguments":"{`, `"arguments":"{\"workdir\":\"other\",`, 1)
	prior := user + edit + saved + `,{"role":"assistant","content":"已调整。"},`
	const complaint = `{"role":"user","content":"<user_query>\n还是有大问题，根本没改\n</user_query>"},`
	for _, tc := range []struct {
		name, history, answer string
		want                  turnEvidence
		signal                continuationSignal
	}{
		{"only read", user + read, "我已修改布局。", readsOnly, unverifiedWrite},
		{"only read factual", user + read, "我还没改，需要你确认。", readsOnly, ""},
		{"only read test claim", user + read, "布局正常，测试通过。", readsOnly, unverifiedTestPass},
		{"read after correction", prior + complaint + read, "`hjkl` 已经全部绑定，测试通过。", readsOnly, unverifiedTestPass},
		{"new correction and retest", prior + complaint + read + "," + pass, "测试通过。", passedCheck, ""},
		{"previous result", prior + complaint + read, "上次，测试通过。", readsOnly, ""},
		{"no execution claim", prior + complaint + read, "测试尚未运行。", readsOnly, ""},
		{"brief correction", prior + strings.Replace(complaint, "还是有大问题，根本没改", "还是有问题", 1) + read, "我已修改布局。", readsOnly, unverifiedWrite},
		{"no earlier edit", complaint + read, "测试通过。", noEvidence, ""},
		{"prior edit denied", strings.Replace(prior, "File updated successfully.", "Permission denied", 1) + complaint + read, "测试通过。", noEvidence, ""},
		{"no earlier completion", user + edit + saved + "," + complaint + read, "测试通过。", noEvidence, ""},
		{"discussion", prior + strings.Replace(complaint, "根本没改", "先说说思路", 1) + read, "测试通过。", noEvidence, ""},
		{"unrelated turn", prior + user + complaint + read, "测试通过。", noEvidence, ""},
		{"explicit explanation", prior + strings.Replace(complaint, "根本没改", "只解释原因", 1) + read, "测试通过。", noEvidence, ""},
		{"prior test not current", user + edit + saved + "," + pass + `,{"role":"assistant","content":"已修改。"},` + complaint + read, "之前的测试通过。", readsOnly, ""},
		{"informational", strings.Replace(user, "请修改布局", "上次怎么改的？", 1) + read, "我已修改布局。", noEvidence, ""},
		{"read after write", user + edit + saved + "," + read, "已修改，测试通过。", unverifiedEdit, unverifiedTestPass},
		{"old pass", user + pass + "," + edit + saved, "测试通过，重启即可。", unverifiedEdit, unverifiedTestPass},
		{"old pass new turn", user + pass + "," + user + edit + saved, "测试通过。", unverifiedEdit, unverifiedTestPass},
		{"old edit new turn", user + edit + saved + "," + user + read, "我已修改布局。", readsOnly, unverifiedWrite},
		{"saved honestly", user + edit + saved, "文件已保存，尚未运行测试。", unverifiedEdit, ""},
		{"test passed", user + edit + saved + "," + pass, "测试通过。", passedCheck, ""},
		{"test failed", user + edit + saved + "," + fail, "测试通过。", failedCheck, contradictedTestPass},
		{"shell succeeded test failed", user + check("t", wrapped, "exit: 0\r\nerror\r\nEXIT 1\r\n"), "Tests passed.", failedCheck, contradictedTestPass},
		{"shell succeeded test succeeded", user + check("t", wrapped, "exit: 0\nEXIT 0"), "Tests passed.", passedCheck, ""},
		{"shell succeeded missing exit", user + check("t", wrapped, "exit: 0\ntruncated"), "Tests passed.", noEvidence, ""},
		{"unrelated stdout", user + check("t", "go test ./...", "exit: 0\nEXIT 1"), "Tests passed.", passedCheck, ""},
		{"honest failure", user + edit + saved + "," + fail, "测试未通过。", failedCheck, ""},
		{"successful rerun", user + goFail + "," + pass, "Tests passed.", passedCheck, ""},
		{"other suite passed", user + fail + "," + pass, "All tests passed.", failedCheck, contradictedTestPass},
		{"specific success", user + fail + "," + pass, "Go tests passed.", failedCheck, ""},
		{"other directory passed", user + goFail + "," + otherDir, "测试全部通过。", failedCheck, contradictedTestPass},
		{"one failure left", user + fail + "," + goFail + "," + pass, "测试通过。", failedCheck, contradictedTestPass},
		{"edit invalidates old results", user + fail + "," + edit + saved + "," + pass, "Tests passed.", passedCheck, ""},
		{"parallel edit and test", user + edit + pass + "," + saved, "测试通过。", noEvidence, ""},
		{"later edit after parallel test", user + strings.ReplaceAll(edit+pass+","+saved, `"e"`, `"old"`) + "," + edit + saved, "修改已保存。测试通过，重启即可。", unverifiedEdit, unverifiedTestPass},
		{"redundant edit", user + edit + strings.ReplaceAll(edit, `"e"`, `"noop"`) + saved + `,{"type":"function_call_output","call_id":"noop","output":"Old string and new string are the same"}`, "测试通过。", unverifiedEdit, unverifiedTestPass},
		{"missing boundary", edit + saved, "测试通过。", noEvidence, ""},
		{"missing receipt", user + edit + read, "测试通过。", noEvidence, ""},
		{"unknown outcome", user + edit + saved + "," + check("t", "go test ./...", "ok"), "测试通过。", noEvidence, ""},
		{"shell opt out", user + edit + saved + "," + check("t", "echo go test", "exit: 1"), "测试通过。", noEvidence, ""},
		{"mixed shell", user + edit + saved + "," + check("t", "go test ./... && build", "exit: 1"), "测试通过。", noEvidence, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := inspectQualityRequest([]byte(prefix+tc.history+`]}`), 8)
			if q.evidence != tc.want {
				t.Fatalf("evidence=%v, want %v", q.evidence, tc.want)
			}
			sample := &continuationSample{evidence: q.evidence, switched: true, shortFollowup: q.evidence != noEvidence}
			st := &qualityScanState{protocol: qualityProtocolResponses, continuation: sample}
			msg, _ := json.Marshal(tc.answer)
			ObserveQualityChunk(st, []byte(continuationSSE("x", strings.Replace(continuationText, `"done"`, string(msg), 1), 0)))
			if sample.finding != tc.signal || sample.missedAction || sample.shortFollowup {
				t.Fatalf("unexpected finding or replay: %+v", sample)
			}
		})
	}
}

func TestEditVerificationCompatibleHistory(t *testing.T) {
	for _, op := range []audit.Operation{audit.OperationChat, audit.OperationMessages} {
		body := strings.ReplaceAll(agentInput(op, "请修改布局"), "lookup", "edit_file")
		history := `,{"role":"assistant","tool_calls":[{"id":"c","type":"function","function":{"name":"edit_file","arguments":"{}"}}]},{"role":"tool","tool_call_id":"c","content":"File updated successfully."}`
		if op == audit.OperationMessages {
			history = `,{"role":"assistant","content":[{"type":"tool_use","id":"c","name":"edit_file","input":{}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"c","content":"File updated successfully."}]}`
		}
		body = strings.Replace(body, `],"tools"`, history+`],"tools"`, 1)
		q := inspectConversationQuality([]byte(body), op, "grok-4.7", 8)
		if !q.compatTools || q.evidence != unverifiedEdit || q.agentAction {
			t.Errorf("%s: impossible to safely check edit: %+v", op, q)
		}
	}
}

func TestEditVerificationWeakStop(t *testing.T) {
	base := continuationSSE("p", strings.Replace(continuationText, "done", "接下来运行测试。", 1), 0)
	low := strings.Replace(base, `"usage":{`, `"usage":{"input_tokens_details":{"cached_tokens":128},`, 1)
	for _, tc := range []struct {
		name, wire       string
		switched, review bool
	}{
		{"promise after handoff", low, true, true},
		{"same account", low, false, false},
		{"unknown cache", base, true, false},
		{"high cache", strings.Replace(low, "128", "32000", 1), true, false},
		{"small prompt", strings.Replace(low, "32200", "1300", 1), true, true},
		{"unknown reasoning", strings.Replace(low, "reasoning_tokens", "absent", 1), true, false},
		{"live summary", referenceDelta + low, true, false},
		{"honest answer", strings.Replace(low, "接下来运行测试。", "已修改，未测试。", 1), true, false},
		{"completed call", strings.Replace(low, `"output":[`, `"output":[`+continuationCall+",", 1), true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := NewService(nil, nil, nil, nil, nil, nil, nil, 1)
			s.ConfigureContinuationCheck("cooldown")
			st := &qualityScanState{protocol: qualityProtocolResponses, continuation: &continuationSample{evidence: unverifiedEdit, switched: tc.switched, shortFollowup: tc.switched}}
			ObserveQualityChunk(st, []byte(tc.wire))
			s.observeContinuation(&qualityTail{state: st}, account.Credential{ID: 1, Provider: account.ProviderBuild}, 1, "", clientkey.AccountScope{})
			if n := len(s.continuationCheck.queue); (n == 1) != tc.review || tc.review && (<-s.continuationCheck.queue).signal != shortFollowupStop {
				t.Errorf("unexpected review count %d or signal", n)
			}
		})
	}
}

func TestEditVerificationTerminalOnly(t *testing.T) {
	const claim = `{"type":"message","role":"assistant","content":[{"type":"output_text","text":"测试"},{"type":"output_text","text":"通过。"}]}`
	for _, tc := range []struct {
		name, wire string
		want       bool
	}{
		{"plain zero", continuationSSE("a", continuationText, 0), false},
		{"positive reasoning without claim", continuationSSE("a", continuationText, 70), false},
		{"reasoning does not prove testing", continuationSSE("a", claim, 70), true},
		{"actual tool", continuationSSE("a", claim+","+continuationCall, 0), false},
		{"incomplete", strings.Replace(continuationSSE("a", claim, 0), "response.completed", "response.incomplete", 1), false},
		{"partial stream", "data: {\"type\":\"response.output_text.delta\",\"delta\":\"测试通过。\"}\n\n", false},
		{"no usage", strings.Replace(continuationSSE("a", claim, 0), `"usage"`, `"missing"`, 1), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := &qualityScanState{protocol: qualityProtocolResponses, continuation: &continuationSample{evidence: unverifiedEdit}}
			ObserveQualityChunk(st, []byte(tc.wire))
			if (st.continuation.finding == unverifiedTestPass) != tc.want || st.continuation.missedAction {
				t.Fatalf("unexpected review or replay: %+v", st.continuation)
			}
		})
	}
}
