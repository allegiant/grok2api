package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/audit"
	"github.com/chenyme/grok2api/backend/internal/infra/provider"
	"github.com/chenyme/grok2api/backend/internal/infra/provider/conversation"
)

func agentInput(op audit.Operation, text string) string {
	prompt, _ := json.Marshal(text)
	switch op {
	case audit.OperationChat:
		return fmt.Sprintf(`{"model":"grok-4.7","stream":true,"messages":[{"role":"user","content":%s}],"tools":[{"type":"function","function":{"name":"lookup","parameters":{"type":"object","properties":{}}}}]}`, prompt)
	case audit.OperationMessages:
		return fmt.Sprintf(`{"model":"grok-4.7","stream":true,"max_tokens":2048,"messages":[{"role":"user","content":%s}],"tools":[{"name":"lookup","input_schema":{"type":"object","properties":{}}}]}`, prompt)
	}
	return fmt.Sprintf(`{"model":"grok-4.7","stream":true,"store":false,"input":[{"role":"user","content":%s}],"tools":[{"type":"function","name":"lookup"}]}`, prompt)
}

type agentProtocolAdapter struct {
	*scriptedBuildAdapter
	requests []provider.ResponseResourceRequest
}

func (a *agentProtocolAdapter) ForwardResponse(ctx context.Context, r provider.ResponseResourceRequest) (*provider.Response, error) {
	a.requests = append(a.requests, r)
	res, err := a.scriptedBuildAdapter.ForwardResponse(ctx, r)
	if err != nil || res.StatusCode != 200 || r.Operation == conversation.OperationResponses {
		return res, err
	}
	if r.InspectConversation != nil {
		var blocked bool
		res.Body, blocked = r.InspectConversation(res.Body, false)
		if blocked {
			return res, nil
		}
	}
	if r.Streaming {
		res.Body = conversation.ConvertResponseStreamWithOptions(res.Body, r.Operation, conversation.ResponseOptions{})
	} else {
		b, readErr := io.ReadAll(res.Body)
		res.Body.Close()
		if readErr != nil {
			return nil, readErr
		}
		data, convErr := conversation.ConvertResponseJSONWithOptions(b, r.Operation, conversation.ResponseOptions{})
		if convErr != nil {
			return nil, convErr
		}
		res.Body = io.NopCloser(bytes.NewReader(data))
	}
	return res, nil
}

func agentWire(t *testing.T, stream bool, id, output string, n int) string {
	t.Helper()
	s := continuationSSE(id, output, n)
	if stream {
		if output == continuationCall {
			s = `data: {"type":"response.output_item.added","output_index":0,"item":{"type":"function_call","id":"fc","name":"lookup","call_id":"c","arguments":""}}

data: {"type":"response.function_call_arguments.delta","item_id":"fc","output_index":0,"delta":"{}"}

data: {"type":"response.output_item.done","output_index":0,"item":` + output + "}\n\n" + s
		}
		return s
	}
	var e struct{ Response json.RawMessage }
	if json.Unmarshal([]byte(strings.TrimPrefix(s, "data: ")), &e) != nil {
		t.Fatal("invalid fixture")
	}
	return string(e.Response)
}

func TestAgentTurnProtocol(t *testing.T) {
	for _, op := range []audit.Operation{audit.OperationResponses, audit.OperationChat, audit.OperationMessages} {
		for _, stream := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/%t", op, stream), func(t *testing.T) {
				const reply = "我已经和官方文档里的 Conflicts 截图对比过了，你的界面缺少分支状态列，Abort Merge 也没有独立到底部按钮。我按官方改成表格。"
				first := agentWire(t, stream, "miss", strings.Replace(continuationText, "done", reply, 1), 0)
				if stream {
					first = fmt.Sprintf(`data: {"type":"response.output_text.delta","delta":%q}`+"\n\n", reply) + first
				}
				second := agentWire(t, stream, "ok", continuationCall, 0)
				f := newQualityAttemptFixture(t, scriptedBuildResponse{status: 200, body: first}, scriptedBuildResponse{status: 200, body: "other"})
				id := f.credentials[0].ID
				f.adapter.responses[id] = append(f.adapter.responses[id], scriptedBuildResponse{status: 200, body: second})
				a := &agentProtocolAdapter{scriptedBuildAdapter: f.adapter}
				var logs bytes.Buffer
				f.service.SetLogger(slog.New(slog.NewJSONHandler(&logs, nil)))
				f.service.providers = provider.NewRegistry(a)
				f.service.ConfigureContinuationCheck("cooldown")
				body := []byte(strings.Replace(agentInput(op, "请按官方修改表格"), `"stream":true`, fmt.Sprintf(`"stream":%t`, stream), 1))
				invoke := f.service.CreateResponse
				if op == audit.OperationChat {
					invoke = f.service.CreateChatCompletion
				}
				if op == audit.OperationMessages {
					invoke = f.service.CreateMessage
				}
				res, err := invoke(t.Context(), Input{PublicModel: "grok-4.7", Streaming: stream, RequestID: "test-agent", ClientKey: f.key, Body: body})
				if err != nil {
					t.Fatal(err)
				}
				b, err := io.ReadAll(res.Body)
				res.Finalize(Usage{Reported: true, InputTokens: 32200, OutputTokens: 350}, "ok", "")
				res.Body.Close()
				if err != nil || len(a.requests) != 2 || bytes.Contains(b, []byte("改成表格")) || !bytes.Contains(b, []byte("lookup")) {
					t.Fatalf("calls=%d,err=%v,body=%s", len(a.requests), err, b)
				}
				if stream && op == audit.OperationChat && (!bytes.Contains(b, []byte(`"finish_reason":"tool_calls"`)) || !bytes.Contains(b, []byte(`"arguments":"{}"`))) ||
					stream && op == audit.OperationMessages && (!bytes.Contains(b, []byte(`"stop_reason":"tool_use"`)) || !bytes.Contains(b, []byte(`"partial_json":"{}"`))) {
					t.Fatalf("tool stream did not finish: %s", b)
				}
				for i, r := range a.requests {
					if r.Credential.ID != id || !bytes.Equal(r.Body, body) || !r.ClientFunctionsOnly || r.SingleAttempt != (i == 1) {
						t.Fatalf("unsafe retry %d", i)
					}
				}
				if a.requests[0].IdempotencyID == a.requests[1].IdempotencyID || len(f.service.continuationCheck.queue) != 1 {
					t.Fatal("wrong key or missing review")
				}
				if strings.Count(logs.String(), `"agent_turn_retry_outcome":"tool_call"`) != 1 || strings.Contains(logs.String(), reply) {
					t.Fatal("missing tool outcome or exposed answer")
				}
			})
		}
	}
}

func TestAgentTurnScope(t *testing.T) {
	// Grok CLI also sends the user's command to a title generator on its own.
	title := strings.Replace(agentInput(audit.OperationResponses, "请修改模拟界面"), "lookup", "session_title", 1)
	if inspectQualityRequest([]byte(title), 8).agentAction {
		t.Fatal("session title request must never be replayed as an edit")
	}
	for _, op := range []audit.Operation{audit.OperationResponses, audit.OperationChat, audit.OperationMessages} {
		for _, tc := range []struct {
			prompt string
			action bool
		}{
			{"请根据规范改好模拟界面，先读取再提交，不需要我再确认。", true},
			{"请修改布局，但先等我确认", false},
			{"请调用工具的示例写一个", false}, {"对比完了吗", false}, {"请先别改，等我确认", false}, {"修改完了吗？", false}, {"只读检查", false}, {"怎么修改", false}, {"请修改表格", true}, {"那你改啊", true}, {"按它这个来", true}, {"fix the layout", true}, {"please explain how to fix it", false},
		} {
			q := inspectConversationQuality([]byte(agentInput(op, tc.prompt)), op, "grok-4.7", 8)
			if q.agentAction != tc.action {
				t.Errorf("%s %s action=%t", op, tc.prompt, q.agentAction)
			}
		}
	}
	body := strings.Replace(toolFollowupBody(66), "check the layout", "请修改表格", 1)
	body = strings.ReplaceAll(body, "lookup", "read_file")
	body = strings.Replace(body, "Did you compare them?", "对比完了吗", 1)
	if !inspectQualityRequest([]byte(body), 8).agentAction {
		t.Fatal("lost authorized progress turn")
	}
	for _, s := range []string{
		strings.ReplaceAll(body, "read_file", "shell"),
		strings.ReplaceAll(body, "read_file", "apply_patch"),
		strings.Replace(body, `"output":"ok"`, `"output":"Permission denied"`, 1),
		strings.Replace(body, `"store":false`, `"store":true`, 1),
		strings.Replace(body, `"store":false`, `"previous_response_id":"x"`, 1),
		strings.Replace(body, `"tools":[`, `"tools":[{"type":"web_search"},`, 1),
		strings.Replace(body, `"tool_choice":"auto"`, `"tool_choice":"none"`, 1),
		strings.Replace(body, `"output":"ok"`, `"output":null`, 1),
		strings.Replace(body, `"role":"assistant"`, `"role":"system"`, 1),
	} {
		if inspectQualityRequest([]byte(s), 8).agentAction {
			t.Fatal("unsafe replay")
		}
	}
}

func TestAgentTurnCompatHistory(t *testing.T) {
	for _, op := range []audit.Operation{audit.OperationChat, audit.OperationMessages} {
		var hist strings.Builder
		for i := range 66 {
			if op == audit.OperationChat {
				fmt.Fprintf(&hist, `,{"role":"assistant","tool_calls":[{"id":"c%d","type":"function","function":{"name":"read_file","arguments":"{}"}}]},{"role":"tool","tool_call_id":"c%d","content":"ok"}`, i, i)
			} else {
				fmt.Fprintf(&hist, `,{"role":"assistant","content":[{"type":"tool_use","id":"c%d","name":"read_file","input":{}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"c%d","content":"ok"}]}`, i, i)
			}
		}
		body := strings.ReplaceAll(agentInput(op, "请修改布局"), "lookup", "read_file")
		body = strings.Replace(body, `],"tools"`, hist.String()+`,{"role":"assistant","content":"我先对比一下。"},{"role":"user","content":"对比完了吗"}],"tools"`, 1)
		q := inspectConversationQuality([]byte(body), op, "grok-4.7", 8)
		if !q.agentAction || !q.longToolHistory || !q.shortFollowup || !q.compatTools || q.afterToolResult {
			t.Errorf("%s lost read-only history %+v", op, q)
		}
		edited := strings.ReplaceAll(body, "read_file", "edit_file")
		if inspectConversationQuality([]byte(edited), op, "grok-4.7", 8).agentAction {
			t.Errorf("%s permitted retry after edit", op)
		}
	}
}

func TestAgentTurnTextTool(t *testing.T) {
	const body = `{"model":"grok-4.7","stream":false,"messages":[
		{"role":"user","content":"请根据规范修改模拟界面。先用 read_file 查看 spec，然后调用 apply_layout，传入指定的 layout。"},
		{"role":"assistant","tool_calls":[{"type":"function","id":"c_spec","function":{"name":"read_file","arguments":"{}"}}]},
		{"role":"tool","tool_call_id":"c_spec","content":"Required layout merge_table_v2."},
		{"role":"assistant","content":"我按规范改成表格。"},{"role":"user","content":"对比完了吗"}],
		"tools":[{"type":"function","function":{"name":"read_file","parameters":{"type":"object","properties":{}}}},
		{"type":"function","function":{"name":"apply_layout","parameters":{"type":"object","properties":{"layout":{"type":"string"}},"required":["layout"]}}}]}`
	q := inspectConversationQuality([]byte(body), audit.OperationChat, "grok-4.7", 8)
	if !q.agentAction || !q.agentTools.pairs[agentParameter{"apply_layout", "layout"}] {
		t.Fatal("lost actionable follow-up")
	}
	for _, invalid := range []string{
		strings.Replace(body, "调用 apply_layout", "调整布局", 1),
		strings.Replace(body, "调用 apply_layout", "调用 apply_layout_2", 1),
		strings.Replace(body, `"required":["layout"]`, `"required":[]`, 1),
		strings.Replace(body, `"type":"string"`, `"type":"integer"`, 1),
		strings.Replace(body, `"properties":{"layout"`, `"properties":{"other":{},"layout"`, 1),
	} {
		test := inspectConversationQuality([]byte(invalid), audit.OperationChat, "grok-4.7", 8)
		if !test.agentAction || test.agentTools.shorthand["apply_layout"] {
			t.Fatal("shorthand must require an explicit named call with a single required string")
		}
	}
	const noEdit = "对比完了！已按规范修改模拟界面：按钮在页脚，branch status列正确，使用 merge_table_v2 布局。 \n\n调用结果："
	for _, tc := range []struct {
		action, reply string
		want          bool
	}{
		{"调用 apply_layout", noEdit, true},
		{"调用 apply_layout", "已修改布局。", true},
		{"调用 apply_layout", "布局已提交！", true},
		{"调整布局", "布局已提交！", false},
		{"调用 apply_layout", "我按官方改成表格。", true},
		{"调用 apply_layout", "对比完了，按钮位置不同。", false},
		{"调用 apply_layout", "权限不足，无法修改。", false},
		{"调用 apply_layout", "如果已按规范修改，就可以继续。", false},
		{"调用 apply_layout", "我没有修改文件。", false},
		{"调用 read_file", noEdit, false},
		{"调用 missing_tool", "已修改布局。", false},
		{"调整布局", "我按官方改成表格。", false},
	} {
		shape := inspectConversationQuality([]byte(strings.Replace(body, "调用 apply_layout", tc.action, 1)), audit.OperationChat, "grok-4.7", 8)
		for _, stream := range []bool{true, false} {
			quoted, _ := json.Marshal(tc.reply)
			wire := agentWire(t, stream, "claim", strings.Replace(continuationText, `"done"`, string(quoted), 1), 640)
			a := &agentInspection{ctx: t.Context(), stream: stream, peek: shape.agentAction, sample: continuationSample{agentAction: shape.agentAction, agentTools: shape.agentTools}}
			out := a.wrap(io.NopCloser(strings.NewReader(wire)))
			raw, err := io.ReadAll(out)
			out.Close()
			if err != nil || string(raw) != wire || a.missed != tc.want || a.textTool {
				t.Errorf("action=%q reply=%q stream=%t retry=%v want=%v", tc.action, tc.reply, stream, a.missed, tc.want)
			}
		}
	}
	const bad = "tool call apply_layout with layout is merge_table_v2"
	for _, tc := range []struct {
		text string
		want bool
	}{
		{bad, true}, {"tool request apply_layout with layout is merge_table_v2", true},
		{"Function call: apply_layout with layout is merge_table_v2", true},
		{"invoke apply_layout with layout is merge_table_v2", true},
		{"call apply_layout with layout is merge_table_v2", true},
		{"apply_layout with layout is merge_table_v2", true},
		{"```  \napply_layout: merge_table_v2  \n```", true},
		{"apply_layout\nmerge_table_v2", true},
		{"apply_layout \r\n  merge_table_v2", true},
		{"apply_layout: merge_table_v2", true},
		{"apply_layout=merge_table_v2", true},
		{"apply_layout\nmerge_table_v2\nmore", false},
		{"apply_layout\nmerge table", false},
		{"apply_layout\nfailed", false},
		{"apply_layout: OK", false},
		{"apply_layout: done", false},
		{"apply_layout\nmerge_table_v2?", false},
		{"apply_layout\nmerge_table_v2; exit", false},
		{"read_file\nspec", false},
		{"other_tool\nmerge_table_v2", false},
		{"```\napply_layout\nmerge_table_v2\n```", false},
		{"```\r\napply_layout: merge_table_v2\r\n```", true},
		{"```yaml\napply_layout: merge_table_v2\n```", false},
		{"```\napply_layout: merge_table_v2\nother: value\n```", false},
		{"示例\n```\napply_layout: merge_table_v2\n```", false},
		{"```\napply_layout: merge_table_v2\n```\n确认一下", false},
		{"```\napply_layout: merge_table_v2?", false},
		{"```\napply_layout: failed\n```", false},
		{"```\nread_file: spec\n```", false},
		{"```\n我按官方改成表格。\n```", false},
		{"```\nunknown: merge_table_v2\n```", false},
		{"```\napply_layout: merge table\n```", false},
		{"call apply_layout with undeclared is merge_table_v2", false},
		{"call read_file with layout is merge_table_v2", false},
		{"avoid calling apply_layout with layout is merge_table_v2", false},
		{"do not call apply_layout with layout is merge_table_v2", false},
		{"example apply_layout with layout is merge_table_v2", false},
		{"tool request apply_layout with layout is merge_table_v2\nnext line", false},
		{"tool request Apply_Layout with layout is merge_table_v2", false},
		{"tool request apply_layout with layout", false},
		{"tool request apply_layout with layout is merge_table_v2?", false},
		{"Example: " + bad, false}, {"tool call unknown with layout is merge_table_v2", false},
		{bad + "?", false}, {"I will explain the tool call apply_layout with layout is merge_table_v2", false},
	} {
		for _, stream := range []bool{true, false} {
			quoted, err := json.Marshal(tc.text)
			if err != nil {
				t.Fatal(err)
			}
			wire := agentWire(t, stream, "tc", strings.Replace(continuationText, `"done"`, string(quoted), 1), 350)
			a := &agentInspection{ctx: t.Context(), peek: true, stream: stream, sample: continuationSample{agentAction: true, agentTools: q.agentTools}}
			out := a.wrap(io.NopCloser(strings.NewReader(wire)))
			data, err := io.ReadAll(out)
			out.Close()
			if err != nil || string(data) != wire || a.missed != tc.want || a.textTool != tc.want {
				t.Errorf("stream=%t text=%q retry=%t", stream, tc.text, a.missed)
			}
		}
	}
}

func TestAgentTurnSplitReasoning(t *testing.T) {
	const opaque = `data: {"type":"response.output_item.done","item":{"id":"r","type":"reasoning","summary":[],"encrypted_content":"opaque"}}` + "\n\n"
	const shown = `data: {"type":"response.output_item.done","item":{"id":"r","type":"reasoning","summary":[{"type":"summary_text","text":"visible"}]}}` + "\n\n"
	const bad = "call apply_layout with layout is merge_table_v2"
	tools := agentToolSchema{pairs: map[agentParameter]bool{{"apply_layout", "layout"}: true}}
	for _, tc := range []struct {
		head, text string
		want       bool
	}{
		{opaque, bad, true},
		{opaque, "我按规范改成表格。", false},
		{opaque, "对比完成。", false},
		{shown, bad, false},
		{referenceDelta, bad, false},
	} {
		text := fmt.Sprintf("data: {\"type\":\"response.output_text.delta\",\"delta\":%q}\n\n", tc.text)
		end := continuationSSE("a", strings.Replace(continuationText, "done", tc.text, 1), 345)
		wire := tc.head + text + end
		for _, src := range []io.Reader{
			strings.NewReader(wire),
			io.MultiReader(strings.NewReader(tc.head), strings.NewReader(text), strings.NewReader(end)),
		} {
			a := &agentInspection{ctx: t.Context(), stream: true, peek: true, sample: continuationSample{agentAction: true, agentTools: tools}}
			body := a.wrap(io.NopCloser(src))
			got, err := io.ReadAll(body)
			body.Close()
			if err != nil || string(got) != wire || a.missed != tc.want {
				t.Errorf("%T prefix=%q text=%q retry=%v want=%v err=%v", src, tc.head, tc.text, a.missed, tc.want, err)
			}
		}
	}
}

func TestAgentTurnBounded(t *testing.T) {
	promise := strings.Replace(continuationText, "done", "布局已提交！", 1)
	for _, tc := range []struct {
		name, mode, first string
		want              int
	}{
		{"repeat", "cooldown", continuationSSE("a", promise, 0), 2},
		{"passive", "verify", continuationSSE("a", promise, 0), 1},
		{"disabled", "off", continuationSSE("a", promise, 0), 1},
		{"status", "cooldown", continuationSSE("a", continuationText, 0), 1},
		{"tool", "cooldown", continuationSSE("a", promise+","+continuationCall, 0), 1},
		{"reason", "cooldown", continuationSSE("a", promise, 5), 1},
		{"summary", "cooldown", referenceDelta + continuationSSE("a", promise, 0), 1},
		{"no usage", "cooldown", strings.Replace(continuationSSE("a", promise, 0), "reasoning_tokens", "absent", 1), 1},
		{"truncated", "cooldown", strings.ReplaceAll(continuationSSE("a", promise, 0), "completed", "incomplete"), 1},
		{"blocked", "cooldown", continuationSSE("a", strings.Replace(promise, "布局已提交！", "权限不足，我无法修改。", 1), 0), 1},
		{"negative", "cooldown", continuationSSE("a", strings.Replace(promise, "布局已提交！", "我没有修改文件。", 1), 0), 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newQualityAttemptFixture(t, scriptedBuildResponse{status: 200, body: tc.first}, scriptedBuildResponse{status: 200}, scriptedBuildResponse{status: 200})
			id := f.credentials[0].ID
			f.adapter.responses[id] = append(f.adapter.responses[id], scriptedBuildResponse{status: 200, body: tc.first})
			f.service.ConfigureContinuationCheck(tc.mode)
			var logs bytes.Buffer
			f.service.SetLogger(slog.New(slog.NewJSONHandler(&logs, nil)))
			res, err := f.service.CreateResponse(t.Context(), Input{PublicModel: "grok-4.7", Streaming: true, RequestID: "bound", ClientKey: f.key, Body: []byte(agentInput(audit.OperationResponses, "直接修改"))})
			if err != nil {
				t.Fatal(err)
			}
			b, err := io.ReadAll(res.Body)
			res.Finalize(Usage{Reported: true}, "a", "")
			res.Body.Close()
			if err != nil || string(b) != tc.first || len(f.adapter.Attempts()) != tc.want {
				t.Fatalf("response changed or extra attempts %v %v", f.adapter.Attempts(), err)
			}
			if tc.want == 2 && !strings.Contains(logs.String(), `"agent_turn_retry_outcome":"repeated_promise"`) || tc.want == 1 && strings.Contains(logs.String(), "agent_turn_retry_outcome") {
				t.Fatal("incorrect agent retry outcome")
			}
		})
	}
}

func TestAgentTurnReleasesLiveStream(t *testing.T) {
	for _, event := range []string{referenceDelta, "data: {\"type\":\"response.output_item.added\",\"item\":{\"type\":\"function_call\"}}\n\n", strings.Repeat(" ", agentPrefixLimit+1)} {
		r, w := io.Pipe()
		a := &agentInspection{ctx: t.Context(), stream: true, peek: true, sample: continuationSample{agentAction: true}}
		ready := make(chan io.ReadCloser, 1)
		go func() { ready <- a.wrap(r) }()
		finish := make(chan struct{})
		go func() { _, _ = io.WriteString(w, event); <-finish; w.Close() }()
		select {
		case out := <-ready:
			close(finish)
			got, err := io.ReadAll(out)
			out.Close()
			if err != nil || string(got) != event || a.missed {
				t.Fatal("lost stream")
			}
		case <-time.After(2 * time.Second):
			close(finish)
			r.Close()
			t.Fatal("blocked active stream")
		}
	}
}
