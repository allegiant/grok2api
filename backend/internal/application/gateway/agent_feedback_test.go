package gateway

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/audit"
	"github.com/chenyme/grok2api/backend/internal/infra/provider"
)

func feedbackRequest(prompt string) string {
	return fmt.Sprintf(`{"model":"grok-4.7","store":false,"stream":true,"input":[
        {"role":"user","content":"请修改按钮"},
        {"type":"function_call","name":"StrReplace","call_id":"c","arguments":"{}"},
        {"type":"function_call_output","call_id":"c","output":"File updated successfully."},
        {"role":"assistant","content":"修改已完成。"},
        {"role":"user","content":[{"type":"input_text","text":%q}]}
    ],"tools":[{"type":"function","name":"StrReplace"},{"type":"function","name":"lookup"}]}`, "<user_query>\n"+prompt+"\n</user_query>")
}

const feedbackPrompt = "还有问题呀，高亮后的标签对比度太低了"

func TestAgentTurnFeedbackScope(t *testing.T) {
	req := feedbackRequest(feedbackPrompt)
	if !inspectQualityRequest([]byte(req), 8).agentAction {
		t.Fatal("post-edit correction missed")
	}
	for _, invalid := range []string{
		feedbackRequest("还有问题吗？"), feedbackRequest("还有问题，先别改"), feedbackRequest("还有问题，解释一下原因"),
		feedbackRequest("还有问题，先不要执行"), feedbackRequest("还有问题"), feedbackRequest("修改完了吗"),
		feedbackRequest("还有问题，算了先这样"), feedbackRequest("还是不行，先停一下"),
		feedbackRequest("还有问题，能否先说说思路"), feedbackRequest("还有问题，先讨论一下"),
		strings.ReplaceAll(req, "StrReplace", "Read"),
		strings.Replace(req, "File updated successfully.", "Permission denied", 1),
		strings.Replace(req, `"store":false`, `"store":true`, 1),
		strings.Replace(req, `"role":"assistant"`, `"role":"user"`, 1),
		strings.Replace(req, `],"tools"`, `,{"type":"function_call","name":"StrReplace","call_id":"cs","arguments":"{}"},{"type":"function_call_output","call_id":"cs","output":"success"}],"tools"`, 1),
		agentInput(audit.OperationResponses, feedbackPrompt),
	} {
		if inspectQualityRequest([]byte(invalid), 8).agentAction {
			t.Fatalf("unsafe feedback: %s", invalid)
		}
	}
}

func feedbackSSE(text string, n int) string {
	quoted, _ := json.Marshal(text)
	item := strings.Replace(continuationText, `"done"`, string(quoted), 1)
	return fmt.Sprintf(`data: {"type":"response.created","response":{"id":"r","instructions":%q}}`+"\n\n", strings.Repeat("x", 185<<10)) +
		fmt.Sprintf(`data: {"type":"response.output_text.delta","delta":%s}`+"\n\n", quoted) + continuationSSE("r", item, n)
}

func TestAgentTurnFeedbackRetry(t *testing.T) {
	layout := "选中的按钮看不清，我改成更深的蓝色。\n" + strings.Repeat("控件 ", 94) + "`Apply` 使用深色背景。"
	req := feedbackRequest(feedbackPrompt)
	for _, tc := range []struct {
		name, text   string
		reason, want int
	}{
		{"promise", layout, 0, 2},
		{"after quota handoff", layout, 0, 3},
		{"no pledge", "两个按钮的对比度很小，浅色背景上的文字不明显。", 0, 1},
		{"permission", "我改成蓝色，需要你确认。", 0, 1},
		{"quoted", "`我改成蓝色。`", 0, 1},
		{"code", "我改成蓝色。\n```lua\nprint(1)\n```", 0, 1},
		{"reasoned", layout, 123, 1},
		{"long", layout + strings.Repeat("控件", 125), 0, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wire := feedbackSSE(tc.text, tc.reason)
			body := []byte(req)
			attempts := []scriptedBuildResponse{{status: 200, body: wire}, {status: 200, body: "other"}}
			start := 0
			if tc.want == 3 {
				// Include a long, fully paired history before the last edit.
				var history strings.Builder
				for i := range 559 {
					fmt.Fprintf(&history, `{"type":"function_call","name":"lookup","call_id":"r%[1]d","arguments":"{}"},{"type":"function_call_output","call_id":"r%[1]d","output":"ok"},`, i)
				}
				body = []byte(strings.Replace(req, `"input":[`, `"input":[`+history.String(), 1))
				attempts = append([]scriptedBuildResponse{{status: 402, body: `{"error":{"code":"spending-limit"}}`}}, attempts...)
				start = 1
			}
			f := newQualityAttemptFixture(t, attempts...)
			id := f.credentials[start].ID
			second := continuationSSE("ok", continuationCall, 0)
			f.adapter.responses[id] = append(f.adapter.responses[id], scriptedBuildResponse{status: 200, body: second})
			a := &agentProtocolAdapter{scriptedBuildAdapter: f.adapter}
			f.service.providers = provider.NewRegistry(a)
			f.service.ConfigureContinuationCheck("cooldown")
			res, err := f.service.CreateResponse(t.Context(), Input{PublicModel: "grok-4.7", Streaming: true, RequestID: "test-feedback", ClientKey: f.key, Body: body})
			if err != nil {
				t.Fatal(err)
			}
			b, err := io.ReadAll(res.Body)
			res.Finalize(Usage{Reported: true, InputTokens: 32200, OutputTokens: 350}, "ok", "")
			res.Body.Close()
			wantBody := wire
			if tc.want > 1 {
				wantBody = second
			}
			if err != nil || len(a.requests) != tc.want || string(b) != wantBody {
				t.Fatalf("requests=%d want=%d err=%v", len(a.requests), tc.want, err)
			}
			for _, r := range a.requests[start:] {
				if !bytes.Equal(r.Body, body) || r.Credential.ID != id {
					t.Fatal("changed request or account")
				}
			}
		})
	}
}

func TestAgentTurnFeedbackSlowText(t *testing.T) {
	q := inspectQualityRequest([]byte(feedbackRequest(feedbackPrompt)), 8)
	a := &agentInspection{ctx: t.Context(), peek: q.agentAction, stream: true, sample: continuationSample{agentAction: q.agentAction, agentTools: q.agentTools}}
	r, w := io.Pipe()
	text := "选中状态不明显，我改成蓝色。"
	wire := feedbackSSE(text, 0)
	cut := strings.Index(wire, `data: {"type":"response.completed"`)
	go func() {
		defer w.Close()
		if _, err := io.WriteString(w, wire[:cut]); err != nil {
			return
		}
		time.Sleep(1500 * time.Millisecond)
		_, _ = io.WriteString(w, wire[cut:])
	}()
	out := a.wrap(r)
	defer out.Close()
	got, err := io.ReadAll(out)
	if err != nil || string(got) != wire || !a.missed {
		t.Fatalf("split reply missed, err=%v", err)
	}
}
