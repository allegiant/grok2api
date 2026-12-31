package gateway

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"testing"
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

const feedbackLayoutClaim = "`Close` 左边还有空白，选中色没盖住整段文字。我把底部按钮改成每个字独立浮层，并藏掉弹窗光标。\n  \n  \n" +
	"```text\nClose   Accept and Finish   Resolve Manually\n```\n\n" +
	"现在选中按钮是实心高亮，`Close` 左右两端不再露出原文字颜色。`h` 会回到上面的 `Accept`。\n\n请完全退出编辑器再打开验收仓库，按 `空格 gm`。"

func feedbackSSE(text string, n int) string {
	quoted, _ := json.Marshal(text)
	item := strings.Replace(continuationText, `"done"`, string(quoted), 1)
	return fmt.Sprintf(`data: {"type":"response.created","response":{"id":"r","instructions":%q}}`+"\n\n", strings.Repeat("x", 185<<10)) +
		fmt.Sprintf(`data: {"type":"response.output_text.delta","delta":%s}`+"\n\n", quoted) + continuationSSE("r", item, n)
}

func TestClientProseIsNotToolPolicy(t *testing.T) {
	const request = `{"model":"grok-4.7","stream":true,"store":false,"tool_choice":"auto","input":[{"role":"user","content":"调用 apply_layout"}],"tools":[{"type":"function","name":"apply_layout","parameters":{"type":"object","properties":{"layout":{"type":"string"}},"required":["layout"]}}]}`
	for _, route := range []string{"Build", "Console"} {
		for _, tc := range []struct {
			name, body, reply string
			reason            int
		}{
			{"name in prompt", request, "布局已提交！", 55},
			{"tool syntax in text", request, "call apply_layout with layout is merge_table_v2", 0},
			{"shorthand", request, "apply_layout: merge_table_v2", 0},
			{"other language", strings.Replace(request, "调用 apply_layout", "Please call apply_layout", 1), "I will apply the update.", 0},
			{"renamed tool", strings.ReplaceAll(request, "apply_layout", "custom_operation"), "custom_operation: merge_table_v2", 0},
			{"feedback", feedbackRequest(feedbackPrompt), "我改成蓝色。", 0},
			{"brief feedback", feedbackRequest("还是有问题"), feedbackLayoutClaim, 0},
		} {
			t.Run(route+"/"+tc.name, func(t *testing.T) {
				f, ids, a := deliveryFixture(t, route)
				f.service.ConfigureZeroReasoningBlock(false)
				if f.service.pool == nil {
					f.service.pool = &poolInspector{}
				}
				quoted, _ := json.Marshal(tc.reply)
				wire := continuationSSE("r", strings.Replace(continuationText, `"done"`, string(quoted), 1), tc.reason)
				for _, id := range ids {
					a.responses[id] = []scriptedBuildResponse{{status: 200, body: wire}}
				}
				res, err := f.service.CreateResponse(t.Context(), Input{ClientKey: f.key, PublicModel: route + "/grok-4.7", RequestID: "prose", Streaming: true, Body: []byte(tc.body)})
				if err != nil {
					t.Fatal(err)
				}
				got, err := io.ReadAll(res.Body)
				res.Finalize(Usage{Reported: true, InputTokens: 32200, OutputTokens: 350, ReasoningTokens: int64(tc.reason), ReasoningTokensReported: true}, "r", "")
				res.Body.Close()
				if err != nil || !bytes.Equal(got, []byte(wire)) || len(a.requests) != 1 || !bytes.Equal(a.requests[0].Body, []byte(tc.body)) {
					t.Fatalf("changed or retried reply, attempts=%v, err=%v", a.Attempts(), err)
				}
				if len(f.service.continuationCheck.queue) != 0 || !f.service.pool.stalled[a.requests[0].Credential.ID].IsZero() {
					t.Fatal("user language triggered a review or a penalty")
				}
			})
		}
	}
}
