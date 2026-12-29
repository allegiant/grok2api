package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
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

const feedbackLayoutClaim = "`Close` 左边还有空白，选中色没盖住整段文字。我把底部按钮改成每个字独立浮层，并藏掉弹窗光标。\n  \n  \n" +
	"```text\nClose   Accept and Finish   Resolve Manually\n```\n\n" +
	"现在选中按钮是实心高亮，`Close` 左右两端不再露出原文字颜色。`h` 会回到上面的 `Accept`。\n\n请完全退出编辑器再打开验收仓库，按 `空格 gm`。"

func TestAgentTurnBriefCorrection(t *testing.T) {
	for _, prompt := range []string{"还是有问题", "好像还是有问题的。", "仍然有问题啊"} {
		q := inspectQualityRequest([]byte(feedbackRequest(prompt)), 8)
		if !q.agentAction || !q.agentTools.editFeedback {
			t.Errorf("missed post-edit feedback %q", prompt)
		}
	}
	req := feedbackRequest("还是有问题")
	for _, invalid := range []string{
		feedbackRequest("还是有问题吗？"), feedbackRequest("还是有问题，先别动"),
		feedbackRequest("为什么还是有问题"), agentInput(audit.OperationResponses, "还是有问题"),
		strings.ReplaceAll(req, "StrReplace", "Read"),
		strings.Replace(req, "File updated successfully.", "Permission denied", 1),
		strings.Replace(req, `],"tools"`, `,{"role":"user","content":"还是有问题"}],"tools"`, 1),
		strings.Replace(req, `"store":false`, `"store":true`, 1),
	} {
		if inspectQualityRequest([]byte(invalid), 8).agentAction {
			t.Fatalf("unsafe brief correction: %s", invalid)
		}
	}
}

func TestAgentTurnFeedbackDelayedStart(t *testing.T) {
	for _, tc := range []struct {
		delay time.Duration
		retry bool
	}{{18 * time.Second, true}, {25 * time.Second, false}} {
		synctest.Test(t, func(t *testing.T) {
			q := inspectQualityRequest([]byte(feedbackRequest(feedbackPrompt)), 8)
			// Six seconds were already spent acquiring the account and headers.
			a := &agentInspection{ctx: t.Context(), startedAt: time.Now().Add(-6 * time.Second), peek: true, stream: true,
				sample: continuationSample{agentAction: true, agentTools: q.agentTools}}
			r, w := io.Pipe()
			wire := feedbackSSE("我把按钮改成蓝色。", 0)
			cut := strings.Index(wire, `data: {"type":"response.output_text.delta"`)
			go func() {
				defer w.Close()
				_, _ = io.WriteString(w, wire[:cut])
				time.Sleep(tc.delay)
				_, _ = io.WriteString(w, wire[cut:])
			}()
			out := a.wrap(r)
			defer out.Close()
			got, err := io.ReadAll(out)
			if err != nil || string(got) != wire || a.missed != tc.retry {
				t.Fatalf("delay=%s retry=%t err=%v", tc.delay, a.missed, err)
			}
		})
	}
}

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
		{"brief layout", feedbackLayoutClaim, 0, 2},
		{"brief recap", "上次我把按钮改成蓝色了。", 0, 1},
		{"brief clarification", "我把按钮改成蓝色后，哪里还有问题？", 0, 1},
		{"brief request for evidence", "我把按钮改成蓝色了。请发一张截图。", 0, 1},
		{"brief fenced claim", "```text\n我把按钮改成蓝色   标题\n```", 0, 1},
		{"brief real code", "我把按钮改成蓝色。\n```text\ncolor = 'blue'\n```", 0, 1},
		{"brief reasoned", feedbackLayoutClaim, 10, 1},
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
			if strings.HasPrefix(tc.name, "brief ") {
				body = []byte(feedbackRequest("还是有问题"))
			}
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

func TestAgentTurnConsoleEditReview(t *testing.T) {
	const edit = `{"type":"function_call","name":"StrReplace","call_id":"next","arguments":"{\"path\":\"sample.lua\",\"old_str\":\"abc\",\"new_str\":\"xyz\"}"}`
	var history strings.Builder
	for i := range 686 {
		fmt.Fprintf(&history, `{"type":"function_call","name":"lookup","call_id":"r%[1]d","arguments":"{}"},{"type":"function_call_output","call_id":"r%[1]d","output":"ok"},`, i)
	}
	req := strings.Replace(feedbackRequest("还是有问题"), `"input":[`, `"input":[`+history.String(), 1)
	req = strings.Replace(req, `{"role":"assistant"`, `{"type":"function_call","name":"Shell","call_id":"test","arguments":"{}"},{"type":"function_call_output","call_id":"test","output":"exit: 0"},{"role":"assistant"`, 1)
	body := []byte(strings.Replace(req, `"tools":[`, `"tools":[{"type":"function","name":"Shell"},`, 1))
	claim := feedbackSSE(feedbackLayoutClaim, 0)
	for _, tc := range []struct {
		name, second string
		withhold     bool
	}{
		{"repeated claim", strings.ReplaceAll(claim, `"id":"r"`, `"id":"repeat"`), true},
		{"actual tool", continuationSSE("tool", edit, 0), false},
		{"clarification", feedbackSSE("请发一张截图。", 0), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, ids := newStallRetryFixture(t)
			s, id := f.service, ids[0]
			s.UpdateMaxAttempts(5)
			p := s.pool
			ranks := inspectionRanks{id: inspectionFresh, ids[1]: inspectionValid}
			p.ranks = ranks
			p.historyRanks = inspectionRanks{id: inspectionRepeated}
			f.adapter.responses[id] = []scriptedBuildResponse{
				{status: 200, body: claim}, {status: 200, body: tc.second}, {err: context.DeadlineExceeded},
			}
			r, err := s.CreateResponse(t.Context(), Input{ClientKey: f.key, PublicModel: "Console/grok-4.7", RequestID: "editor", Streaming: true, Body: body})
			if err != nil {
				t.Fatal(err)
			}
			got, err := io.ReadAll(r.Body)
			r.Finalize(Usage{Reported: true, InputTokens: 238287, OutputTokens: 99}, "answer", "")
			r.Body.Close()
			if calls := f.adapter.Attempts(); len(calls) != 2 || calls[0] != id || calls[1] != id || err != nil || string(got) != tc.second {
				t.Fatalf("attempts=%v err=%v expected second response", calls, err)
			}
			for _, sent := range f.adapter.requestBodies {
				if !bytes.Equal(body, sent) {
					t.Fatal("original request changed")
				}
			}
			if len(s.continuationCheck.queue) != 1 {
				t.Fatal("expected one independent review")
			}
			job := <-s.continuationCheck.queue
			s.runContinuationJob(t.Context(), job)
			if len(f.adapter.Attempts()) != 3 || job.target.id != id || job.signal != shortFollowupStop {
				t.Fatal("missing independent check")
			}
			if ranks[id] != inspectionFresh || p.ranks[ids[1]] != inspectionValid || (p.ranks[id] == 0) != tc.withhold || (p.historyRanks[id] == 0) != tc.withhold {
				t.Fatalf("unexpected ranks: %v history=%v", p.ranks, p.historyRanks)
			}
			next := inspectionRanks{id: inspectionFresh}
			p.applyStalls(time.Now().Add(time.Minute), []account.PoolInspection{{AccountID: id, LastPass: time.Now().Add(-time.Hour)}}, next, &PoolInspectionStatus{Fresh: 1})
			if (next[id] == 0) != tc.withhold {
				t.Fatal("inconclusive review changed rank on next scan")
			}
			lease, err := s.selector.AcquirePinned(t.Context(), account.ProviderConsole, id, 0, thinkingRecoveryModel, "", true)
			if err != nil {
				t.Fatalf("no model cooldown expected: %v", err)
			}
			lease.Release()
		})
	}
}
