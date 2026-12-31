package gateway

import (
	"io"
	"testing"
)

func TestListedToolCallInFencedText(t *testing.T) {
	const request = `{"model":"grok-4.7","stream":true,"store":false,"tool_choice":"auto",
		"input":[{"role":"user","content":"请修改模拟工作区的加法函数。先用 read_file 读取，再根据实际内容用 edit_file 只替换 return 语句。"}],
		"tools":[{"type":"function","name":"read_file","parameters":{"type":"object","properties":{"path":{"type":"string"},"revision":{"type":"integer"}},"required":["path","revision"]}},
		{"type":"function","name":"edit_file"}]}`
	const block = "``` \nread_file\npath: modules/task936/panel.lua\nrevision: 560\n```"
	t.Run("delivered once without review", func(t *testing.T) {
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
		if len(s.continuationCheck.queue) != 0 {
			t.Fatal("code block triggered a tool review")
		}
	})
}
