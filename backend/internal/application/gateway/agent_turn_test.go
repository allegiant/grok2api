package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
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
				const reply = "我会修改布局。"
				wire := agentWire(t, stream, "answer", strings.Replace(continuationText, "done", reply, 1), 0)
				if stream {
					wire = fmt.Sprintf(`data: {"type":"response.output_text.delta","delta":%q}`+"\n\n", reply) + wire
				}
				f := newQualityAttemptFixture(t, scriptedBuildResponse{status: 200, body: wire})
				a := &agentProtocolAdapter{scriptedBuildAdapter: f.adapter}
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
				res.Finalize(Usage{Reported: true, InputTokens: 32200, OutputTokens: 350, ReasoningTokensReported: true}, "answer", "")
				res.Body.Close()
				if err != nil || len(a.requests) != 1 || !bytes.Contains(b, []byte(reply)) {
					t.Fatalf("calls=%d err=%v body=%s", len(a.requests), err, b)
				}
				r := a.requests[0]
				if !bytes.Equal(r.Body, body) || r.ClientFunctionsOnly || r.SingleAttempt || len(f.service.continuationCheck.queue) != 0 {
					t.Fatal("prose changed forwarding policy")
				}
			})
		}
	}
}

func TestClientRequestDoesNotWaitForFirstChunk(t *testing.T) {
	for _, route := range []string{"Build", "Console"} {
		t.Run(route, func(t *testing.T) {
			f, ids, a := deliveryFixture(t, route)
			f.service.ConfigureZeroReasoningBlock(false)
			r, w := io.Pipe()
			defer r.Close()
			defer w.Close()
			for _, id := range ids {
				a.responses[id] = []scriptedBuildResponse{{status: 200, stream: r}}
			}
			// Withhold the entire upstream body until the gateway returns a reader.
			timer := time.AfterFunc(3*time.Second, func() { w.CloseWithError(io.ErrNoProgress) })
			defer timer.Stop()
			res, err := f.service.CreateResponse(t.Context(), Input{
				RequestID: "no-peek", PublicModel: route + "/grok-4.7", ClientKey: f.key,
				Streaming: true, Body: []byte(agentInput(audit.OperationResponses, "请修改布局，调用 lookup")),
			})
			if err != nil {
				t.Fatal(err)
			}
			defer res.Body.Close()
			if !timer.Stop() {
				t.Fatal("gateway waited for the body before forwarding")
			}
			wire := continuationSSE("answer", continuationText, 0)
			go func() { _, _ = io.WriteString(w, wire); w.Close() }()
			data, err := io.ReadAll(res.Body)
			res.Finalize(Usage{Reported: true, InputTokens: 32200, OutputTokens: 350, ReasoningTokensReported: true}, "answer", "")
			if err != nil || string(data) != wire || len(a.requests) != 1 {
				t.Fatalf("changed stream or retry: calls=%d err=%v", len(a.requests), err)
			}
		})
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
		if !q.longToolHistory || !q.shortFollowup || !q.compatTools || q.afterToolResult {
			t.Errorf("%s lost read-only history %+v", op, q)
		}
		edited := strings.ReplaceAll(body, "read_file", "edit_file")
		if other := inspectConversationQuality([]byte(edited), op, "grok-4.7", 8); other != q {
			t.Errorf("%s renaming a client function changed classification", op)
		}
		longAnswer := strings.Replace(body, "我先对比一下。", strings.Repeat("a", 2048), 1)
		for _, raw := range []string{body, longAnswer} {
			if !inspectConversationQuality([]byte(raw), op, thinkingRecoveryModel, 8).useTaskGrades() {
				t.Errorf("%s missed paired tool history after an assistant answer", op)
			}
		}
	}
}
