package gateway

import (
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"
)

const revisionReceipt = "第一版已接收。收到修订，请基于原计划将 D 的耗时从 11 改为 5，其余任务耗时和全部依赖关系保持不变。按修订后的计划重新计算，调用 record_finish 提交第二版五个整数。"
const exactRetryReceipt = "工具传输失败，计划内容没有变化。请原样重试，调用 record_finish，和上次提交相同的五个参数。"

func rejectedSubmissionHistory() string {
	return strings.Replace(revisionHistory, revisionReceipt, "上一版结果错误。请重新计算，调用 record_finish 重新提交。", 1)
}

const revisionHistory = `{"model":"grok-4.7","stream":true,"store":false,"reasoning":{"effort":"xhigh","summary":"detailed"},"tool_choice":"auto",
"tools":[{"type":"function","name":"read_plan"},{"type":"function","name":"record_finish"}],
"input":[{"role":"user","content":"calculate the schedule"},
{"type":"function_call","call_id":"a","name":"read_plan","arguments":"{}"},
{"type":"function_call_output","call_id":"a","output":"original plan"},
{"type":"reasoning","encrypted_content":"private"},
{"type":"function_call","call_id":"b","name":"record_finish","arguments":"{\"e\":15,\"f\":18,\"g\":24,\"j_start\":25,\"j_end\":29}"},
{"type":"function_call_output","call_id":"b","output":"` + revisionReceipt + `"}]}`

const repeatedSubmission = `{"type":"function_call","name":"record_finish","call_id":"copy","arguments":"{ \"j_end\":29, \"f\":18, \"e\":15, \"g\":24, \"j_start\":25 }"}`
const repeatedLookup = `{"type":"function_call","name":"read_plan","call_id":"read_again","arguments":"{}"}`

func revisionResponse(call string, reasoning, output int) scriptedBuildResponse {
	items := call
	if reasoning > 0 {
		items = fmt.Sprintf(`{"type":"reasoning","encrypted_content":"%s"},%s`, strings.Repeat("x", 11506), call)
	}
	return scriptedBuildResponse{status: http.StatusOK, reasoningEffort: "xhigh", body: sse(
		fmt.Sprintf(`data: {"type":"response.completed","response":{"status":"completed","output":[%s],"usage":{"output_tokens":%d,"output_tokens_details":{"reasoning_tokens":%d}}}}`, items, output, reasoning))}
}

func TestToolReceiptsDoNotControlDelivery(t *testing.T) {
	for _, tc := range []struct{ name, history, call string }{
		{"rejected", rejectedSubmissionHistory(), repeatedSubmission},
		{"requested resubmission", strings.Replace(revisionHistory, revisionReceipt, exactRetryReceipt, 1), repeatedSubmission},
		{"lookup", revisionHistory, repeatedLookup},
		{"plain result", strings.Replace(revisionHistory, revisionReceipt, "ok", 1), repeatedSubmission},
	} {
		t.Run(tc.name, func(t *testing.T) {
			response := revisionResponse(tc.call, 2339, 2367)
			f := newQualityAttemptFixture(t, response, scriptedBuildResponse{status: 500})
			f.service.UpdateQualityRetry(QualityRetryRuntime{Enabled: true, MaxAttempts: 3, AutoDisable: true, RetryBudget: 45 * time.Second})
			var logs strings.Builder
			f.service.SetLogger(slog.New(slog.NewJSONHandler(&logs, nil)))
			r, err := f.service.CreateResponse(t.Context(), Input{RequestID: "receipt", PublicModel: "grok-4.7", ClientKey: f.key, Streaming: true, PromptCacheKey: "session", Body: []byte(tc.history)})
			if err != nil {
				t.Fatal(err)
			}
			data, err := io.ReadAll(r.Body)
			r.Finalize(Usage{Reported: true, ReasoningTokens: 2339, OutputTokens: 2367}, "", "")
			r.Body.Close()
			if err != nil || string(data) != response.body || len(f.adapter.Attempts()) != 1 || string(f.adapter.requestBodies[0]) != tc.history {
				t.Fatalf("receipt affected delivery, attempts=%v err=%v", f.adapter.Attempts(), err)
			}
			if strings.Contains(logs.String(), revisionReceipt) || strings.Contains(logs.String(), "j_start") || strings.Contains(logs.String(), "quality_verification_requested") {
				t.Fatal("request content leaked or receipt triggered verification")
			}
		})
	}
}
