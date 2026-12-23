package gateway

import (
	"encoding/json"
	"errors"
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
const correctedSubmission = `{"type":"function_call","name":"record_finish","call_id":"new","arguments":"{\"e\":15,\"f\":16,\"g\":22,\"j_start\":22,\"j_end\":26}"}`

func revisionResponse(call string, reasoning, output int) scriptedBuildResponse {
	items := call
	if reasoning > 0 {
		items = fmt.Sprintf(`{"type":"reasoning","encrypted_content":"%s"},%s`, strings.Repeat("x", 11506), call)
	}
	return scriptedBuildResponse{status: http.StatusOK, reasoningEffort: "xhigh", body: sse(
		fmt.Sprintf(`data: {"type":"response.completed","response":{"status":"completed","output":[%s],"usage":{"output_tokens":%d,"output_tokens_details":{"reasoning_tokens":%d}}}}`, items, output, reasoning))}
}

func TestToolRevisionRetry(t *testing.T) {
	for _, tc := range []struct {
		name, rule string
		bad        scriptedBuildResponse
	}{
		{"stale submission with reasoning", "repeated_tool_submission", revisionResponse(repeatedSubmission, 2339, 2367)},
		{"old lookup below zero reasoning floor", "repeated_tool_lookup", revisionResponse(repeatedLookup, 0, 6)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			good := revisionResponse(correctedSubmission, 917, 945)
			f := newQualityAttemptFixture(t, tc.bad, good)
			f.service.UpdateQualityRetry(QualityRetryRuntime{Enabled: true, MaxAttempts: 3, AutoDisable: true, RetryBudget: 45 * time.Second})
			var logs strings.Builder
			f.service.SetLogger(slog.New(slog.NewJSONHandler(&logs, nil)))
			history := revisionHistory
			if tc.rule == qualityRepeatedSubmissionRule {
				history = rejectedSubmissionHistory()
			}
			r, err := f.service.CreateResponse(t.Context(), Input{RequestID: "revision", PublicModel: "grok-4.7", ClientKey: f.key, Streaming: true, PromptCacheKey: "session", Body: []byte(history)})
			if err != nil {
				t.Fatal(err)
			}
			defer r.Body.Close()
			data, err := io.ReadAll(r.Body)
			r.Finalize(Usage{Reported: true, ReasoningTokens: 917, OutputTokens: 945}, "", "")
			ids := f.adapter.Attempts()
			if err != nil || string(data) != good.body || len(ids) != 2 || ids[0] == ids[1] {
				t.Fatalf("expected only corrected call from a second account, attempts=%v, err=%v", ids, err)
			}
			keys := f.adapter.PromptCacheKeys()
			if keys[0] != keys[1] || string(f.adapter.requestBodies[0]) != string(f.adapter.requestBodies[1]) || len(f.adapter.ReasoningReplayClears()) != 0 {
				t.Fatal("revision retry changed logical session or history")
			}
			if !strings.Contains(logs.String(), tc.rule) || strings.Contains(logs.String(), revisionReceipt) || strings.Contains(logs.String(), "j_start") || strings.Contains(logs.String(), "quality_verification_requested") {
				t.Fatal("missing safe retry reason or leaked request content")
			}
			for _, id := range ids {
				a, err := f.accounts.Get(t.Context(), id)
				if err != nil || !a.Enabled || a.LastError != "" || a.CooldownUntil != nil {
					t.Fatalf("unexpected account penalty on %d, err=%v", id, err)
				}
			}
			records, _, err := f.audits.List(t.Context(), 0, 10)
			if err != nil || len(records) != 2 {
				t.Fatalf("audits=%d, err=%v", len(records), err)
			}
			for _, record := range records {
				if record.AccountID != nil && *record.AccountID == ids[0] && record.ErrorCode != ErrorQualityDegraded {
					t.Fatal("withheld call not audited")
				}
			}
		})
	}
}

func TestToolRevisionExhaustion(t *testing.T) {
	for _, tc := range []struct {
		name               string
		budget             time.Duration
		accounts, attempts int
	}{
		{"no replacement", 0, 1, 1},
		{"no remaining time", time.Nanosecond, 3, 1},
		{"at most one replacement", 45 * time.Second, 3, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bad := revisionResponse(repeatedSubmission, 2339, 2367)
			f := newQualityAttemptFixture(t, []scriptedBuildResponse{bad, bad, bad}[:tc.accounts]...)
			f.service.UpdateQualityRetry(QualityRetryRuntime{Enabled: true, MaxAttempts: 5, OnExhausted: qualityRetryFailOpen, RetryBudget: tc.budget})
			r, err := f.service.CreateResponse(t.Context(), Input{RequestID: "exhaust", PublicModel: "grok-4.7", ClientKey: f.key, Streaming: true, Body: []byte(rejectedSubmissionHistory())})
			if r != nil {
				defer r.Body.Close()
			}
			var failure *UpstreamFailure
			if r != nil || !errors.As(err, &failure) || failure.Code != ErrorQualityDegraded || failure.HTTPStatus != 503 || failure.RetryAfter != 0 || len(f.adapter.Attempts()) != tc.attempts {
				t.Fatalf("expected closed rejection after %d tries without a continuation pause, got attempts=%v err=%v", tc.attempts, f.adapter.Attempts(), err)
			}
		})
	}
}

func TestToolRevisionScope(t *testing.T) {
	receipt := func(result string) string { return strings.Replace(revisionHistory, revisionReceipt, result, 1) }
	replace := func(from, to string) string { return strings.Replace(revisionHistory, from, to, 1) }
	for _, tc := range []struct {
		name, body string
		enabled    bool
	}{
		{"Chinese", revisionHistory, true},
		{"English", receipt("The input changed. Recalculate and resubmit. Call record_finish."), true},
		{"text part", replace(`"`+revisionReceipt+`"`, `[{"type":"input_text","text":"`+revisionReceipt+`"}]`), true},
		{"normal receipt", receipt("ok"), false},
		{"ordinary read", receipt("The file changed. Recalculate and call record_finish to read its current state."), false},
		{"poll", receipt("Updated. Recalculate and resubmit later. Poll using call record_finish."), false},
		{"retry", receipt(revisionReceipt + "请原样重试。"), false},
		{"conditional rejection", receipt("If the previous answer was wrong, recalculate and call record_finish to submit."), false},
		{"new user", replace(`}]}`, `},{"role":"user","content":"retry"}]}`), false},
		{"hosted", replace(`"tools":[`, `"tools":[{"type":"web_search"},`), false},
		{"stored", replace(`"store":false`, `"store":true`), false},
		{"bound", replace(`"store":false`, `"store":false,"previous_response_id":"old"`), false},
		{"forced tool", replace(`"auto"`, `"required"`), false},
		{"unpaired", replace(`"call_id":"b"`, `"call_id":"c"`), false},
		{"failed receipt", replace(`"output":"第一版`, `"status":"failed","output":"第一版`), false},
		{"other target", receipt("收到修订，重新计算，调用 record_finish_v2 提交新版"), false},
		{"no named target", receipt("收到修订，重新计算并提交新版"), false},
		{"too long", receipt(revisionReceipt + strings.Repeat("x", 4096)), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if !json.Valid([]byte(tc.body)) {
				t.Fatal("invalid fixture")
			}
			if got := inspectQualityRequest([]byte(tc.body), 8).revision != nil; got != tc.enabled {
				t.Fatalf("revision check enabled=%v", got)
			}
		})
	}
}

func TestToolRevisionStream(t *testing.T) {
	const summary = `data: {"type":"response.reasoning_summary_text.delta","delta":"Checking"}`
	const done = `data: {"type":"response.output_item.done","item":` + repeatedSubmission + `}`
	const completed = `data: {"type":"response.completed","response":{}}`
	const cipher = `data: {"type":"response.output_item.done","item":{"type":"reasoning","encrypted_content":"`
	const args = `data: {"type":"response.function_call_arguments.done","item_id":"i","arguments":"{}"}`
	const delta = `data: {"type":"response.function_call_arguments.delta","item_id":"i","delta":"{"}`
	cfg := normalizeQualityRetry(QualityRetryRuntime{})
	rev := inspectQualityRequest([]byte(rejectedSubmissionHistory()), 8).revision
	if rev == nil {
		t.Fatal("missing revision")
	}
	for _, first := range []string{summary, cipher + strings.Repeat("a", 512) + `"}}`} {
		// Inspect between packets. A reply may cross the hold deadline before
		// the first tool argument, and then repeat the call in its snapshot.
		s := qualityScanState{protocol: qualityProtocolResponses, reasoningExpected: true, holdExpired: true, revision: toolRevisionScan{request: rev}}
		for _, frame := range []string{first, delta, done} {
			wire := sse(frame)
			ObserveQualityChunk(&s, []byte(wire[:len(wire)/2]))
			ObserveQualityChunk(&s, []byte(wire[len(wire)/2:]))
			if v, o := s.classify(s.signals(), cfg); v != QualityWait {
				t.Fatalf("early handoff %v %s", v, o.rule)
			}
		}
		ObserveQualityChunk(&s, []byte(revisionResponse(repeatedSubmission, 2339, 2367).body))
		v, o := s.classify(s.signals(), cfg)
		if v != QualityWithhold || o.rule != qualityRepeatedSubmissionRule || o.needsVerification() || o.penalizesAccount() || o.isConfirmedContinuationFailure() {
			t.Fatalf("unexpected final decision %v %s", v, o.rule)
		}
	}
	for _, tc := range []struct {
		name, wire, want string
	}{
		{"usage-only completion after item", sse(done, completed), qualityRepeatedSubmissionRule},
		{"just arguments", sse(args, completed), ""},
		{"incomplete", sse(done, `data: {"type":"response.incomplete"}`), ""},
		{"failed status", sse(done, `data: {"type":"response.completed","response":{"status":"failed"}}`), ""},
		{"two items", sse(done, done, completed), ""},
		{"conflicting final", sse(done) + revisionResponse(correctedSubmission, 40, 52).body, ""},
		{"parallel snapshot", revisionResponse(repeatedSubmission+","+correctedSubmission, 40, 52).body, ""},
		{"mixed text", sse(`data: {"type":"response.output_text.delta","delta":"Found it"}`) + revisionResponse(repeatedSubmission, 40, 52).body, ""},
		{"unrelated lookup", revisionResponse(strings.Replace(repeatedLookup, "read_plan", "read_other", 1), 0, 6).body, ""},
		{"lookup with reasoning", revisionResponse(repeatedLookup, 1, 7).body, ""},
		{"lookup with visible evidence", sse(summary) + revisionResponse(repeatedLookup, 0, 6).body, ""},
		{"no usage", sse(`data: {"type":"response.output_item.done","item":`+repeatedLookup+`}`, completed), ""},
		{"normal zero rule retains priority", revisionResponse(repeatedLookup, 0, 8).body, qualityZeroReasoningToolRule},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := qualityScanState{protocol: qualityProtocolResponses, reasoningExpected: true, revision: toolRevisionScan{request: rev}}
			ObserveQualityChunk(&s, []byte(tc.wire))
			v, o := s.classify(s.signals(), cfg)
			if tc.want != "" && (v != QualityWithhold || o.rule != tc.want) || tc.want == "" && v != QualityDeliver {
				t.Fatalf("verdict %v, rule %s", v, o.rule)
			}
		})
	}
}

func TestToolRevisionAllowsRefresh(t *testing.T) {
	for _, body := range []string{
		strings.ReplaceAll(revisionHistory, "read_plan", "wait"),
		strings.ReplaceAll(revisionHistory, "read_plan", "get_status"),
		strings.Replace(revisionHistory, revisionReceipt, "请先重新读取计划。"+revisionReceipt, 1),
		strings.Replace(revisionHistory, revisionReceipt, "先执行 read_plan。"+revisionReceipt, 1),
		strings.Replace(revisionHistory, revisionReceipt, "请先刷新计划。"+exactRetryReceipt, 1),
		strings.Replace(revisionHistory, revisionReceipt, "先执行 read_plan。"+exactRetryReceipt, 1),
	} {
		rev := inspectQualityRequest([]byte(body), 8).revision
		if rev == nil || rev.lookup != "" {
			t.Fatal("expected to check only the submission, leaving the preceding call available")
		}
	}
}

func TestToolRevisionPreciseArguments(t *testing.T) {
	history := strings.ReplaceAll(revisionHistory, "record_finish", "send_result")
	history = strings.Replace(history, `\"e\":15`, `\"e\":9007199254740993`, 1)
	rev := inspectQualityRequest([]byte(history), 8).revision
	if rev == nil {
		t.Fatal("missing revision")
	}
	for _, n := range []string{"9007199254740993", "9007199254740992"} {
		var item qualityResponsesOutputItem
		call := strings.ReplaceAll(repeatedSubmission, "record_finish", "send_result")
		if err := json.Unmarshal([]byte(strings.Replace(call, `\"e\":15`, `\"e\":`+n, 1)), &item); err != nil {
			t.Fatal(err)
		}
		if matched := rev.match([]qualityResponsesOutputItem{item}) != ""; matched != (n == "9007199254740993") {
			t.Fatalf("incorrect match for %s", n)
		}
	}
}

func TestExplicitToolRetryDelivery(t *testing.T) {
	for _, receipt := range []string{
		exactRetryReceipt,
		"此前提交未送达。请原样重试，调用 record_finish 重新提交结果。",
		"Delivery failed. Call record_finish again with exactly the same arguments.",
	} {
		f := newQualityAttemptFixture(t, revisionResponse(repeatedSubmission, 0, 28), revisionResponse(correctedSubmission, 20, 48))
		f.service.UpdateQualityRetry(QualityRetryRuntime{Enabled: true, MaxAttempts: 2, AutoDisable: true})
		var logs strings.Builder
		f.service.SetLogger(slog.New(slog.NewJSONHandler(&logs, nil)))
		body := strings.Replace(revisionHistory, revisionReceipt, receipt, 1)
		r, err := f.service.CreateResponse(t.Context(), Input{RequestID: "exact-retry", PublicModel: "grok-4.7", ClientKey: f.key, Streaming: true, Body: []byte(body)})
		if err != nil {
			t.Fatal(err)
		}
		data, err := io.ReadAll(r.Body)
		r.Finalize(Usage{Reported: true, OutputTokens: 28}, "", "")
		r.Body.Close()
		ids := f.adapter.Attempts()
		if err != nil || len(ids) != 1 || string(data) != revisionResponse(repeatedSubmission, 0, 28).body {
			t.Fatalf("expected unmodified resubmission with one model attempt, got %v, err %v", ids, err)
		}
		a, err := f.accounts.Get(t.Context(), ids[0])
		if err != nil || !a.Enabled || a.LastError != "" || a.CooldownUntil != nil || !strings.Contains(logs.String(), "requested_tool_resubmission") {
			t.Fatalf("unexpected health change or missing retry diagnosis, err=%v", err)
		}
	}
}

func TestQuickResubmissionVerification(t *testing.T) {
	for _, tc := range []struct {
		name, answer string
		pass         bool
	}{
		{"both probes pass", verificationCall, true},
		{"wrong tool", strings.Replace(verificationCall, "add", "edit", 1), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			submission := revisionResponse(repeatedSubmission, 0, 28)
			f := newQualityAttemptFixture(t, submission)
			id := f.credentials[0].ID
			f.service.SetThinkingRecoveryKey(f.key.ID)
			f.service.UpdateQualityRetry(QualityRetryRuntime{Enabled: true, MaxAttempts: 3, AutoDisable: true, AccountCooldown: 24 * time.Hour})
			var logs strings.Builder
			f.service.SetLogger(slog.New(slog.NewJSONHandler(&logs, nil)))
			body := strings.Replace(revisionHistory, revisionReceipt, exactRetryReceipt, 1)
			r, err := f.service.CreateResponse(t.Context(), Input{RequestID: "quick-retry", PublicModel: "grok-4.7", ClientKey: f.key, Streaming: true, Body: []byte(body)})
			if err != nil {
				t.Fatal(err)
			}
			defer r.Body.Close()
			r.MarkFirstToken()
			data, err := io.ReadAll(r.Body)
			if err != nil || string(data) != submission.body || len(f.adapter.Attempts()) != 1 {
				t.Fatalf("altered delivery or extra request: %v", err)
			}
			if strings.Contains(logs.String(), "quality_verification_requested") {
				t.Fatal("probe scheduled before successful delivery")
			}
			usage := Usage{Reported: true, OutputTokens: 28, TotalTokens: 28}
			r.Finalize(usage, "", "")
			r.Finalize(usage, "", "")
			if strings.Count(logs.String(), "quality_verification_requested") != 1 || !strings.Contains(logs.String(), "resubmission_window_ms") {
				t.Fatal("missing verification timing or duplicate scheduling")
			}
			rows, _, err := f.audits.List(t.Context(), 0, 10)
			if err != nil || len(rows) != 1 || rows[0].FirstTokenMS == nil || rows[0].OutputTokens != 28 || rows[0].ErrorCode != "" ||
				rows[0].BufferedToolCall == nil || !*rows[0].BufferedToolCall || rows[0].HasOutputSpeedSample() {
				t.Fatalf("buffered delivery lost audit data or exposed replay speed: %v", err)
			}
			c, err := f.accounts.Get(t.Context(), id)
			if err != nil || !c.Enabled || c.LastError != lastErrorMissingThinking || c.CooldownUntil == nil || time.Until(*c.CooldownUntil) <= 0 || time.Until(*c.CooldownUntil) > time.Minute+time.Second {
				t.Fatalf("expected short verification hold, got %v, err=%v", c.CooldownUntil, err)
			}
			// Advance the pending check without sleeping or replaying client data.
			past := time.Now().Add(-time.Second)
			if err := f.accounts.UpdateHealth(t.Context(), id, c.Provider, 0, &past, lastErrorMissingThinking, false); err != nil {
				t.Fatal(err)
			}
			// The isolated repository has no invalidation bus to publish the
			// simulated expiry. Reload the deadline from the same test database.
			f.service.selector.clearHealthOverrides(c.Provider, id)
			f.adapter.responses[id] = []scriptedBuildResponse{
				{status: 200, body: verificationCompleted(verificationNumber)},
				{status: 200, body: sse(verificationSummary) + verificationCompleted(tc.answer)},
			}
			f.service.verifyThinkingAccount(t.Context(), f.key, id, 37, 12)
			c, err = f.accounts.Get(t.Context(), id)
			if err != nil || !c.Enabled || len(f.adapter.Attempts()) != 3 {
				t.Fatalf("unexpected checks %v enabled=%v err=%v", f.adapter.Attempts(), c.Enabled, err)
			}
			if tc.pass {
				if c.LastError != "" || c.CooldownUntil != nil {
					t.Fatal("passing account was not restored")
				}
			} else if c.LastError != lastErrorMissingThinking || c.CooldownUntil == nil || time.Until(*c.CooldownUntil) < 24*time.Hour-5*time.Second || time.Until(*c.CooldownUntil) > 24*time.Hour+time.Second {
				t.Fatalf("wrong verification cooldown: %v", c.CooldownUntil)
			}
		})
	}
}

func TestQuickResubmissionRequiresSuccessfulDelivery(t *testing.T) {
	submit := revisionResponse(repeatedSubmission, 0, 28)
	f := newQualityAttemptFixture(t, submit)
	f.service.SetThinkingRecoveryKey(f.key.ID)
	f.service.UpdateQualityRetry(QualityRetryRuntime{Enabled: true})
	body := strings.Replace(revisionHistory, revisionReceipt, exactRetryReceipt, 1)
	r, err := f.service.CreateResponse(t.Context(), Input{RequestID: "canceled-retry", PublicModel: "grok-4.7", ClientKey: f.key, Streaming: true, Body: []byte(body)})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Body.Close()
	r.Finalize(Usage{Reported: true, OutputTokens: 28}, "", "request_canceled")
	c, err := f.accounts.Get(t.Context(), f.credentials[0].ID)
	if err != nil || !c.Enabled || c.LastError != "" || c.CooldownUntil != nil {
		t.Fatalf("canceled retry triggered verification: %v %v", c.LastError, err)
	}
}

func TestQuickResubmissionScope(t *testing.T) {
	cfg := normalizeQualityRetry(QualityRetryRuntime{Enabled: true, MinGenerationMS: 1000})
	for _, tc := range []struct {
		name, receipt, call string
		reasoning, output   int
		elapsed             time.Duration
		verify              bool
	}{
		{"quick", exactRetryReceipt, repeatedSubmission, 0, 28, 3 * time.Millisecond, true},
		{"slow", exactRetryReceipt, repeatedSubmission, 0, 28, 2 * time.Second, false},
		{"reasoned", exactRetryReceipt, repeatedSubmission, 12, 40, 0, false},
		{"requested refresh", "请先刷新计划。" + exactRetryReceipt, repeatedLookup, 0, 6, 0, false},
		{"normal revision", revisionReceipt, correctedSubmission, 233, 261, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := strings.Replace(revisionHistory, revisionReceipt, tc.receipt, 1)
			rev := inspectQualityRequest([]byte(request), 8).revision
			s := qualityScanState{protocol: qualityProtocolResponses, reasoningExpected: true, revision: toolRevisionScan{request: rev}}
			ObserveQualityChunk(&s, []byte(sse(`data: {"type":"response.function_call_arguments.delta","delta":"{"}`)))
			if s.firstToolAt.IsZero() {
				t.Fatal("missing tool start time")
			}
			s.firstToolAt = s.firstToolAt.Add(-tc.elapsed)
			ObserveQualityChunk(&s, []byte(revisionResponse(tc.call, tc.reasoning, tc.output).body))
			v, o := s.classify(s.signals(), cfg)
			if v != QualityDeliver || o.quickResubmission(cfg.MinGenerationMS) != tc.verify || o.penalizesAccount() {
				t.Fatalf("unexpected decision %v %s", v, o.rule)
			}
			if tc.verify {
				limit := cfg.MinGenerationMS
				o.resubmissionWindowMS = &limit
				if o.quickResubmission(limit) || !o.quickResubmission(limit+1) {
					t.Fatal("minimum generation window boundary ignored")
				}
				o.signals.ExplicitZeroReasoning = false
				if o.quickResubmission(limit + 1) {
					t.Fatal("missing reasoning usage treated as explicit zero")
				}
			}
		})
	}
}

func TestExplicitToolRetryLookup(t *testing.T) {
	body := []byte(strings.Replace(revisionHistory, revisionReceipt, exactRetryReceipt, 1))
	stale := revisionResponse(repeatedLookup, 0, 6)
	submit := revisionResponse(repeatedSubmission, 0, 28)
	reasoned := revisionResponse(repeatedLookup, 362, 368)
	for _, tc := range []struct {
		name          string
		first, second scriptedBuildResponse
		attempts      int
		want          string
	}{
		{"retry then submit", stale, submit, 2, submit.body},
		{"stop after one replacement", stale, stale, 2, ""},
		{"allow lookup with reasoning", reasoned, submit, 1, reasoned.body},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newQualityAttemptFixture(t, tc.first, tc.second, submit)
			f.service.UpdateQualityRetry(QualityRetryRuntime{Enabled: true, MaxAttempts: 5, AutoDisable: true, OnExhausted: qualityRetryFailOpen})
			var logs strings.Builder
			f.service.SetLogger(slog.New(slog.NewJSONHandler(&logs, nil)))
			r, err := f.service.CreateResponse(t.Context(), Input{RequestID: "retry-lookup", PublicModel: "grok-4.7", ClientKey: f.key, Streaming: true, Body: body})
			if r != nil {
				defer r.Body.Close()
			}
			if tc.want == "" {
				var failure *UpstreamFailure
				if r != nil || !errors.As(err, &failure) || failure.Code != ErrorQualityDegraded || failure.HTTPStatus != 503 {
					t.Fatalf("expected repeated lookup to be withheld, got %v", err)
				}
			} else {
				if err != nil || r == nil {
					t.Fatalf("missing response to retry receipt, err=%v", err)
				}
				data, err := io.ReadAll(r.Body)
				r.Finalize(Usage{}, "", "")
				if err != nil || string(data) != tc.want {
					t.Fatalf("unexpected response to retry receipt, err=%v", err)
				}
			}
			ids := f.adapter.Attempts()
			if len(ids) != tc.attempts || len(ids) == 2 && ids[0] == ids[1] {
				t.Fatalf("unexpected account attempts %v", ids)
			}
			if strings.Contains(logs.String(), qualityRepeatedLookupRule) != (tc.attempts == 2) || strings.Contains(logs.String(), "quality_verification_requested") {
				t.Fatal("unexpected lookup diagnosis or account verification")
			}
			for _, id := range ids {
				a, err := f.accounts.Get(t.Context(), id)
				if err != nil || !a.Enabled || a.LastError != "" || a.CooldownUntil != nil {
					t.Fatalf("unexpected account penalty on %d, err=%v", id, err)
				}
			}
		})
	}
}

func TestRevisionDoesNotImplyChangedAnswer(t *testing.T) {
	// C ends sooner, but D still determines F's start. All five answers remain correct.
	receipt := strings.Replace(revisionReceipt, "D 的耗时从 11", "C 的耗时从 6", 1)
	f := newQualityAttemptFixture(t, revisionResponse(repeatedSubmission, 2339, 2367))
	f.service.UpdateQualityRetry(QualityRetryRuntime{Enabled: true, MaxAttempts: 1})
	var logs strings.Builder
	f.service.SetLogger(slog.New(slog.NewJSONHandler(&logs, nil)))
	r, err := f.service.CreateResponse(t.Context(), Input{RequestID: "unchanged", PublicModel: "grok-4.7", ClientKey: f.key, Streaming: true, Body: []byte(strings.Replace(revisionHistory, revisionReceipt, receipt, 1))})
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(r.Body)
	r.Finalize(Usage{Reported: true, ReasoningTokens: 2339, OutputTokens: 2367}, "", "")
	r.Body.Close()
	if err != nil || string(data) != revisionResponse(repeatedSubmission, 2339, 2367).body || !strings.Contains(logs.String(), "unchanged_tool_submission") {
		t.Fatalf("expected unchanged submission without retry, err %v", err)
	}
}

func TestExplicitToolRetryBoundaries(t *testing.T) {
	const retry = "传输失败。请原样重试，调用 record_finish。"
	const item = `data: {"type":"response.output_item.done","item":` + repeatedSubmission + `}`
	const usageOnly = `data: {"type":"response.completed","response":{"usage":{"output_tokens":28,"output_tokens_details":{"reasoning_tokens":0}}}}`
	zero := func(call string) string { return revisionResponse(call, 0, 28).body }
	same := zero(repeatedSubmission)
	for _, tc := range []struct {
		name, receipt, wire string
	}{
		{"unrequested duplicate", "保存成功", same},
		{"failure only", "传输失败。调用 record_finish。", same},
		{"no failure", "请原样重试，调用 record_finish。", same},
		{"negative", "传输失败。不要原样重试，调用 record_finish。", same},
		{"conditional", "如果传输失败，请原样重试，调用 record_finish。", same},
		{"conflicting revision", retry + "收到修订，改为新版。", same},
		{"other tool", strings.Replace(retry, "record_finish", "save", 1), same},
		{"two targets", retry + "调用 read_plan。", same},
		{"malformed arguments", retry, zero(`{"type":"function_call","name":"record_finish","call_id":"c","arguments":"{"}`)},
		{"changed parameter", retry, zero(strings.Replace(repeatedSubmission, ":29", ":30", 1))},
		{"same call ID", retry, zero(strings.Replace(repeatedSubmission, `"copy"`, `"b"`, 1))},
		{"other function", retry, zero(strings.Replace(repeatedSubmission, "record_finish", "other", 1))},
		{"parallel reply", retry, zero(repeatedSubmission + "," + correctedSubmission)},
		{"inconsistent item", retry, sse(strings.Replace(item, ":29", ":30", 1)) + same},
		{"usage only", retry, sse(item, usageOnly)},
		{"mixed reply", retry, sse(`data: {"type":"response.output_text.delta","delta":"ok"}`) + same},
		{"previous answer not rejected", revisionReceipt, same},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := inspectQualityRequest([]byte(strings.Replace(revisionHistory, revisionReceipt, tc.receipt, 1)), 8)
			state := qualityScanState{protocol: qualityProtocolResponses, reasoningExpected: true, revision: toolRevisionScan{request: req.revision}}
			ObserveQualityChunk(&state, []byte(tc.wire))
			verdict, o := state.classify(state.signals(), normalizeQualityRetry(QualityRetryRuntime{}))
			if verdict != QualityWithhold || o.rule != qualityZeroReasoningToolRule || !o.penalizesAccount() {
				t.Fatalf("lost ordinary zero reasoning check: %s %s", verdict, o.rule)
			}
		})
	}
}

func TestToolRevisionPriorOutputEvidence(t *testing.T) {
	for _, tc := range []struct{ name, receipt, rule string }{
		{"inputs changed", revisionReceipt, qualityUnchangedSubmissionRule},
		{"English revision", "The input changed. Recalculate and resubmit. Call record_finish.", qualityUnchangedSubmissionRule},
		{"old values rejected", "The previous answer was wrong. Recompute and call record_finish to submit.", qualityRepeatedSubmissionRule},
		{"new values required", "参数必须不同，请重新提交，调用 record_finish。", qualityRepeatedSubmissionRule},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := inspectQualityRequest([]byte(strings.Replace(revisionHistory, revisionReceipt, tc.receipt, 1)), 8)
			state := qualityScanState{protocol: qualityProtocolResponses, reasoningExpected: true, revision: toolRevisionScan{request: req.revision}}
			cfg := normalizeQualityRetry(QualityRetryRuntime{})
			ObserveQualityChunk(&state, []byte(sse(
				`data: {"type":"response.reasoning_summary_text.delta","delta":"Checking"}`,
				`data: {"type":"response.function_call_arguments.delta","item_id":"i","delta":"{"}`,
			)))
			mustBlock := tc.rule == qualityRepeatedSubmissionRule
			if v, _ := state.classify(state.signals(), cfg); (v == QualityWait) != mustBlock {
				t.Fatalf("unexpected hold %v", v)
			}
			ObserveQualityChunk(&state, []byte(revisionResponse(repeatedSubmission, 2339, 2367).body))
			v, o := state.classify(state.signals(), cfg)
			if (v == QualityWithhold) != mustBlock || o.rule != tc.rule || o.needsVerification() || o.penalizesAccount() {
				t.Fatalf("unexpected decision %v %s", v, o.rule)
			}
		})
	}
}
