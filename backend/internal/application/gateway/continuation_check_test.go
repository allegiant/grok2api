package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/domain/clientkey"
	"github.com/chenyme/grok2api/backend/internal/infra/provider"
	"github.com/chenyme/grok2api/backend/internal/infra/runtime/memory"
	"github.com/chenyme/grok2api/backend/internal/repository"
)

func continuationSSE(id, output string, n int) string {
	return fmt.Sprintf(`data: {"type":"response.completed","response":{"id":%q,"model":"grok-4.7","status":"completed","usage":{"input_tokens":32200,"output_tokens":350,"output_tokens_details":{"reasoning_tokens":%d}},"output":[%s]}}`, id, n, output) + "\n\n"
}

const continuationCall = `{"type":"function_call","name":"lookup","call_id":"c","arguments":"{}"}`
const continuationText = `{"type":"message","role":"assistant","content":[{"type":"output_text","text":"done"}]}`

func TestInventoryRequiresExactFields(t *testing.T) {
	if a, ok := parseInventoryAnswer(` { "units": 550, "batch": 20, "row": 7 } `); !ok || a != (inventoryAnswer{20, 7, 550}) {
		t.Fatalf("valid arguments rejected: %+v", a)
	}
	for _, s := range []string{
		`{"row":7,"units":550,"batch":20,"other":1}`,
		`{"row":7,"units":550,"Batch":20}`,
		`{"batch":19,"row":7,"units":550,"batch":20}`,
		`{"row":7,"units":550,"batch":"20"}`,
		`{"row":7,"units":550,"batch":null}`,
		`{"row":7,"units":550,"batch":20}` + `{}`,
		`{"row":7,"units":550}`,
	} {
		if _, ok := parseInventoryAnswer(s); ok {
			t.Fatalf("invalid arguments accepted: %s", s)
		}
	}
}

func TestContinuationInventoryCheck(t *testing.T) {
	raw, want := inventoryProbe(601243)
	var req struct {
		Input []map[string]any
		Tools []any
	}
	if json.Unmarshal(raw, &req) != nil || len(req.Input) != 13 || len(req.Tools) != 3 || len(want) != 3 {
		t.Fatal("invalid historical input")
	}
	for i := 1; i <= 3; i++ {
		for _, p := range []int{i, i + 6} {
			if req.Input[p]["call_id"] != req.Input[p+3]["call_id"] {
				t.Fatal("broken call pairing")
			}
		}
	}
	for _, tc := range []struct {
		wrong  int
		result probeOutcome
	}{{0, probePassed}, {1, probeInconclusive}, {2, probeWrongTool}, {3, probeWrongTool}} {
		var output []string
		for name, a := range want {
			if len(output) < tc.wrong {
				a.Units++
			}
			args, _ := json.Marshal(a)
			output = append(output, fmt.Sprintf(`{"type":"function_call","call_id":%q,"name":%q,"arguments":%q}`, name, name, string(args)))
		}
		// Correct calls with neither summary nor reasoning tokens must pass.
		var detail string
		got, _, retry := scanGeneratedProbe([]byte(continuationSSE("id", strings.Join(output, ","), 0)), &continuationSample{}, 25000, inventoryGrader(raw, want, &detail))
		expected := ""
		if tc.result == probeWrongTool {
			expected = "argument_mismatch"
		}
		if got != tc.result || retry != (tc.wrong == 1) || detail != expected {
			t.Errorf("wrong=%d got %s retry=%t detail=%q", tc.wrong, got, retry, detail)
		}
	}
	var previous []string
	for _, item := range req.Input[7:10] {
		call, _ := json.Marshal(item)
		previous = append(previous, string(call))
	}
	for _, tc := range []struct {
		output string
		result probeOutcome
		detail string
	}{
		{continuationText, probeWrongTool, "text_only"},
		{strings.Join(previous, ","), probeWrongTool, "replayed_batch"},
		{strings.Join(previous[:2], ","), probeInconclusive, ""},
	} {
		var detail string
		stream := []byte(continuationSSE("id", tc.output, 0))
		got, _, _ := scanGeneratedProbe(stream, &continuationSample{}, 25000, inventoryGrader(raw, want, &detail))
		if got != tc.result || detail != tc.detail {
			t.Errorf("got %s %q, want %s %q", got, detail, tc.result, tc.detail)
		}
	}
	text := continuationSSE("resp", continuationText, 100)
	for _, stream := range []string{text + text, strings.Replace(text, "response.completed", "response.incomplete", 1), strings.Replace(text, "32200", "120", 1), text + "data: bad\n", continuationSSE("resp", continuationCall, 0), strings.Replace(text, "output_text", "refusal", 1)} {
		if got, _, _ := checkInventory([]byte(stream), want); got != probeInconclusive {
			t.Errorf("unsafe outcome %s", got)
		}
	}
}

func TestContinuationSignals(t *testing.T) {
	var s Service
	s.ConfigureContinuationCheck("off")
	if s.continuationCheck != nil {
		t.Fatal("default enabled")
	}
	s.ConfigureContinuationCheck("verify")
	m := s.continuationCheck
	now := time.Now()
	a := continuationTarget{id: 1, provider: account.ProviderBuild}
	b := continuationTarget{id: 2, provider: account.ProviderBuild}
	if m.observe(now, a, "one", withoutSummary) || m.observe(now, b, "two", zeroTool) || m.observe(now, a, "one", zeroTool) {
		t.Fatal("first, duplicate or unrelated observation triggered probe")
	}
	if !m.observe(now, a, "three", zeroTool) {
		t.Fatal("probe not queued")
	}
	j := <-m.queue
	if !m.current(j, false) || m.observe(now, a, "four", zeroTool) {
		t.Fatal("lost or duplicate probe")
	}
	m.observe(now, a, "five", withSummary)
	if m.current(j, true) {
		t.Fatal("summary did not invalidate result")
	}
	if m.observe(now.Add(continuationWindow+time.Second), b, "later", zeroTool) {
		t.Fatal("stale evidence reused")
	}
	if !continuationAccount(account.Credential{Provider: account.ProviderConsole, ConsoleAPIKeyID: "key"}) || continuationAccount(account.Credential{Provider: account.ProviderBuild, BuildRouteMode: account.BuildRouteXAI}) {
		t.Fatal("channel eligibility")
	}
}

func TestContinuationConsoleRotation(t *testing.T) {
	var s Service
	s.ConfigureContinuationCheck("verify")
	m := s.continuationCheck
	now := time.Now()
	a := continuationTarget{id: 10, provider: account.ProviderConsole}
	b := continuationTarget{id: 11, provider: account.ProviderConsole}
	if m.observe(now, a, "previous", withoutSummary) || !m.observe(now, b, "zero", zeroTool) {
		t.Fatal("expected only the Console account with zero reasoning to trigger")
	}
	j := <-m.queue
	if j.target.id != b.id || !m.current(j, true) || m.observe(now.Add(time.Minute), b, "repeat", zeroTool) {
		t.Fatal("wrong target or deduplication window")
	}
	if !m.observe(now.Add(continuationWindow+time.Second), b, "fresh", zeroTool) {
		t.Fatal("expired check suppressed fresh observation")
	}
}

func TestConsoleReviewWorker(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		selector := NewSelector(nil, memory.NewConcurrencyLimiter(), nil, nil, 0, 0, 0)
		// No adapter. A claimed review finishes immediately without network I/O.
		s := NewService(nil, nil, nil, nil, provider.NewRegistry(), selector, nil, 1)
		s.ConfigureContinuationCheck("verify")
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		m := s.continuationCheck
		go s.RunContinuationCheck(ctx)
		pending := func(id uint64) bool {
			synctest.Wait()
			m.mu.Lock()
			defer m.mu.Unlock()
			return m.history[id].pending != nil
		}
		a := continuationTarget{provider: account.ProviderConsole, id: 1}
		b := continuationTarget{provider: account.ProviderConsole, id: 2}
		c := continuationTarget{provider: account.ProviderConsole, id: 3}
		m.observe(time.Now(), a, "tool", zeroTool)
		m.observe(time.Now(), b, "missing", missingFunction)
		m.observe(time.Now(), c, "stopped", shortFollowupStop)
		m.observe(time.Now(), c, "retry", zeroTool)
		if !pending(a.id) || pending(b.id) || pending(c.id) {
			t.Fatal("idle review blocked the explicit failure or ran immediately")
		}
		time.Sleep(40 * time.Second)
		m.consoleActivity(a.id, time.Now())
		time.Sleep(55 * time.Second)
		if !pending(a.id) {
			t.Fatal("review ran during client activity")
		}
		time.Sleep(10 * time.Second)
		if pending(a.id) {
			t.Fatal("idle review never ran")
		}
	})
}

func TestConsoleReviewWaitsForIdle(t *testing.T) {
	f, ids := newStallRetryFixture(t)
	s := f.service
	m := s.continuationCheck
	ctx := t.Context()
	now := time.Now()
	target := continuationTarget{id: ids[0], provider: account.ProviderConsole}
	if !m.observe(now, target, "tool", zeroTool) {
		t.Fatal("missing review")
	}
	j := <-m.queue
	if !s.waitForConsoleIdle(ctx, j, now) {
		t.Fatal("immediate review competed with the next client turn")
	}
	m.consoleActivity(target.id, now.Add(30*time.Second))
	if !s.waitForConsoleIdle(ctx, j, now.Add(time.Minute)) {
		t.Fatal("follow-up did not extend the idle period")
	}
	release, ok, err := s.selector.concurrency.Acquire(ctx, accountConcurrencyKey(target.id), 2)
	if !ok || err != nil {
		t.Fatal(err)
	}
	if !s.waitForConsoleIdle(ctx, j, now.Add(2*time.Minute)) {
		t.Error("review competed with a long-running request")
	}
	release()
	if s.waitForConsoleIdle(ctx, j, now.Add(3*time.Minute)) || !m.current(j, true) {
		t.Fatal("idle account missed review")
	}
	target.id = ids[1]
	m.observe(now, target, "tool", zeroTool)
	j = <-m.queue
	m.observe(now, target, "missed", missingFunction)
	if s.waitForConsoleIdle(ctx, j, now) || j.signal != missingFunction || len(m.queue) != 0 {
		t.Fatal("an explicit failure should take priority without a duplicate")
	}
	target.id = ids[2]
	m.observe(now, target, "tool", zeroTool)
	j = <-m.queue
	m.observe(now, target, "valid", withSummary)
	if s.waitForConsoleIdle(ctx, j, now) || m.current(j, false) {
		t.Fatal("stale review survived new evidence")
	}
}

func TestExplicitFunctionReviewWithoutSummary(t *testing.T) {
	for _, route := range []string{"Build", "Console"} {
		for _, choice := range []string{"auto", "required"} {
			t.Run(route+"/"+choice, func(t *testing.T) {
				f, ids, a := deliveryFixture(t, route)
				f.service.ConfigureZeroReasoningBlock(false)
				wire := strings.Replace(continuationSSE("text", continuationText, 17), "32200", "240", 1)
				a.responses[ids[0]] = []scriptedBuildResponse{{status: 200, body: wire}}
				body := `{"model":"grok-4.7","input":"look it up","stream":true,"tools":[{"type":"function","name":"lookup"}],"tool_choice":"` + choice + `"}`
				res, err := f.service.CreateResponse(t.Context(), Input{ClientKey: f.key, PublicModel: route + "/grok-4.7", Streaming: true, RequestID: "choice", Body: []byte(body)})
				if err != nil {
					t.Fatal(err)
				}
				defer res.Body.Close()
				data, err := io.ReadAll(res.Body)
				res.Finalize(Usage{Reported: true, InputTokens: 240, OutputTokens: 350, ReasoningTokens: 17}, "text", "")
				queue := f.service.continuationCheck.queue
				if err != nil || string(data) != wire || len(a.requests) != 1 ||
					choice == "auto" && len(queue) != 0 || choice == "required" && (len(queue) != 1 || (<-queue).signal != missingFunction) {
					t.Fatalf("unexpected delivery or review: attempts=%v pending=%d err=%v", a.Attempts(), len(queue), err)
				}
			})
		}
	}
}

func TestContinuationStreamBoundaries(t *testing.T) {
	zero := continuationSSE("second", continuationCall, 0)
	for _, tc := range []struct {
		name, data string
		queued     bool
	}{
		{"zero", zero, true},
		{"positive", continuationSSE("positive", continuationCall, 1), false},
		{"summary", "data: {\"type\":\"response.reasoning_summary_text.delta\",\"delta\":\"yes\"}\n\n" + zero, false},
		{"snapshot", continuationSSE("second", `{"type":"reasoning","summary":[{"type":"summary_text","text":"yes"}]},`+continuationCall, 0), false},
		{"encrypted", continuationSSE("second", `{"type":"reasoning","encrypted_content":"cipher"},`+continuationCall, 0), false},
		{"no usage field", strings.Replace(zero, "reasoning_tokens", "other", 1), false},
		{"truncated", zero[:len(zero)/2], false},
		{"short input", strings.Replace(zero, "32200", "500", 1), true},
		{"text only", continuationSSE("second", continuationText, 0), false},
		{"upstream error", strings.Replace(zero, `"status":"completed"`, `"status":"failed"`, 1), false},
		{"malformed event", "data: not-json\n\n" + zero, false},
		{"duplicate terminal", zero + zero, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := NewService(nil, nil, nil, nil, nil, nil, nil, 1)
			s.ConfigureContinuationCheck("verify")
			c := account.Credential{ID: 4, Provider: account.ProviderConsole, ConsoleAPIKeyID: "test"}
			reader := &qualityTail{ReadCloser: io.NopCloser(strings.NewReader(tc.data)), state: &qualityScanState{protocol: qualityProtocolResponses, continuation: &continuationSample{}}}
			var b [3]byte
			for {
				_, err := reader.Read(b[:])
				if err == io.EOF {
					break
				}
				if err != nil {
					t.Fatal(err)
				}
			}
			s.observeContinuation(reader, c, 1, "", clientkey.AccountScope{})
			if (len(s.continuationCheck.queue) > 0) != tc.queued {
				t.Fatal("unexpected probe decision")
			}
		})
	}
}

type continuationProbeBody struct {
	io.Reader
	onClose func()
}

func (b continuationProbeBody) Close() error { b.onClose(); return nil }

type timedContinuationAdapter struct {
	*scriptedBuildAdapter
	requests []context.Context
}

func (a *timedContinuationAdapter) ForwardResponse(ctx context.Context, req provider.ResponseResourceRequest) (*provider.Response, error) {
	a.requests = append(a.requests, ctx)
	return a.scriptedBuildAdapter.ForwardResponse(ctx, req)
}

func TestContinuationRetryDeadline(t *testing.T) {
	for _, recovery := range []bool{false, true} {
		t.Run(fmt.Sprintf("recovery=%t", recovery), func(t *testing.T) {
			var firstClosed time.Time
			incomplete := strings.ReplaceAll(continuationSSE("p", continuationText, 0), "completed", "incomplete")
			f := newQualityAttemptFixture(t, scriptedBuildResponse{status: 200, stream: continuationProbeBody{
				strings.NewReader(incomplete), func() { firstClosed = time.Now() },
			}})
			f.service.ConfigureContinuationCheck("cooldown")
			a := &timedContinuationAdapter{scriptedBuildAdapter: f.adapter}
			f.service.providers = provider.NewRegistry(a)
			target := continuationTarget{provider: account.ProviderBuild, id: f.credentials[0].ID}
			a.responses[target.id] = append(a.responses[target.id], scriptedBuildResponse{status: 200, body: continuationSSE("q", continuationText, 10)})
			var job *continuationJob
			if !recovery {
				m := f.service.continuationCheck
				if !m.observe(time.Now(), target, "one", missingFunction) {
					t.Fatal("not queued")
				}
				job = <-m.queue
			}
			result, attempts := f.service.verifyContinuation(t.Context(), target, job)
			if result.outcome != probeWrongTool || attempts != 2 || len(a.requests) != 2 || firstClosed.IsZero() {
				t.Fatalf("unexpected verification: %v %d", result.outcome, attempts)
			}
			second, ok := a.requests[1].Deadline()
			if !ok || a.requests[0] == a.requests[1] || second.Before(firstClosed.Add(thinkingRecoveryTimeout)) {
				t.Fatalf("retry inherited first attempt's remaining budget: %v", second.Sub(firstClosed))
			}
			for _, ctx := range a.requests {
				if ctx.Err() == nil {
					t.Fatal("probe context not released")
				}
			}
		})
	}
}

func TestContinuationRetry(t *testing.T) {
	incomplete := strings.ReplaceAll(continuationSSE("p", continuationText, 0), "completed", "incomplete")
	unclear := scriptedBuildResponse{status: 200, body: incomplete}
	wrong := scriptedBuildResponse{status: 200, body: continuationSSE("q", continuationText, 100)}
	for _, tc := range []struct {
		name          string
		first, second scriptedBuildResponse
		summaryDuring int
		attempts      int
		cool          bool
	}{
		{"wrong after incomplete", unclear, wrong, 0, 2, true},
		{"twice inconclusive", unclear, unclear, 0, 2, false},
		{"summary cancels retry", unclear, wrong, 1, 1, false},
		{"summary cancels cooldown", unclear, wrong, 2, 2, false},
		{"stop on 402", scriptedBuildResponse{status: 402}, wrong, 0, 1, false},
		{"stop on 429", scriptedBuildResponse{status: 429}, wrong, 0, 1, false},
		{"stop on transport failure", scriptedBuildResponse{err: io.ErrUnexpectedEOF}, wrong, 0, 1, false},
		{"failed stream", scriptedBuildResponse{status: 200, body: strings.ReplaceAll(incomplete, "incomplete", "failed")}, wrong, 0, 1, false},
		{"broken stream", scriptedBuildResponse{status: 200, body: incomplete + "data: bad\n"}, wrong, 0, 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newQualityAttemptFixture(t, tc.first)
			f.service.ConfigureContinuationCheck("cooldown")
			m := f.service.continuationCheck
			id := f.credentials[0].ID
			target := continuationTarget{provider: account.ProviderBuild, id: id}
			f.adapter.responses[id] = append(f.adapter.responses[id], tc.second)
			if tc.summaryDuring > 0 {
				r := &f.adapter.responses[id][tc.summaryDuring-1]
				r.stream = continuationProbeBody{strings.NewReader(r.body), func() {
					m.observe(time.Now(), target, "summary", withSummary)
				}}
			}
			m.observe(time.Now(), target, "first", withoutSummary)
			if !m.observe(time.Now(), target, "second", zeroTool) {
				t.Fatal("not queued")
			}
			f.service.runContinuationJob(t.Context(), <-m.queue)
			attempts := f.adapter.Attempts()
			if len(attempts) != tc.attempts || attempts[0] != id {
				t.Fatalf("unexpected attempts %v", attempts)
			}
			if len(attempts) == 2 && (attempts[1] != id || bytes.Equal(f.adapter.requestBodies[0], f.adapter.requestBodies[1]) || f.adapter.idempotencyIDs[0] == f.adapter.idempotencyIDs[1]) {
				t.Fatal("expected new task on the same account")
			}
			lease, err := f.service.selector.AcquirePinned(t.Context(), target.provider, id, 0, thinkingRecoveryModel, "", true)
			if lease != nil {
				lease.Release()
			}
			var blocked *SelectionUnavailableError
			if tc.cool && (!errors.As(err, &blocked) || blocked.Reason != SelectionModelCooling) || !tc.cool && err != nil {
				t.Fatalf("cool=%t selection=%v", tc.cool, err)
			}
		})
	}
}

func TestContinuationBackground(t *testing.T) {
	for _, mode := range []string{"off", "verify", "cooldown"} {
		t.Run(mode, func(t *testing.T) {
			first, second := continuationSSE("a", continuationCall, 130), continuationSSE("b", continuationCall, 0)
			f := newQualityAttemptFixture(t, scriptedBuildResponse{status: 200, body: first})
			id := f.credentials[0].ID
			f.adapter.responses[id] = append(f.adapter.responses[id], scriptedBuildResponse{status: 200, body: second}, scriptedBuildResponse{status: 200, body: continuationSSE("probe", continuationText, 81)})
			f.service.ConfigureContinuationCheck(mode)
			for i, expected := range []string{first, second} {
				res, err := f.service.CreateResponse(t.Context(), Input{RequestID: fmt.Sprint("test", i), ClientKey: f.key, PublicModel: "grok-4.7", Streaming: true, Body: []byte(`{"model":"grok-4.7","input":[{"type":"function_call_output","call_id":"c","output":"PRIVATE_FIXTURE"}],"stream":true,"reasoning":{"effort":"xhigh","summary":"concise"},"tools":[{"type":"function","name":"lookup"}]}`)})
				if err != nil {
					t.Fatal(err)
				}
				body, err := io.ReadAll(res.Body)
				res.Finalize(Usage{Reported: true, InputTokens: 32200, OutputTokens: 350}, "", "")
				res.Body.Close()
				if err != nil || string(body) != expected {
					t.Fatal("response modified")
				}
			}
			if len(f.adapter.Attempts()) != 2 {
				t.Fatal("inline probe or retry")
			}
			if mode == "off" {
				return
			}
			m := f.service.continuationCheck
			if len(m.queue) != 1 {
				t.Fatalf("no probe queued: %+v", m.history)
			}
			j := <-m.queue
			f.service.runContinuationJob(t.Context(), j)
			pinned := func(model string) error {
				l, err := f.service.selector.AcquirePinned(t.Context(), j.target.provider, id, 0, model, j.target.quota, true)
				if l != nil {
					l.Release()
				}
				return err
			}
			if err := pinned("grok-4.6"); err != nil {
				t.Fatalf("other model blocked: %v", err)
			}
			err := pinned(thinkingRecoveryModel)
			if mode == "verify" {
				if err != nil {
					t.Fatalf("verify changed eligibility: %v", err)
				}
			} else {
				var e *SelectionUnavailableError
				if !errors.As(err, &e) || e.Reason != SelectionModelCooling || e.RetryAfter < 59*time.Minute || e.RetryAfter > time.Hour {
					t.Fatalf("model cooldown: %#v", err)
				}
				if _, err := f.accounts.PruneExpiredModelQuotaBlocks(t.Context(), time.Now().Add(48*time.Hour), 20); err != nil {
					t.Fatal(err)
				}
				f.service.selector.ApplyInvalidation(repository.InvalidationEvent{Kind: repository.InvalidationAccountModelQuotaChanged, Provider: j.target.provider, AccountID: id, UpstreamModel: thinkingRecoveryModel})
				if err := pinned(thinkingRecoveryModel); !errors.As(err, &e) || e.Reason != SelectionModelCooling {
					t.Fatalf("pruning released unverified account: %v", err)
				}
			}
			if a := f.adapter.Attempts(); len(a) != 3 || a[2] != id || strings.Contains(string(f.adapter.requestBodies[2]), "PRIVATE_FIXTURE") {
				t.Fatalf("unsafe probe %v", a)
			}
			c, err := f.accounts.Get(t.Context(), id)
			if err != nil || !c.Enabled || c.CooldownUntil != nil || c.FailureCount != 0 {
				t.Fatal("account-wide health changed")
			}
		})
	}
}

func toolFollowupBody(count int) string {
	var items strings.Builder
	for i := range count {
		fmt.Fprintf(&items, `{"type":"function_call","name":"lookup","call_id":"id%d","arguments":"{}"},{"type":"function_call_output","call_id":"id%d","output":"ok"},`, i, i)
	}
	return `{"model":"grok-4.7","store":false,"stream":true,"reasoning":{"effort":"xhigh","summary":"concise"},"tools":[{"type":"function","name":"lookup"}],"tool_choice":"auto","input":[{"role":"user","content":"check the layout"},` + items.String() + `{"role":"assistant","content":"I will update the table."},{"role":"user","content":"Did you compare them?"}]}`
}

func TestToolFollowupReview(t *testing.T) {
	body := toolFollowupBody(497)
	zero := strings.Replace(continuationSSE("followup", continuationText, 0), "32200", "169336", 1)
	for _, tc := range []struct {
		name, body, reply string
		review            bool
	}{
		{"short stop", body, zero, true},
		{"implicit auto", strings.Replace(body, `"tool_choice":"auto",`, "", 1), zero, true},
		{"short history", toolFollowupBody(1), zero, true},
		{"no history", toolFollowupBody(0), zero, false},
		{"opt out", strings.Replace(body, `"tool_choice":"auto"`, `"tool_choice":"none"`, 1), zero, false},
		{"store", strings.Replace(body, `"store":false`, `"store":true`, 1), zero, false},
		{"no earlier answer", strings.Replace(body, `{"role":"assistant","content":"I will update the table."},`, "", 1), zero, false},
		{"small input", body, strings.Replace(zero, "169336", "500", 1), true},
		{"no reported reasoning", body, strings.Replace(zero, "reasoning_tokens", "absent", 1), false},
		{"positive", body, continuationSSE("reason", continuationText, 9), false},
		{"summary", body, referenceDelta + zero, false},
		{"encrypted", body, continuationSSE("e", `{"type":"reasoning","encrypted_content":"opaque"},`+continuationText, 0), false},
		{"tool", body, continuationSSE("call", continuationText+","+continuationCall, 0), false},
		{"refusal", body, strings.Replace(zero, "output_text", "refusal", 1), false},
		{"incomplete", body, strings.ReplaceAll(zero, "completed", "incomplete"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := inspectQualityRequest([]byte(tc.body), 8)
			for _, p := range []account.Provider{account.ProviderBuild, account.ProviderConsole} {
				s := NewService(nil, nil, nil, nil, nil, nil, nil, 1)
				s.ConfigureContinuationCheck("cooldown")
				state := &qualityScanState{protocol: qualityProtocolResponses, continuation: &continuationSample{firstTurn: !request.afterToolResult, shortFollowup: request.shortFollowup}}
				ObserveQualityChunk(state, []byte(tc.reply))
				for range 2 {
					s.observeContinuation(&qualityTail{state: state}, account.Credential{ID: 42, Provider: p}, 1, "", clientkey.AccountScope{})
				}
				queue := s.continuationCheck.queue
				if (len(queue) > 0) != tc.review || len(queue) > 1 {
					t.Fatalf("%s: review count %d", p, len(queue))
				}
				if tc.review && (<-queue).signal != shortFollowupStop {
					t.Fatal("wrong review reason")
				}
			}
		})
	}
}

func TestToolFollowupStreamsOnce(t *testing.T) {
	reply := continuationSSE("stopped", continuationText, 0)
	f := newQualityAttemptFixture(t, scriptedBuildResponse{status: 200, body: reply})
	f.service.ConfigureContinuationCheck("cooldown")
	result, err := f.service.CreateResponse(t.Context(), Input{RequestID: "deep", ClientKey: f.key, PublicModel: "grok-4.7", Streaming: true, Body: []byte(toolFollowupBody(497))})
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(result.Body)
	result.Finalize(Usage{Reported: true, InputTokens: 32200, OutputTokens: 350}, "stopped", "")
	result.Body.Close()
	if err != nil || string(got) != reply || len(f.adapter.Attempts()) != 1 || len(f.service.continuationCheck.queue) != 1 {
		t.Fatalf("read=%v attempts=%v checks=%d", err, f.adapter.Attempts(), len(f.service.continuationCheck.queue))
	}
	job := <-f.service.continuationCheck.queue
	f.adapter.responses[job.target.id] = append(f.adapter.responses[job.target.id], scriptedBuildResponse{
		status: 200, body: continuationSSE("review", continuationText, 0),
	})
	check, attempts := f.service.verifyContinuation(t.Context(), job.target, job)
	if check.outcome != probeWrongTool || attempts != 1 || len(f.adapter.requestBodies) != 2 || f.adapter.Attempts()[1] != f.credentials[0].ID {
		t.Fatal("expected one independent check on the same account")
	}
	probe := f.adapter.requestBodies[1]
	if !inspectQualityRequest(probe, 8).shortFollowup || bytes.Contains(probe, []byte("Did you compare them?")) {
		t.Fatal("check did not reproduce the follow-up independently")
	}
}

func TestProgressFollowupInventory(t *testing.T) {
	body, want := generateInventory(42, 650, true)
	var req struct{ Input []map[string]any }
	if json.Unmarshal(body, &req) != nil || len(req.Input) != 135 || len(want) != 3 ||
		req.Input[133]["role"] != "assistant" || req.Input[134]["role"] != "user" {
		t.Fatal("invalid progress follow-up")
	}
	for i := 1; i <= 132; i += 6 {
		for k := i; k < i+3; k++ {
			if req.Input[k]["type"] != "function_call" || req.Input[k+3]["type"] != "function_call_output" ||
				req.Input[k]["call_id"] != req.Input[k+3]["call_id"] {
				t.Fatal("broken historical tool result")
			}
		}
	}
	var output []string
	for name, a := range want {
		if a.Batch != 40 || a.Row < 1 || a.Row > 650 || a.Units <= 0 {
			t.Fatal("invalid open ticket")
		}
		args, _ := json.Marshal(a)
		output = append(output, fmt.Sprintf(`{"type":"function_call","call_id":%q,"name":%q,"arguments":%q}`, name, name, string(args)))
	}
	stream := []byte(continuationSSE("review", strings.Join(output, ","), 0))
	if got, _, retry := scanGeneratedInventory(stream, body, want, &continuationSample{}, 25000); got != probePassed || retry {
		t.Fatal("exact result should pass even without reasoning")
	}
}

func TestBuildZeroToolPairAcrossUserFollowup(t *testing.T) {
	for _, first := range []struct {
		long      bool
		reasoning int
		queued    int
	}{{true, 0, 1}, {false, 0, 0}, {true, 50, 0}} {
		s := NewService(nil, nil, nil, nil, nil, nil, nil, 1)
		s.ConfigureContinuationCheck("verify")
		c := account.Credential{ID: 42, Provider: account.ProviderBuild}
		for i, tokens := range []int{first.reasoning, 0} {
			st := &qualityScanState{protocol: qualityProtocolResponses, continuation: &continuationSample{
				firstTurn: i == 0, shortFollowup: i == 0 && first.long,
			}}
			ObserveQualityChunk(st, []byte(continuationSSE(fmt.Sprint("id", i), continuationCall, tokens)))
			s.observeContinuation(&qualityTail{state: st}, c, 1, "", clientkey.AccountScope{})
			if len(s.continuationCheck.queue) != i*first.queued {
				t.Fatalf("unexpected probe after turn %d, history=%+v", i, s.continuationCheck.history)
			}
		}
	}
}
