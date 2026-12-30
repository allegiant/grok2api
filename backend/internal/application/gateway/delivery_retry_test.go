package gateway

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"

	"github.com/chenyme/grok2api/backend/internal/domain/audit"
	"github.com/chenyme/grok2api/backend/internal/infra/provider"
)

func deliveryFixture(t *testing.T, route string) (qualityAttemptFixture, []uint64, *agentProtocolAdapter) {
	t.Helper()
	var f qualityAttemptFixture
	var ids []uint64
	if route == "Console" {
		f, ids = newStallRetryFixture(t)
		f.service.pool.ranks = inspectionRanks{ids[0]: inspectionFresh, ids[1]: inspectionValid}
	} else {
		f = newQualityAttemptFixture(t, scriptedBuildResponse{}, scriptedBuildResponse{}, scriptedBuildResponse{})
		for _, c := range f.credentials {
			ids = append(ids, c.ID)
		}
	}
	a := &agentProtocolAdapter{scriptedBuildAdapter: f.adapter}
	f.service.providers = provider.NewRegistry(a, guardConsoleAdapter{a})
	f.service.ConfigureContinuationCheck("cooldown")
	f.service.ConfigureZeroReasoningBlock(true)
	f.service.UpdateMaxAttempts(unlimitedRoutingAttempts)
	return f, ids, a
}

func TestDeliveryRetryRecovers(t *testing.T) {
	for _, route := range []string{"Build", "Console"} {
		for _, op := range []audit.Operation{audit.OperationResponses, audit.OperationChat, audit.OperationMessages} {
			for _, stream := range []bool{true, false} {
				for _, switchAccount := range []bool{false, true} {
					t.Run(fmt.Sprintf("%s/%s/stream=%t/switch=%t", route, op, stream, switchAccount), func(t *testing.T) {
						f, ids, a := deliveryFixture(t, route)
						bad := scriptedBuildResponse{status: 200, body: strings.ReplaceAll(agentWire(t, stream, "bad", continuationCall, 0), "lookup", "blocked_tool")}
						good := scriptedBuildResponse{status: 200, body: agentWire(t, stream, "accepted", continuationCall, 150)}
						a.responses[ids[0]] = []scriptedBuildResponse{bad, good}
						want := []uint64{ids[0], ids[0]}
						same, switches := 1, 0
						if switchAccount {
							a.responses[ids[0]] = []scriptedBuildResponse{bad, bad, bad}
							a.responses[ids[1]] = []scriptedBuildResponse{bad, good}
							want = append(want, ids[0], ids[1], ids[1])
							same, switches = 3, 1
						}
						body := strings.Replace(agentInput(op, "查一下明天的安排"), `"stream":true`, fmt.Sprintf(`"stream":%t`, stream), 1)
						in := Input{PublicModel: route + "/grok-4.7", ClientKey: f.key, Body: []byte(body), RequestID: "recovery", PromptCacheSeed: "recovery-session", Streaming: stream}
						call := f.service.CreateResponse
						if op == audit.OperationChat {
							call = f.service.CreateChatCompletion
						}
						if op == audit.OperationMessages {
							call = f.service.CreateMessage
						}
						res, err := call(t.Context(), in)
						if err != nil {
							t.Fatalf("attempts=%v: %v", a.Attempts(), err)
						}
						out, err := io.ReadAll(res.Body)
						res.Finalize(Usage{Reported: true, InputTokens: 32200, OutputTokens: 350, ReasoningTokens: 150}, "accepted", "")
						res.Body.Close()
						if err != nil || !bytes.Contains(out, []byte("lookup")) || bytes.Contains(out, []byte("blocked_tool")) || !slices.Equal(a.Attempts(), want) {
							t.Fatalf("delivery=%s err=%v attempts=%v want=%v", out, err, a.Attempts(), want)
						}
						keys := map[string]bool{}
						for i, r := range a.requests {
							if string(r.Body) != body || r.RequestID != in.RequestID || r.PromptCacheKey != a.requests[0].PromptCacheKey || r.Model != "grok-4.7" || r.IdempotencyID == "" || keys[r.IdempotencyID] || i > 0 && (!r.SingleAttempt || !r.ClientFunctionsOnly) {
								t.Fatalf("changed input or unsafe recovery at attempt %d", i)
							}
							keys[r.IdempotencyID] = true
						}
						rows, _, err := f.audits.List(t.Context(), 0, 10)
						if err != nil || len(rows) != len(want) {
							t.Fatalf("audit rows=%d err=%v", len(rows), err)
						}
						codes := map[string]int{}
						for _, row := range rows {
							codes[row.ErrorCode]++
							if row.ErrorCode != "" && (row.CostInUSDTicks != 0 || row.OutputTokens != 350 || row.ReasoningTokens != 0) {
								t.Fatal("wrong withheld usage")
							}
							if row.ErrorCode == "" && (row.ReasoningTokens != 150 || *row.AccountID != want[len(want)-1]) {
								t.Fatal("wrong delivered usage")
							}
						}
						if codes[""] != 1 || codes["delivery_retry_same_zero_reasoning"] != same || codes["delivery_retry_switch_zero_reasoning"] != switches {
							t.Fatalf("wrong audit labels %v", codes)
						}
					})
				}
			}
		}
	}
}

func TestDeliveryRetryBoundaries(t *testing.T) {
	const base = `"model":"grok-4.7","stream":true,`
	const plain = `"input":"hello"`
	zero := continuationSSE("rejected", continuationText, 0)
	for _, tc := range []struct {
		name, fields, wire string
		max, attempts      int
	}{
		{"unlimited", plain, zero, -1, 5},
		{"normal", plain, zero, 5, 5},
		{"two per account", plain, zero, 4, 4},
		{"avoid single shot switch", plain, zero, 3, 3},
		{"one retry", plain, zero, 2, 2},
		{"no retry", plain, zero, 1, 1},
		{"stored", plain + `,"store":true`, zero, 3, 1},
		{"conversation", plain + `,"conversation":"conv"`, zero, 3, 1},
		{"hosted", plain + `,"tools":[{"type":"web_search"}]`, zero, 3, 1},
		{"server action", plain, strings.Replace(zero, `"input_tokens":`, `"num_server_side_tools_used":1,"input_tokens":`, 1), 3, 1},
		{"failed completion", plain, strings.Replace(zero, `"status":"completed"`, `"status":"failed"`, 1), 3, 1},
		{"encrypted history", `"input":[{"type":"reasoning","encrypted_content":"opaque"},{"role":"user","content":"hello"}]`, zero, 5, 5},
		{"file", `"input":[{"role":"user","content":[{"type":"input_image","file_id":"file"}]}]`, zero, 5, 5},
		{"item", `"input":[{"type":"item_reference","id":"item"}]`, zero, 3, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, ids, a := deliveryFixture(t, "Build")
			f.service.UpdateMaxAttempts(tc.max)
			bad := scriptedBuildResponse{status: 200, body: tc.wire}
			for _, id := range ids {
				a.responses[id] = []scriptedBuildResponse{bad, bad, bad, bad, bad}
			}
			res, err := f.service.CreateResponse(t.Context(), Input{ClientKey: f.key, PublicModel: "Build/grok-4.7", Streaming: true, RequestID: "cap", Body: []byte("{" + base + tc.fields + "}")})
			var fail *UpstreamFailure
			want := []uint64{ids[0], ids[0], ids[0], ids[0], ids[0]}[:tc.attempts]
			if tc.fields == plain && tc.attempts >= 4 {
				want[tc.attempts-2], want[tc.attempts-1] = ids[1], ids[1]
			}
			if res != nil || !errors.As(err, &fail) || fail.HTTPStatus != 422 || fail.Code != "zero_reasoning" || !slices.Equal(a.Attempts(), want) {
				t.Fatalf("result=%v err=%v attempts=%v", res != nil, err, a.Attempts())
			}
		})
	}
}

func TestDeliveryRetryVerification(t *testing.T) {
	for _, route := range []string{"Build", "Console"} {
		t.Run(route, func(t *testing.T) {
			f, ids, a := deliveryFixture(t, route)
			bad := scriptedBuildResponse{status: 200, body: feedbackSSE(verificationReport, 40)}
			good := scriptedBuildResponse{status: 200, body: strings.ReplaceAll(agentWire(t, true, "accepted", continuationCall, 90), "lookup", "Shell")}
			a.responses[ids[0]] = []scriptedBuildResponse{bad, bad}
			a.responses[ids[1]] = []scriptedBuildResponse{good}
			body := verificationRequest(verificationTask, true)
			res, err := f.service.CreateResponse(t.Context(), Input{ClientKey: f.key, PublicModel: route + "/grok-4.7", Streaming: true, RequestID: "report", Body: []byte(body)})
			if err != nil {
				t.Fatal(err)
			}
			out, err := io.ReadAll(res.Body)
			res.Finalize(Usage{Reported: true, InputTokens: 32200, OutputTokens: 350, ReasoningTokens: 90}, "accepted", "")
			res.Body.Close()
			if err != nil || bytes.Contains(out, []byte("Mergetool")) || !bytes.Contains(out, []byte("Shell")) || !slices.Equal(a.Attempts(), []uint64{ids[0], ids[0], ids[1]}) {
				t.Fatalf("wrong result, attempts=%v err=%v", a.Attempts(), err)
			}
			for _, r := range a.requests {
				if string(r.Body) != body {
					t.Fatal("client receipts were modified")
				}
			}
			if len(f.service.continuationCheck.queue) != 1 || (<-f.service.continuationCheck.queue).target.id != ids[0] {
				t.Fatal("wrong review target")
			}
		})
	}
}

func TestDeliveryRetryStopsOnError(t *testing.T) {
	for _, tc := range []struct {
		name     string
		response scriptedBuildResponse
	}{
		{"quota", scriptedBuildResponse{status: 402, body: `{"code":"personal-team-blocked:spending-limit","error":"quota exhausted"}`}},
		{"rate limit", scriptedBuildResponse{status: 429, body: `{"error":"too many requests"}`}},
		{"unauthorized", scriptedBuildResponse{status: 401, body: `{"error":"unauthorized"}`}},
		{"cancel", scriptedBuildResponse{err: context.Canceled}},
		{"incomplete", scriptedBuildResponse{status: 200, body: referenceDelta}},
		{"transport", scriptedBuildResponse{err: io.ErrUnexpectedEOF}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, ids, a := deliveryFixture(t, "Build")
			a.responses[ids[0]] = []scriptedBuildResponse{{status: 200, body: continuationSSE("first", continuationText, 0)}, tc.response}
			res, err := f.service.CreateResponse(t.Context(), Input{ClientKey: f.key, PublicModel: "Build/grok-4.7", RequestID: "stop", Streaming: true, Body: []byte(`{"stream":true,"model":"grok-4.7","input":"hi"}`)})
			if res != nil {
				res.Body.Close()
			}
			if err == nil || res != nil || !slices.Equal(a.Attempts(), []uint64{ids[0], ids[0]}) || a.refreshes.Load() != 0 {
				t.Fatalf("err=%v attempts=%v", err, a.Attempts())
			}
		})
	}
}

func TestDeliveryRetryConversationBinding(t *testing.T) {
	for _, route := range []string{"Build", "Console"} {
		for _, accepted := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/accepted=%t", route, accepted), func(t *testing.T) {
				f, ids, a := deliveryFixture(t, route)
				bad := scriptedBuildResponse{status: 200, body: continuationSSE("blocked", continuationText, 0)}
				good := scriptedBuildResponse{status: 200, body: continuationSSE("ok", continuationText, 19)}
				a.responses[ids[0]] = []scriptedBuildResponse{bad, bad, bad, good}
				a.responses[ids[1]] = []scriptedBuildResponse{bad, bad, good}
				bound := ids[0]
				if accepted {
					a.responses[ids[1]][1] = good
					bound = ids[1]
				}
				for i := range 2 {
					in := Input{ClientKey: f.key, PublicModel: route + "/grok-4.7", PromptCacheSeed: "plain-session", RequestID: fmt.Sprint(i), Streaming: true, Body: []byte(`{"model":"grok-4.7","input":"hi","stream":true}`)}
					res, err := f.service.CreateResponse(t.Context(), in)
					if i == 0 && !accepted {
						var fail *UpstreamFailure
						if res != nil || !errors.As(err, &fail) || fail.Code != "zero_reasoning" {
							t.Fatalf("unexpected result: %v", err)
						}
						continue
					}
					if err != nil {
						t.Fatal(err)
					}
					out, err := io.ReadAll(res.Body)
					res.Finalize(Usage{Reported: true, InputTokens: 32200, OutputTokens: 350, ReasoningTokens: 19}, "ok", "")
					res.Body.Close()
					if err != nil || string(out) != good.body {
						t.Fatalf("unexpected reply, err=%v", err)
					}
				}
				if !slices.Equal(a.Attempts(), []uint64{ids[0], ids[0], ids[0], ids[1], ids[1], bound}) {
					t.Fatalf("binding=%v wanted %d", a.Attempts(), bound)
				}
			})
		}
	}
}

func TestDeliveryRetryBoundToolTurn(t *testing.T) {
	const history = `{"model":"grok-4.7","stream":true,"store":false,"input":[{"role":"user","content":"read a file"},{"type":"reasoning","encrypted_content":"opaque"},{"type":"function_call","call_id":"c1","name":"lookup","arguments":"{}"},{"type":"function_call_output","call_id":"c1","output":"received"}],"tools":[{"type":"function","name":"lookup"}]}`
	for _, route := range []string{"Build", "Console"} {
		t.Run(route, func(t *testing.T) {
			f, ids, a := deliveryFixture(t, route)
			f.service.UpdateMaxAttempts(5)
			bad := scriptedBuildResponse{status: 200, body: continuationSSE("bad", continuationCall, 0)}
			good := scriptedBuildResponse{status: 200, body: agentWire(t, true, "accepted", continuationCall, 90)}
			a.responses[ids[0]] = []scriptedBuildResponse{bad, bad, bad, bad, good}
			res, err := f.service.CreateResponse(t.Context(), Input{ClientKey: f.key, PublicModel: route + "/grok-4.7", RequestID: "bound", Streaming: true, Body: []byte(history)})
			if err != nil {
				t.Fatal(err)
			}
			defer res.Body.Close()
			out, err := io.ReadAll(res.Body)
			res.Finalize(Usage{Reported: true, InputTokens: 32200, OutputTokens: 350, ReasoningTokens: 90}, "accepted", "")
			if err != nil || string(out) != good.body || len(a.requests) != 5 {
				t.Fatalf("delivery failed: err=%v attempts=%v", err, a.Attempts())
			}
			for _, r := range a.requests {
				if r.Credential.ID != ids[0] || string(r.Body) != history {
					t.Fatal("moved or rewrote bound history")
				}
			}
		})
	}
}

func TestDeliveryRetryPriorAttemptCounts(t *testing.T) {
	f, ids, a := deliveryFixture(t, "Build")
	f.service.UpdateMaxAttempts(5)
	bad := scriptedBuildResponse{status: 200, body: continuationSSE("bad", continuationText, 0)}
	a.responses[ids[0]] = []scriptedBuildResponse{{status: 503, body: `{"error":"unavailable"}`}}
	a.responses[ids[1]] = []scriptedBuildResponse{bad, bad, bad}
	a.responses[ids[2]] = []scriptedBuildResponse{bad, bad, bad}
	res, err := f.service.CreateResponse(t.Context(), Input{ClientKey: f.key, PublicModel: "Build/grok-4.7", RequestID: "prior", Streaming: true, Body: []byte(`{"stream":true,"model":"grok-4.7","input":"hello"}`)})
	var failure *UpstreamFailure
	if res != nil || !errors.As(err, &failure) || failure.Code != "zero_reasoning" || !slices.Equal(a.Attempts(), []uint64{ids[0], ids[1], ids[1], ids[2], ids[2]}) {
		t.Fatalf("unexpected prior retry accounting: err=%v attempts=%v", err, a.Attempts())
	}
}

func TestDeliveryRetryStopsAfterSwitch(t *testing.T) {
	for _, status := range []int{402, 429} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			f, ids, a := deliveryFixture(t, "Console")
			f.service.UpdateMaxAttempts(5)
			bad := scriptedBuildResponse{status: 200, body: continuationSSE("bad", continuationText, 0)}
			a.responses[ids[0]] = []scriptedBuildResponse{bad, bad, bad}
			a.responses[ids[1]] = []scriptedBuildResponse{{status: status, body: `{"error":"limit"}`}, bad}
			res, err := f.service.CreateResponse(t.Context(), Input{ClientKey: f.key, PublicModel: "Console/grok-4.7", RequestID: "stop-after-switch", Streaming: true, Body: []byte(`{"stream":true,"model":"grok-4.7","input":"hello"}`)})
			if res != nil || err == nil || !slices.Equal(a.Attempts(), []uint64{ids[0], ids[0], ids[0], ids[1]}) {
				t.Fatalf("err=%v attempts=%v", err, a.Attempts())
			}
		})
	}
}

func TestDeliveryRetryNoAlternative(t *testing.T) {
	bad := scriptedBuildResponse{status: 200, body: continuationSSE("blocked", continuationText, 0)}
	f := newQualityAttemptFixture(t, bad)
	id := f.credentials[0].ID
	f.adapter.responses[id] = []scriptedBuildResponse{bad, bad, bad, bad, bad}
	f.service.ConfigureZeroReasoningBlock(true)
	f.service.UpdateMaxAttempts(999)
	res, err := f.service.CreateResponse(t.Context(), Input{ClientKey: f.key, PublicModel: "Build/grok-4.7", RequestID: "one", Streaming: true, Body: []byte(`{"stream":true,"model":"grok-4.7","input":"hello"}`)})
	var fail *UpstreamFailure
	if res != nil || !errors.As(err, &fail) || fail.Code != "zero_reasoning" || !slices.Equal(f.adapter.Attempts(), []uint64{id, id, id, id, id}) {
		t.Fatalf("err=%v attempts=%v", err, f.adapter.Attempts())
	}
}

func TestDeliveryRetryScope(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		want       deliveryRetry
	}{
		{"local namespace", `{"input":"check","tools":[{"type":"namespace","tools":[{"type":"function","name":"run"}]},{"type":"shell","environment":{"type":"local"}}]}`, retryOtherAccount},
		{"hosted namespace", `{"input":"check","tools":[{"type":"namespace","tools":[{"type":"mcp"}]}]}`, noDeliveryRetry},
		{"remote shell", `{"input":"check","tools":[{"type":"shell","environment":{"type":"container_auto"}}]}`, noDeliveryRetry},
		{"hosted tool search", `{"input":"check","tools":[{"type":"tool_search","execution":"server"}]}`, noDeliveryRetry},
		{"signed", `{"messages":[{"role":"assistant","content":[{"type":"thinking","signature":"private"}]}]}`, retrySameAccount},
		{"chat encrypted", `{"messages":[{"role":"assistant","reasoning_details":[{"type":"reasoning.encrypted","data":"opaque"}]}]}`, retrySameAccount},
		{"previous", `{"input":"hi","previous_response_id":"r"}`, noDeliveryRetry},
		{"background", `{"input":"hi","background":true}`, noDeliveryRetry},
		{"literal text", `{"input":[{"role":"user","content":"file_id, signature, previous_response_id"}]}`, retryOtherAccount},
		{"chat receipts", `{"messages":[{"role":"assistant","tool_calls":[{"type":"function","function":{"name":"check","arguments":"{}"}}]},{"role":"tool","content":"ok","tool_call_id":"a"}]}`, retryOtherAccount},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := deliveryRetryScope(Input{Body: []byte(tc.body)}, qualityRequest{}); got != tc.want {
				t.Fatalf("scope=%v want %v", got, tc.want)
			}
		})
	}
}

func TestDeliveryRetryReserveConsoleAccount(t *testing.T) {
	for _, tc := range []string{"missing key before ready account", "no cached keys", "ready account at capacity"} {
		t.Run(tc, func(t *testing.T) {
			f, ids, a := deliveryFixture(t, "Console")
			ctx := t.Context()
			if err := f.accounts.UpdateConsoleAPIKeyID(ctx, ids[1], ""); err != nil {
				t.Fatal(err)
			}
			switch tc {
			case "no cached keys":
				if err := f.accounts.UpdateConsoleAPIKeyID(ctx, ids[2], ""); err != nil {
					t.Fatal(err)
				}
			case "ready account at capacity":
				release, acquired, err := f.service.selector.concurrency.Acquire(ctx, accountConcurrencyKey(ids[2]), 1)
				if err != nil || !acquired {
					t.Fatalf("saturate: %v acquired=%t", err, acquired)
				}
				defer release()
			}
			bad := scriptedBuildResponse{status: 200, body: continuationSSE("blocked", continuationText, 0)}
			good := scriptedBuildResponse{status: 200, body: agentWire(t, true, "accepted", continuationCall, 90)}
			a.responses[ids[0]] = []scriptedBuildResponse{bad, bad, bad, bad, bad}
			a.responses[ids[2]] = []scriptedBuildResponse{good}
			res, err := f.service.CreateResponse(ctx, Input{ClientKey: f.key, PublicModel: "Console/grok-4.7", RequestID: "reserve", Streaming: true, Body: []byte(agentInput(audit.OperationResponses, "查一下明天的安排"))})
			want := []uint64{ids[0], ids[0], ids[0]}
			wantSwitches := 0
			if tc == "missing key before ready account" {
				want = append(want, ids[2])
				wantSwitches = 1
				if err != nil {
					t.Fatalf("did not try next ready account: %v calls=%v", err, a.Attempts())
				}
				out, readErr := io.ReadAll(res.Body)
				res.Finalize(Usage{Reported: true, InputTokens: 32200, OutputTokens: 350, ReasoningTokens: 90}, "accepted", "")
				res.Body.Close()
				if readErr != nil || string(out) != good.body {
					t.Fatalf("bad delivery: %v", readErr)
				}
			} else {
				want = append(want, ids[0], ids[0])
				var failure *UpstreamFailure
				if res != nil || !errors.As(err, &failure) || failure.Code != "zero_reasoning" {
					t.Fatalf("expected original rejection: %v", err)
				}
			}
			rows, _, err := f.audits.List(ctx, 0, 10)
			if err != nil || !slices.Equal(a.Attempts(), want) || len(rows) != len(want) {
				t.Fatalf("audit rows=%d, calls=%v, want=%v error=%v", len(rows), a.Attempts(), want, err)
			}
			var switches int
			for _, row := range rows {
				if row.ErrorCode == "delivery_retry_switch_zero_reasoning" {
					switches++
				}
				if row.ErrorCode != "" && (row.OutputTokens != 350 || row.ReasoningTokensReported == nil || !*row.ReasoningTokensReported) {
					t.Fatalf("lost metering: %v", row.ErrorCode)
				}
			}
			if switches != wantSwitches {
				t.Fatalf("unexpected account switches: %d", switches)
			}
		})
	}
}
