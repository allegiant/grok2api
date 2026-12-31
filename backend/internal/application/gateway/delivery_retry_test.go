package gateway

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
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
				for _, switches := range []int{1, 2} {
					t.Run(fmt.Sprintf("%s/%s/stream=%t/switches=%d", route, op, stream, switches), func(t *testing.T) {
						f, ids, a := deliveryFixture(t, route)
						bad := scriptedBuildResponse{status: 200, body: strings.ReplaceAll(agentWire(t, stream, "bad", continuationCall, 0), "lookup", "blocked_tool")}
						good := scriptedBuildResponse{status: 200, body: agentWire(t, stream, "accepted", continuationCall, 150)}
						want := ids[:switches+1]
						for _, id := range ids[:switches] {
							a.responses[id] = []scriptedBuildResponse{bad}
						}
						a.responses[ids[switches]] = []scriptedBuildResponse{good}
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
						if codes[""] != 1 || codes["delivery_retry_same_zero_reasoning"] != 0 || codes["delivery_retry_switch_zero_reasoning"] != switches {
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
		{"four attempts", plain, zero, 4, 4},
		{"three accounts", plain, zero, 3, 3},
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
			if tc.fields == plain {
				for i := range want {
					want[i] = ids[min(i, len(ids)-1)]
				}
			}
			if res != nil || !errors.As(err, &fail) || fail.HTTPStatus != 422 || fail.Code != "zero_reasoning" || !slices.Equal(a.Attempts(), want) {
				t.Fatalf("result=%v err=%v attempts=%v", res != nil, err, a.Attempts())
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
			a.responses[ids[0]] = []scriptedBuildResponse{{status: 200, body: continuationSSE("first", continuationText, 0)}}
			a.responses[ids[1]] = []scriptedBuildResponse{tc.response}
			res, err := f.service.CreateResponse(t.Context(), Input{ClientKey: f.key, PublicModel: "Build/grok-4.7", RequestID: "stop", Streaming: true, Body: []byte(`{"stream":true,"model":"grok-4.7","input":"hi"}`)})
			if res != nil {
				res.Body.Close()
			}
			if err == nil || res != nil || !slices.Equal(a.Attempts(), ids[:2]) || a.refreshes.Load() != 0 {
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
				a.responses[ids[0]] = []scriptedBuildResponse{bad, good}
				a.responses[ids[1]] = []scriptedBuildResponse{bad}
				a.responses[ids[2]] = []scriptedBuildResponse{bad, bad, bad, good}
				bound := ids[0]
				if accepted {
					a.responses[ids[2]][2] = good
					bound = ids[2]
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
				if !slices.Equal(a.Attempts(), []uint64{ids[0], ids[1], ids[2], ids[2], ids[2], bound}) {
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
	if res != nil || !errors.As(err, &failure) || failure.Code != "zero_reasoning" || !slices.Equal(a.Attempts(), []uint64{ids[0], ids[1], ids[2], ids[2], ids[2]}) {
		t.Fatalf("unexpected prior retry accounting: err=%v attempts=%v", err, a.Attempts())
	}
}

func TestDeliveryRetryFiveDistinctAccounts(t *testing.T) {
	bad := scriptedBuildResponse{status: 200, body: continuationSSE("blocked", continuationText, 0)}
	good := scriptedBuildResponse{status: 200, body: continuationSSE("accepted", continuationText, 42)}
	f := newQualityAttemptFixture(t, bad, bad, bad, bad, good)
	f.service.ConfigureZeroReasoningBlock(true)
	f.service.UpdateMaxAttempts(5)
	var want []uint64
	for _, c := range f.credentials {
		want = append(want, c.ID)
	}
	res, err := f.service.CreateResponse(t.Context(), Input{ClientKey: f.key, PublicModel: "Build/grok-4.7", RequestID: "five", Streaming: true, Body: []byte(`{"stream":true,"model":"grok-4.7","input":"hello"}`)})
	if err != nil {
		t.Fatalf("calls=%v err=%v", f.adapter.Attempts(), err)
	}
	defer res.Body.Close()
	got, err := io.ReadAll(res.Body)
	res.Finalize(Usage{Reported: true, OutputTokens: 350, ReasoningTokens: 42}, "accepted", "")
	if err != nil || string(got) != good.body || !slices.Equal(f.adapter.Attempts(), want) {
		t.Fatalf("calls=%v want=%v err=%v", f.adapter.Attempts(), want, err)
	}
}

// Exercise the same ownership filter as both production adapters. The gateway
// always supplies the original client body, even after an account switch.
type filteredDeliveryAdapter struct {
	*agentProtocolAdapter
	route account.Provider
}

func (a filteredDeliveryAdapter) Provider() account.Provider { return a.route }
func (a filteredDeliveryAdapter) Definition() provider.Definition {
	return testConversationDefinition(a.route)
}
func (a filteredDeliveryAdapter) ForwardResponse(ctx context.Context, r provider.ResponseResourceRequest) (*provider.Response, error) {
	owner := provider.ReasoningOwner(r.Credential, string(a.route))
	r.Body = r.FilterReasoningHistory(r.Body, owner, nil)
	response, err := a.agentProtocolAdapter.ForwardResponse(ctx, r)
	if err == nil && response.StatusCode == 200 {
		response.Body = r.ObserveReasoning(response.Body, owner)
	}
	return response, err
}

func TestDeliveredReasoningAffinity(t *testing.T) {
	const old = `{"type":"reasoning","encrypted_content":"first-item"}`
	const latest = `{"type":"reasoning","encrypted_content":"last-item"}`
	for _, route := range []string{"Build", "Console"} {
		t.Run(route, func(t *testing.T) {
			f, ids, a := deliveryFixture(t, route)
			s := f.service
			p := account.ProviderBuild
			if route == "Console" {
				p = account.ProviderConsole
			}
			s.providers = provider.NewRegistry(filteredDeliveryAdapter{a, p})
			s.ConfigureZeroReasoningBlock(false)
			var logs bytes.Buffer
			s.SetLogger(slog.New(slog.NewJSONHandler(&logs, nil)))
			bind := func(seed string, id uint64) {
				t.Helper()
				key := resolveBuildSessionIdentity(f.key.ID, account.ProviderBuild, thinkingRecoveryModel, "", seed, nil)
				if err := s.selector.sticky.Set(t.Context(), stickySessionKey(key.affinityKey), id, time.Now().Add(time.Hour)); err != nil {
					t.Fatal(err)
				}
			}
			run := func(seed, body, out, code string, id uint64) {
				t.Helper()
				wire := continuationSSE(seed, out, 0)
				a.responses[id] = []scriptedBuildResponse{{status: 200, body: wire}}
				n := len(a.requests)
				res, err := s.CreateResponse(t.Context(), Input{ClientKey: f.key, PublicModel: route + "/grok-4.7",
					Streaming: true, PromptCacheSeed: seed, RequestID: seed, Body: []byte(body)})
				if err != nil {
					t.Fatalf("%s: %v", seed, err)
				}
				data, err := io.ReadAll(res.Body)
				res.Finalize(Usage{Reported: true, InputTokens: 32200, OutputTokens: 350, ReasoningTokensReported: true}, seed, code)
				res.Body.Close()
				if err != nil || string(data) != wire || len(a.requests) != n+1 || a.requests[n].Credential.ID != id {
					t.Fatalf("%s: want account %d once, got %v, err %v", seed, id, a.Attempts(), err)
				}
			}
			// An existing binding beats ranking. A later request with a new
			// session key should retain the account that delivered its history.
			bind("initial", ids[1])
			run("initial", toolHandoffBody(1), old+","+latest+","+continuationCall, "", ids[1])
			history := strings.Replace(toolHandoffBody(2), `"input":[`, `"input":[`+old+","+latest+",", 1)
			run("rotated", history, continuationCall, "", ids[1])
			if !bytes.Contains(a.requests[1].Body, []byte(latest)) {
				t.Fatal("lost known reasoning on rotated session")
			}
			bind("bound", ids[0])
			run("bound", history, continuationCall, "", ids[0])
			if bytes.Contains(a.requests[2].Body, []byte(latest)) || a.requests[2].NormalizedMetadata.FilteredReasoning != 2 {
				t.Fatal("binding conflict bypassed ownership checks")
			}
			// Session guidance must not apply to a newer, unknown item.
			run("unknown", strings.Replace(history, "last-item", "not-observed", 1), continuationCall, "", ids[0])
			bind("interrupted", ids[1])
			const dropped = `{"type":"reasoning","encrypted_content":"not-delivered"}`
			run("interrupted", toolHandoffBody(1), dropped+","+continuationCall, "client_stream_interrupted", ids[1])
			run("after-interrupt", strings.Replace(history, "last-item", "not-delivered", 1), continuationCall, "", ids[0])
			// A model-specific cooldown must still take effect immediately.
			if err := s.selector.MarkModelAccessDenied(t.Context(), account.Credential{ID: ids[1], Provider: p}, thinkingRecoveryModel, time.Hour); err != nil {
				t.Fatal(err)
			}
			run("cooling", history, continuationCall, "", ids[0])
			key := reasoningRouteKey{f.key.ID + 1, inspectQualityRequest([]byte(history), 8).lastReasoning}
			if _, ok := s.reasoningRoutes.Get(key, time.Now()); ok {
				t.Fatal("session hint leaked between clients")
			}
			if strings.Contains(logs.String(), "last-item") || !strings.Contains(logs.String(), `"filtered_reasoning":2`) {
				t.Fatal("expected redacted filter counts")
			}
		})
	}
}

func TestFilteredHistoryDelivery(t *testing.T) {
	const lost = `{"type":"reasoning","encrypted_content":"lost"},`
	const verifiedBeforeDocs = `{"model":"grok-4.7","store":false,"stream":true,
		"tools":[{"type":"function","name":"Shell"},{"type":"function","name":"StrReplace"}],
		"input":[{"role":"user","content":"修改布局并运行测试"},
		{"type":"function_call","call_id":"t","name":"Shell","arguments":"{\"command\":\"nvim --headless -u NONE -i NONE -l tests/editor.lua\"}"},
		{"type":"function_call_output","call_id":"t","output":"exit: 0\neditor passed"},
		{"type":"function_call","call_id":"d","name":"StrReplace","arguments":"{\"path\":\".trellis/spec/backend/editor.md\"}"},
		{"type":"function_call_output","call_id":"d","output":"The file .trellis/spec/backend/editor.md has been updated successfully."}]}`
	for _, route := range []string{"Build", "Console"} {
		for _, tc := range []struct{ name, body, output string }{
			{"tool", toolHandoffBody(211), continuationCall},
			{"chat", `{"model":"grok-4.7","stream":true,"reasoning":{"effort":"high","summary":"concise"},"input":[{"role":"user","content":"go on"}]}`, strings.Replace(continuationText, "done", strings.Repeat("ok ", 110), 1)},
			{"unverified claim", verificationRequest("Run go test ./...", true), strings.Replace(continuationText, "done", "Tests passed.", 1)},
			{"verified before docs", verifiedBeforeDocs, strings.Replace(continuationText, "done", "测试通过。", 1)},
		} {
			t.Run(route+"/"+tc.name, func(t *testing.T) {
				f, ids, a := deliveryFixture(t, route)
				f.service.ConfigureZeroReasoningBlock(false)
				f.service.UpdateMaxAttempts(1)
				p := account.ProviderBuild
				if route == "Console" {
					p = account.ProviderConsole
				}
				f.service.providers = provider.NewRegistry(filteredDeliveryAdapter{a, p})
				body := strings.Replace(tc.body, `"input":[`, `"input":[`+strings.Repeat(lost, 7), 1)
				wire := continuationSSE("filtered", tc.output, 0)
				a.responses[ids[0]] = []scriptedBuildResponse{{status: 200, body: wire}}
				res, err := f.service.CreateResponse(t.Context(), Input{ClientKey: f.key, PublicModel: route + "/grok-4.7",
					Streaming: true, RequestID: "filtered", Body: []byte(body)})

				if err != nil {
					t.Fatal(err)
				}
				data, err := io.ReadAll(res.Body)
				res.Finalize(Usage{Reported: true, InputTokens: 32200, OutputTokens: 350, ReasoningTokensReported: true}, "filtered", "")
				res.Body.Close()
				if err != nil || string(data) != wire {
					t.Fatalf("output changed: %v", err)
				}
				m := f.service.continuationCheck
				if len(a.requests) != 1 || a.requests[0].NormalizedMetadata.FilteredReasoning != 7 || len(m.history) != 0 || len(m.queue) != 0 {
					t.Fatalf("unexpected replay or account attribution: attempts %v, history %d, queue %d", a.Attempts(), len(m.history), len(m.queue))
				}
			})
		}
	}
}

func TestFilteredToolHandoffReview(t *testing.T) {
	for _, scenario := range []string{"Build", "Console", "Console/first_key", "Console/not_saved"} {
		t.Run(scenario, func(t *testing.T) {
			route, keyMode, _ := strings.Cut(scenario, "/")
			f, ids, a := deliveryFixture(t, route)
			s := f.service
			s.ConfigureZeroReasoningBlock(false)
			p := account.ProviderBuild
			if route == "Console" {
				p = account.ProviderConsole
			}
			var adapter provider.ResponseAdapter = filteredDeliveryAdapter{a, p}
			if keyMode != "" {
				if err := f.accounts.UpdateConsoleAPIKeyID(t.Context(), ids[0], ""); err != nil {
					t.Fatal(err)
				}
				if keyMode == "first_key" {
					adapter = burstConsoleAdapter{adapter, f.accounts.UpdateConsoleAPIKeyID}
				}
			}
			s.providers = provider.NewRegistry(adapter)
			m := s.continuationCheck
			const lost = `{"type":"reasoning","encrypted_content":"prior-owner"},`
			body := func(n int) string {
				return strings.Replace(toolHandoffBody(n), `"input":[`, `"input":[`+lost, 1)
			}
			key := reasoningRouteKey{f.key.ID, inspectQualityRequest([]byte(body(1)), 8).lastReasoning}
			s.reasoningRoutes.Set(key, ids[1], time.Now())
			if err := s.selector.MarkModelAccessDenied(t.Context(), account.Credential{ID: ids[1], Provider: p}, thinkingRecoveryModel, time.Hour); err != nil {
				t.Fatal(err)
			}
			run := func(n int, id string, tokens int, pending int) {
				t.Helper()
				wire := continuationSSE(id, continuationCall, tokens)
				a.responses[ids[0]] = []scriptedBuildResponse{{status: 200, body: wire}}
				before := len(a.requests)
				res, err := s.CreateResponse(t.Context(), Input{ClientKey: f.key, PublicModel: route + "/grok-4.7",
					Streaming: true, RequestID: "same-request", PromptCacheSeed: "session", Body: []byte(body(n))})
				if err != nil {
					t.Fatal(err)
				}
				data, err := io.ReadAll(res.Body)
				res.Finalize(Usage{Reported: true, InputTokens: 32200, OutputTokens: 350, ReasoningTokens: int64(tokens), ReasoningTokensReported: true}, id, "")
				res.Body.Close()
				if err != nil || string(data) != wire || len(a.requests) != before+1 || a.requests[before].NormalizedMetadata.FilteredToolReasoning != 1 {
					t.Fatalf("unexpected delivery or filtering: %v, %v", a.Attempts(), err)
				}
				if len(m.queue) != pending {
					t.Fatalf("%s: got %d reviews, want %d", id, len(m.queue), pending)
				}
			}
			run(228, "r1", 0, 0)
			if keyMode == "not_saved" {
				run(229, "r2", 0, 0)
				if m.history[ids[0]].handoff != nil {
					t.Fatal("observed a handoff with no persisted key")
				}
				return
			}
			if e := m.history[ids[0]].handoff; e == nil || e.responseID != "r1" {
				t.Fatal("first handoff was not observed")
			}
			run(228, "retry", 0, 0)
			run(229, "r2", 0, 1)
			run(230, "r3", 0, 1)
			job := <-m.queue
			if job.target.id != ids[0] || job.target.provider != p || s.waitForConsoleIdle(t.Context(), job, time.Now()) != (route == "Console") {
				t.Fatalf("wrong review target or foreground policy: %+v", job)
			}
			run(231, "recovered", 70, 0)
			if m.current(job, false) {
				t.Fatal("recovered continuation still scheduled for review")
			}
		})
	}
}

func TestHandoffReviewIsolation(t *testing.T) {
	for _, route := range []string{"Build", "Console"} {
		t.Run(route, func(t *testing.T) {
			f, ids, a := deliveryFixture(t, route)
			s := f.service
			m := s.continuationCheck
			target := continuationTarget{provider: account.ProviderBuild, id: ids[0]}
			if route == "Console" {
				target.provider = account.ProviderConsole
				target.quota = "console"
			}
			key := reasoningRouteKey{client: f.key.ID, item: [32]byte{1}}
			now := time.Now().Add(-continuationWindow)
			check := func(k reasoningRouteKey, n int, id string, want bool) {
				t.Helper()
				if got := m.observeHandoff(now, target, k, n, 1, id, false); got != want {
					t.Fatalf("%s queued=%v, want %v", id, got, want)
				}
			}
			check(key, 1, "old", false)
			now = now.Add(continuationWindow)
			check(key, 2, "expired", false)
			key.client++
			check(key, 3, "other-client", false)
			key.item[0]++
			check(key, 4, "other-history", false)
			check(key, 5, "other-history", false)
			check(key, 6, "confirmed", true)
			job := <-m.queue
			if !m.history[ids[0]].last.IsZero() || len(a.requests) != 0 {
				t.Fatal("handoff polluted ordinary evidence or ran an inline probe")
			}
			a.responses[ids[0]] = []scriptedBuildResponse{{status: 200, body: continuationSSE("probe", continuationText, 81)}}
			s.runContinuationJob(t.Context(), job)
			if len(a.requests) != 1 || a.requests[0].Credential.ID != ids[0] || bytes.Contains(a.requests[0].Body, []byte("other-history")) {
				t.Fatalf("expected an independent pinned check, got %v", a.Attempts())
			}
			pinned := func(model string) error {
				lease, err := s.selector.AcquirePinned(t.Context(), target.provider, ids[0], 0, model, target.quota, true)
				if lease != nil {
					lease.Release()
				}
				return err
			}
			var unavailable *SelectionUnavailableError
			if err := pinned(thinkingRecoveryModel); !errors.As(err, &unavailable) || unavailable.Reason != SelectionModelCooling {
				t.Fatalf("wrong answer on independent check did not cool the model: %v", err)
			}
			if err := pinned("grok-4.6"); err != nil {
				t.Fatalf("unrelated model affected: %v", err)
			}
		})
	}
}

func TestDeliveryRetryFilteredToolHistory(t *testing.T) {
	const receipts = `{"type":"function_call","call_id":"c1","name":"lookup","arguments":"{}"},{"type":"function_call_output","call_id":"c1","output":"received"}`
	const old = `{"type":"reasoning","encrypted_content":"old"}`
	const newer = `{"type":"reasoning","encrypted_content":"newer"}`
	const plain = `{"role":"user","content":"read a file"}`
	const history = plain + "," + old + "," + newer + "," + receipts
	for _, route := range []string{"Build", "Console"} {
		for _, tc := range []struct {
			name, items string
			owner       int
			calls       []int
		}{
			{"all filtered", history, -1, []int{0, 1, 2}},
			{"one retained", history, 0, []int{0, 0, 0}},
			{"second account owns one", history, 1, []int{0, 1, 1}},
			{"file reference", history + `,{"type":"message","role":"user","content":[{"type":"input_image","file_id":"f"}]}`, -1, []int{0, 0, 0}},
			{"unfinished reasoning", history + "," + old, -1, []int{0, 0, 0}},
			{"compaction", history + `,{"type":"compaction","encrypted_content":"state"}`, -1, []int{0, 0, 0}},
		} {
			t.Run(route+"/"+tc.name, func(t *testing.T) {
				f, ids, a := deliveryFixture(t, route)
				p := account.ProviderBuild
				if route == "Console" {
					p = account.ProviderConsole
				}
				f.service.providers = provider.NewRegistry(filteredDeliveryAdapter{a, p})
				var logs bytes.Buffer
				f.service.SetLogger(slog.New(slog.NewJSONHandler(&logs, nil)))
				if tc.owner >= 0 {
					owner := provider.ReasoningOwner(account.Credential{ID: ids[tc.owner]}, string(p))
					observed := f.service.reasoningOrigins.Observe(io.NopCloser(strings.NewReader(`{"output":[`+newer+`]}`)), owner, false)
					if _, err := io.Copy(io.Discard, observed); err != nil {
						t.Fatal(err)
					}
					observed.Close()
				}
				var want []uint64
				for i, index := range tc.calls {
					id := ids[index]
					want = append(want, id)
					wire := continuationSSE("bad", continuationCall, 0)
					if i == len(tc.calls)-1 {
						wire = continuationSSE("ok", continuationCall, 50)
					}
					if i == 0 || tc.calls[i-1] != index {
						a.responses[id] = nil
					}
					a.responses[id] = append(a.responses[id], scriptedBuildResponse{status: 200, body: wire})
				}
				body := `{"model":"grok-4.7","stream":true,"store":false,"input":[` + tc.items + `],"tools":[{"type":"function","name":"lookup"}]}`
				res, err := f.service.CreateResponse(t.Context(), Input{ClientKey: f.key, PublicModel: route + "/grok-4.7", Streaming: true, Body: []byte(body), RequestID: "filtered"})
				if err != nil {
					t.Fatalf("calls=%v want=%v err=%v", a.Attempts(), want, err)
				}
				defer res.Body.Close()
				b, err := io.ReadAll(res.Body)
				res.Finalize(Usage{Reported: true, OutputTokens: 350, ReasoningTokens: 50}, "ok", "")
				if err != nil || string(b) != continuationSSE("ok", continuationCall, 50) || !slices.Equal(a.Attempts(), want) {
					t.Fatalf("calls=%v want=%v err=%v", a.Attempts(), want, err)
				}
				for i, req := range a.requests {
					if !bytes.Contains(req.Body, []byte(receipts)) || bytes.Contains(req.Body, []byte(old)) || bytes.Contains(req.Body, []byte(newer)) != (tc.owner == tc.calls[i]) {
						t.Fatalf("incorrect filter or modified tool history on attempt %d", i+1)
					}
				}
				var blocked int
				for line := range strings.Lines(logs.String()) {
					if !strings.Contains(line, `"msg":"response_delivery_blocked"`) {
						continue
					}
					filtered := 2
					if tc.owner == tc.calls[blocked] {
						filtered--
					}
					blocked++
					if !strings.Contains(line, fmt.Sprintf(`"filtered_tool_reasoning":%d`, filtered)) ||
						!strings.Contains(line, fmt.Sprintf(`"attempt":%d`, blocked)) ||
						strings.Contains(line, "encrypted_content") || strings.Contains(line, "received") {
						t.Fatalf("wrong filter diagnostic on attempt %d: %s", blocked, line)
					}
				}
				if blocked != len(tc.calls)-1 {
					t.Fatalf("logged %d blocks for %d attempts", blocked, len(tc.calls))
				}
				if m := f.service.continuationCheck; len(m.queue) > 0 || len(m.history) > 0 {
					t.Fatalf("filtered history affected account reviews: %d pending, %d tracked", len(m.queue), len(m.history))
				}
			})
		}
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
			if res != nil || err == nil || !slices.Equal(a.Attempts(), ids[:2]) {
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
			if got := deliveryRetryScope(Input{Body: []byte(tc.body)}, qualityRequest{}, 0); got != tc.want {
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
			want := []uint64{ids[0]}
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
				want = append(want, ids[0], ids[0], ids[0], ids[0])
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
