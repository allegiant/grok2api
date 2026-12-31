package gateway

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/domain/audit"
	"github.com/chenyme/grok2api/backend/internal/infra/config"
	"github.com/chenyme/grok2api/backend/internal/infra/provider"
)

type guardConsoleAdapter struct{ *agentProtocolAdapter }

func (a guardConsoleAdapter) Provider() account.Provider { return account.ProviderConsole }
func (a guardConsoleAdapter) Definition() provider.Definition {
	return testConversationDefinition(account.ProviderConsole)
}

func TestCooldownDefaultDeliversZeroOnce(t *testing.T) {
	cfg := config.Config{ContinuationCheck: "cooldown"}
	for _, route := range []string{"Build", "Console"} {
		for _, tc := range []struct{ name, body, output string }{
			{"chat", `{"model":"grok-4.7","stream":true,"reasoning":{"effort":"high"},"input":"Hello"}`, continuationText},
			{"tool", toolHandoffBody(211), continuationCall},
			{"verify-tool", verificationRequest(verificationTask, true), continuationCall},
		} {
			t.Run(route+"/"+tc.name, func(t *testing.T) {
				f, ids, a := deliveryFixture(t, route)
				f.service.ConfigureZeroReasoningBlock(cfg.BlockZeroReasoningEnabled())
				f.service.UpdateMaxAttempts(len(ids))
				end := continuationSSE("accepted", tc.output, 0)
				start := strings.TrimSuffix(agentWire(t, true, "accepted", tc.output, 0), end)
				if tc.name == "chat" {
					start = "data: {\"type\":\"response.output_text.delta\",\"delta\":\"done\"}\n\n"
				} else if tc.name == "verify-tool" {
					start = strings.ReplaceAll(start, "lookup", "Shell")
					end = strings.ReplaceAll(end, "lookup", "Shell")
				}
				// The upstream cannot supply usage until the client sees the
				// text or tool prefix. A buffering regression fails the test.
				r, w := io.Pipe()
				defer r.Close()
				defer w.Close()
				timer := time.AfterFunc(4*time.Second, func() { w.CloseWithError(errors.New("waited for final usage")) })
				defer timer.Stop()
				for _, id := range ids {
					a.responses[id] = []scriptedBuildResponse{{status: 200, stream: io.NopCloser(io.MultiReader(strings.NewReader(start), r))}}
				}
				res, err := f.service.CreateResponse(t.Context(), Input{ClientKey: f.key, PublicModel: route + "/grok-4.7",
					RequestID: "zero-default", Streaming: true, Body: []byte(tc.body)})
				if err != nil {
					t.Fatalf("attempts=%v: %v", a.Attempts(), err)
				}
				defer res.Body.Close()
				prefix := make([]byte, len(start))
				if _, err := io.ReadFull(res.Body, prefix); err != nil || string(prefix) != start || len(prefix) == 0 {
					t.Fatalf("prefix not delivered before usage: %v", err)
				}
				go func() {
					_, _ = io.WriteString(w, end)
					_ = w.Close()
				}()
				data, err := io.ReadAll(res.Body)
				res.Finalize(Usage{Reported: true, InputTokens: 32200, OutputTokens: 350, ReasoningTokensReported: true}, "accepted", "")
				if err != nil || string(data) != end || len(a.Attempts()) != 1 {
					t.Fatalf("response changed or replayed: %v, attempts=%v", err, a.Attempts())
				}
				rows, _, err := f.audits.List(t.Context(), 0, 10)
				if err != nil || len(rows) != 1 || rows[0].StatusCode != 200 || rows[0].ErrorCode != "" ||
					rows[0].ReasoningTokensReported == nil || !*rows[0].ReasoningTokensReported || rows[0].ReasoningTokens != 0 {
					t.Fatalf("zero usage must remain visible: %v %+v", err, rows)
				}
				if route == "Console" && tc.name == "tool" {
					queue := f.service.continuationCheck.queue
					if len(queue) != 1 || (<-queue).signal != zeroTool {
						t.Fatal("missing background tool review")
					}
				}
			})
		}
	}
}

func TestDeliveryGuard(t *testing.T) {
	for _, route := range []string{"Build", "Console"} {
		for _, op := range []audit.Operation{audit.OperationResponses, audit.OperationChat, audit.OperationMessages} {
			for _, stream := range []bool{true, false} {
				for _, tool := range []bool{true, false} {
					t.Run(fmt.Sprintf("%s/%s/stream=%t/tool=%t", route, op, stream, tool), func(t *testing.T) {
						body := agentInput(op, "查一下明天的安排")
						output := continuationCall
						if !tool {
							body, _, _ = strings.Cut(body, `,"tools":`)
							body += "}"
							output = continuationText
						}
						if !stream {
							body = strings.Replace(body, `"stream":true`, `"stream":false`, 1)
						}
						wire := agentWire(t, stream, "guard", output, 0)
						if stream && !tool {
							wire = referenceDelta + feedbackSSE("private reply", 0)
						}
						reply := scriptedBuildResponse{status: 200, body: wire}
						var f qualityAttemptFixture
						if route == "Console" {
							var ids []uint64
							f, ids = newStallRetryFixture(t)
							for _, id := range ids {
								f.adapter.responses[id] = []scriptedBuildResponse{reply}
							}
						} else {
							f = newQualityAttemptFixture(t, reply)
						}
						s := f.service
						a := &agentProtocolAdapter{scriptedBuildAdapter: f.adapter}
						s.providers = provider.NewRegistry(a, guardConsoleAdapter{a})
						s.ConfigureContinuationCheck("cooldown")
						s.ConfigureZeroReasoningBlock(true)
						s.UpdateMaxAttempts(1) // Exercise the final rejection with no retry budget.
						call := s.CreateResponse
						if op == audit.OperationChat {
							call = s.CreateChatCompletion
						}
						if op == audit.OperationMessages {
							call = s.CreateMessage
						}
						res, err := call(t.Context(), Input{PublicModel: route + "/grok-4.7", ClientKey: f.key, Body: []byte(body), RequestID: "zero", Streaming: stream})
						if res != nil {
							res.Body.Close()
							t.Fatal("released response")
						}
						var fail *UpstreamFailure
						if !errors.As(err, &fail) || fail.Code != "zero_reasoning" || fail.HTTPStatus != 422 || len(f.adapter.Attempts()) != 1 || strings.Contains(err.Error(), "private reply") {
							t.Fatalf("unexpected rejection or replay: %v (%v)", err, f.adapter.Attempts())
						}
						rows, _, err := f.audits.List(t.Context(), 0, 10)
						if err != nil || len(rows) != 1 || rows[0].StatusCode != 422 || rows[0].ErrorCode != fail.Code || rows[0].ReasoningTokensReported == nil || !*rows[0].ReasoningTokensReported || rows[0].OutputTokens != 350 || rows[0].CostInUSDTicks != 0 {
							t.Fatalf("blocked usage: %v %+v", err, rows)
						}
					})
				}
			}
		}
	}
}

func TestDeliveryGuardScope(t *testing.T) {
	const prompt = `{"model":"grok-4.7","stream":true,"input":"你好"`
	zero := continuationSSE("r", continuationText, 0)
	for _, tc := range []struct {
		name, fields, wire string
		disabled           bool
		want               string
	}{
		{"high", `,"reasoning":{"effort":"high"}`, zero, false, "zero_reasoning"},
		{"very high", `,"reasoning":{"effort":"xhigh"}`, zero, false, "zero_reasoning"},
		{"stored", `,"store":true`, zero, false, "zero_reasoning"},
		{"hosted tool", `,"tools":[{"type":"web_search"}]`, zero, false, "zero_reasoning"},
		{"configured off", "", zero, true, ""},
		{"explicit none", `,"reasoning":{"effort":"none"}`, zero, false, ""},
		{"disabled", `,"thinking":{"type":"disabled"}`, zero, false, ""},
		{"null budget", `,"thinking":{"budget_tokens":null}`, zero, false, "zero_reasoning"},
		{"missing", "", strings.Replace(zero, "reasoning_tokens", "unknown", 1), false, ""},
		{"positive", "", referenceDelta + continuationSSE("r", continuationText, 1), false, ""},
		{"incomplete transport", "", referenceDelta, false, "upstream_stream_incomplete"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newQualityAttemptFixture(t, scriptedBuildResponse{status: 200, body: tc.wire})
			f.service.ConfigureZeroReasoningBlock(!tc.disabled)
			res, err := f.service.CreateResponse(t.Context(), Input{RequestID: "scope", PublicModel: "grok-4.7", ClientKey: f.key, Streaming: true, Body: []byte(prompt + tc.fields + "}")})
			if res != nil {
				defer res.Body.Close()
			}
			if tc.want != "" {
				var failure *UpstreamFailure
				if res != nil || !errors.As(err, &failure) || failure.Code != tc.want || len(f.adapter.Attempts()) != 1 {
					t.Fatalf("expected only %s, got %v", tc.want, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			got, err := io.ReadAll(res.Body)
			res.Finalize(Usage{Reported: true, OutputTokens: 350}, "r", "")
			if err != nil || string(got) != tc.wire || len(f.adapter.Attempts()) != 1 {
				t.Fatalf("changed response: %v", err)
			}
		})
	}
}

func TestDeliveryGuardBoundaries(t *testing.T) {
	zero := continuationSSE("r", continuationText, 0)
	for _, tc := range []struct {
		name, wire string
		want       continuationSignal
	}{
		{"one token", strings.Replace(zero, `"output_tokens":350`, `"output_tokens":1`, 1), blockedZeroReasoning},
		{"unknown", strings.Replace(zero, "reasoning_tokens", "unspecified", 1), ""},
		{"null", strings.Replace(zero, "reasoning_tokens\":0", "reasoning_tokens\":null", 1), ""},
		{"provisional", strings.Replace(zero, "response.completed", "response.created", 1) + continuationSSE("r", continuationText, 1), ""},
		{"final zero overrides provisional count", strings.Replace(continuationSSE("r", continuationText, 1), "response.completed", "response.in_progress", 1) + zero, blockedZeroReasoning},
		{"bare sentinel", referenceDelta + "data: [DONE]\n\n", guardInterrupted},
		{"provisional only", strings.Replace(zero, "response.completed", "response.in_progress", 1) + strings.Replace(zero, "reasoning_tokens", "unknown", 1), ""},
		{"incomplete", strings.ReplaceAll(zero, "completed", "incomplete"), blockedZeroReasoning},
		{"unterminated", strings.TrimSpace(zero), blockedZeroReasoning},
		{"top level", strings.Replace(zero, `"response":{`, `"usage":{"output_tokens_details":{"reasoning_tokens":0}},"response":{`, 1), blockedZeroReasoning},
		{"late usage", strings.Repeat(": ping\n\n", 150000) + zero, blockedZeroReasoning},
		{"oversized", strings.Repeat("x", usageGuardLimit+1), guardLimit},
		{"interrupted", "data: {\"type\":\"response.output_text.delta\",\"delta\":\"secret\"}\n\n", guardInterrupted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := agentInspection{ctx: t.Context(), stream: true, blockZero: true, guardOnly: true}
			body := a.wrap(io.NopCloser(strings.NewReader(tc.wire)))
			defer body.Close()
			if a.blocked != tc.want {
				t.Fatalf("%s want %s", a.blocked, tc.want)
			}
			if a.blocked == "" {
				data, err := io.ReadAll(body)
				if err != nil || string(data) != tc.wire {
					t.Fatalf("wire changed: %v", err)
				}
			}
		})
	}
}

func TestDeliveryGuardToolPending(t *testing.T) {
	for _, n := range []int{0, 12} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			r, w := io.Pipe()
			defer w.Close()
			defer r.Close()
			a := agentInspection{ctx: t.Context(), stream: true, blockZero: true, guardOnly: true, startedAt: time.Now().Add(-time.Hour)}
			ready := make(chan io.ReadCloser, 1)
			go func() { ready <- a.wrap(r) }()
			start := referenceDelta + "data: {\"type\":\"response.function_call_arguments.delta\",\"item_id\":\"id\",\"delta\":\"secret\"}\n\n"
			if _, err := io.WriteString(w, start); err != nil {
				t.Fatal(err)
			}
			select {
			case b := <-ready:
				b.Close()
				t.Fatal("sent argument before final usage")
			case <-time.After(30 * time.Millisecond):
			}
			end := continuationSSE("r", continuationCall, n)
			go func() { io.WriteString(w, end); w.Close() }()
			select {
			case b := <-ready:
				defer b.Close()
				if n == 0 && a.blocked != blockedZeroReasoning {
					t.Fatal("zero not blocked")
				}
				if n > 0 {
					data, err := io.ReadAll(b)
					if a.blocked != "" || err != nil || string(data) != start+end {
						t.Fatal("changed tool argument or summary")
					}
				}
			case <-time.After(2 * time.Second):
				t.Fatal("did not finish")
			}
		})
	}
}

func TestDeliveryGuardCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	r, w := io.Pipe()
	defer w.Close()
	defer r.Close()
	a := agentInspection{ctx: ctx, stream: true, blockZero: true, guardOnly: true}
	ready := make(chan io.ReadCloser, 1)
	go func() { ready <- a.wrap(r) }()
	cancel()
	select {
	case b := <-ready:
		b.Close()
		if a.blocked != guardInterrupted || !errors.Is(a.blockErr, context.Canceled) {
			t.Fatal("released on cancel")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("did not cancel")
	}
}
