package gateway

import (
	"context"
	"errors"
	"io"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/audit"
	"github.com/chenyme/grok2api/backend/internal/domain/model"
	"github.com/chenyme/grok2api/backend/internal/infra/provider"
)

type burstConsoleAdapter struct {
	provider.ResponseAdapter
	save func(context.Context, uint64, string) error
}

func (a burstConsoleAdapter) Definition() provider.Definition {
	return testConversationDefinition(a.Provider())
}

func (a burstConsoleAdapter) ForwardResponse(ctx context.Context, req provider.ResponseResourceRequest) (*provider.Response, error) {
	if req.Credential.ConsoleAPIKeyID == "" && !req.SingleAttempt {
		if err := a.save(ctx, req.Credential.ID, "resolved"); err != nil {
			return nil, err
		}
	}
	return a.ResponseAdapter.ForwardResponse(ctx, req)
}

func TestBurstConsoleKeyResolvedDuringFirstAttempt(t *testing.T) {
	for _, tc := range []string{"switch", "same", "not saved"} {
		t.Run(tc, func(t *testing.T) {
			ctx := t.Context()
			f, ids, a := deliveryFixture(t, "Console")
			f.service.ConfigureZeroReasoningBlock(false)
			f.service.ConfigureZeroReasoningBurst(true)
			if err := f.accounts.UpdateConsoleAPIKeyID(ctx, ids[0], ""); err != nil {
				t.Fatal(err)
			}
			if tc != "not saved" {
				f.service.providers = provider.NewRegistry(a, burstConsoleAdapter{guardConsoleAdapter{a}, f.accounts.UpdateConsoleAPIKeyID})
			}
			bad := scriptedBuildResponse{status: 200, body: agentWire(t, true, "blocked", continuationCall, 0)}
			good := scriptedBuildResponse{status: 200, body: agentWire(t, true, "accepted", continuationCall, 9)}
			a.responses[ids[0]] = []scriptedBuildResponse{bad}
			next := ids[1]
			if tc == "same" {
				next = ids[0]
				for _, id := range ids[1:] {
					if err := f.accounts.UpdateConsoleAPIKeyID(ctx, id, ""); err != nil {
						t.Fatal(err)
					}
				}
			}
			a.responses[next] = append(a.responses[next], good)
			body := strings.Replace(agentInput(audit.OperationResponses, "lookup"), "{", `{"reasoning":{"effort":"low"},`, 1)
			res, err := f.service.CreateResponse(ctx, Input{ClientKey: f.key, PublicModel: "Console/grok-4.7", RequestID: "first-key", Streaming: true, Body: []byte(body)})
			if tc == "not saved" {
				var failure *UpstreamFailure
				if res != nil || !errors.As(err, &failure) || failure.Code != "zero_reasoning_burst" || !slices.Equal(a.Attempts(), ids[:1]) {
					t.Fatalf("err=%v calls=%v", err, a.Attempts())
				}
				return
			}
			if err != nil || !slices.Equal(a.Attempts(), []uint64{ids[0], next}) {
				t.Fatalf("err=%v calls=%v want next=%d", err, a.Attempts(), next)
			}
			defer res.Body.Close()
			got, err := io.ReadAll(res.Body)
			res.Finalize(Usage{Reported: true, OutputTokens: 350, ReasoningTokens: 9}, "accepted", "")
			if err != nil || string(got) != good.body || !a.requests[1].SingleAttempt || a.requests[1].Credential.ConsoleAPIKeyID == "" {
				t.Fatalf("unexpected retry or delivery: %v", err)
			}
		})
	}
}

func TestBurstRequiresReasoning(t *testing.T) {
	for _, level := range append(model.ReasoningEffortsExceptNone(), "auto") {
		t.Run(level, func(t *testing.T) {
			f, ids, a := deliveryFixture(t, "Build")
			f.service.ConfigureZeroReasoningBlock(false)
			f.service.ConfigureZeroReasoningBurst(true)
			f.service.UpdateMaxAttempts(1)
			for _, id := range ids {
				a.responses[id] = []scriptedBuildResponse{{status: 200, body: continuationSSE("zero", continuationText, 0)}}
			}
			body := `{"model":"grok-4.7","stream":true,"input":"hello","reasoning":{"effort":"` + level + `"}}`
			res, err := f.service.CreateResponse(t.Context(), Input{ClientKey: f.key, PublicModel: "Build/grok-4.7", RequestID: "burst", Streaming: true, Body: []byte(body)})
			if res != nil {
				res.Body.Close()
				t.Fatal("leaked text")
			}
			var e *UpstreamFailure
			if !errors.As(err, &e) || e.Code != "zero_reasoning_burst" || e.HTTPStatus != 422 || len(a.Attempts()) != 1 {
				t.Fatalf("err=%v attempts=%v", err, a.Attempts())
			}
		})
	}
}

func TestBurstSwitchBeforeToolDelivery(t *testing.T) {
	for _, route := range []string{"Build", "Console"} {
		for op, field := range map[audit.Operation]string{
			audit.OperationResponses: `"reasoning":{"effort":"low"}`,
			audit.OperationChat:      `"reasoning_effort":"medium"`,
			audit.OperationMessages:  `"thinking":{"type":"enabled","budget_tokens":1024}`,
		} {
			t.Run(route+"/"+string(op), func(t *testing.T) {
				f, ids, a := deliveryFixture(t, route)
				f.service.ConfigureZeroReasoningBlock(false)
				f.service.ConfigureZeroReasoningBurst(true)
				wire := strings.ReplaceAll(agentWire(t, true, "bad", continuationCall, 0), "lookup", "blocked_tool")
				wire = strings.ReplaceAll(wire, `"output_tokens":350`, `"output_tokens":25`)
				a.responses[ids[0]] = []scriptedBuildResponse{{status: 200, body: wire}}
				a.responses[ids[1]] = []scriptedBuildResponse{{status: 200, body: agentWire(t, true, "ok", continuationCall, 9)}}
				body := strings.Replace(agentInput(op, "lookup"), "{", "{"+field+",", 1)
				call := f.service.CreateResponse
				if op == audit.OperationChat {
					call = f.service.CreateChatCompletion
				}
				if op == audit.OperationMessages {
					call = f.service.CreateMessage
				}
				res, err := call(t.Context(), Input{ClientKey: f.key, PublicModel: route + "/grok-4.7", RequestID: "switch", Streaming: true, Body: []byte(body)})
				if err != nil {
					t.Fatal(err)
				}
				defer res.Body.Close()
				data, err := io.ReadAll(res.Body)
				res.Finalize(Usage{Reported: true, InputTokens: 32200, OutputTokens: 350, ReasoningTokens: 9}, "ok", "")
				if err != nil || !strings.Contains(string(data), "lookup") || strings.Contains(string(data), "blocked_tool") || !slices.Equal(a.Attempts(), ids[:2]) {
					t.Fatalf("bad delivery err=%v attempts=%v", err, a.Attempts())
				}
				if string(a.requests[1].Body) != body || !a.requests[1].SingleAttempt || !a.requests[1].ClientFunctionsOnly {
					t.Fatal("unsafe retry")
				}
				rows, _, err := f.audits.List(t.Context(), 0, 10)
				if err != nil || len(rows) != 2 || !slices.ContainsFunc(rows, func(r audit.Record) bool {
					return r.ErrorCode == "delivery_retry_switch_zero_reasoning_burst" && r.OutputTokens == 25 && r.ReasoningTokensReported != nil && *r.ReasoningTokensReported
				}) {
					t.Fatalf("missing burst audit, rows=%d err=%v", len(rows), err)
				}
			})
		}
	}
}

func TestBurstScope(t *testing.T) {
	for _, tc := range []struct {
		name, fields   string
		stream, strict bool
		want           string
	}{
		{"model default", "", true, false, ""},
		{"explicit none", `,"reasoning":{"effort":"none"}`, true, false, ""},
		{"disabled wins", `,"thinking":{"type":"disabled"},"output_config":{"effort":"high"}`, true, false, ""},
		{"budget disabled", `,"thinking":{"type":"enabled","budget_tokens":0}`, true, false, ""},
		{"schema ignored", `,"metadata":{"reasoning_effort":"high"}`, true, false, ""},
		{"adaptive", `,"thinking":{"type":"adaptive"}`, true, false, "zero_reasoning_burst"},
		{"positive budget", `,"thinking":{"budget_tokens":512}`, true, false, "zero_reasoning_burst"},
		{"nonstream", `,"reasoning":{"effort":"high"}`, false, false, ""},
		{"strict wins", `,"reasoning":{"effort":"medium"}`, true, true, "zero_reasoning"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wire := agentWire(t, tc.stream, "test", continuationText, 0)
			f := newQualityAttemptFixture(t, scriptedBuildResponse{status: 200, body: wire})
			f.service.ConfigureZeroReasoningBurst(true)
			f.service.ConfigureZeroReasoningBlock(tc.strict)
			body := `{"model":"grok-4.7","input":"hello"` + tc.fields + "}"
			res, err := f.service.CreateResponse(t.Context(), Input{ClientKey: f.key, PublicModel: "grok-4.7", RequestID: "scope", Streaming: tc.stream, Body: []byte(body)})
			if res != nil {
				defer res.Body.Close()
			}
			if tc.want != "" {
				var failure *UpstreamFailure
				if res != nil || !errors.As(err, &failure) || failure.Code != tc.want {
					t.Fatalf("want %s, got %v", tc.want, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			data, err := io.ReadAll(res.Body)
			res.Finalize(Usage{Reported: true, OutputTokens: 350}, "test", "")
			if err != nil || string(data) != wire || len(f.adapter.Attempts()) != 1 {
				t.Fatal("unexpected block or replay")
			}
		})
	}
}

func TestBurstWindow(t *testing.T) {
	const first = 956 * time.Millisecond
	const ready = "data: {\"type\":\"response.created\",\"response\":{\"id\":\"t\"}}\n\n"
	const delta = "data: {\"type\":\"response.output_text.delta\",\"delta\":\"done\"}\n\n"
	zero := continuationSSE("t", continuationText, 0)
	for _, tc := range []struct {
		name, first, end string
		gap              time.Duration
		block            bool
	}{
		{"burst", delta, zero, 500 * time.Microsecond, true},
		{"exactly-957ms", delta, zero, time.Millisecond, true},
		{"outside", delta, zero, time.Millisecond + time.Nanosecond, false},
		{"ordinary", delta, zero, 20 * time.Millisecond, false},
		{"live-summary", referenceDelta, zero, 20 * time.Millisecond, false},
		{"missing", delta, strings.Replace(zero, "reasoning_tokens", "unknown", 1), 0, false},
		{"positive", delta, continuationSSE("t", continuationText, 1), 0, false},
		{"incomplete", delta, strings.ReplaceAll(zero, "completed", "incomplete"), 0, false},
		{"refusal", delta, strings.Replace(zero, "output_text", "refusal", 1), 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r, w := io.Pipe()
				go func() {
					defer w.Close()
					io.WriteString(w, ready)
					time.Sleep(first)
					io.WriteString(w, tc.first)
					time.Sleep(tc.gap)
					io.WriteString(w, tc.end)
				}()
				a := agentInspection{ctx: t.Context(), stream: true, blockZero: true, burstOnly: true, guardOnly: true}
				start := time.Now()
				body := a.wrap(r)
				defer body.Close()
				if time.Since(start) > first+zeroBurstWindow+time.Nanosecond {
					t.Fatal("held a normal stream for final usage")
				}
				if (a.blocked == blockedZeroBurst) != tc.block || a.retrySafe != tc.block {
					t.Fatalf("blocked=%s retry=%v", a.blocked, a.retrySafe)
				}
				if !tc.block {
					data, err := io.ReadAll(body)
					if err != nil || string(data) != ready+tc.first+tc.end {
						t.Fatalf("changed stream: %v", err)
					}
				}
			})
		})
	}
}
