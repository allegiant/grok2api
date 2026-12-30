package gateway

import (
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/audit"
)

const summaryStart = `event: response.created
data: {"type":"response.created","response":{"id":"r","status":"in_progress","output":[]}}

data: {"type":"response.in_progress","response":{"id":"r","output":[]}}

data: {"type":"response.output_item.added","output_index":0,"item":{"type":"reasoning","id":"rs","summary":[]}}

event: response.reasoning_summary_part.added
data: {"type":"response.reasoning_summary_part.added","item_id":"rs","part":{"type":"summary_text","text":""}}

`

func TestDeliverySummaryBeforeVerdict(t *testing.T) {
	for _, route := range []string{"Build", "Console"} {
		for _, n := range []int{0, 42} {
			t.Run(fmt.Sprintf("%s/%d", route, n), func(t *testing.T) {
				f, ids, a := deliveryFixture(t, route)
				r, w := io.Pipe()
				defer r.Close()
				defer w.Close()
				a.responses[ids[0]] = []scriptedBuildResponse{{status: 200, stream: r}}
				progress := make(chan string, 4)
				in := Input{PublicModel: route + "/grok-4.7", RequestID: "summary", ClientKey: f.key, Streaming: true, Body: []byte(agentInput(audit.OperationResponses, "查一下明天的安排")),
					GuardSummary: func(p []byte) error { progress <- string(p); return nil }}
				var res *Result
				var err error
				ready := make(chan struct{})
				go func() { res, err = f.service.CreateResponse(t.Context(), in); close(ready) }()
				prefix := summaryStart + referenceDelta
				tool := `data: {"type":"response.function_call_arguments.delta","item_id":"fc","delta":"{}"}` + "\n\n"
				if _, e := io.WriteString(w, prefix+tool); e != nil {
					t.Fatal(e)
				}
				select {
				case got := <-progress:
					if got != prefix {
						t.Fatal("leaked tool or held summary")
					}
				case <-ready:
					t.Fatalf("premature handoff: %v", err)
				case <-time.After(3 * time.Second):
					t.Fatal("summary delayed until final usage")
				}
				end := continuationSSE("r", continuationCall, n)
				if _, e := io.WriteString(w, end); e != nil {
					t.Fatal(e)
				}
				w.Close()
				select {
				case <-ready:
				case <-time.After(3 * time.Second):
					t.Fatal("missing verdict")
				}
				if len(a.Attempts()) != 1 || len(progress) != 0 {
					t.Fatalf("replayed a committed stream: %v", a.Attempts())
				}
				if n == 0 {
					var failure *UpstreamFailure
					if res != nil || !errors.As(err, &failure) || failure.Code != "zero_reasoning" {
						t.Fatalf("missing rejection: %v", err)
					}
				} else {
					if err != nil {
						t.Fatal(err)
					}
					defer res.Body.Close()
					wire, e := io.ReadAll(res.Body)
					res.Finalize(Usage{Reported: true, InputTokens: 32200, OutputTokens: 350, ReasoningTokens: int64(n)}, "r", "")
					if e != nil || string(wire) != prefix+tool+end {
						t.Fatal("lost original stream for monitoring")
					}
				}
				rows, _, e := f.audits.List(t.Context(), 0, 10)
				if e != nil || len(rows) != 1 || rows[0].FirstTokenMS == nil {
					t.Fatalf("early token missing from audit: %v", e)
				}
				if rows[0].StatusCode != 200 || n == 0 && (rows[0].ErrorCode != "zero_reasoning" || rows[0].CostInUSDTicks != 0) {
					t.Fatal("incorrect delivery audit")
				}
			})
		}
	}
}

func TestDeliverySummaryFrameBoundaries(t *testing.T) {
	for _, eol := range []string{"\n", "\r\n"} {
		prefix := strings.ReplaceAll(": ping\n\n"+summaryStart+referenceDelta+referenceDelta, "\n", eol)
		var sent strings.Builder
		s := deliverySummary{send: func(p []byte) error { _, err := sent.Write(p); return err }}
		wire := []byte(prefix + `data: {"type":"response.output_text.delta","delta":"answer"}` + "\n\n" + referenceDelta)
		for i := 1; i <= len(wire); i++ {
			if err := s.advance(wire[:i]); err != nil {
				t.Fatal(err)
			}
			if sent.Len() > 0 && !strings.HasSuffix(sent.String(), eol+eol) {
				t.Fatal("split frame")
			}
		}
		if sent.String() != prefix {
			t.Fatal("duplicate, missing or out-of-order events")
		}
	}
	for _, bad := range []string{
		`{"type":"response.output_item.added","item":{"type":"function_call","name":"run"}}`,
		`{"type":"response.output_item.added","item":{"type":"reasoning","encrypted_content":"opaque"}}`,
		`{"type":"response.reasoning_text.delta","delta":"raw"}`,
		`{"type":"response.in_progress","response":{"output":[{"type":"message"}]}}`,
		`{"type":"response.custom_tool_call_input.delta","delta":"run"}`,
		`{"type":"response.reasoning_summary_text.delta","arguments":"run","delta":"x"}`,
		`{"type":"unknown"}`,
		`{"type":"response.reasoning_summary_text.delta","delta":"x"}` + "\ndata: {}",
		"{}\revent: response.output_text.delta",
		"{",
	} {
		s := deliverySummary{send: func([]byte) error { t.Fatal("unsafe frame forwarded: " + bad); return nil }}
		if err := s.advance([]byte(summaryStart + "data: " + bad + "\n\n" + referenceDelta)); err != nil {
			t.Fatal(err)
		}
	}
}

func TestDeliverySummaryOpaqueReasoningKeepsRetry(t *testing.T) {
	f, ids, a := deliveryFixture(t, "Build")
	opaque := summaryStart[:strings.Index(summaryStart, "event: response.reasoning_summary_part")] +
		`data: {"type":"response.output_item.done","item":{"id":"rs","type":"reasoning","encrypted_content":"opaque"}}` + "\n\n"
	good := continuationSSE("ok", continuationCall, 42)
	a.responses[ids[0]] = []scriptedBuildResponse{
		{status: 200, stream: io.NopCloser(io.MultiReader(strings.NewReader(opaque), strings.NewReader(continuationSSE("r", continuationCall, 0))))},
	}
	a.responses[ids[1]] = []scriptedBuildResponse{{status: 200, body: good}}
	in := Input{PublicModel: "Build/grok-4.7", RequestID: "opaque", ClientKey: f.key, Streaming: true,
		Body:         []byte(agentInput(audit.OperationResponses, "查一下明天的安排")),
		GuardSummary: func([]byte) error { t.Fatal("published opaque reasoning"); return nil },
	}
	res, err := f.service.CreateResponse(t.Context(), in)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	wire, err := io.ReadAll(res.Body)
	res.Finalize(Usage{Reported: true, InputTokens: 32200, OutputTokens: 350, ReasoningTokens: 42}, "ok", "")
	if err != nil || string(wire) != good || len(a.Attempts()) != 2 {
		t.Fatal("missing safe retry")
	}
}

func TestDeliverySummaryDisconnect(t *testing.T) {
	a := agentInspection{ctx: t.Context(), stream: true, blockZero: true, summary: deliverySummary{send: func([]byte) error { return io.ErrClosedPipe }}}
	b := a.wrap(io.NopCloser(strings.NewReader(referenceDelta)))
	defer b.Close()
	if a.blocked != guardInterrupted || a.retrySafe || !errors.Is(a.blockErr, io.ErrClosedPipe) {
		t.Fatal("ignored summary write error")
	}
}
