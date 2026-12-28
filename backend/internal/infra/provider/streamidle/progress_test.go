package streamidle

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"github.com/chenyme/grok2api/backend/internal/pkg/neterror"
)

func TestResponsesProgressSplitEvents(t *testing.T) {
	input := strings.Join([]string{
		": secret",
		"data: {\"type\":\"response.created\"}",
		"data: {\"type\":\"response.output_item.added\",\"item\":{\"type\":\"reasoning\",\"id\":\"secret\"}}",
		"data: {\"type\":\"response.reasoning_summary_text.delta\",\"delta\":\"secret\"}",
		"data: {\"type\":\"response.reasoning_text.delta\",\"delta\":\"abc\"}",
		"event: response.output_text.delta\r\ndata: {\"delta\":\" \"}",
		"data: {\"type\":\"response.output_item.added\",\"item\":{\"type\":\"function_call\",\"name\":\"secret\"}}",
		"data: {\"type\":\"response.function_call_arguments.delta\",\"delta\":\"secret\"}",
		"data: {\"type\":\"response.custom_tool_call_input.delta\",\"delta\":\"x\"}",
		"data: {\"type\":\"response.output_item.done\",\"item\":{\"type\":\"function_call\",\"id\":\"secret\"}}",
		"data: {\"type\":\"secret\",\"delta\":\"secret\"}",
		"data: secret",
		"data: {\"type\":\"response.completed\"}",
		"data: [DONE]", "",
	}, "\r\n\r\n")
	var reports []ResponsesProgress
	var states []string
	body := WrapResponsesWithProgress(io.NopCloser(iotest.OneByteReader(strings.NewReader(input))), time.Minute, nil, func(state string, p ResponsesProgress) {
		states = append(states, state)
		reports = append(reports, p)
	})
	body.(*semanticIdleReadCloser).detector.progress.start = time.Now().Add(-61 * time.Second)
	data, err := io.ReadAll(body)
	body.Close()
	if err != nil || string(data) != input || strings.Join(states, ",") != "reading,eof" || reports[0].Bytes != 1 {
		t.Fatalf("unexpected stream: %v states=%v", err, states)
	}
	out := reports[1]
	if out.Terminal != "response.completed" || !out.Done || out.Comments != 1 || out.DataEvents != 13 || out.Skipped != 1 ||
		out.ProgressEvents != 8 || out.Summary.Count != 1 || out.Reasoning.Bytes != 3 || out.Text.Blank != 1 || out.Tool.Count != 2 ||
		out.Tool.Bytes != 7 || out.ToolItems != 1 || out.ItemsDone != 1 || out.ReasoningItems != 1 || out.FirstProgressMS < 60000 ||
		out.LastProgress != "response.output_item.done" || out.Bytes != int64(len(input)) {
		t.Fatalf("bad counts: %+v", out)
	}
	raw, err := json.Marshal(reports)
	if err != nil || strings.Contains(string(raw), "secret") {
		t.Fatal("unsafe report")
	}
}

func TestResponsesProgressDistinguishesActiveDeadlineAndIdle(t *testing.T) {
	for _, active := range []bool{true, false} {
		t.Run(fmt.Sprint(active), func(t *testing.T) {
			reader, writer := io.Pipe()
			var reports []ResponsesProgress
			var states []string
			body := WrapResponsesWithProgress(reader, 300*time.Millisecond, nil, func(state string, p ResponsesProgress) {
				states = append(states, state)
				reports = append(reports, p)
			})
			defer body.Close()
			go func() {
				defer writer.CloseWithError(context.DeadlineExceeded)
				for i := 0; i < 10; i++ {
					raw := ": heartbeat\n\n"
					if active {
						raw += "data: {\"type\":\"response.reasoning_summary_text.delta\",\"delta\":\"ping\"}\n\n"
					}
					if _, err := io.WriteString(writer, raw); err != nil {
						return
					}
					time.Sleep(50 * time.Millisecond)
				}
			}()
			_, err := io.Copy(io.Discard, body)
			body.Close()
			if len(reports) != 1 || reports[0].Terminal != "" || reports[0].Comments < 1 {
				t.Fatalf("reports: %+v", reports)
			}
			if active {
				if !errors.Is(err, context.DeadlineExceeded) || states[0] != "deadline" || reports[0].Summary.Count != 10 ||
					reports[0].LastProgressMS < 300 || reports[0].ReadMS < 300 || reports[0].Tool.Count != 0 {
					t.Fatalf("expected live summary until deadline: %v %v %+v", err, states, reports)
				}
			} else if !errors.Is(err, neterror.ErrUpstreamStreamIdleTimeout) || states[0] != "idle_timeout" || reports[0].ProgressEvents != 0 {
				t.Fatalf("expected idle: %v %v %+v", err, states, reports)
			}
		})
	}
}
