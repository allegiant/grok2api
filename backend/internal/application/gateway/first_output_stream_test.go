package gateway

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

const firstOutputMetadata = "\xef\xbb\xbf: keepalive\r\n\r\n" +
	"id: 1\nretry: 1000\nevent: response.created\ndata: {\"response\":{\"id\":\"abc\"}}\n\n" +
	"data: {\"type\":\"response.in_progress\",\r\ndata: \"response\":{\"output\":[]}}\r\n\r\n" +
	"data: {\"type\":\"response.output_item.added\",\"item\":{\"type\":\"reasoning\",\"id\":\"r\",\"summary\":[]}}\n\n" +
	"data: {\"type\":\"response.output_item.done\",\"item\":{\"type\":\"reasoning\",\"encrypted_content\":\"opaque\"}}\n\n" +
	"data: {\"type\":\"response.output_item.added\",\"item\":{\"type\":\"message\",\"content\":[]}}\n\n" +
	"data: {\"type\":\"response.output_text.delta\",\"delta\":\" \"}\n\n" +
	"data: {\"type\":\"response.reasoning_summary_text.delta\",\"delta\":\"\\t\"}\n\n"

func TestFirstOutputStreamTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r, w := io.Pipe()
		defer w.Close()
		go func() {
			_, _ = io.WriteString(w, firstOutputMetadata)
			for i := 0; i < 4; i++ {
				time.Sleep(7 * time.Second)
				_, _ = io.WriteString(w, ": keepalive\n\ndata: {\"type\":\"ping\"}\n\n")
			}
			_, _ = io.WriteString(w, ": partially written comment")
		}()
		start := time.Now()
		var warnings []time.Duration
		out, timeout := awaitFirstOutput(t.Context(), r, 15*time.Second, 30*time.Second, func() { warnings = append(warnings, time.Since(start)) })
		if !timeout || out != nil || time.Since(start) != 30*time.Second || len(warnings) != 1 || warnings[0] != 15*time.Second {
			t.Fatalf("timeout=%v returned=%v elapsed=%v warnings=%v", timeout, out != nil, time.Since(start), warnings)
		}
		if _, err := io.WriteString(w, "later"); !errors.Is(err, io.ErrClosedPipe) {
			t.Fatalf("body still open: %v", err)
		}
	})
}

func TestFirstOutputStreamHandoff(t *testing.T) {
	for _, tc := range []struct{ name, event string }{
		{"summary", "event: response.reasoning_summary_text.delta\r\ndata: {\"delta\":\r\ndata: \"中文\"}\r\n\r\n"},
		{"reasoning", "data: {\"type\":\"response.reasoning_text.delta\",\"delta\":\"test\"}\n\n"},
		{"snapshot", "data: {\"type\":\"response.output_item.done\",\"item\":{\"type\":\"reasoning\",\"summary\":[{\"text\":\"real\"}]}}\n\n"},
		{"text", "data: {\"type\":\"response.output_text.delta\",\"delta\":\"ok\"}\n"},
		{"tool start", "data: {\"type\":\"response.output_item.added\",\"item\":{\"type\":\"function_call\",\"status\":\"in_progress\"}}\n\n"},
		{"arguments", "data: {\"type\":\"response.function_call_arguments.delta\",\"delta\":\"{\"}\n\n"},
		{"refusal", "data: {\"type\":\"response.refusal.delta\",\"delta\":\"no\"}\n\n"},
		{"complete", "data: {\"type\":\"response.completed\"}\n\n"},
		{"failed", "data: {\"type\":\"response.failed\"}\n\n"},
		{"incomplete", "data: {\"type\":\"response.incomplete\"}\n\n"},
		{"done", "data: [DONE]\n\n"},
		{"malformed", "data: broken\n\n"},
		{"unknown", "data: {\"type\":\"example.other_action\"}\n\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r, w := io.Pipe()
				defer w.Close()
				const tail = ": original tail\n\n"
				go func() {
					defer w.Close()
					_, _ = io.WriteString(w, firstOutputMetadata)
					time.Sleep(19 * time.Second)
					for b := 0; b < len(tc.event); b++ {
						_, _ = io.WriteString(w, tc.event[b:b+1])
					}
					time.Sleep(40 * time.Second)
					_, _ = io.WriteString(w, tail)
				}()
				start := time.Now()
				warnings := 0
				out, timeout := awaitFirstOutput(t.Context(), r, 15*time.Second, 30*time.Second, func() { warnings++ })
				if timeout || out == nil || time.Since(start) != 19*time.Second || warnings != 1 {
					t.Fatalf("timeout=%v elapsed=%v warnings=%d", timeout, time.Since(start), warnings)
				}
				defer out.Close()
				got, err := io.ReadAll(out)
				if err != nil || string(got) != firstOutputMetadata+tc.event+tail {
					t.Fatalf("replay mismatch err=%v", err)
				}
			})
		})
	}
}

func TestFirstOutputStreamPartialTool(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r, w := io.Pipe()
		defer w.Close()
		const start = "data: {\"type\":\"response.output_item.added\",\"item\":{\"type\":\"function_call\""
		const end = "}}\n\n"
		go func() {
			defer w.Close()
			_, _ = io.WriteString(w, start)
			time.Sleep(31 * time.Second)
			_, _ = io.WriteString(w, end)
		}()
		out, timeout := awaitFirstOutput(t.Context(), r, 15*time.Second, 30*time.Second, nil)
		if timeout || out == nil {
			t.Fatal("discarded possible tool call")
		}
		defer out.Close()
		if got, err := io.ReadAll(out); err != nil || string(got) != start+end {
			t.Fatalf("stream altered: %v", err)
		}
	})
}

func TestFirstOutputStreamCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r, w := io.Pipe()
		defer w.Close()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go func() {
			_, _ = io.WriteString(w, firstOutputMetadata)
			time.Sleep(time.Second)
			cancel()
		}()
		out, timeout := awaitFirstOutput(ctx, r, 15*time.Second, 30*time.Second, func() { t.Error("late warning") })
		if timeout || out == nil {
			t.Fatal("mistook cancellation for upstream silence")
		}
		defer out.Close()
		got, err := io.ReadAll(out)
		if string(got) != firstOutputMetadata || !errors.Is(err, context.Canceled) {
			t.Fatalf("bad cancellation: %v", err)
		}
	})
}

type firstOutputErrorBody struct{ err error }

func (b firstOutputErrorBody) Read(p []byte) (int, error) { return copy(p, firstOutputMetadata), b.err }
func (b firstOutputErrorBody) Close() error               { return nil }

func TestFirstOutputStreamReadErrors(t *testing.T) {
	for _, cause := range []error{io.EOF, io.ErrUnexpectedEOF} {
		out, timeout := awaitFirstOutput(t.Context(), firstOutputErrorBody{cause}, 15*time.Second, 30*time.Second, nil)
		if timeout || out == nil {
			t.Fatal("lost stream error")
		}
		got := make([]byte, len(firstOutputMetadata))
		if _, err := io.ReadFull(out, got); err != nil || string(got) != firstOutputMetadata {
			t.Fatal("lost final prefix bytes")
		}
		n, err := out.Read(got)
		out.Close()
		if n != 0 || err != cause {
			t.Fatalf("got (%d,%v) want (0,%v)", n, err, cause)
		}
	}
}

func TestFirstOutputStreamBufferLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r, w := io.Pipe()
		defer w.Close()
		wire := ":" + strings.Repeat("x", firstOutputPrefixLimit+100)
		go func() {
			_, _ = io.WriteString(w, wire)
			time.Sleep(time.Minute)
			w.Close()
		}()
		start := time.Now()
		out, timeout := awaitFirstOutput(t.Context(), r, 15*time.Second, 30*time.Second, nil)
		if timeout || out == nil || time.Since(start) != 0 {
			t.Fatal("did not release oversized prefix")
		}
		defer out.Close()
		if got, err := io.ReadAll(out); err != nil || string(got) != wire {
			t.Fatalf("oversized stream changed: %v", err)
		}
	})
}
