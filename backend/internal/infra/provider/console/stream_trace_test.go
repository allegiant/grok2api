package console

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/chenyme/grok2api/backend/internal/infra/provider"
	"github.com/chenyme/grok2api/backend/internal/infra/provider/conversation"
	"github.com/chenyme/grok2api/backend/internal/infra/provider/streamidle"
)

func TestConsoleStreamTraceReusedConnectionInterrupted(t *testing.T) {
	const summary = "data: {\"type\":\"response.reasoning_summary_text.delta\",\"delta\":\"private-summary\"}\n\n"
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if serveTestDPoPToken(t, w, r) {
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		if calls.Add(1) == 1 {
			io.WriteString(w, summary+"data: {\"type\":\"response.completed\"}\n\n")
			return
		}
		w.Header().Set("Content-Length", "4096")
		io.WriteString(w, summary) // peer disconnects during the second response
	}))
	defer server.Close()
	a, credential := newConsoleTestAdapter(t, server.URL)
	var logs bytes.Buffer
	a.SetLogger(slog.New(slog.NewJSONHandler(&logs, nil)))
	for turn := 1; turn <= 2; turn++ {
		res, err := a.ForwardResponse(t.Context(), provider.ResponseResourceRequest{
			RequestID: fmt.Sprintf("turn-%d", turn), Credential: credential, Method: http.MethodPost,
			Path: "/responses", Model: "grok-4.7", Operation: conversation.OperationResponses,
			Streaming: true, NormalizeBody: true, Body: []byte("{\"model\":\"grok-4.7\",\"input\":\"private-input\",\"stream\":true}"),
		})
		if err != nil {
			t.Fatal(err)
		}
		data, err := io.ReadAll(res.Body)
		res.Body.Close()
		if !bytes.HasPrefix(data, []byte(summary)) || (turn == 1 && err != nil) || (turn == 2 && !errors.Is(err, io.ErrUnexpectedEOF)) {
			t.Fatalf("turn %d: %d bytes, err=%v", turn, len(data), err)
		}
	}
	for _, secret := range []string{"private-summary", "private-input", "test-sso", testConsoleAPIKeyID, "127.0.0.1"} {
		if strings.Contains(logs.String(), secret) {
			t.Fatal("sensitive data in stream trace")
		}
	}
	var tags []string
	var interrupted bool
	for _, line := range bytes.Split(bytes.TrimSpace(logs.Bytes()), []byte{'\n'}) {
		var event struct {
			Message string                       `json:"msg"`
			ID      string                       `json:"request_id"`
			Tag     string                       `json:"connection_tag"`
			Reused  bool                         `json:"reused"`
			State   string                       `json:"state"`
			Stats   streamidle.ResponsesProgress `json:"progress"`
		}
		if err := json.Unmarshal(line, &event); err != nil {
			t.Fatal(err)
		}
		switch event.Message {
		case "console_stream_connection":
			tags = append(tags, event.Tag)
			if event.ID != fmt.Sprintf("turn-%d", len(tags)) || (len(tags) == 2 && !event.Reused) {
				t.Fatalf("wrong connection event: %+v", event)
			}
		case "console_stream_progress":
			if event.ID == "turn-2" {
				interrupted = event.State == "read_error" && event.Stats.ReadFailure == "unexpected_eof" && event.Stats.Summary.Count == 1
			}
		}
	}
	if calls.Load() != 2 || len(tags) != 2 || tags[0] == "" || tags[0] != tags[1] || !interrupted {
		t.Fatalf("calls=%d tags=%v interrupted=%v", calls.Load(), tags, interrupted)
	}
}
