package console

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/chenyme/grok2api/backend/internal/infra/provider"
	"github.com/chenyme/grok2api/backend/internal/infra/provider/conversation"
)

func TestConsoleResponsesDefaultReasoningSummary(t *testing.T) {
	for _, tc := range []struct {
		name        string
		enabled     bool
		reasoning   string
		wantSummary string
		defaulted   bool
	}{
		{"missing", true, `{"effort":"high"}`, `"concise"`, true},
		{"disabled", false, `{"effort":"high"}`, "", false},
		{"explicit", true, `{"effort":"high","summary":"detailed"}`, `"detailed"`, false},
		{"explicit concise", true, `{"effort":"high","summary":"concise"}`, `"concise"`, false},
		{"explicit null", true, `{"effort":"high","summary":null}`, "null", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if serveTestDPoPToken(t, w, r) {
					return
				}
				var body struct {
					Reasoning map[string]json.RawMessage `json:"reasoning"`
				}
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					t.Errorf("read outbound request: %v", err)
				}
				if got := string(body.Reasoning["effort"]); got != `"high"` {
					t.Errorf("effort = %q, want high", got)
				}
				if got := string(body.Reasoning["summary"]); got != tc.wantSummary {
					t.Errorf("summary = %q, want %q", got, tc.wantSummary)
				}
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = io.WriteString(w, "data: [DONE]\n\n")
			}))
			defer server.Close()

			adapter, credential := newConsoleTestAdapter(t, server.URL)
			meta := &provider.NormalizedRequestMetadata{DefaultedReasoningSummary: !tc.defaulted}
			response, err := adapter.ForwardResponse(t.Context(), provider.ResponseResourceRequest{
				Credential: credential, Method: http.MethodPost, Path: "/responses", Model: "grok-4.7",
				Operation: conversation.OperationResponses, Streaming: true, NormalizeBody: true,
				DefaultReasoningSummary: tc.enabled, NormalizedMetadata: meta,
				Body: []byte(`{"model":"grok-4.7","stream":true,"input":"hello","reasoning":` + tc.reasoning + `}`),
			})
			if err != nil {
				t.Fatal(err)
			}
			defer response.Body.Close()
			if response.StatusCode != http.StatusOK {
				t.Fatalf("response status = %d", response.StatusCode)
			}
			if meta.DefaultedReasoningSummary != tc.defaulted {
				t.Errorf("DefaultedReasoningSummary = %v, want %v", meta.DefaultedReasoningSummary, tc.defaulted)
			}
		})
	}
}
