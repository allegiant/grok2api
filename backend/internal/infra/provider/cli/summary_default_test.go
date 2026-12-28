package cli

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"testing"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/infra/provider"
	"github.com/chenyme/grok2api/backend/internal/infra/provider/conversation"
)

func TestBuildDefaultReasoningSummary(t *testing.T) {
	for _, tc := range []struct {
		name      string
		enabled   bool
		summary   string // Raw JSON. Empty means the key must be absent.
		fallback  bool
		directXAI bool
	}{
		{name: "primary", enabled: true},
		{name: "disabled"},
		{name: "explicit", enabled: true, summary: `"detailed"`},
		{name: "explicit null", enabled: true, summary: "null"},
		{name: "primary 403", enabled: true, fallback: true},
		{name: "explicit on both planes", enabled: true, summary: `"auto"`, fallback: true},
		{name: "direct XAI", enabled: true, directXAI: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			adapter, encrypted := newFallbackTestAdapter(t)
			var logs bytes.Buffer
			adapter.SetLogger(slog.New(slog.NewJSONHandler(&logs, nil)))
			adapter.SetFallbackMarker(&fallbackMarkerStub{})
			credential := account.Credential{ID: 11, Provider: account.ProviderBuild, EncryptedAccessToken: encrypted, BuildSuperEntitled: true}
			hosts := []string{"primary.test"}
			if tc.directXAI {
				credential.BuildRouteMode = account.BuildRouteXAI
				hosts = []string{"xai.test"}
			} else if tc.fallback {
				hosts = append(hosts, "xai.test")
			}
			extra := ""
			if tc.summary != "" {
				extra = `,"summary":` + tc.summary
			}
			body := `{"model":"grok-4.7","input":"hello","stream":true,"reasoning":{"effort":"high"` + extra + `}}`
			calls := 0
			adapter.http.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
				if calls >= len(hosts) || r.URL.Host != hosts[calls] {
					t.Fatalf("unexpected upstream %q on call %d", r.URL.Host, calls+1)
				}
				calls++
				var payload struct {
					Reasoning map[string]json.RawMessage `json:"reasoning"`
				}
				if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
					t.Fatal(err)
				}
				want := tc.summary
				if r.URL.Host == "primary.test" && tc.enabled && want == "" {
					want = `"concise"`
				}
				if got := string(payload.Reasoning["summary"]); got != want || string(payload.Reasoning["effort"]) != `"high"` {
					t.Fatalf("%s reasoning = %s, want high with summary %q", r.URL.Host, payload.Reasoning, want)
				}
				if tc.fallback && calls == 1 {
					return jsonResponse(http.StatusForbidden, `{"error":{"message":"forbidden"}}`, r), nil
				}
				return sseResponse(http.StatusOK, `data: {"type":"response.reasoning_summary_text.delta","delta":"private summary text"}`+"\n\ndata: [DONE]\n\n", r), nil
			})
			meta := &provider.NormalizedRequestMetadata{}
			resp, err := adapter.ForwardResponse(t.Context(), provider.ResponseResourceRequest{
				RequestID: "summary-progress-test", GuardSummaryOnly: true,
				Credential: credential, Method: http.MethodPost, Path: "/responses",
				Model: "grok-4.7", Operation: conversation.OperationResponses, Body: []byte(body),
				NormalizeBody: true, Streaming: true, DefaultReasoningSummary: tc.enabled, NormalizedMetadata: meta,
			})
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			if _, err := io.Copy(io.Discard, resp.Body); err != nil {
				t.Fatal(err)
			}
			if resp.StatusCode != http.StatusOK || calls != len(hosts) {
				t.Fatalf("status = %d, calls = %d, want 200 and %d calls", resp.StatusCode, calls, len(hosts))
			}
			want := tc.enabled && tc.summary == "" && !tc.fallback && !tc.directXAI
			if meta.DefaultedReasoningSummary != want {
				t.Fatalf("defaulted summary on final response = %v, want %v", meta.DefaultedReasoningSummary, want)
			}
			var report struct {
				Defaulted *bool `json:"defaulted_reasoning_summary"`
				Progress  struct {
					Summary struct{ Count int } `json:"summary"`
				} `json:"progress"`
			}
			for _, line := range bytes.Split(logs.Bytes(), []byte{10}) {
				if bytes.Contains(line, []byte("build_stream_progress")) {
					if err := json.Unmarshal(line, &report); err != nil {
						t.Fatal(err)
					}
					if bytes.Contains(line, []byte("private summary text")) {
						t.Fatal("progress log exposed summary")
					}
				}
			}
			if report.Defaulted == nil || *report.Defaulted != want || report.Progress.Summary.Count != 1 {
				t.Fatalf("invalid stream progress for final attempt: %+v", report)
			}
		})
	}
}
