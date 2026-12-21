package gateway

import (
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"github.com/chenyme/grok2api/backend/internal/pkg/neterror"
)

func TestQualityPeekFailureAuditedBeforeRetry(t *testing.T) {
	for _, tc := range []struct {
		name    string
		readErr error
		want    string
		recover bool
	}{
		{"unexpected eof followed by quality rejection", io.ErrUnexpectedEOF, "upstream_stream_interrupted", false},
		{"failed read followed by success", errors.New("private_upstream_detail"), "upstream_stream_interrupted", true},
		{"idle timeout followed by success", neterror.ErrUpstreamStreamIdleTimeout, "upstream_stream_idle_timeout", true},
		{"missing terminal event", neterror.ErrUpstreamStreamIncomplete, "upstream_stream_incomplete", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			prefix := sse(`data: {"type":"response.created","response":{"id":"private_response"}}`)
			src := io.NopCloser(io.MultiReader(strings.NewReader(prefix), iotest.ErrReader(tc.readErr)))
			f := newQualityAttemptFixture(t, scriptedBuildResponse{status: 200, stream: src, reasoningEffort: "xhigh"}, continuationReply(tc.recover))
			f.service.UpdateQualityRetry(QualityRetryRuntime{Enabled: true, MaxAttempts: 2, HoldTimeout: time.Second, OnExhausted: qualityRetryFailClosed})
			var log strings.Builder
			f.service.SetLogger(slog.New(slog.NewJSONHandler(&log, nil)))
			result, err := f.service.CreateResponse(t.Context(), Input{RequestID: "read-failure", PublicModel: "grok-4.7", ClientKey: f.key, Streaming: true, Body: []byte(toolHistory + `]}`)})
			status, attempts := http.StatusServiceUnavailable, 2
			if tc.recover {
				if err != nil {
					t.Fatal(err)
				}
				wire, readErr := io.ReadAll(result.Body)
				result.Finalize(Usage{Reported: true, ReasoningTokens: 5, OutputTokens: 50}, "", "")
				result.Body.Close()
				if readErr != nil || strings.Contains(string(wire), "private_response") || !strings.Contains(string(wire), "549") {
					t.Fatal("retry leaked the rejected stream or lost the replacement")
				}
				status, attempts = http.StatusOK, 1
			} else {
				var failure *UpstreamFailure
				if result != nil || !errors.As(err, &failure) || failure.Code != ErrorQualityDegraded {
					t.Fatalf("unexpected rejection %v", err)
				}
			}
			rows, _, err := f.audits.List(t.Context(), 0, 10)
			if err != nil {
				t.Fatal(err)
			}
			for _, row := range rows {
				if row.StatusCode != status || (tc.recover && row.ErrorCode != "") {
					continue
				}
				rec, err := f.audits.Get(t.Context(), row.ID)
				if err != nil || len(rec.Attempts) != attempts {
					t.Fatalf("audit attempts=%d, want %d, err=%v", len(rec.Attempts), attempts, err)
				}
				first := rec.Attempts[0]
				if first.Number != 1 || first.AccountID == nil || *first.AccountID != f.credentials[0].ID || first.UpstreamStatusCode == nil || *first.UpstreamStatusCode != 200 || first.Stage != "response_stream" || first.TransportError != tc.want || len(first.ResponseBody) != 0 {
					t.Fatalf("incorrect pre-delivery failure, stage=%s error=%s", first.Stage, first.TransportError)
				}
				if !tc.recover && (rec.Attempts[1].Stage != "quality_hold" || rec.Attempts[1].Number != 2) {
					t.Fatal("quality attempt out of order")
				}
				if strings.Contains(log.String(), "private_") || !strings.Contains(log.String(), "quality_peek_failed") || !strings.Contains(log.String(), tc.want) {
					t.Fatal("missing or unsafe diagnostic")
				}
				return
			}
			t.Fatal("final audit missing")
		})
	}
}
