package gateway

import (
	"context"
	"errors"
	"io"
	"net/http"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/chenyme/grok2api/backend/internal/infra/provider"
)

func firstOutputRequest(f qualityAttemptFixture) Input {
	f.service.ConfigureContinuationCheck("cooldown")
	f.service.continuationCheck.firstOutputTimeout = 100 * time.Millisecond
	return Input{RequestID: "first-output", ClientKey: f.key, PublicModel: "grok-4.7", Streaming: true,
		PromptCacheKey: "switch-test",
		Body:           []byte(`{"model":"grok-4.7","stream":true,"input":"inventory","reasoning":{"effort":"high"},"tools":[{"type":"function","name":"lookup"}]}`)}
}

func silentResponse(t *testing.T) scriptedBuildResponse {
	t.Helper()
	r, w := io.Pipe()
	t.Cleanup(func() { _ = w.Close() })
	go func() {
		_, _ = io.WriteString(w, ": keepalive\n\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"hidden\"}}\n\n")
	}()
	return scriptedBuildResponse{status: http.StatusOK, stream: r}
}

func TestFirstOutputSwitch(t *testing.T) {
	original := silentResponse(t)
	want := referenceDelta + referenceText("replacement", 300)
	f := newQualityAttemptFixture(t, original, scriptedBuildResponse{status: http.StatusOK, body: want})
	input := firstOutputRequest(f)
	res, err := f.service.CreateResponse(t.Context(), input)
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(res.Body)
	res.Finalize(Usage{Reported: true, InputTokens: 232, OutputTokens: 350}, "", "")
	_ = res.Body.Close()
	if err != nil || string(data) != want {
		t.Fatalf("incorrect stream after switch, err=%v bytes=%q", err, data)
	}
	if _, err := original.stream.Read(make([]byte, 1)); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("original stream still open: %v", err)
	}
	if got := f.adapter.Attempts(); !slices.Equal(got, []uint64{f.credentials[0].ID, f.credentials[1].ID}) {
		t.Fatalf("attempts %v", got)
	}
	if ids := f.adapter.idempotencyIDs; ids[0] == "" || ids[0] != ids[1] {
		t.Fatal("changed idempotency key")
	}
	q := f.service.continuationCheck.queue
	if len(q) != 1 || (<-q).target.id != f.credentials[0].ID {
		t.Fatal("missing targeted background check for first account")
	}
	records, _, err := f.audits.List(t.Context(), 0, 10)
	if err != nil || len(records) != 1 || records[0].StatusCode != http.StatusOK || records[0].ErrorCode != "" {
		t.Fatalf("unexpected audit: %v %v", err, records)
	}
	detail, err := f.audits.Get(t.Context(), records[0].ID)
	if err != nil || len(detail.Attempts) != 1 || detail.Attempts[0].TransportError != firstOutputTimeoutCode {
		t.Fatalf("missing failed attempt: %v %v", err, detail.Attempts)
	}
}

func TestFirstOutputExhausted(t *testing.T) {
	f := newQualityAttemptFixture(t, silentResponse(t), silentResponse(t), scriptedBuildResponse{status: http.StatusOK, body: referenceText("unused", 300)})
	input := firstOutputRequest(f)
	input.Body = []byte(`{"model":"grok-4.7","stream":true,"input":"hello","reasoning":{"effort":"xhigh","summary":"auto"}}`)
	res, err := f.service.CreateResponse(t.Context(), input)
	var failure *UpstreamFailure
	if res != nil || !errors.As(err, &failure) || failure.HTTPStatus != http.StatusGatewayTimeout || failure.Code != firstOutputTimeoutCode {
		t.Fatalf("expected pre-commit timeout, got %v, %v", res, err)
	}
	if len(f.adapter.Attempts()) != 2 || len(f.service.continuationCheck.queue) != 2 {
		t.Fatalf("attempts=%v pending=%d", f.adapter.Attempts(), len(f.service.continuationCheck.queue))
	}
}

func TestFirstOutputDeadline(t *testing.T) {
	for _, tc := range []string{"headers", "heartbeat", "cancel", "summary"} {
		t.Run(tc, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := NewService(nil, nil, nil, nil, nil, nil, nil, 1)
				s.ConfigureContinuationCheck("cooldown")
				parent, stop := context.WithCancel(t.Context())
				defer stop()
				if tc == "cancel" {
					time.AfterFunc(17*time.Second, stop)
				}
				start := time.Now()
				var child context.Context
				resp, err := s.forwardUntilFirstOutput(parent, provider.ResponseResourceRequest{}, func(ctx context.Context, _ provider.ResponseResourceRequest) (*provider.Response, error) {
					child = ctx
					if tc == "headers" {
						<-ctx.Done()
						return nil, ctx.Err()
					}
					time.Sleep(10 * time.Second)
					r, w := io.Pipe()
					go func() {
						defer w.Close()
						time.Sleep(6 * time.Second)
						if tc == "summary" {
							_, _ = io.WriteString(w, referenceDelta)
							time.Sleep(time.Minute)
							_, _ = io.WriteString(w, "data: [DONE]\n\n")
						} else {
							_, _ = io.WriteString(w, ": ping\n\n")
							<-ctx.Done()
						}
					}()
					return &provider.Response{StatusCode: http.StatusOK, Body: r}, nil
				})
				elapsed := time.Since(start)
				switch tc {
				case "summary":
					if err != nil || elapsed != 16*time.Second {
						t.Fatalf("handoff %v %v", elapsed, err)
					}
					data, err := io.ReadAll(resp.Body)
					if err != nil || string(data) != referenceDelta+"data: [DONE]\n\n" || child.Err() != nil {
						t.Fatal("generation interrupted after summary")
					}
					_ = resp.Body.Close()
				case "cancel":
					if !errors.Is(err, context.Canceled) || elapsed != 17*time.Second {
						t.Fatalf("canceled %v %v", elapsed, err)
					}
				default:
					if err != errFirstOutputTimeout || elapsed != 30*time.Second || parent.Err() != nil {
						t.Fatalf("timeout %v %v", elapsed, err)
					}
				}
				if child.Err() == nil {
					t.Fatal("leaked physical request")
				}
			})
		})
	}
}
