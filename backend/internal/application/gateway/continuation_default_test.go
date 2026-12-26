package gateway

import (
	"context"
	"fmt"
	"io"
	"testing"

	"github.com/chenyme/grok2api/backend/internal/infra/provider"
)

type defaultSummaryAdapter struct {
	*scriptedBuildAdapter
	skip      bool
	requested bool
}

func (a *defaultSummaryAdapter) ForwardResponse(ctx context.Context, req provider.ResponseResourceRequest) (*provider.Response, error) {
	a.requested = req.DefaultReasoningSummary
	if !a.skip {
		req.Body = req.ApplyDefaultReasoningSummary(req.Body)
	}
	return a.scriptedBuildAdapter.ForwardResponse(ctx, req)
}

func TestContinuationDefaultSummary(t *testing.T) {
	for _, tc := range []struct {
		name, mode, reasoning   string
		skip, requested, queued bool
	}{
		{"high", "cooldown", `{"effort":"high"}`, false, true, true},
		{"xhigh", "verify", `{"effort":"xhigh"}`, false, true, true},
		{"not sent", "verify", `{"effort":"high"}`, true, true, false},
		{"explicit", "verify", `{"effort":"high","summary":"auto"}`, false, false, true},
		{"opt out", "cooldown", `{"effort":"high","summary":null}`, false, false, false},
		{"medium", "cooldown", `{"effort":"medium"}`, false, false, false},
		{"off", "off", `{"effort":"high"}`, false, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			first, second := referenceText("a", 300), referenceText("b", 300)
			f := newQualityAttemptFixture(t, scriptedBuildResponse{status: 200, body: first})
			id := f.credentials[0].ID
			f.adapter.responses[id] = append(f.adapter.responses[id], scriptedBuildResponse{status: 200, body: second})
			adapter := &defaultSummaryAdapter{scriptedBuildAdapter: f.adapter, skip: tc.skip}
			s := f.service
			s.providers = provider.NewRegistry(adapter)
			s.ConfigureContinuationCheck(tc.mode)
			body := []byte(`{"model":"grok-4.7","input":"test","stream":true,"tools":[{"type":"function","name":"lookup"}],"reasoning":` + tc.reasoning + `}`)
			for i, expected := range []string{first, second} {
				res, err := s.CreateResponse(t.Context(), Input{RequestID: fmt.Sprint(i), ClientKey: f.key, PublicModel: "grok-4.7", Streaming: true, Body: body})
				if err != nil {
					t.Fatal(err)
				}
				got, err := io.ReadAll(res.Body)
				res.Finalize(Usage{Reported: true, InputTokens: 8081, OutputTokens: 350}, "", "")
				res.Body.Close()
				if err != nil || string(got) != expected || adapter.requested != tc.requested {
					t.Fatalf("request %d default=%v read=%v", i, adapter.requested, err)
				}
				queued := s.continuationCheck != nil && len(s.continuationCheck.queue) > 0
				if queued != (tc.queued && i == 1) {
					t.Fatalf("request %d queued=%v", i, queued)
				}
			}
		})
	}
}
