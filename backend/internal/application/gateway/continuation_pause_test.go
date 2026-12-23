package gateway

import (
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	accountdomain "github.com/chenyme/grok2api/backend/internal/domain/account"
)

func TestContinuationPauseScope(t *testing.T) {
	body := []byte(`{"input":[{"type":"function_call_output","output":9007199254740992}],"stream":true}`)
	session := func(id uint64, model, seed string) string {
		return resolveBuildSessionIdentity(id, accountdomain.ProviderBuild, model, "", seed, body).replayKey
	}
	key := session(1, "grok-4.7", "a")
	original, ok := continuationFingerprint(key, body)
	if !ok {
		t.Fatal("missing explicit session")
	}
	reordered, _ := continuationFingerprint(key, []byte(`{ "stream": true, "input": [{"output":9007199254740992,"type":"function_call_output"}] }`))
	if reordered != original {
		t.Fatal("JSON formatting split the same request")
	}
	changed, _ := continuationFingerprint(key, []byte(strings.Replace(string(body), "992", "993", 1)))
	if changed == original {
		t.Fatal("lost integer precision")
	}
	for _, other := range []string{session(2, "grok-4.7", "a"), session(1, "grok-4.6", "a"), session(1, "grok-4.7", "b")} {
		if k, _ := continuationFingerprint(other, body); k == original {
			t.Fatal("pause crossed session scope")
		}
	}
	if _, ok := continuationFingerprint("", body); ok {
		t.Fatal("implicit session should not be paused")
	}
}

func TestContinuationPauseExhausted(t *testing.T) {
	bad := scriptedBuildResponse{status: 200, reasoningEffort: "xhigh", body: sse(
		`data: {"type":"response.output_text.delta","delta":"plain text without any reasoning for a tool turn"}`,
		`data: {"type":"response.completed","response":{"usage":{"output_tokens":61,"output_tokens_details":{"reasoning_tokens":0}}}}`,
	)}
	good := scriptedBuildResponse{status: 200, reasoningEffort: "xhigh", body: sse(pendingReasoning, pendingCall)}
	for _, tc := range []struct {
		name   string
		change func(*Input)
	}{
		{"updated result", func(i *Input) {
			i.Body = []byte(strings.Replace(string(i.Body), "one ticket left", "second ticket", 1))
		}},
		{"new session", func(i *Input) { i.PromptCacheSeed = "different" }},
		{"expired", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newQualityAttemptFixture(t, bad, bad, good)
			f.service.UpdateQualityRetry(QualityRetryRuntime{Enabled: true, MaxAttempts: 2, HoldTimeout: time.Second, OnExhausted: qualityRetryFailClosed})
			body := strings.Replace(pendingToolBody, `"grok2api_tool_retry":"required"`, `"ignored":true`, 1)
			in := Input{ClientKey: f.key, PublicModel: "grok-4.7", PromptCacheSeed: "same", RequestID: "first", Streaming: true, Body: []byte(body)}
			reject := func(req Input) time.Duration {
				res, err := f.service.CreateResponse(t.Context(), req)
				var failure *UpstreamFailure
				if res != nil || !errors.As(err, &failure) || failure.Code != ErrorQualityDegraded || failure.HTTPStatus != http.StatusServiceUnavailable || failure.RetryAfter <= 0 {
					t.Fatalf("unexpected failure: %v %v", res, err)
				}
				return failure.RetryAfter
			}
			if reject(in) != continuationPauseTTL {
				t.Fatal("missing retry delay on exhaustion")
			}
			in.RequestID = "external-retry"
			in.GrokRequestID = "changed"
			in.Body = append(in.Body, ' ')
			if reject(in) > continuationPauseTTL {
				t.Fatal("retry extended the pause")
			}
			if len(f.adapter.Attempts()) != 2 {
				t.Fatal("replayed to another account")
			}
			records, _, err := f.audits.List(t.Context(), 0, 10)
			if err != nil {
				t.Fatal(err)
			}
			found := false
			for _, r := range records {
				if r.RequestID == in.RequestID {
					if found || r.AccountID != nil || r.StatusCode != 503 || r.ErrorCode != "quality_continuation_paused" || r.InputTokens != 0 || r.OutputTokens != 0 {
						t.Fatalf("blocked audit: %+v", r)
					}
					found = true
				}
			}
			if !found {
				t.Fatal("missing blocked audit")
			}
			if tc.change != nil {
				tc.change(&in)
			} else {
				id := resolveBuildSessionIdentity(in.ClientKey.ID, accountdomain.ProviderBuild, "grok-4.7", "", in.PromptCacheSeed, in.Body)
				key, _ := continuationFingerprint(id.replayKey, in.Body)
				if _, hit := f.service.continuationPauses.Get(key, time.Now().Add(continuationPauseTTL)); hit {
					t.Fatal("stale pause")
				}
			}
			res, err := f.service.CreateResponse(t.Context(), in)
			if err != nil {
				t.Fatal(err)
			}
			defer res.Body.Close()
			if _, err = io.ReadAll(res.Body); err != nil {
				t.Fatal(err)
			}
			res.Finalize(Usage{Reported: true, OutputTokens: 91, ReasoningTokens: 73}, "", "")
			if len(f.adapter.Attempts()) != 3 {
				t.Fatal("fresh request not sent")
			}
		})
	}
}

func TestContinuationPauseRequiresDistinctAccountsAndRejection(t *testing.T) {
	s := newQualityAttemptFixture(t).service
	key := continuationKey{session: "test"}
	turn := &continuationAttempt{key: key, failures: map[uint64]struct{}{}}
	timeout := qualityObservation{rule: "observation_timeout"}
	failure := &UpstreamFailure{}
	for _, id := range []uint64{1, 1} {
		s.noteContinuationFailure(turn, id, timeout, QualityActionReject, failure, "a")
	}
	s.noteContinuationFailure(turn, 2, timeout, QualityActionRetry, failure, "a")
	s.noteContinuationFailure(turn, 2, timeout, QualityActionDeliverLast, failure, "a")
	if _, ok := s.continuationPauses.Get(key, time.Now()); ok {
		t.Fatal("premature pause")
	}
	s.noteContinuationFailure(turn, 3, timeout, QualityActionReject, failure, "a")
	var wg sync.WaitGroup
	for range 12 {
		wg.Go(func() {
			if _, ok := s.continuationPauses.Get(key, time.Now()); !ok {
				t.Error("missing pause")
			}
		})
	}
	wg.Wait()
}
