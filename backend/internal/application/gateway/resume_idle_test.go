package gateway

import (
	"context"
	"errors"
	"io"
	"slices"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/infra/provider"
	"github.com/chenyme/grok2api/backend/internal/infra/provider/streamidle"
	"github.com/chenyme/grok2api/backend/internal/pkg/neterror"
)

func idleTestBody(prefix string) io.ReadCloser {
	return io.NopCloser(io.MultiReader(iotest.OneByteReader(strings.NewReader(prefix)), iotest.ErrReader(&neterror.IdleTimeoutError{HeartbeatOnly: true})))
}

func TestResumePrefix(t *testing.T) {
	const beat = ": keepalive\r\n\r\n"
	for _, tc := range []struct {
		data string
		idle bool
	}{
		{"", false}, {beat, false}, {beat + beat, true},
		{beat + beat + "data:", false}, {beat + beat + ": unclosed", false},
		{beat + "event: response.created\n" + beat, false},
		{beat + beat + ": hello\rdata: {}\n\n", false},
		{strings.Repeat(beat, 420), false},
	} {
		body, idle := readResumePrefix(t.Context(), idleTestBody(tc.data), func() error { return nil })
		got, err := io.ReadAll(body)
		body.Close()
		if idle != tc.idle || string(got) != tc.data || !errors.Is(err, neterror.ErrUpstreamStreamIdleTimeout) {
			t.Errorf("len=%d got idle=%v len=%d err=%v", len(tc.data), idle, len(got), err)
		}
	}
	unverified := io.NopCloser(io.MultiReader(strings.NewReader(beat+beat), iotest.ErrReader(neterror.ErrUpstreamStreamIdleTimeout)))
	unverified, retry := readResumePrefix(t.Context(), unverified, func() error { return nil })
	unverified.Close()
	if retry {
		t.Fatal("unverified raw upstream stream retried")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	body, retry := readResumePrefix(ctx, idleTestBody(beat+beat), func() error { return nil })
	body.Close()
	if retry {
		t.Fatal("canceled request retried")
	}
}

func resumeTestInput(f qualityAttemptFixture, n int) Input {
	body := strings.Replace(toolHandoffBody(n), `"input":[`, `"input":[{"type":"reasoning","encrypted_content":"prior-owner"},`, 1)
	return Input{ClientKey: f.key, PublicModel: "Build/grok-4.7", RequestID: "resume", Streaming: true,
		Body: []byte(body), PromptCacheSeed: "resume", GuardHeartbeat: func() error { return nil }}
}

func TestBuildResumeIdleRetry(t *testing.T) {
	const beat = ": keepalive\n\n: keepalive\n\n"
	for _, test := range []string{"idle", "published", "summary", "budget", "bound", "second idle", "concurrent update", "no heartbeat"} {
		t.Run(test, func(t *testing.T) {
			f, ids, a := deliveryFixture(t, "Build")
			s := f.service
			s.ConfigureZeroReasoningBlock(false)
			s.providers = provider.NewRegistry(filteredDeliveryAdapter{a, account.ProviderBuild})
			input := resumeTestInput(f, 3)
			key := stickySessionKey(resolveBuildSessionIdentity(f.key.ID, account.ProviderBuild, thinkingRecoveryModel, "", "resume", nil).affinityKey)
			setBinding := func(id uint64) {
				t.Helper()
				if err := s.selector.sticky.Set(t.Context(), key, id, time.Now().Add(time.Hour)); err != nil {
					t.Fatal(err)
				}
			}
			checkBinding := func(id uint64) {
				t.Helper()
				current, ok, err := s.selector.sticky.Get(t.Context(), key, time.Now())
				if err != nil || !ok || current != id {
					t.Fatalf("binding=%d, want %d, err=%v", current, id, err)
				}
			}
			setBinding(ids[0])
			prefix := beat
			switch test {
			case "summary":
				prefix = "data: {\"type\":\"response.reasoning_summary_text.delta\",\"delta\":\"summary\"}\n\n" + beat
			case "no heartbeat":
				input.GuardHeartbeat = nil
			case "published":
				prefix += "data: {\"type\":\"response.created\"}\n\n"
			case "budget":
				s.UpdateMaxAttempts(1)
			case "bound":
				input.Body = []byte(strings.Replace(string(input.Body), `"output":"ok"`, `"output":[{"type":"input_file","file_id":"x"}]`, 1))
			}
			wire := continuationSSE("answer", continuationCall, 22)
			first := idleTestBody(prefix)
			if test == "idle" {
				// Exercise the actual wire detector and timeout through the
				// provider's reasoning observer and the gateway's retry path.
				reader, writer := io.Pipe()
				defer writer.Close()
				go func() { _, _ = io.WriteString(writer, prefix) }()
				first = streamidle.WrapResponsesWithOptions(reader, 3*time.Second, nil,
					streamidle.ResponsesOptions{GuardSummaryOnly: true, HeartbeatIdle: 60 * time.Millisecond})
			}
			a.responses[ids[0]] = []scriptedBuildResponse{{status: 200, stream: first}}
			a.responses[ids[1]] = []scriptedBuildResponse{{status: 200, body: wire}}
			if test == "second idle" {
				a.responses[ids[1]] = []scriptedBuildResponse{{status: 200, stream: idleTestBody(beat)}}
			}
			got, err := s.CreateResponse(t.Context(), input)
			if err != nil {
				t.Fatal(err)
			}
			checkBinding(ids[0])
			if test == "concurrent update" {
				setBinding(ids[2])
			}
			data, err := io.ReadAll(got.Body)
			code := ""
			if err != nil {
				code = "upstream_stream_idle_timeout"
			}
			got.Finalize(Usage{}, "answer", code)
			got.Body.Close()
			want := ids[:1]
			recovered := test == "idle" || test == "concurrent update"
			if recovered || test == "second idle" {
				want = ids[:2]
			}
			if !slices.Equal(a.Attempts(), want) || !a.requests[0].GuardToolResume {
				t.Fatalf("unexpected routing: %v, want %v", a.Attempts(), want)
			}
			switch test {
			case "idle":
				checkBinding(ids[1])
			case "concurrent update":
				checkBinding(ids[2])
			default:
				checkBinding(ids[0])
			}
			if recovered {
				if err != nil || string(data) != wire || !a.requests[1].SingleAttempt {
					t.Fatalf("bad recovered delivery, err=%v", err)
				}
			} else if !errors.Is(err, neterror.ErrUpstreamStreamIdleTimeout) || string(data) != prefix {
				t.Fatalf("lost prefix or timeout, err=%v", err)
			}
		})
	}
}

func TestBuildReviewAlternative(t *testing.T) {
	for _, test := range []string{"switch", "failed", "canceled", "no peer", "verify", "same result", "different history"} {
		t.Run(test, func(t *testing.T) {
			f, ids, a := deliveryFixture(t, "Build")
			s := f.service
			s.ConfigureZeroReasoningBlock(false)
			s.providers = provider.NewRegistry(filteredDeliveryAdapter{a, account.ProviderBuild})
			now := time.Now()
			s.pool = &poolInspector{status: PoolInspectionStatus{Mode: "cooldown", Enabled: true, UpdatedAt: &now},
				ranks: inspectionRanks{ids[0]: inspectionFresh, ids[1]: inspectionValid}}
			ctx := t.Context()
			key := stickySessionKey(resolveBuildSessionIdentity(f.key.ID, account.ProviderBuild, thinkingRecoveryModel, "", "resume", nil).affinityKey)
			if err := s.selector.sticky.Set(ctx, key, ids[1], now.Add(time.Hour)); err != nil {
				t.Fatal(err)
			}
			q := inspectQualityRequest(resumeTestInput(f, 1).Body, 8)
			s.reasoningRoutes.Set(reasoningRouteKey{f.key.ID, q.lastReasoning}, ids[2], now)
			run := func(in Input, id string, fail bool) {
				t.Helper()
				for _, i := range ids {
					a.responses[i] = []scriptedBuildResponse{{status: 200, body: continuationSSE(id, continuationCall, 0)}}
				}
				res, err := s.CreateResponse(ctx, in)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := io.ReadAll(res.Body); err != nil {
					t.Fatal(err)
				}
				code := ""
				if fail {
					code = "request_canceled"
				}
				res.Finalize(Usage{Reported: true, InputTokens: 1200, OutputTokens: 12, ReasoningTokensReported: true}, id, code)
				res.Body.Close()
			}
			run(resumeTestInput(f, 1), "one", false)
			run(resumeTestInput(f, 2), "two", false)
			m := s.continuationCheck
			if len(m.queue) != 1 {
				t.Fatalf("expected one handoff review, attempts %v", a.Attempts())
			}
			job := <-m.queue
			m.current(job, false)
			in := resumeTestInput(f, 3)
			switch test {
			case "canceled":
				m.current(job, true)
			case "no peer":
				delete(s.pool.ranks, ids[0])
			case "verify":
				m.cooldown = false
			case "same result":
				in = resumeTestInput(f, 2)
			case "different history":
				in.Body = []byte(strings.Replace(string(in.Body), "prior-owner", "another-owner", 1))
			}
			run(in, "three", test == "failed")
			want, bound := ids[1], ids[1]
			if test == "switch" || test == "failed" {
				want = ids[0]
			}
			if test == "switch" {
				bound = ids[0]
			}
			got, ok, err := s.selector.sticky.Get(ctx, key, time.Now())
			if !slices.Equal(a.Attempts(), []uint64{ids[1], ids[1], want}) || err != nil || !ok || got != bound {
				t.Fatalf("attempts %v, binding %d want %d, err=%v", a.Attempts(), got, bound, err)
			}
		})
	}
}
