package gateway

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/domain/clientkey"
)

const referenceDelta = "data: {\"type\":\"response.reasoning_summary_text.delta\",\"delta\":\"visible\"}\n\n"

func referenceText(id string, n int) string {
	text := strings.Replace(continuationText, "done", strings.Repeat("画", n), 1)
	return strings.Replace(continuationSSE(id, `{"type":"reasoning","encrypted_content":"opaque"},`+text, 173), "32200", "232", 1)
}

func TestContinuationSummaryEvidence(t *testing.T) {
	for _, p := range []account.Provider{account.ProviderBuild, account.ProviderConsole} {
		for _, tc := range []struct {
			name string
			make func(string) string
			want bool
		}{
			{"positive encrypted text", func(id string) string { return referenceText(id, 256) }, true},
			{"blank delta", func(id string) string {
				return strings.Replace(referenceDelta, "visible", " ", 1) + referenceText(id, 271)
			}, true},
			{"real delta", func(id string) string { return referenceDelta + referenceText(id, 300) }, false},
			{"snapshot only", func(id string) string {
				return strings.Replace(referenceText(id, 300), `"encrypted_content":"opaque"`, `"summary":[{"type":"summary_text","text":"final only"}]`, 1)
			}, true},
			{"raw delta alone", func(id string) string {
				return strings.Replace(referenceDelta, "summary_text", "text", 1) + referenceText(id, 260)
			}, true},
			{"short", func(id string) string { return referenceText(id, 255) }, false},
			{"missing input", func(id string) string { return strings.Replace(referenceText(id, 256), "input_tokens", "x", 1) }, false},
			{"refusal", func(id string) string { return strings.Replace(referenceText(id, 256), "output_text", "refusal", 1) }, false},
			{"wrong model", func(id string) string { return strings.Replace(referenceText(id, 256), "grok-4.7", "other", 1) }, false},
			{"duplicate terminal", func(id string) string { return strings.Repeat(referenceText(id, 256), 2) }, false},
			{"bad line", func(id string) string { return "data: bad\n\n" + referenceText(id, 256) }, false},
			{"incomplete", func(id string) string { return strings.ReplaceAll(referenceText(id, 256), "completed", "incomplete") }, false},
			{"no response id", func(id string) string { return referenceText("", 256) }, false},
			{"mixed", func(id string) string {
				return continuationSSE(id, strings.Replace(continuationText, "done", strings.Repeat("a", 300), 1)+","+continuationCall, 514)
			}, false},
		} {
			t.Run(string(p)+"/"+tc.name, func(t *testing.T) {
				s := NewService(nil, nil, nil, nil, nil, nil, nil, 1)
				s.ConfigureContinuationCheck("verify")
				for _, id := range []string{"a", "b"} {
					st := &qualityScanState{protocol: qualityProtocolResponses, continuation: &continuationSample{firstTurn: true}}
					for _, v := range []byte(tc.make(id)) {
						ObserveQualityChunk(st, []byte{v})
					}
					s.observeContinuation(&qualityTail{state: st}, account.Credential{ID: 2, Provider: p}, 0, "", clientkey.AccountScope{})
					if (len(s.continuationCheck.queue) > 0) != (id == "b" && tc.want) {
						t.Fatalf("unexpected state after %s: %+v", id, s.continuationCheck.history)
					}
				}
			})
		}
	}
}

func TestContinuationWeakHistory(t *testing.T) {
	s := NewService(nil, nil, nil, nil, nil, nil, nil, 1)
	s.ConfigureContinuationCheck("verify")
	m := s.continuationCheck
	now := time.Now()
	a := continuationTarget{provider: account.ProviderBuild, id: 7}
	b := continuationTarget{provider: account.ProviderBuild, id: 8}
	watch := func(tgt continuationTarget, id string, sig continuationSignal) bool {
		return m.observe(now, tgt, id, sig)
	}
	if watch(a, "first", textWithoutSummary) || watch(a, "first", textWithoutSummary) || watch(b, "two", textWithoutSummary) || watch(a, "third", zeroTool) {
		t.Fatal("unrelated, duplicate or mixed trigger")
	}
	now = now.Add(continuationWindow + time.Second)
	if watch(a, "new", textWithoutSummary) || watch(a, "yes", textWithSummary) || watch(a, "next", textWithoutSummary) || !watch(a, "second", textWithoutSummary) {
		t.Fatal("window or summary reset")
	}
	j := <-m.queue
	if j.signal != repeatedMissingSummary || !m.current(j, false) {
		t.Fatal("weak trigger not queued")
	}
	watch(a, "received", textWithSummary)
	if m.current(j, true) || watch(a, "recent", textWithoutSummary) {
		t.Fatal("summary failed to invalidate pending weak check")
	}
	if !watch(b, "strong", missingFunction) {
		t.Fatal("strong trigger suppressed")
	}
	strong := <-m.queue
	watch(b, "ordinary", textWithSummary)
	if !m.current(strong, true) {
		t.Fatal("ordinary answer cancelled strong failure")
	}
}

func TestContinuationWeakPriority(t *testing.T) {
	s := NewService(nil, nil, nil, nil, nil, nil, nil, 1)
	s.ConfigureContinuationCheck("cooldown")
	m := s.continuationCheck
	now := time.Now()
	a := continuationTarget{provider: account.ProviderBuild, id: 4}
	m.observe(now, a, "first", withoutSummary)
	m.observe(now, a, "clear", textWithSummary)
	if m.observe(now, a, "second", withoutSummary) || !m.observe(now, a, "third", withoutSummary) {
		t.Fatal("real summary did not reset evidence")
	}
	m.observe(now, a, "strong", missingFunction)
	m.observe(now, a, "ordinary", textWithSummary)
	j := <-m.queue
	if !m.current(j, false) || j.signal != missingFunction || len(m.queue) != 0 {
		t.Fatal("strong signal lost or duplicated")
	}
}

func TestContinuationReferenceRequiresTerminalUsage(t *testing.T) {
	start := "data: " + `{"type":"response.created","response":{"model":"grok-4.7","usage":{"input_tokens":32200,"output_tokens":19}}}` + "\n\n"
	for _, field := range []string{"usage", "model", "input_tokens"} {
		stream := start + strings.Replace(continuationSSE("x", continuationText, 8), field, "omitted", 1)
		if v, _, retry := checkInventory([]byte(stream), nil); v != probeInconclusive || retry {
			t.Errorf("accepted terminal without %s", field)
		}
	}
}

func TestContinuationRepeatedToolWithoutSummary(t *testing.T) {
	for _, p := range []account.Provider{account.ProviderBuild, account.ProviderConsole} {
		s := NewService(nil, nil, nil, nil, nil, nil, nil, 1)
		s.ConfigureContinuationCheck("verify")
		for _, id := range []string{"one", "two"} {
			st := &qualityScanState{protocol: qualityProtocolResponses, continuation: &continuationSample{}}
			ObserveQualityChunk(st, []byte(continuationSSE(id, `{"type":"reasoning","encrypted_content":"opaque"},`+continuationCall, 112)))
			s.observeContinuation(&qualityTail{state: st}, account.Credential{ID: 3, Provider: p}, 0, "", clientkey.AccountScope{})
			if (len(s.continuationCheck.queue) > 0) != (id == "two") {
				t.Fatal("positive reasoning should require two signals")
			}
		}
	}
}

func TestContinuationReferenceBackground(t *testing.T) {
	body, want := inventoryProbe(inventoryReferenceSeed)
	var calls []string
	for k, v := range want {
		args, _ := json.Marshal(v)
		calls = append(calls, fmt.Sprintf(`{"type":"function_call","call_id":%q,"name":%q,"arguments":%q}`, k, k, string(args)))
	}
	correct := continuationSSE("p", strings.Join(calls, ","), 0)
	bad := continuationSSE("p", continuationText, 268)
	for _, tc := range []struct {
		name, mode, answer string
		cool               bool
	}{
		{"confirmed", "cooldown", bad, true},
		{"verify", "verify", bad, false},
		{"right despite no summary", "cooldown", correct, false},
		{"unknown usage", "cooldown", strings.Replace(bad, "32200", "32201", 1), false},
		{"known higher input", "cooldown", strings.Replace(bad, "32200", "33237", 1), false},
		{"visible delta", "cooldown", referenceDelta + bad, false},
		{"inconclusive", "cooldown", continuationSSE("p", continuationCall, 146), false},
		{"interrupted", "cooldown", bad[:len(bad)/2], false},
		{"malformed", "cooldown", "data: bad\n" + bad, false},
		{"off", "off", bad, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			first, second := referenceText("a", 300), referenceText("b", 300)
			f := newQualityAttemptFixture(t, scriptedBuildResponse{status: 200, body: first})
			s := f.service
			id := f.credentials[0].ID
			f.adapter.responses[id] = append(f.adapter.responses[id], scriptedBuildResponse{status: 200, body: second}, scriptedBuildResponse{status: 200, body: tc.answer})
			s.ConfigureContinuationCheck(tc.mode)
			for i, expected := range []string{first, second} {
				res, err := s.CreateResponse(t.Context(), Input{RequestID: fmt.Sprint(i), ClientKey: f.key, PublicModel: "grok-4.7", Streaming: true, Body: []byte(`{"model":"grok-4.7","input":"USER_ONLY","stream":true,"reasoning":{"effort":"xhigh","summary":"concise"}}`)})
				if err != nil {
					t.Fatal(err)
				}
				data, err := io.ReadAll(res.Body)
				res.Finalize(Usage{Reported: true, InputTokens: 232, OutputTokens: 350}, "", "")
				res.Body.Close()
				if err != nil || string(data) != expected || len(f.adapter.Attempts()) != i+1 {
					t.Fatal("inline retry or response changed")
				}
			}
			if tc.mode == "off" {
				if s.continuationCheck != nil {
					t.Fatal("off")
				}
				return
			}
			m := s.continuationCheck
			if len(m.queue) != 1 {
				t.Fatalf("expected one check: %+v", m.history)
			}
			j := <-m.queue
			s.runContinuationJob(t.Context(), j)
			if len(f.adapter.Attempts()) != 3 || !bytes.Equal(f.adapter.requestBodies[2], body) {
				t.Fatal("unexpected probe body, client replay or extra probe")
			}
			l, err := s.selector.AcquirePinned(t.Context(), j.target.provider, id, 0, thinkingRecoveryModel, j.target.quota, true)
			if l != nil {
				l.Release()
			}
			var blocked *SelectionUnavailableError
			if tc.cool && (!errors.As(err, &blocked) || blocked.Reason != SelectionModelCooling) || !tc.cool && err != nil {
				t.Fatalf("cool=%t got %v", tc.cool, err)
			}
		})
	}
}
