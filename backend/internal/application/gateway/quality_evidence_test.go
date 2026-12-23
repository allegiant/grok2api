package gateway

import (
	"io"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func TestCompletedTextEvidence(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		reason, output, span int64
		cipher               int
		summary              bool
		rule                 string
	}{
		{"usage only", 1351, 1370, 207, 0, false, qualityUsageOnlyRule},
		{"undersized", 1351, 1370, 2400, 5403, false, qualitySmallCipherRule},
		{"floor", 1351, 1370, 2400, 5404, false, "encrypted_reasoning"},
		{"cipher burst", 1351, 1370, 207, 5404, false, qualityCipherBurstRule},
		{"summary burst", 1858, 1891, 263, 0, true, qualityRatioBurstRule},
		{"threshold", 80, 100, 1999, 0, true, qualityRatioBurstRule},
		{"ratio below threshold", 80, 101, 1999, 0, true, "reasoning_delta"},
		{"low usage", 79, 80, 0, 316, false, "encrypted_reasoning"},
		{"sustained", 80, 100, 2000, 320, false, "encrypted_reasoning"},
		{"long SVG", 2511, 3116, 8476, 10044, false, "encrypted_reasoning"},
		{"zero contradicts cipher", 0, 40, 2400, 256, false, qualityZeroCipherRule},
		{"zero with stub", 0, 40, 2400, 20, false, "cipher_drool"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			first := time.Now()
			state := qualityScanState{
				completed: true, terminal: true, hasVisibleText: true, visibleRunes: 36,
				hasReasoningDelta: tc.summary, encryptedBytes: tc.cipher,
				firstVisibleAt: first, lastVisibleAt: first.Add(time.Duration(tc.span) * time.Millisecond),
				reasoningTokens: tc.reason, outputTokens: tc.output, usage: Usage{Reported: true},
			}
			if tc.reason == 0 {
				state.finalZeroReasoningOutput = &tc.output
			}
			verdict, obs := state.classify(state.signals(), normalizeQualityRetry(QualityRetryRuntime{}))
			if obs.rule != tc.rule {
				t.Fatalf("rule=%s want %s", obs.rule, tc.rule)
			}
			if obs.needsVerification() && (verdict != QualityWithhold || obs.penalizesAccount()) {
				t.Fatalf("expected verification only, verdict=%s", verdict)
			}
		})
	}
}

func TestQualityEvidenceAcrossProtocols(t *testing.T) {
	cipher := strings.Repeat("x", 400)
	for _, tc := range []struct{ protocol, prefix, zero, missing string }{
		{qualityProtocolChat,
			sse(qualityReasoningEvidenceSSEComment+"400", `data: {"choices":[{"delta":{"content":"sufficient length for text judgement"},"finish_reason":"stop"}]}`),
			sse(`data: {"usage":{"completion_tokens":10,"completion_tokens_details":{"reasoning_tokens":0}}}`, "data: [DONE]"),
			sse(`data: {"usage":{"completion_tokens":10}}`, "data: [DONE]")},
		{qualityProtocolAnthropic,
			sse(`data: {"type":"content_block_delta","delta":{"type":"signature_delta","signature":"`+cipher+`"}}`,
				`data: {"type":"content_block_delta","delta":{"type":"text_delta","text":"sufficient length for text judgement"}}`),
			sse(`data: {"type":"message_delta","usage":{"output_tokens":10,"output_tokens_details":{"thinking_tokens":0}}}`, `data: {"type":"message_stop"}`),
			sse(`data: {"type":"message_delta","usage":{"output_tokens":10}}`, `data: {"type":"message_stop"}`)},
	} {
		t.Run(tc.protocol, func(t *testing.T) {
			for _, check := range []struct{ tail, rule string }{{tc.zero, qualityZeroCipherRule}, {tc.missing, "encrypted_reasoning"}} {
				state := qualityScanState{protocol: tc.protocol}
				ObserveQualityChunk(&state, []byte(tc.prefix))
				if got := ClassifyQualityHold(state.signals(), 8); got != QualityWait {
					t.Fatalf("early decision: %s", got)
				}
				ObserveQualityChunk(&state, []byte(check.tail))
				_, obs := state.classify(state.signals(), normalizeQualityRetry(QualityRetryRuntime{}))
				if obs.rule != check.rule {
					t.Fatalf("got %s want %s", obs.rule, check.rule)
				}
			}
		})
	}
}

func TestVerifiedSingleTokenAnswerIsNotABurst(t *testing.T) {
	sig := QualityStreamSignals{
		Terminal: true, Completed: true, HasTextTiming: true, VisibleTokens: 1,
		HasThinking: true, EncryptedBytes: 4980, EncryptedFloor: 3668,
		UsageReported: true, ReasoningTokens: 917, OutputTokens: 918,
	}
	if got := ClassifyQualityHold(sig, 8); got != QualityDeliver {
		t.Fatalf("correct one-token answer withheld: %s", got)
	}
}

func TestLateCipherBillingAfterHandoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reader, writer := io.Pipe()
		defer writer.Close()
		defer reader.Close()
		cfg := normalizeQualityRetry(QualityRetryRuntime{HoldTimeout: 10 * time.Second})
		prefix := sse(
			`data: {"type":"response.output_item.done","item":{"type":"reasoning","encrypted_content":"`+strings.Repeat("x", 256)+`"}}`,
			`data: {"type":"response.output_text.delta","delta":"first"}`,
		)
		next := sse(`data: {"type":"response.output_text.delta","delta":"second"}`)
		end := sse(`data: {"type":"response.completed","response":{"usage":{"output_tokens":504,"output_tokens_details":{"reasoning_tokens":500}}}}`)
		done := make(chan struct{})
		var replay io.ReadCloser
		var verdict QualityVerdict
		var obs qualityObservation
		var err error
		go func() {
			replay, verdict, obs, _, err = peekQualityStream(t.Context(), reader, qualityProtocolResponses, "high", cfg)
			close(done)
		}()
		if _, err := io.WriteString(writer, prefix); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		select {
		case <-done:
			t.Fatal("decided from the first fragment")
		default:
		}
		time.Sleep(2 * time.Second)
		if _, err := io.WriteString(writer, next); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		select {
		case <-done:
		default:
			t.Fatal("sustained output still buffered")
		}
		if err != nil || verdict != QualityDeliver || obs.tail == nil {
			t.Fatalf("verdict=%s rule=%s err=%v", verdict, obs.rule, err)
		}
		defer replay.Close()
		go func() { _, _ = io.WriteString(writer, end); _ = writer.Close() }()
		wire, err := io.ReadAll(replay)
		if err != nil || string(wire) != prefix+next+end {
			t.Fatalf("corrupted handoff: %v", err)
		}
		got := obs.tail.finalObservation(cfg)
		if got.rule != qualitySmallCipherRule || got.signals.EncryptedFloor != 2000 {
			t.Fatalf("late decision %s, floor %d", got.rule, got.signals.EncryptedFloor)
		}
	})
}

func TestSuspiciousTextRetriesAndQueuesVerification(t *testing.T) {
	short := sse(
		`data: {"type":"response.reasoning_summary_text.delta","delta":"checked"}`,
		`data: {"type":"response.output_text.delta","delta":"314"}`,
		`data: {"type":"response.completed","response":{"usage":{"output_tokens":1370,"output_tokens_details":{"reasoning_tokens":1351}}}}`,
	)
	good := strings.Replace(short, `1370`, `11`, 1)
	good = strings.Replace(good, `1351`, `9`, 1)
	f := newQualityAttemptFixture(t, scriptedBuildResponse{status: 200, body: short}, scriptedBuildResponse{status: 200, body: good})
	f.service.UpdateQualityRetry(QualityRetryRuntime{Enabled: true, AutoDisable: true, MaxAttempts: 2, AccountCooldown: time.Hour})
	f.service.SetThinkingRecoveryKey(f.key.ID)
	result, err := f.service.CreateResponse(t.Context(), Input{RequestID: "check-burst", ClientKey: f.key, PublicModel: "grok-4.7", Body: []byte(`{"input":"hello","model":"grok-4.7","stream":true}`), Streaming: true})
	if err != nil {
		t.Fatal(err)
	}
	defer result.Body.Close()
	data, err := io.ReadAll(result.Body)
	result.Finalize(Usage{Reported: true, OutputTokens: 11, ReasoningTokens: 9}, "", "")
	if err != nil || string(data) != good {
		t.Fatalf("retry delivery: %v", err)
	}
	ids := f.adapter.Attempts()
	if len(ids) != 2 || ids[0] == ids[1] {
		t.Fatalf("expected retry on another account, got %v", ids)
	}
	c, err := f.accounts.Get(t.Context(), ids[0])
	if err != nil {
		t.Fatal(err)
	}
	if !c.Enabled || c.LastError != lastErrorMissingThinking || c.CooldownUntil == nil || time.Until(*c.CooldownUntil) <= 0 || time.Until(*c.CooldownUntil) > time.Minute+time.Second {
		t.Fatalf("incorrect verification delay, marker=%s until=%v enabled=%t", c.LastError, c.CooldownUntil, c.Enabled)
	}
}
