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

func TestLateCipherBillingBeforeHandoff(t *testing.T) {
	// Reproduce the live 1,756 byte sample. At 2,004 ms the minimum is
	// still 256. The 820-token final count raises it to 3,280 bytes.
	const interim = `data: {"type":"response.in_progress","response":{"usage":{"output_tokens":4,"output_tokens_details":{"reasoning_tokens":1}}}}`
	const final = `data: {"type":"response.completed","response":{"usage":{"output_tokens":1018,"output_tokens_details":{"reasoning_tokens":820}}}}`
	for _, tc := range []struct {
		name     string
		size     int
		progress string
		want     QualityVerdict
		rule     string
	}{
		{"observed shortfall", 1756, "", QualityWithhold, qualitySmallCipherRule},
		{"interim usage cannot release", 1756, sse(interim), QualityWithhold, qualitySmallCipherRule},
		{"exact floor", 3280, "", QualityDeliver, "encrypted_reasoning"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				reader, writer := io.Pipe()
				defer writer.Close()
				defer reader.Close()
				// Exercise the hold deadline before the final usage arrives.
				cfg := QualityRetryRuntime{HoldTimeout: 2500 * time.Millisecond}
				prefix := sse(
					`data: {"type":"response.output_item.done","item":{"type":"reasoning","encrypted_content":"`+strings.Repeat("x", tc.size)+`"}}`,
					`data: {"type":"response.output_text.delta","delta":"first"}`,
				)
				next := tc.progress + sse(`data: {"type":"response.output_text.delta","delta":"second"}`)
				last := sse(`data: {"type":"response.output_text.delta","delta":"third"}`)
				end := sse(final)
				done := make(chan struct{})
				var replay io.ReadCloser
				var verdict QualityVerdict
				var obs qualityObservation
				var err error
				go func() {
					replay, verdict, obs, _, err = peekQualityStream(t.Context(), reader, qualityProtocolResponses, "high", cfg)
					close(done)
				}()
				writeHeld := func(data string) {
					t.Helper()
					if _, err := io.WriteString(writer, data); err != nil {
						t.Fatal(err)
					}
					synctest.Wait()
					select {
					case <-done:
						if replay != nil {
							_ = replay.Close()
						}
						t.Fatalf("decided before final usage: verdict=%s rule=%s span=%dms", verdict, obs.rule, obs.signals.VisibleFlushMS)
					default:
					}
				}
				writeHeld(prefix)
				time.Sleep(2004 * time.Millisecond)
				writeHeld(next)
				time.Sleep(685 * time.Millisecond)
				writeHeld(last)
				writeHeld(end[:len(end)-5])
				if _, err := io.WriteString(writer, end[len(end)-5:]); err != nil {
					t.Fatal(err)
				}
				synctest.Wait()
				select {
				case <-done:
				default:
					t.Fatal("terminal usage did not resolve the hold")
				}
				if err != nil || verdict != tc.want || obs.rule != tc.rule {
					t.Fatalf("verdict=%s rule=%s err=%v", verdict, obs.rule, err)
				}
				defer replay.Close()
				if obs.signals.EncryptedFloor != 3280 || obs.ReasoningTokens != 820 || obs.signals.VisibleFlushMS != 2689 || !obs.signals.HoldExpired || !obs.hasCompletedText() {
					t.Fatalf("final evidence: %+v", obs.signals)
				}
				_ = writer.Close()
				wire, err := io.ReadAll(replay)
				if err != nil || string(wire) != prefix+next+last+end {
					t.Fatalf("held bytes changed: %v", err)
				}
			})
		})
	}
}

func TestReasoningTextKeepsEarlyHandoff(t *testing.T) {
	sig := QualityStreamSignals{
		HasThinking: true, EncryptedBytes: 1756, VisibleTokens: 12, HasTextTiming: true, VisibleFlushMS: 2004,
	}
	for _, tc := range []struct {
		name                  string
		delta, snapshot, tool bool
		want                  QualityVerdict
	}{
		{"cipher", false, false, false, QualityWait},
		{"reasoning delta", true, false, false, QualityDeliver},
		{"summary snapshot", false, true, false, QualityDeliver},
		{"tool", false, false, true, QualityDeliver},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := sig
			s.HasReasoningDelta, s.HasReasoningSnapshot, s.ToolCall = tc.delta, tc.snapshot, tc.tool
			if got := ClassifyQualityHold(s, 8); got != tc.want {
				t.Fatalf("got %s, want %s", got, tc.want)
			}
		})
	}
}

func TestCipherWaitAcrossConvertedStreams(t *testing.T) {
	for _, tc := range []struct{ protocol, first, last, usage string }{
		{qualityProtocolChat,
			`data: {"choices":[{"delta":{"content":"first"}}],"usage":{"completion_tokens":3,"completion_tokens_details":{"reasoning_tokens":1}}}`,
			`data: {"choices":[{"delta":{"content":"second"},"finish_reason":"stop"}]}`,
			sse(`data: {"choices":[],"usage":{"completion_tokens":1018,"completion_tokens_details":{"reasoning_tokens":820}}}`, "data: [DONE]")},
		{qualityProtocolAnthropic,
			`data: {"type":"content_block_delta","delta":{"type":"text_delta","text":"first"}}`,
			`data: {"type":"content_block_delta","delta":{"type":"text_delta","text":"second"}}`,
			sse(`data: {"type":"message_delta","usage":{"output_tokens":1018,"output_tokens_details":{"thinking_tokens":820}}}`, `data: {"type":"message_stop"}`)},
	} {
		t.Run(tc.protocol, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := qualityScanState{protocol: tc.protocol}
				cfg := normalizeQualityRetry(QualityRetryRuntime{})
				ObserveQualityChunk(&s, []byte(sse(qualityReasoningEvidenceSSEComment+" 1756", tc.first)))
				time.Sleep(3 * time.Second)
				ObserveQualityChunk(&s, []byte(sse(tc.last)))
				if got, obs := s.classify(s.signals(), cfg); got != QualityWait || obs.rule != qualityAwaitCipherRule {
					t.Fatalf("released before final usage: %s %s", got, obs.rule)
				}
				ObserveQualityChunk(&s, []byte(tc.usage))
				if got, obs := s.classify(s.signals(), cfg); got != QualityWithhold || obs.rule != qualitySmallCipherRule || !obs.needsVerification() {
					t.Fatalf("missed shortfall: %s %s", got, obs.rule)
				}
			})
		})
	}
}

func TestUnfinishedCipherCannotReleaseText(t *testing.T) {
	for _, end := range []string{"", sse("data: [DONE]")} {
		wire := sse(qualityReasoningEvidenceSSEComment+" 1756", `data: {"type":"response.output_text.delta","delta":"unfinished text"}`) + end
		replay, verdict, obs, _, err := peekQualityStream(t.Context(), io.NopCloser(strings.NewReader(wire)), qualityProtocolResponses, "low", QualityRetryRuntime{})
		if replay != nil {
			_ = replay.Close()
		}
		if err != nil || verdict != QualityWithhold || obs.rule != "incomplete_encrypted_text" || obs.penalizesAccount() || obs.needsVerification() {
			t.Fatalf("cutoff: verdict=%s rule=%s err=%v", verdict, obs.rule, err)
		}
	}
}

func TestCipherHoldBufferLimit(t *testing.T) {
	prefix := sse(qualityReasoningEvidenceSSEComment+" 1756", `data: {"type":"response.output_text.delta","delta":"first"}`)
	padding := ":" + strings.Repeat("x", 4094) + "\n"
	wire := prefix + strings.Repeat(padding, qualityHoldMaxBufferBytes/len(padding)+2) + sse(`data: {"type":"response.completed","response":{"usage":{"output_tokens":1018,"output_tokens_details":{"reasoning_tokens":820}}}}`)
	for _, policy := range []string{qualityRetryFailOpen, qualityRetryFailClosed} {
		t.Run(policy, func(t *testing.T) {
			cfg := normalizeQualityRetry(QualityRetryRuntime{OnExhausted: policy})
			replay, verdict, obs, _, err := peekQualityStream(t.Context(), io.NopCloser(strings.NewReader(wire)), qualityProtocolResponses, "low", cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer replay.Close()
			if obs.rule != qualityBufferLimitRule || obs.penalizesAccount() {
				t.Fatalf("unexpected limit handling: %s", obs.rule)
			}
			if policy == qualityRetryFailClosed {
				if verdict != QualityWithhold || obs.tail != nil {
					t.Fatal("unverified overflow released")
				}
				return
			}
			if verdict != QualityDeliver || obs.tail == nil {
				t.Fatal("fail-open overflow lost its late check")
			}
			data, err := io.ReadAll(replay)
			if err != nil || string(data) != wire {
				t.Fatalf("changed fail-open replay: %v", err)
			}
			if final := obs.tail.finalObservation(cfg); final.rule != qualitySmallCipherRule {
				t.Fatalf("late verdict: %s", final.rule)
			}
		})
	}
}

func TestWithheldCipherTextCannotReachRetryClient(t *testing.T) {
	bad := sse(
		`data: {"type":"response.output_item.done","item":{"type":"reasoning","encrypted_content":"`+strings.Repeat("x", 1756)+`"}}`,
		`data: {"type":"response.output_text.delta","delta":"unverified first answer"}`,
		`data: {"type":"response.completed","response":{"usage":{"output_tokens":1018,"output_tokens_details":{"reasoning_tokens":820}}}}`,
	)
	good := sse(
		`data: {"type":"response.output_item.done","item":{"type":"reasoning","encrypted_content":"`+strings.Repeat("y", 4980)+`"}}`,
		`data: {"type":"response.output_text.delta","delta":"435"}`,
		`data: {"type":"response.completed","response":{"usage":{"output_tokens":918,"output_tokens_details":{"reasoning_tokens":917}}}}`,
	)
	assertVerifiedRetry(t, bad, good, Usage{Reported: true, OutputTokens: 918, ReasoningTokens: 917})
}

func TestSuspiciousTextRetriesAndQueuesVerification(t *testing.T) {
	short := sse(
		`data: {"type":"response.reasoning_summary_text.delta","delta":"checked"}`,
		`data: {"type":"response.output_text.delta","delta":"314"}`,
		`data: {"type":"response.completed","response":{"usage":{"output_tokens":1370,"output_tokens_details":{"reasoning_tokens":1351}}}}`,
	)
	good := strings.Replace(short, `1370`, `11`, 1)
	good = strings.Replace(good, `1351`, `9`, 1)
	assertVerifiedRetry(t, short, good, Usage{Reported: true, OutputTokens: 11, ReasoningTokens: 9})
}

func assertVerifiedRetry(t *testing.T, bad, good string, usage Usage) {
	t.Helper()
	f := newQualityAttemptFixture(t, scriptedBuildResponse{status: 200, body: bad}, scriptedBuildResponse{status: 200, body: good})
	f.service.UpdateQualityRetry(QualityRetryRuntime{Enabled: true, AutoDisable: true, MaxAttempts: 2, AccountCooldown: time.Hour})
	f.service.SetThinkingRecoveryKey(f.key.ID)
	result, err := f.service.CreateResponse(t.Context(), Input{RequestID: "check-burst", ClientKey: f.key, PublicModel: "grok-4.7", Body: []byte(`{"input":"hello","model":"grok-4.7","stream":true}`), Streaming: true})
	if err != nil {
		t.Fatal(err)
	}
	defer result.Body.Close()
	data, err := io.ReadAll(result.Body)
	result.Finalize(usage, "", "")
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
	replacement, err := f.accounts.Get(t.Context(), ids[1])
	if err != nil || !replacement.Enabled || replacement.CooldownUntil != nil || replacement.LastError != "" {
		t.Fatalf("unexpected retry account state: %v, marker=%s until=%v", err, replacement.LastError, replacement.CooldownUntil)
	}
}
