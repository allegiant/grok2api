package gateway

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	accountapp "github.com/chenyme/grok2api/backend/internal/application/account"
	clientkeyapp "github.com/chenyme/grok2api/backend/internal/application/clientkey"
	accountdomain "github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/domain/audit"
	"github.com/chenyme/grok2api/backend/internal/domain/clientkey"
	inferencedomain "github.com/chenyme/grok2api/backend/internal/domain/inference"
	modeldomain "github.com/chenyme/grok2api/backend/internal/domain/model"
	"github.com/chenyme/grok2api/backend/internal/infra/persistence/relational"
	"github.com/chenyme/grok2api/backend/internal/infra/provider"
	"github.com/chenyme/grok2api/backend/internal/infra/provider/conversation"
	"github.com/chenyme/grok2api/backend/internal/infra/runtime/memory"
	neterrorpkg "github.com/chenyme/grok2api/backend/internal/pkg/neterror"
)

func peekQualityStream(ctx context.Context, body io.ReadCloser, protocol, effort string, cfg QualityRetryRuntime) (io.ReadCloser, QualityVerdict, qualityObservation, string, error) {
	return (qualityScanState{protocol: protocol, reasoningEffort: effort}).peekQualityStream(ctx, body, cfg, time.Now())
}

func TestClassifyQualityHold(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		sig  QualityStreamSignals
		want QualityVerdict
	}{
		{name: "early thinking waits for text timing", sig: QualityStreamSignals{HasThinking: true, HasReasoningDelta: true, VisibleTokens: 10}, want: QualityWait},
		{name: "reported usage alone cannot establish reasoning", sig: QualityStreamSignals{UsageReported: true, ReasoningTokens: 40, VisibleTokens: 80, Terminal: true}, want: QualityWithhold},
		{name: "visible 32 no think withhold", sig: QualityStreamSignals{VisibleTokens: 32, Terminal: true}, want: QualityWithhold},
		{name: "output 40 no think withhold", sig: QualityStreamSignals{OutputTokens: 40, Terminal: true}, want: QualityWithhold},
		{name: "short visible output ignores inflated total", sig: QualityStreamSignals{VisibleTokens: 1, OutputTokens: 80, Terminal: true}, want: QualityDeliver},
		{name: "short no think delivers", sig: QualityStreamSignals{VisibleTokens: 10, Terminal: true}, want: QualityDeliver},
		{name: "empty terminal waits for transport handling", sig: QualityStreamSignals{Terminal: true}, want: QualityWait},
		{name: "midstream enough content waits for late reasoning", sig: QualityStreamSignals{VisibleTokens: 64}, want: QualityWait},
		{name: "stub midstream waits even with enough visible", sig: QualityStreamSignals{ReasoningStarted: true, VisibleTokens: 64}, want: QualityWait},
		{name: "stub hold expiry with enough visible withholds", sig: QualityStreamSignals{ReasoningStarted: true, VisibleTokens: 64, HoldExpired: true}, want: QualityWithhold},
		{name: "stub-only hold expiry keeps waiting", sig: QualityStreamSignals{ReasoningStarted: true, HoldExpired: true}, want: QualityWait},
		{name: "stub terminal enough withhold", sig: QualityStreamSignals{ReasoningStarted: true, VisibleTokens: 64, Terminal: true}, want: QualityWithhold},
		{name: "wait for more", sig: QualityStreamSignals{VisibleTokens: 8}, want: QualityWait},
		{name: "hold expired short delivers", sig: QualityStreamSignals{VisibleTokens: 8, HoldExpired: true}, want: QualityDeliver},
		{name: "hold expired empty waits", sig: QualityStreamSignals{HoldExpired: true}, want: QualityWait},
		{name: "hold expired zero tokens waits", sig: QualityStreamSignals{VisibleTokens: 0, OutputTokens: 0, HoldExpired: true}, want: QualityWait},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			if got := ClassifyQualityHold(test.sig, 32); got != test.want {
				t.Fatalf("ClassifyQualityHold() = %s, want %s", got, test.want)
			}
		})
	}
}

func TestQualityWithholdRule(t *testing.T) {
	for _, tc := range []struct {
		rule string
		sig  QualityStreamSignals
	}{
		{"observation_timeout", QualityStreamSignals{HoldExpired: true, VisibleTokens: 8}},
		{"empty_output", QualityStreamSignals{Terminal: true, OutputTokens: 5, ExplicitZeroReasoning: true}},
		{"empty_output", QualityStreamSignals{Terminal: true, OutputTokens: 1070, ReasoningTokens: 1069}},
		{"cipher_drool", QualityStreamSignals{Terminal: true, VisibleTokens: 40, EncryptedBytes: 20}},
		{"missing_reasoning", QualityStreamSignals{Terminal: true, VisibleTokens: 40}},
	} {
		verdict, rule := classifyQualityHold(tc.sig, 8, defaultLateTextMinOutput)
		if verdict != QualityWithhold || rule != tc.rule {
			t.Errorf("rule %s: got %s, %q", tc.rule, verdict, rule)
		}
	}
}

func TestClassifyQualityHoldReasoning(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		sig  QualityStreamSignals
		want QualityVerdict
	}{
		{"short reply with positive usage", QualityStreamSignals{Terminal: true, VisibleTokens: 1, OutputTokens: 1070, ReasoningTokens: 1069}, QualityWithhold},
		{"positive usage and long reply in one frame", QualityStreamSignals{Terminal: true, VisibleTokens: 1962, ReasoningTokens: 1813}, QualityWithhold},
		{"positive usage after hold deadline", QualityStreamSignals{HoldExpired: true, VisibleTokens: 2, ReasoningTokens: 954}, QualityWithhold},
		{"usage alone before completion", QualityStreamSignals{HoldExpired: true, OutputTokens: 5}, QualityWait},
		{"positive reasoning usage alone before completion", QualityStreamSignals{HoldExpired: true, ReasoningTokens: 1069, OutputTokens: 1070}, QualityWait},
		{"plaintext and final usage in same read", QualityStreamSignals{Terminal: true, HasThinking: true, HasReasoningDelta: true, VisibleTokens: 9, OutputTokens: 1425, ReasoningTokens: 1416}, QualityDeliver},
		{"cipher evidence and one visible token", QualityStreamSignals{HasThinking: true, VisibleTokens: 1}, QualityWait},
		{"cipher alone waits for output or completion", QualityStreamSignals{HasThinking: true, HoldExpired: true}, QualityWait},
		{"cipher with long text and zero usage", QualityStreamSignals{HasThinking: true, VisibleTokens: 128000, Terminal: true, ExplicitZeroReasoning: true}, QualityDeliver},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := ClassifyQualityHold(tc.sig, 8); got != tc.want {
				t.Fatalf("verdict = %s, want %s", got, tc.want)
			}
		})
	}
}

func TestClassifyQualityHoldConfiguredCipherFloor(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		size int
		want QualityVerdict
	}{{1023, QualityWithhold}, {1024, QualityDeliver}} {
		state := qualityScanState{protocol: qualityProtocolResponses, minEncryptedBytes: 1024}
		ObserveQualityChunk(&state, []byte(sse(
			`data: {"type":"response.output_item.done","item":{"type":"reasoning","encrypted_content":"`+strings.Repeat("A", tc.size)+`"}}`,
			`data: {"type":"response.output_text.delta","delta":"`+strings.Repeat("abcd", 8)+`"}`,
			`data: {"type":"response.completed","response":{"usage":{"output_tokens":18,"output_tokens_details":{"reasoning_tokens":10}}}}`,
		)))
		if got := ClassifyQualityHold(state.signals(), 8); got != tc.want {
			t.Errorf("%d bytes: verdict = %s, want %s", tc.size, got, tc.want)
		}
	}
}

func TestEncryptedThinkingFloorSaturates(t *testing.T) {
	t.Parallel()
	if got := encryptedThinkingFloor(256, 16, math.MaxInt64); got != math.MaxInt64 {
		t.Fatalf("overflowing floor = %d, want %d", got, int64(math.MaxInt64))
	}
}

func TestAutoDisableFirstOutputSpeedHit(t *testing.T) {
	ctx := context.Background()
	database, err := relational.OpenSQLite(ctx, filepath.Join(t.TempDir(), "output-speed-disable.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	if err := database.InitializeSchema(ctx); err != nil {
		t.Fatal(err)
	}
	accounts := relational.NewAccountRepository(database)
	credential, _, err := accounts.UpsertByIdentity(ctx, accountdomain.Credential{
		Provider: accountdomain.ProviderBuild, Name: "degraded-speed", SourceKey: "degraded-speed", EncryptedAccessToken: "encrypted",
		Enabled: true, AuthStatus: accountdomain.AuthStatusActive, Priority: 10, MaxConcurrent: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	selector := NewSelector(accounts, memory.NewConcurrencyLimiter(), memory.NewStickyStore(), nil, time.Hour, time.Second, time.Minute)
	service := &Service{selector: selector, logger: slog.Default()}
	firstTokenMS := int64(1_000)
	record := audit.Record{
		RequestID: "degraded-speed", Provider: string(accountdomain.ProviderBuild), Streaming: true, StatusCode: http.StatusOK,
		OutputTokens: 120, FirstTokenMS: &firstTokenMS, DurationMS: 1_300,
	}
	cfg := normalizeQualityRetry(QualityRetryRuntime{Enabled: true, AutoDisable: true, MinOutputTokens: 32})
	if err := service.applyOutputSpeedPenalty(ctx, record, credential, cfg, false); err != nil {
		t.Fatal(err)
	}
	healthy, err := accounts.Get(ctx, credential.ID)
	if err != nil || !healthy.Enabled {
		t.Fatalf("below-threshold hit must remain scheduled: %#v, err=%v", healthy, err)
	}
	record.DurationMS = 1_200
	record.Operation = audit.OperationCompaction
	if err := service.applyOutputSpeedPenalty(ctx, record, credential, cfg, false); err != nil {
		t.Fatal(err)
	}
	compacted, err := accounts.Get(ctx, credential.ID)
	if err != nil || !compacted.Enabled {
		t.Fatalf("compaction must remain exempt from speed penalties: %#v, err=%v", compacted, err)
	}
	record.Operation = audit.OperationResponses
	if err := service.applyOutputSpeedPenalty(ctx, record, credential, cfg, false); err != nil {
		t.Fatal(err)
	}
	disabled, err := accounts.Get(ctx, credential.ID)
	if err != nil || disabled.Enabled {
		t.Fatalf("first degraded-speed hit must disable: %#v, err=%v", disabled, err)
	}
}

func TestDecideQualityRetry(t *testing.T) {
	t.Parallel()
	if got := DecideQualityRetry(QualityDeliver, 0, 2, qualityRetryFailOpen); got != QualityActionDeliver {
		t.Fatalf("deliver verdict: %s", got)
	}
	if got := DecideQualityRetry(QualityWithhold, 0, 2, qualityRetryFailOpen); got != QualityActionRetry {
		t.Fatalf("first withhold: %s", got)
	}
	if got := DecideQualityRetry(QualityWithhold, 1, 2, qualityRetryFailOpen); got != QualityActionDeliverLast {
		t.Fatalf("last fail-open: %s", got)
	}
	if got := DecideQualityRetry(QualityWithhold, 1, 2, qualityRetryFailClosed); got != QualityActionReject {
		t.Fatalf("last fail-closed: %s", got)
	}
	if got := DecideQualityRetry(QualityWithhold, 0, 1, qualityRetryFailOpen); got != QualityActionDeliverLast {
		t.Fatalf("max 1 fail-open: %s", got)
	}
	if got := DecideQualityRetry(QualityWithhold, 5, 0, ""); got != QualityActionReject {
		t.Fatalf("zero-value policy must use fail-closed default: %s", got)
	}
}

func TestDecideQualityRetryLastWithholdIsMaxAttemptsMinusOne(t *testing.T) {
	t.Parallel()
	for _, maxAttempts := range []int{1, 2, 3, 6} {
		last := maxAttempts - 1
		if got := DecideQualityRetry(QualityWithhold, last, maxAttempts, qualityRetryFailOpen); got != QualityActionDeliverLast {
			t.Fatalf("fail-open last withhold max=%d index=%d got %s", maxAttempts, last, got)
		}
		if got := DecideQualityRetry(QualityWithhold, last, maxAttempts, qualityRetryFailClosed); got != QualityActionReject {
			t.Fatalf("fail-closed last withhold max=%d index=%d got %s", maxAttempts, last, got)
		}
		if last > 0 {
			if got := DecideQualityRetry(QualityWithhold, last-1, maxAttempts, qualityRetryFailOpen); got != QualityActionRetry {
				t.Fatalf("pre-last should retry max=%d index=%d got %s", maxAttempts, last-1, got)
			}
		}
	}
}

func TestCommitQualityHold(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name           string
		verdict        QualityVerdict
		qualityAttempt int
		maxAttempts    int
		hasNext        bool
		onExhausted    string
		wantAction     QualityRetryAction
		wantAudit      bool
		wantKeep       bool
	}{
		{
			name:    "first withhold + hasNext → Retry+Audit",
			verdict: QualityWithhold, qualityAttempt: 0, maxAttempts: 2, hasNext: true, onExhausted: qualityRetryFailOpen,
			wantAction: QualityActionRetry, wantAudit: true, wantKeep: false,
		},
		{
			name:    "last withhold fail-open → DeliverLast+KeepBody",
			verdict: QualityWithhold, qualityAttempt: 1, maxAttempts: 2, hasNext: true, onExhausted: qualityRetryFailOpen,
			wantAction: QualityActionDeliverLast, wantAudit: false, wantKeep: true,
		},
		{
			name:    "last withhold fail-closed → Reject+Audit",
			verdict: QualityWithhold, qualityAttempt: 1, maxAttempts: 2, hasNext: true, onExhausted: qualityRetryFailClosed,
			wantAction: QualityActionReject, wantAudit: true, wantKeep: false,
		},
		{
			name:    "routing exhausted even at qualityAttempt=0 → not Retry",
			verdict: QualityWithhold, qualityAttempt: 0, maxAttempts: 2, hasNext: false, onExhausted: qualityRetryFailOpen,
			wantAction: QualityActionDeliverLast, wantAudit: false, wantKeep: true,
		},
		{
			name:    "thinking delivers keep body",
			verdict: QualityDeliver, qualityAttempt: 0, maxAttempts: 2, hasNext: true, onExhausted: qualityRetryFailOpen,
			wantAction: QualityActionDeliver, wantAudit: false, wantKeep: true,
		},
		{
			name:    "switch 5 times: attempt 4 of 6 still retries",
			verdict: QualityWithhold, qualityAttempt: 4, maxAttempts: 6, hasNext: true, onExhausted: qualityRetryFailClosed,
			wantAction: QualityActionRetry, wantAudit: true, wantKeep: false,
		},
		{
			name:    "switch 5 times: attempt 5 of 6 fail-closed rejects no body",
			verdict: QualityWithhold, qualityAttempt: 5, maxAttempts: 6, hasNext: true, onExhausted: qualityRetryFailClosed,
			wantAction: QualityActionReject, wantAudit: true, wantKeep: false,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			got := CommitQualityHold(test.verdict, test.qualityAttempt, test.maxAttempts, test.hasNext, test.onExhausted)
			if got.Action != test.wantAction || got.Audit != test.wantAudit || got.KeepBody != test.wantKeep {
				t.Fatalf("CommitQualityHold() = %+v, want action=%s audit=%t keep=%t", got, test.wantAction, test.wantAudit, test.wantKeep)
			}
			if got.Action == QualityActionRetry && !test.hasNext {
				t.Fatal("routing exhausted must not Retry")
			}
		})
	}
}

func TestBoundQualityRetryWhenRoutingExhausted(t *testing.T) {
	t.Parallel()
	if got := BoundQualityRetry(QualityActionRetry, true, qualityRetryFailOpen); got != QualityActionRetry {
		t.Fatalf("has next: %s", got)
	}
	if got := BoundQualityRetry(QualityActionRetry, false, qualityRetryFailOpen); got != QualityActionDeliverLast {
		t.Fatalf("no next fail-open: %s", got)
	}
	if got := BoundQualityRetry(QualityActionRetry, false, qualityRetryFailClosed); got != QualityActionReject {
		t.Fatalf("no next fail-closed: %s", got)
	}
	if got := BoundQualityRetry(QualityActionDeliverLast, false, qualityRetryFailOpen); got != QualityActionDeliverLast {
		t.Fatalf("already last: %s", got)
	}
}

func TestSelectionSessionHasAvailableCandidate(t *testing.T) {
	t.Parallel()
	session := &selectionSession{
		values: []accountdomain.RoutingCandidate{
			{Credential: accountdomain.Credential{ID: 1}},
			{Credential: accountdomain.Credential{ID: 2}},
			{Credential: accountdomain.Credential{ID: 3}},
		},
		normalCandidates: []int{0, 1},
		probeCandidates:  []int{2},
		staleCandidates:  make(map[uint64]bool),
	}
	if !session.hasAvailableCandidate(map[uint64]bool{1: true}, false) {
		t.Fatal("second normal account should be available")
	}
	if session.hasAvailableCandidate(map[uint64]bool{1: true, 2: true}, false) {
		t.Fatal("routing attempt budget must not invent another normal account")
	}
	if !session.hasAvailableCandidate(map[uint64]bool{1: true, 2: true}, true) {
		t.Fatal("quota probe should be available when allowed")
	}
	if session.hasAvailableCandidate(map[uint64]bool{1: true, 2: true, 3: true}, true) {
		t.Fatal("fully excluded session should be exhausted")
	}
}

func sse(frames ...string) string {
	var b strings.Builder
	for _, frame := range frames {
		b.WriteString(frame)
		if !strings.HasSuffix(frame, "\n") {
			b.WriteByte('\n')
		}
		if !strings.HasSuffix(frame, "\n\n") {
			b.WriteByte('\n')
		}
	}
	return b.String()
}

func TestObserveQualityChunkThinkingChat(t *testing.T) {
	t.Parallel()
	state := qualityScanState{protocol: qualityProtocolChat}
	ObserveQualityChunk(&state, []byte(sse(
		": grok2api-reasoning-start",
		`data: {"choices":[{"delta":{"thinking_content":"plan the game"}}]}`,
		`data: {"choices":[{"delta":{"content":"here is a game"}}]}`,
		`data: {"usage":{"completion_tokens":80,"completion_tokens_details":{"reasoning_tokens":40}}}`,
		"data: [DONE]",
	)))
	sig := state.signals()
	if !sig.HasThinking || !sig.Terminal || sig.ReasoningTokens != 40 {
		t.Fatalf("thinking fixture signals = %#v", sig)
	}
	if ClassifyQualityHold(sig, 32) != QualityDeliver {
		t.Fatalf("thinking fixture withheld")
	}
}

func TestObserveQualityChunkNoThinkEnoughChat(t *testing.T) {
	t.Parallel()
	state := qualityScanState{protocol: qualityProtocolChat}
	content := strings.Repeat("word ", 40) // 200 runes → 50 tokens
	ObserveQualityChunk(&state, []byte(sse(
		`data: {"choices":[{"delta":{"content":"`+content+`"}}]}`,
		`data: {"choices":[{"delta":{},"finish_reason":"stop"}]}`,
		`data: {"usage":{"completion_tokens":50,"completion_tokens_details":{"reasoning_tokens":0}}}`,
		"data: [DONE]",
	)))
	sig := state.signals()
	if sig.HasThinking || !sig.Terminal || sig.VisibleTokens < 32 {
		t.Fatalf("no-think fixture signals = %#v", sig)
	}
	if ClassifyQualityHold(sig, 32) != QualityWithhold {
		t.Fatalf("no-think enough should withhold, got %s (%#v)", ClassifyQualityHold(sig, 32), sig)
	}
}

func TestObserveQualityChunkShortNoThink(t *testing.T) {
	t.Parallel()
	state := qualityScanState{protocol: qualityProtocolChat}
	ObserveQualityChunk(&state, []byte(sse(
		`data: {"choices":[{"delta":{"content":"ok"}}]}`,
		"data: [DONE]",
	)))
	sig := state.signals()
	if ClassifyQualityHold(sig, 32) != QualityDeliver {
		t.Fatalf("short no-think should deliver, got %s (%#v)", ClassifyQualityHold(sig, 32), sig)
	}
}

func TestObserveQualityChunkShortChatWithReportedReasoning(t *testing.T) {
	t.Parallel()
	state := qualityScanState{protocol: qualityProtocolChat}
	ObserveQualityChunk(&state, []byte(sse(
		": grok2api-reasoning-start",
		`data: {"choices":[{"delta":{"content":"OK"}}]}`,
		`data: {"usage":{"completion_tokens":80,"completion_tokens_details":{"reasoning_tokens":79}}}`,
		"data: [DONE]",
	)))
	sig := state.signals()
	if sig.VisibleTokens >= 32 || sig.OutputTokens != 80 || sig.ReasoningTokens != 79 {
		t.Fatalf("reported reasoning on a short reply = %#v", sig)
	}
	if got := ClassifyQualityHold(sig, 32); got != QualityDeliver {
		t.Fatalf("tiny replies below both thresholds should pass: %s (%#v)", got, sig)
	}
}

func TestSignalsVisibleIgnoresUsageCompletion(t *testing.T) {
	t.Parallel()
	content := "Hi"
	chat := qualityScanState{protocol: qualityProtocolChat}
	ObserveQualityChunk(&chat, []byte(sse(
		`data: {"choices":[{"delta":{"content":"`+content+`"}}]}`,
		`data: {"usage":{"completion_tokens":2000,"completion_tokens_details":{"reasoning_tokens":0}}}`,
		"data: [DONE]",
	)))
	chatSig := chat.signals()
	if chatSig.VisibleTokens > 4 || chatSig.OutputTokens != 2000 {
		t.Fatalf("chat must not treat usage completion as visible: %#v", chatSig)
	}

	resp := qualityScanState{protocol: qualityProtocolResponses}
	ObserveQualityChunk(&resp, []byte(sse(
		`data: {"type":"response.output_text.delta","delta":"`+content+`"}`,
		`data: {"type":"response.completed","response":{"id":"resp_1","usage":{"output_tokens":2000,"output_tokens_details":{"reasoning_tokens":0}}}}`,
	)))
	respSig := resp.signals()
	if respSig.VisibleTokens != chatSig.VisibleTokens {
		t.Fatalf("chat/responses visible mismatch: chat=%#v responses=%#v", chatSig, respSig)
	}
	if respSig.VisibleTokens > 4 || respSig.OutputTokens != 2000 {
		t.Fatalf("responses must not treat usage output as visible: %#v", respSig)
	}
}

func TestObserveQualityChunkChatShortReplyWithLargeReasoningUsage(t *testing.T) {
	t.Parallel()
	state := qualityScanState{protocol: qualityProtocolChat}
	ObserveQualityChunk(&state, []byte(sse(
		": grok2api-reasoning-start",
		`data: {"choices":[{"delta":{"content":"你好"}}]}`,
		`data: {"usage":{"completion_tokens":3812,"completion_tokens_details":{"reasoning_tokens":3805}}}`,
		"data: [DONE]",
	)))
	sig := state.signals()
	if sig.HasReasoningDelta {
		t.Fatalf("stub+content must not count as reasoning delta: %#v", sig)
	}
	if sig.VisibleTokens >= 8 {
		t.Fatalf("tiny chat dump visible inflated: %#v", sig)
	}
	if got := ClassifyQualityHold(sig, 8); got != QualityWithhold {
		t.Fatalf("large reasoning usage alone should be withheld: %s (%#v)", got, sig)
	}
}

func TestObserveQualityConvertedEncryptedThinking(t *testing.T) {
	t.Parallel()
	cipher := strings.Repeat("A", defaultMinEncryptedBytes*8)
	source := sse(
		`data: {"type":"response.created","response":{"id":"resp_1","model":"grok-4.6"}}`,
		`data: {"type":"response.output_item.added","item":{"id":"rs_1","type":"reasoning"}}`,
		`data: {"type":"response.output_item.done","item":{"id":"rs_1","type":"reasoning","encrypted_content":"`+cipher+`"}}`,
		`data: {"type":"response.output_text.delta","delta":"`+strings.Repeat("word ", 40)+`"}`,
		`data: {"type":"response.completed","response":{"id":"resp_1","model":"grok-4.6","usage":{"output_tokens":90,"output_tokens_details":{"reasoning_tokens":60}}}}`,
	)
	tests := []struct {
		name      string
		operation string
		protocol  string
		options   conversation.ResponseOptions
	}{
		{name: "chat", operation: conversation.OperationChat, protocol: qualityProtocolChat},
		{name: "messages", operation: conversation.OperationMessages, protocol: qualityProtocolAnthropic, options: conversation.ResponseOptions{AnthropicThinking: true}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			converted, err := io.ReadAll(conversation.ConvertResponseStreamWithOptions(
				io.NopCloser(strings.NewReader(source)), test.operation, test.options,
			))
			if err != nil {
				t.Fatal(err)
			}
			state := qualityScanState{protocol: test.protocol}
			ObserveQualityChunk(&state, converted)
			sig := state.signals()
			if !sig.HasThinking {
				t.Fatalf("converted encrypted thinking evidence was lost:\n%s", converted)
			}
			if got := ClassifyQualityHold(sig, 32); got != QualityDeliver {
				t.Fatalf("expected converted encrypted reasoning to be delivered: %s (%#v)", got, sig)
			}
		})
	}
}

func TestObserveQualityConvertedShortEncryptedStubDoesNotBypassFloor(t *testing.T) {
	t.Parallel()
	const stub = "gAAAA-cipher"
	source := sse(
		`data: {"type":"response.created","response":{"id":"resp_1","model":"grok-4.6"}}`,
		`data: {"type":"response.output_item.added","item":{"id":"rs_1","type":"reasoning"}}`,
		`data: {"type":"response.output_item.done","item":{"id":"rs_1","type":"reasoning","encrypted_content":"`+stub+`"}}`,
		`data: {"type":"response.output_text.delta","delta":"`+strings.Repeat("word ", 40)+`"}`,
		`data: {"type":"response.completed","response":{"id":"resp_1","model":"grok-4.6","usage":{"output_tokens":90,"output_tokens_details":{"reasoning_tokens":0}}}}`,
	)
	for _, test := range []struct {
		name      string
		operation string
		protocol  string
		options   conversation.ResponseOptions
	}{
		{name: "chat", operation: conversation.OperationChat, protocol: qualityProtocolChat},
		{name: "messages", operation: conversation.OperationMessages, protocol: qualityProtocolAnthropic, options: conversation.ResponseOptions{AnthropicThinking: true}},
	} {
		t.Run(test.name, func(t *testing.T) {
			converted, err := io.ReadAll(conversation.ConvertResponseStreamWithOptions(
				io.NopCloser(strings.NewReader(source)), test.operation, test.options,
			))
			if err != nil {
				t.Fatal(err)
			}
			state := qualityScanState{protocol: test.protocol}
			ObserveQualityChunk(&state, converted)
			sig := state.signals()
			if sig.HasThinking || sig.EncryptedBytes != len(stub) || !sig.ReasoningStarted {
				t.Fatalf("converted short stub signals = %#v\n%s", sig, converted)
			}
			if got := ClassifyQualityHold(sig, 32); got != QualityWithhold {
				t.Fatalf("converted short stub verdict = %s, want withhold", got)
			}
		})
	}
}

func TestObserveQualityChunkWhitespaceIsNotThinking(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		protocol string
		fixture  string
	}{
		{name: "chat", protocol: qualityProtocolChat, fixture: sse(`data: {"choices":[{"delta":{"reasoning_content":" \n\t"}}]}`)},
		{name: "responses", protocol: qualityProtocolResponses, fixture: sse(`data: {"type":"response.reasoning_summary_text.delta","delta":" \n\t"}`)},
		{name: "messages", protocol: qualityProtocolAnthropic, fixture: sse(`data: {"type":"content_block_delta","delta":{"type":"thinking_delta","thinking":" \n\t"}}`)},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			state := qualityScanState{protocol: test.protocol}
			ObserveQualityChunk(&state, []byte(test.fixture))
			if sig := state.signals(); sig.HasThinking {
				t.Fatalf("whitespace-only reasoning counted as thinking: %#v", sig)
			}
		})
	}
}

func TestObserveQualityChunkAnthropicSignatureIsThinking(t *testing.T) {
	t.Parallel()
	short := qualityScanState{protocol: qualityProtocolAnthropic}
	ObserveQualityChunk(&short, []byte(sse(
		`data: {"type":"content_block_delta","delta":{"type":"signature_delta","signature":"gAAAA-cipher"}}`,
	)))
	if sig := short.signals(); sig.HasThinking || !sig.ReasoningStarted || sig.EncryptedBytes == 0 {
		t.Fatalf("short Anthropic signature stub must not count as thinking: %#v", sig)
	}

	cipher := strings.Repeat("A", defaultMinEncryptedBytes)
	state := qualityScanState{protocol: qualityProtocolAnthropic}
	ObserveQualityChunk(&state, []byte(sse(
		`data: {"type":"content_block_delta","delta":{"type":"signature_delta","signature":"`+cipher+`"}}`,
	)))
	if sig := state.signals(); !sig.HasThinking || !sig.ReasoningStarted {
		t.Fatalf("floor-sized Anthropic signature must count as encrypted thinking: %#v", sig)
	}
}

func TestObserveQualityChunkResponsesReasoningItem(t *testing.T) {
	t.Parallel()
	reported := qualityScanState{protocol: qualityProtocolResponses}
	ObserveQualityChunk(&reported, []byte(sse(
		`data: {"type":"response.output_item.added","item":{"id":"rs_1","type":"reasoning"}}`,
		`data: {"type":"response.output_text.delta","delta":"`+strings.Repeat("hello ", 40)+`"}`,
		`data: {"type":"response.completed","response":{"id":"resp_1","usage":{"output_tokens":90,"output_tokens_details":{"reasoning_tokens":60}}}}`,
	)))
	usageSig := reported.signals()
	if usageSig.HasThinking {
		t.Fatalf("reported usage must remain distinct from stream evidence: %#v", usageSig)
	}
	if !usageSig.ReasoningStarted || usageSig.ReasoningTokens != 60 {
		t.Fatalf("usage-only signals = %#v", usageSig)
	}
	if ClassifyQualityHold(usageSig, 32) != QualityWithhold {
		t.Fatalf("usage alone should not release text: %#v", usageSig)
	}

	real := qualityScanState{protocol: qualityProtocolResponses}
	ObserveQualityChunk(&real, []byte(sse(
		`data: {"type":"response.reasoning_summary_text.delta","delta":"plan the fix"}`,
		`data: {"type":"response.output_text.delta","delta":"hello"}`,
		`data: {"type":"response.completed","response":{"id":"resp_1","usage":{"output_tokens":90,"output_tokens_details":{"reasoning_tokens":60}}}}`,
	)))
	realSig := real.signals()
	if !realSig.HasThinking || realSig.ReasoningTokens != 60 {
		t.Fatalf("streamed summary must count as thinking: %#v", realSig)
	}
	if ClassifyQualityHold(realSig, 32) != QualityDeliver {
		t.Fatalf("streamed reasoning summary should deliver: %#v", realSig)
	}

	short := qualityScanState{protocol: qualityProtocolResponses}
	ObserveQualityChunk(&short, []byte(sse(
		`data: {"type":"response.output_item.added","item":{"id":"rs_1","type":"reasoning"}}`,
		`data: {"type":"response.output_item.done","item":{"id":"rs_1","type":"reasoning","encrypted_content":"gAAAA-cipher"}}`,
		`data: {"type":"response.output_text.delta","delta":"`+strings.Repeat("word ", 40)+`"}`,
		`data: {"type":"response.completed","response":{"id":"resp_1","usage":{"output_tokens":90,"output_tokens_details":{"reasoning_tokens":60}}}}`,
	)))
	shortSig := short.signals()
	if shortSig.HasThinking {
		t.Fatalf("short encrypted stub must not count as thinking: %#v", shortSig)
	}
	if shortSig.EncryptedBytes == 0 || !shortSig.ReasoningStarted || shortSig.ReasoningTokens != 60 {
		t.Fatalf("short encrypted stub signals = %#v", shortSig)
	}
	if ClassifyQualityHold(shortSig, 32) != QualityWithhold {
		t.Fatalf("reported reasoning must not override a short encrypted stub: %#v", shortSig)
	}

	cipher := strings.Repeat("A", defaultMinEncryptedBytes*8)
	encrypted := qualityScanState{protocol: qualityProtocolResponses}
	ObserveQualityChunk(&encrypted, []byte(sse(
		`data: {"type":"response.output_item.added","item":{"id":"rs_1","type":"reasoning"}}`,
		`data: {"type":"response.output_item.done","item":{"id":"rs_1","type":"reasoning","encrypted_content":"`+cipher+`"}}`,
		`data: {"type":"response.output_text.delta","delta":"`+strings.Repeat("word ", 40)+`"}`,
		`data: {"type":"response.completed","response":{"id":"resp_1","usage":{"output_tokens":90,"output_tokens_details":{"reasoning_tokens":60}}}}`,
	)))
	encSig := encrypted.signals()
	if !encSig.HasThinking || encSig.ReasoningTokens != 60 || encSig.EncryptedBytes < defaultMinEncryptedBytes {
		t.Fatalf("encrypted reasoning item must count as thinking: %#v", encSig)
	}
	if ClassifyQualityHold(encSig, 32) != QualityDeliver {
		t.Fatalf("encrypted reasoning should deliver: %#v", encSig)
	}

	floorCipher := strings.Repeat("A", defaultMinEncryptedBytes)
	undersized := qualityScanState{protocol: qualityProtocolResponses}
	ObserveQualityChunk(&undersized, []byte(sse(
		`data: {"type":"response.output_item.done","item":{"id":"rs_1","type":"reasoning","encrypted_content":"`+floorCipher+`"}}`,
		`data: {"type":"response.output_text.delta","delta":"`+strings.Repeat("word ", 40)+`"}`,
		`data: {"type":"response.completed","response":{"id":"resp_1","usage":{"output_tokens":1200,"output_tokens_details":{"reasoning_tokens":1000}}}}`,
	)))
	underSig := undersized.signals()
	if underSig.HasThinking {
		t.Fatalf("256B cipher must not satisfy 1000 reasoning tokens: %#v", underSig)
	}
	if ClassifyQualityHold(underSig, 32) != QualityWithhold {
		t.Fatalf("positive usage did not raise the ciphertext floor: %#v", underSig)
	}
}

func TestObserveQualityChunkEmptyReasoningStubIsNotThinking(t *testing.T) {
	t.Parallel()
	content := strings.Repeat("word ", 40)
	chat := qualityScanState{protocol: qualityProtocolChat}
	ObserveQualityChunk(&chat, []byte(sse(
		": grok2api-reasoning-start",
		`data: {"choices":[{"delta":{"content":"`+content+`"}}]}`,
		`data: {"usage":{"completion_tokens":45,"completion_tokens_details":{"reasoning_tokens":0}}}`,
		"data: [DONE]",
	)))
	chatSig := chat.signals()
	if chatSig.HasThinking {
		t.Fatalf("chat SSE stub must not count as thinking: %#v", chatSig)
	}
	if !chatSig.ReasoningStarted || !chatSig.Terminal || chatSig.ReasoningTokens != 0 {
		t.Fatalf("chat stub signals = %#v", chatSig)
	}
	if ClassifyQualityHold(chatSig, 32) != QualityWithhold {
		t.Fatalf("chat stub + 0 reasoning must withhold, got %s (%#v)", ClassifyQualityHold(chatSig, 32), chatSig)
	}

	mid := qualityScanState{protocol: qualityProtocolChat}
	ObserveQualityChunk(&mid, []byte(sse(
		": grok2api-reasoning-start",
		`data: {"choices":[{"delta":{"content":"`+content+`"}}]}`,
	)))
	midSig := mid.signals()
	if midSig.HasThinking || !midSig.ReasoningStarted || midSig.Terminal {
		t.Fatalf("midstream stub signals = %#v", midSig)
	}
	if ClassifyQualityHold(midSig, 32) != QualityWait {
		t.Fatalf("midstream stub must wait for usage, got %s (%#v)", ClassifyQualityHold(midSig, 32), midSig)
	}

	responses := qualityScanState{protocol: qualityProtocolResponses}
	ObserveQualityChunk(&responses, []byte(sse(
		`data: {"type":"response.output_item.added","item":{"id":"rs_1","type":"reasoning"}}`,
		`data: {"type":"response.output_text.delta","delta":"`+content+`"}`,
		`data: {"type":"response.completed","response":{"id":"resp_1","usage":{"output_tokens":45,"output_tokens_details":{"reasoning_tokens":0}}}}`,
	)))
	respSig := responses.signals()
	if respSig.HasThinking {
		t.Fatalf("empty responses reasoning item must not count as thinking: %#v", respSig)
	}
	if ClassifyQualityHold(respSig, 32) != QualityWithhold {
		t.Fatalf("empty reasoning item + 0 tokens must withhold, got %s (%#v)", ClassifyQualityHold(respSig, 32), respSig)
	}
}

func TestPeekQualityStreamThinkingDeliversRemainder(t *testing.T) {
	t.Parallel()
	body := io.NopCloser(strings.NewReader(sse(
		`data: {"choices":[{"delta":{"thinking_content":"think"}}]}`,
		`data: {"choices":[{"delta":{"content":"answer after think"}}]}`,
		"data: [DONE]",
	)))
	replay, verdict, _, _, err := peekQualityStream(context.Background(), body, qualityProtocolChat, "", QualityRetryRuntime{MinOutputTokens: 32, HoldTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer replay.Close()
	if verdict != QualityDeliver {
		t.Fatalf("verdict=%s", verdict)
	}
	got, _ := io.ReadAll(replay)
	if !strings.Contains(string(got), "answer after think") || !strings.Contains(string(got), "thinking_content") {
		t.Fatalf("replay lost frames: %s", got)
	}
}

func TestPeekQualityStreamWaitsAcrossEventSplits(t *testing.T) {
	text := sse(`data: {"type":"response.output_text.delta","delta":"` + strings.Repeat("a", 32) + `"}`)
	cipher := sse(`data: {"type":"response.output_item.done","item":{"type":"reasoning","encrypted_content":"` + strings.Repeat("A", 2767) + `"}}`)
	firstToken := sse(`data: {"type":"response.output_text.delta","delta":"a"}`)
	reasoning := sse(`data: {"type":"response.reasoning_summary_text.delta","delta":"reasoning"}`)
	completed := sse(`data: {"type":"response.completed","response":{"id":"resp_1"}}`)
	for _, tc := range []struct {
		name, protocol, prefix, tail string
		want                         QualityVerdict
	}{
		{"late reasoning after eight visible tokens", qualityProtocolResponses, text, reasoning + completed, QualityDeliver},
		{"late plaintext after cipher evidence", qualityProtocolResponses, cipher, firstToken + reasoning + completed, QualityDeliver},
		{"cipher and first token", qualityProtocolResponses, cipher, firstToken + completed, QualityDeliver},
		{"reported reasoning in final frame", qualityProtocolResponses, text, sse(`data: {"type":"response.completed","response":{"usage":{"output_tokens":1070,"output_tokens_details":{"reasoning_tokens":1069}}}}`), QualityWithhold},
		{"confirmed missing reasoning", qualityProtocolResponses, text, completed, QualityWithhold},
		{"usage arrives before text", qualityProtocolResponses,
			sse(`data: {"type":"response.in_progress","response":{"usage":{"output_tokens":1070,"output_tokens_details":{"reasoning_tokens":1069}}}}`),
			text + sse(`data: {"type":"response.completed","response":{"usage":{"output_tokens":1070}}}`), QualityWithhold},
		{"separate chat finish and usage", qualityProtocolChat,
			sse(`data: {"choices":[{"delta":{"content":"` + strings.Repeat("abcd", 8) + `"},"finish_reason":"stop"}]}`),
			sse(`data: {"choices":[],"usage":{"completion_tokens":1070,"completion_tokens_details":{"reasoning_tokens":1069}}}`, "data: [DONE]"), QualityWithhold},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				reader, writer := io.Pipe()
				defer reader.Close()
				defer writer.Close()
				cfg := QualityRetryRuntime{MinOutputTokens: 8, HoldTimeout: 30 * time.Second}
				done := make(chan qualityOpenPeekResult, 1)
				go func() {
					replay, verdict, _, _, err := peekQualityStream(t.Context(), reader, tc.protocol, "", cfg)
					done <- qualityOpenPeekResult{replay, verdict, err}
				}()
				if _, err := io.WriteString(writer, tc.prefix); err != nil {
					t.Fatal(err)
				}
				synctest.Wait()
				select {
				case early := <-done:
					if early.replay != nil {
						_ = early.replay.Close()
					}
					t.Fatalf("decided on the first part: %s, %v", early.verdict, early.err)
				default:
				}
				if _, err := io.WriteString(writer, tc.tail); err != nil {
					t.Fatal(err)
				}
				writer.Close()
				result := <-done
				if result.err != nil || result.verdict != tc.want {
					t.Fatalf("split stream verdict = %s, error = %v", result.verdict, result.err)
				}
				defer result.replay.Close()
				wire, err := io.ReadAll(result.replay)
				if err != nil || string(wire) != tc.prefix+tc.tail {
					t.Fatalf("held events changed during replay: %v", err)
				}
				joined, verdict, _, _, err := peekQualityStream(t.Context(), io.NopCloser(strings.NewReader(string(wire))), tc.protocol, "", cfg)
				if joined != nil {
					defer joined.Close()
				}
				if err != nil || verdict != tc.want {
					t.Fatalf("coalesced stream verdict = %s, error = %v", verdict, err)
				}
			})
		})
	}
}

func TestPeekQualityStreamWithholdsNoThinkEnough(t *testing.T) {
	t.Parallel()
	content := strings.Repeat("abcd", 16) // 64 runes → 16 tokens... need 32 tokens = 128 runes
	content = strings.Repeat("abcd", 40)  // 160 runes → 40 tokens
	body := io.NopCloser(strings.NewReader(sse(
		`data: {"choices":[{"delta":{"content":"`+content+`"}}]}`,
		`data: {"usage":{"completion_tokens":40,"completion_tokens_details":{"reasoning_tokens":0}}}`,
		"data: [DONE]",
	)))
	replay, verdict, usage, _, err := peekQualityStream(context.Background(), body, qualityProtocolChat, "", QualityRetryRuntime{MinOutputTokens: 32, HoldTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer replay.Close()
	if verdict != QualityWithhold {
		t.Fatalf("verdict=%s usage=%#v", verdict, usage)
	}
	if usage.ReasoningTokens != 0 || usage.OutputTokens < 32 {
		t.Fatalf("usage=%#v", usage)
	}
}

func TestQualityObservationBeforeUsage(t *testing.T) {
	content := strings.Repeat("private-text", 8)
	body := io.NopCloser(strings.NewReader(sse(`data: {"type":"response.output_text.delta","delta":"` + content + `"}`)))
	replay, verdict, observation, _, err := peekQualityStream(t.Context(), body, qualityProtocolResponses, "", QualityRetryRuntime{MinOutputTokens: 8})
	if err != nil {
		t.Fatal(err)
	}
	defer replay.Close()
	if verdict != QualityWithhold || observation.rule != "missing_reasoning" || observation.signals.UsageReported || observation.hasCompletedText() || observation.OutputTokens != 0 || observation.signals.VisibleTokens < 8 {
		t.Fatalf("unexpected observation: %s %+v", verdict, observation)
	}
}

func TestQualityVisibleFlushMeasuresOutput(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		state := qualityScanState{protocol: qualityProtocolResponses}
		noteVisibleContent(&state, "a")
		time.Sleep(3 * time.Second)
		state.noteAggregateRunes(1)
		if got := state.signals().VisibleFlushMS; got != 0 {
			t.Fatalf("waiting for a repeated snapshot counted as output: %dms", got)
		}
		state.noteAggregateRunes(32)
		if got := state.signals().VisibleFlushMS; got != 3000 {
			t.Fatalf("missing the visible tail supplied by a snapshot: %dms", got)
		}
	})
}

func TestQualityHoldBufferLimitRespectsExhaustionPolicy(t *testing.T) {
	// Complete comment lines keep the stream active without adding evidence.
	padding := ":" + strings.Repeat("x", 4094) + "\n"
	wire := strings.Repeat(padding, qualityHoldMaxBufferBytes/len(padding)+1)
	for _, tc := range []struct {
		policy string
		want   QualityVerdict
	}{
		{qualityRetryFailClosed, QualityWithhold},
		{qualityRetryFailOpen, QualityDeliver},
	} {
		t.Run(tc.policy, func(t *testing.T) {
			cfg := QualityRetryRuntime{OnExhausted: tc.policy}
			replay, got, observation, _, err := peekQualityStream(t.Context(), io.NopCloser(strings.NewReader(wire)), qualityProtocolResponses, "", cfg)
			if replay != nil {
				defer replay.Close()
			}
			if err != nil || got != tc.want || observation.hasCompletedText() {
				t.Fatalf("buffer limit verdict = %s, observation = %+v, error = %v", got, observation, err)
			}
			if got == QualityWithhold && observation.rule != "observation_buffer_limit" {
				t.Fatalf("rule = %q", observation.rule)
			}
			if got == QualityDeliver {
				if n, err := io.Copy(io.Discard, replay); err != nil || n != int64(len(wire)) {
					t.Fatalf("replayed %d bytes, error = %v", n, err)
				}
			}
		})
	}
}

func TestPeekThenDecideQualityRetryBounded(t *testing.T) {
	t.Parallel()
	content := strings.Repeat("abcd", 40)
	fixture := sse(
		`data: {"choices":[{"delta":{"content":"`+content+`"}}]}`,
		`data: {"usage":{"completion_tokens":40,"completion_tokens_details":{"reasoning_tokens":0}}}`,
		"data: [DONE]",
	)
	cfg := QualityRetryRuntime{MinOutputTokens: 32, MaxAttempts: 2, OnExhausted: qualityRetryFailOpen, HoldTimeout: time.Second}

	replay, verdict, usage, _, err := peekQualityStream(context.Background(), io.NopCloser(strings.NewReader(fixture)), qualityProtocolChat, "", cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer replay.Close()
	if verdict != QualityWithhold {
		t.Fatalf("first peek verdict=%s usage=%#v", verdict, usage)
	}
	if got := DecideQualityRetry(verdict, 0, cfg.MaxAttempts, cfg.OnExhausted); got != QualityActionRetry {
		t.Fatalf("first withhold action=%s", got)
	}

	replay2, verdict2, _, _, err := peekQualityStream(context.Background(), io.NopCloser(strings.NewReader(fixture)), qualityProtocolChat, "", cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer replay2.Close()
	if verdict2 != QualityWithhold {
		t.Fatalf("second peek verdict=%s", verdict2)
	}
	action2 := DecideQualityRetry(verdict2, 1, cfg.MaxAttempts, cfg.OnExhausted)
	action2 = BoundQualityRetry(action2, false, cfg.OnExhausted)
	if action2 != QualityActionDeliverLast {
		t.Fatalf("second withhold fail-open action=%s", action2)
	}
	got, _ := io.ReadAll(replay2)
	if !strings.Contains(string(got), content) {
		t.Fatalf("fail-open must still deliver the last body, got %q", got)
	}
}

func TestPeekQualityStreamShortDelivers(t *testing.T) {
	t.Parallel()
	body := io.NopCloser(strings.NewReader(sse(
		`data: {"choices":[{"delta":{"content":"hi"}}]}`,
		"data: [DONE]",
	)))
	replay, verdict, _, _, err := peekQualityStream(context.Background(), body, qualityProtocolChat, "", QualityRetryRuntime{MinOutputTokens: 32})
	if err != nil {
		t.Fatal(err)
	}
	defer replay.Close()
	if verdict != QualityDeliver {
		t.Fatalf("short verdict=%s", verdict)
	}
}

func TestPeekQualityStreamHoldTimeoutInterruptsBlockedReadAndPreservesRemainder(t *testing.T) {
	t.Parallel()
	reader, writer := io.Pipe()
	first := sse(`data: {"choices":[{"delta":{"content":"hi"}}]}`)
	second := sse(`data: {"choices":[{"delta":{"content":" after timeout"}}]}`, "data: [DONE]")
	writeErr := make(chan error, 1)
	continueWrite := make(chan struct{})
	go func() {
		if _, err := io.WriteString(writer, first); err != nil {
			writeErr <- err
			return
		}
		select {
		case <-continueWrite:
		case <-time.After(500 * time.Millisecond):
		}
		if _, err := io.WriteString(writer, second); err != nil {
			writeErr <- err
			return
		}
		writeErr <- writer.Close()
	}()

	started := time.Now()
	replay, verdict, _, _, err := peekQualityStream(context.Background(), reader, qualityProtocolChat, "", QualityRetryRuntime{
		MinOutputTokens: 32,
		HoldTimeout:     30 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer replay.Close()
	close(continueWrite)
	if elapsed := time.Since(started); elapsed < 20*time.Millisecond || elapsed > 200*time.Millisecond {
		t.Fatalf("peek returned after %s, want the 30ms hold timeout", elapsed)
	}
	if verdict != QualityDeliver {
		t.Fatalf("short timed-out response verdict = %s", verdict)
	}
	body, err := io.ReadAll(replay)
	if err != nil {
		t.Fatal(err)
	}
	if err := <-writeErr; err != nil {
		t.Fatal(err)
	}
	if got := string(body); !strings.Contains(got, "hi") || !strings.Contains(got, "after timeout") {
		t.Fatalf("replay lost streamed bytes: %q", got)
	}
}

func TestPeekQualityStreamEarlySwitchOnlyForPlainText(t *testing.T) {
	content := strings.Repeat("abcd", 40)
	first := sse(`data: {"type":"response.output_text.delta","delta":"` + content + `"}`)
	dump := sse(
		`data: {"type":"response.output_text.delta","delta":"`+strings.Repeat("z", 2000)+`"}`,
		`data: {"type":"response.completed","response":{"usage":{"output_tokens":500,"output_tokens_details":{"reasoning_tokens":0}}}}`,
	)
	chatFirst := sse(`data: {"choices":[{"delta":{"content":"` + content + `"}}]}`)
	chatDump := sse(
		`data: {"choices":[{"delta":{"content":"`+strings.Repeat("z", 2000)+`"}}]}`,
		"data: [DONE]",
	)
	reasoning := sse(
		`data: {"type":"response.reasoning_summary_text.delta","delta":"reviewed"}`,
		`data: {"type":"response.output_text.delta","delta":"answer"}`,
		`data: {"type":"response.completed","response":{"usage":{"output_tokens":40,"output_tokens_details":{"reasoning_tokens":12}}}}`,
	)
	toolStart := sse(`data: {"type":"response.function_call_arguments.delta","delta":"{\"path\":\"README.md\""}`)
	toolTail := sse(
		`data: {"type":"response.function_call_arguments.delta","delta":"`+strings.Repeat("x", 2000)+`"}`,
		`data: {"type":"response.output_item.done","item":{"type":"function_call","id":"fc_1","name":"read_file","arguments":"{}","status":"completed"}}`,
		`data: {"type":"response.completed","response":{"usage":{"output_tokens":385,"output_tokens_details":{"reasoning_tokens":0}}}}`,
	)
	toolReasoning := sse(
		`data: {"type":"response.reasoning_summary_text.delta","delta":"reviewed"}`,
		`data: {"type":"response.output_item.done","item":{"type":"function_call","id":"fc_1","name":"read_file","arguments":"{}","status":"completed"}}`,
		`data: {"type":"response.completed","response":{"usage":{"output_tokens":40,"output_tokens_details":{"reasoning_tokens":12}}}}`,
	)
	toolUsage := sse(
		`data: {"type":"response.output_item.done","item":{"type":"function_call","id":"fc_1","name":"read_file","arguments":"{}","status":"completed"}}`,
		`data: {"type":"response.completed","response":{"usage":{"output_tokens":40,"output_tokens_details":{"reasoning_tokens":12}}}}`,
	)
	chatTool := sse(`data: {"choices":[{"delta":{"tool_calls":[{"function":{"name":"read_file"}}]}}]}`)
	chatReasoning := sse(`data: {"choices":[{"delta":{"reasoning_content":"reviewed"}}]}`)
	messageText := sse(`data: {"type":"content_block_delta","delta":{"type":"text_delta","text":"` + content + `"}}`)
	messageTool := sse(`data: {"type":"content_block_start","content_block":{"type":"tool_use","id":"tc_1","name":"read_file"}}`)
	messageReasoning := sse(`data: {"type":"content_block_delta","delta":{"type":"thinking_delta","thinking":"reviewed"}}`)
	cfg := QualityRetryRuntime{MinOutputTokens: 8, HoldTimeout: 30 * time.Second}
	late := qualityDegradedSwitchGrace + time.Second
	for _, tc := range []struct {
		name     string
		protocol string
		effort   string
		prefix   string
		middle   string
		wait     time.Duration
		tail     string
		want     QualityVerdict
		rule     string
		timeout  time.Duration
	}{
		{name: "responses dump switches at grace", protocol: qualityProtocolResponses, effort: "high", prefix: first, wait: late, tail: dump, want: QualityWithhold, rule: "observation_timeout", timeout: qualityDegradedSwitchGrace},
		{name: "chat dump switches at grace", protocol: qualityProtocolChat, effort: "high", prefix: chatFirst, wait: late, tail: chatDump, want: QualityWithhold, rule: "observation_timeout", timeout: qualityDegradedSwitchGrace},
		{name: "reasoning inside grace stays", protocol: qualityProtocolResponses, effort: "high", prefix: first, wait: qualityDegradedSwitchGrace / 2, tail: reasoning, want: QualityDeliver, rule: "reasoning_delta"},
		{name: "xhigh tool waits for explicit zero", protocol: qualityProtocolResponses, effort: "xhigh", prefix: toolStart, wait: late, tail: toolTail, want: QualityWithhold, rule: qualityZeroReasoningToolRule},
		{name: "xhigh tool reasoning inside grace stays", protocol: qualityProtocolResponses, effort: "xhigh", prefix: toolStart, wait: qualityDegradedSwitchGrace / 2, tail: toolReasoning, want: QualityDeliver, rule: "tool_call"},
		{name: "high tool waits for final usage", protocol: qualityProtocolResponses, effort: "high", prefix: toolStart, wait: late, tail: toolUsage, want: QualityDeliver, rule: "tool_call"},
		{name: "xhigh tool waits for late reasoning", protocol: qualityProtocolResponses, effort: "xhigh", prefix: toolStart, wait: late, tail: toolReasoning, want: QualityDeliver, rule: "tool_call"},
		{name: "tool cancels running text timer", protocol: qualityProtocolResponses, effort: "xhigh", prefix: first, middle: toolStart, wait: late, tail: toolReasoning, want: QualityDeliver, rule: "reasoning_delta"},
		{name: "chat tool cancels running text timer", protocol: qualityProtocolChat, effort: "high", prefix: chatFirst, middle: chatTool, wait: late, tail: chatReasoning, want: QualityDeliver, rule: "reasoning_delta"},
		{name: "messages tool cancels running text timer", protocol: qualityProtocolAnthropic, effort: "high", prefix: messageText, middle: messageTool, wait: late, tail: messageReasoning, want: QualityDeliver, rule: "reasoning_delta"},
		{name: "stalled tool still hits hold deadline", protocol: qualityProtocolResponses, effort: "xhigh", prefix: toolStart, wait: cfg.HoldTimeout + time.Second, tail: toolTail, want: QualityWithhold, rule: "observation_timeout", timeout: cfg.HoldTimeout},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				reader, writer := io.Pipe()
				writeErr := make(chan error, 1)
				go func() {
					if _, err := io.WriteString(writer, tc.prefix); err != nil {
						writeErr <- err
						return
					}
					delay := tc.wait
					if tc.middle != "" {
						time.Sleep(qualityDegradedSwitchGrace / 2)
						delay -= qualityDegradedSwitchGrace / 2
						if _, err := io.WriteString(writer, tc.middle); err != nil {
							writeErr <- err
							return
						}
					}
					time.Sleep(delay)
					_, err := io.WriteString(writer, tc.tail)
					if err == nil {
						err = writer.Close()
					}
					writeErr <- err
				}()
				started := time.Now()
				replay, verdict, observation, _, err := peekQualityStream(t.Context(), reader, tc.protocol, tc.effort, cfg)
				elapsed := time.Since(started)
				if replay != nil {
					_ = replay.Close()
				}
				if writeErr := <-writeErr; writeErr != nil && verdict == QualityDeliver {
					t.Fatal(writeErr)
				}
				if err != nil || verdict != tc.want || observation.rule != tc.rule {
					t.Fatalf("verdict=%s rule=%s elapsed=%s err=%v", verdict, observation.rule, elapsed, err)
				}
				limit := tc.wait
				if tc.timeout != 0 {
					limit = tc.timeout
				}
				if elapsed != limit {
					t.Fatalf("decided after %s, want %s", elapsed, limit)
				}
			})
		})
	}
}

func TestPeekQualityStreamHoldTimeoutWithholdsUnconfirmedTextAndPreservesRemainder(t *testing.T) {
	t.Parallel()
	reader, writer := io.Pipe()
	content := strings.Repeat("abcd", 40)
	first := sse(
		`data: {"type":"response.output_item.added","item":{"id":"rs_1","type":"reasoning"}}`,
		`data: {"type":"response.output_text.delta","delta":"`+content+`"}`,
	)
	second := sse(
		`data: {"type":"response.output_item.done","item":{"id":"rs_1","type":"reasoning","encrypted_content":"late-proof"}}`,
		`data: {"type":"response.completed","response":{"id":"resp_1","usage":{"output_tokens":40,"output_tokens_details":{"reasoning_tokens":20}}}}`,
	)
	writeErr := make(chan error, 1)
	continueWrite := make(chan struct{})
	go func() {
		if _, err := io.WriteString(writer, first); err != nil {
			writeErr <- err
			return
		}
		select {
		case <-continueWrite:
		case <-time.After(500 * time.Millisecond):
		}
		if _, err := io.WriteString(writer, second); err != nil {
			writeErr <- err
			return
		}
		writeErr <- writer.Close()
	}()

	started := time.Now()
	replay, verdict, observation, _, err := peekQualityStream(context.Background(), reader, qualityProtocolResponses, "", QualityRetryRuntime{
		MinOutputTokens: 8,
		HoldTimeout:     30 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer replay.Close()
	if elapsed := time.Since(started); elapsed < 20*time.Millisecond || elapsed > 200*time.Millisecond {
		t.Fatalf("peek returned after %s, want the 30ms hold timeout", elapsed)
	}
	if verdict != QualityWithhold || observation.rule != "observation_timeout" || observation.hasCompletedText() {
		t.Fatalf("hold timeout verdict = %s, observation = %+v", verdict, observation)
	}
	close(continueWrite)
	body, err := io.ReadAll(replay)
	if err != nil {
		t.Fatal(err)
	}
	if err := <-writeErr; err != nil {
		t.Fatal(err)
	}
	if got := string(body); !strings.Contains(got, content) || !strings.Contains(got, `"encrypted_content":"late-proof"`) {
		t.Fatalf("replay lost late reasoning evidence: %q", got)
	}
}

func TestPeekQualityStreamHoldTimeoutEmptyDoesNotFailOpen(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancelCause(context.Background())
	reader, writer := io.Pipe()
	defer writer.Close()
	done := make(chan struct{})
	var verdict QualityVerdict
	var peekErr error
	go func() {
		defer close(done)
		_, verdict, _, _, peekErr = peekQualityStream(ctx, reader, qualityProtocolChat, "", QualityRetryRuntime{
			MinOutputTokens: 32,
			HoldTimeout:     20 * time.Millisecond,
		})
	}()
	select {
	case <-done:
		t.Fatal("empty hold timeout must keep reading, not fail-open")
	case <-time.After(50 * time.Millisecond):
	}
	cancel(neterrorpkg.ErrUpstreamStreamIdleTimeout)
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("peekQualityStream did not return after idle cancel")
	}
	if !neterrorpkg.IsUpstreamStreamIdleTimeout(peekErr) {
		t.Fatalf("peekErr = %v, want idle timeout", peekErr)
	}
	if verdict != QualityWait {
		t.Fatalf("verdict=%s, want wait so the loop does not fail-open", verdict)
	}
}

func TestPeekQualityStreamHoldTimeoutStubOnlyDoesNotFailOpen(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancelCause(context.Background())
	reader, writer := io.Pipe()
	defer writer.Close()
	writeDone := make(chan error, 1)
	go func() {
		_, err := io.WriteString(writer, sse(": grok2api-reasoning-start"))
		writeDone <- err
	}()
	done := make(chan struct{})
	var verdict QualityVerdict
	var peekErr error
	go func() {
		defer close(done)
		_, verdict, _, _, peekErr = peekQualityStream(ctx, reader, qualityProtocolChat, "", QualityRetryRuntime{
			MinOutputTokens: 8,
			HoldTimeout:     20 * time.Millisecond,
		})
	}()
	if err := <-writeDone; err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
		t.Fatal("stub-only hold timeout must keep reading, not release an empty stream")
	case <-time.After(50 * time.Millisecond):
	}
	cancel(neterrorpkg.ErrUpstreamStreamIdleTimeout)
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("peekQualityStream did not return after stub-only idle cancel")
	}
	if !neterrorpkg.IsUpstreamStreamIdleTimeout(peekErr) {
		t.Fatalf("peekErr = %v, want idle timeout", peekErr)
	}
	if verdict != QualityWait {
		t.Fatalf("verdict=%s, want wait so the loop retries as transport", verdict)
	}
}

type qualityOpenPeekResult struct {
	replay  io.ReadCloser
	verdict QualityVerdict
	err     error
}

func peekOpenQualityStreamForTest(t *testing.T, protocol, stream string) qualityOpenPeekResult {
	t.Helper()
	reader, writer := io.Pipe()
	done := make(chan qualityOpenPeekResult, 1)
	go func() {
		replay, verdict, _, _, err := peekQualityStream(
			context.Background(), reader, protocol, "",
			QualityRetryRuntime{MinOutputTokens: 32, HoldTimeout: 2 * time.Second},
		)
		done <- qualityOpenPeekResult{replay: replay, verdict: verdict, err: err}
	}()
	if _, err := io.WriteString(writer, stream); err != nil {
		_ = writer.Close()
		t.Fatal(err)
	}
	select {
	case result := <-done:
		_ = writer.Close()
		return result
	case <-time.After(500 * time.Millisecond):
		_ = writer.CloseWithError(errors.New("test terminal stream timeout"))
		result := <-done
		if result.replay != nil {
			_ = result.replay.Close()
		}
		t.Fatal("terminal stream waited for hold/idle instead of finishing while the connection remained open")
		return qualityOpenPeekResult{}
	}
}

func TestPeekQualityStreamEmptyCompletedRetriesWithoutIdle(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name     string
		protocol string
		stream   string
	}{
		{
			name:     "responses completed",
			protocol: qualityProtocolResponses,
			stream: sse(
				`data: {"type":"response.completed","response":{"id":"resp_1","usage":{"output_tokens":0}}}`,
			),
		},
		{
			name:     "responses completed with empty text node",
			protocol: qualityProtocolResponses,
			stream: sse(
				`data: {"type":"response.completed","response":{"id":"resp_1","output":[{"type":"message","content":[{"type":"output_text","text":""}]}],"usage":{"output_tokens":0}}}`,
			),
		},
		{name: "chat done", protocol: qualityProtocolChat, stream: sse("data: [DONE]")},
		{
			name:     "chat finish reason",
			protocol: qualityProtocolChat,
			stream:   sse(`data: {"choices":[{"delta":{},"finish_reason":"stop"}]}`),
		},
		{name: "anthropic message stop", protocol: qualityProtocolAnthropic, stream: sse(`data: {"type":"message_stop"}`)},
	} {
		t.Run(test.name, func(t *testing.T) {
			result := peekOpenQualityStreamForTest(t, test.protocol, test.stream)
			if result.replay != nil {
				defer result.replay.Close()
			}
			if !errors.Is(result.err, errQualityEmptyStream) {
				t.Fatalf("peek error = %v, want empty stream", result.err)
			}
			if result.verdict != QualityWait {
				t.Fatalf("verdict = %s, want wait so the attempt loop retries as transport", result.verdict)
			}
		})
	}
}

func TestPeekQualityStreamTerminalSemanticOutputIsNotEmpty(t *testing.T) {
	t.Parallel()
	longText := strings.Repeat("word ", 40)
	shortText := strings.Repeat("a", 80)
	for _, test := range []struct {
		name        string
		protocol    string
		stream      string
		wantVerdict QualityVerdict
	}{
		{
			name:     "responses aggregate function call",
			protocol: qualityProtocolResponses,
			stream: sse(
				`data: {"type":"response.completed","response":{"id":"resp_1","output":[{"type":"function_call","call_id":"call_1","name":"read_file","arguments":"{}"}]}}`,
			),
			wantVerdict: QualityDeliver,
		},
		{
			name:     "responses streamed function call",
			protocol: qualityProtocolResponses,
			stream: sse(
				`data: {"type":"response.output_item.added","item":{"type":"function_call","call_id":"call_1","name":"read_file","arguments":""}}`,
				`data: {"type":"response.completed","response":{"id":"resp_1","output":[]}}`,
			),
			wantVerdict: QualityDeliver,
		},
		{
			name:     "responses aggregate function call with billed arguments",
			protocol: qualityProtocolResponses,
			stream: sse(
				`data: {"type":"response.completed","response":{"output":[{"type":"function_call","call_id":"call_1","name":"get_time","arguments":"{}"}],"usage":{"output_tokens":38}}}`,
			),
			wantVerdict: QualityDeliver,
		},
		{
			name:     "tool arguments done before aggregate usage",
			protocol: qualityProtocolResponses,
			stream: sse(
				`data: {"type":"response.function_call_arguments.done","item_id":"fc_1","arguments":"{}"}`,
				`data: {"type":"response.completed","response":{"output":[],"usage":{"output_tokens":38}}}`,
			),
			wantVerdict: QualityDeliver,
		},
		{
			name:     "tool and visible message must still pass the text check",
			protocol: qualityProtocolResponses,
			stream: sse(
				`data: {"type":"response.output_text.done","text":"`+longText+`"}`,
				`data: {"type":"response.completed","response":{"output":[{"type":"custom_tool_call","call_id":"call_1","name":"clock","input":"now"}],"usage":{"output_tokens":100}}}`,
			),
			wantVerdict: QualityWithhold,
		},
		{
			name:     "pending tool stub with usage",
			protocol: qualityProtocolResponses,
			stream: sse(
				`data: {"type":"response.output_item.added","item":{"id":"fc_1","type":"function_call","status":"in_progress"}}`,
				`data: {"type":"response.completed","response":{"output":[],"usage":{"output_tokens":38}}}`,
			),
			wantVerdict: QualityWithhold,
		},
		{
			name:     "chat tool call",
			protocol: qualityProtocolChat,
			stream: sse(
				`data: {"choices":[{"delta":{"tool_calls":[{"id":"call_1","type":"function","function":{"name":"read_file","arguments":"{}"}}]},"finish_reason":"tool_calls"}],"usage":{"completion_tokens":38}}`,
			),
			wantVerdict: QualityDeliver,
		},
		{
			name:     "anthropic tool use",
			protocol: qualityProtocolAnthropic,
			stream: sse(
				`data: {"type":"content_block_start","content_block":{"type":"tool_use","id":"tool_1","name":"read_file","input":{}}}`,
				`data: {"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":38}}`,
				`data: {"type":"message_stop"}`,
			),
			wantVerdict: QualityDeliver,
		},
		{
			name:     "responses aggregate long text",
			protocol: qualityProtocolResponses,
			stream: sse(
				`data: {"type":"response.completed","response":{"id":"resp_1","output":[{"type":"message","content":[{"type":"output_text","text":"` + longText + `"}]}]}}`,
			),
			wantVerdict: QualityWithhold,
		},
		{
			name:     "responses aggregate does not double count deltas",
			protocol: qualityProtocolResponses,
			stream: sse(
				`data: {"type":"response.output_text.delta","delta":"`+shortText+`"}`,
				`data: {"type":"response.completed","response":{"id":"resp_1","output":[{"type":"message","content":[{"type":"output_text","text":"`+shortText+`"}]}]}}`,
			),
			wantVerdict: QualityDeliver,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			result := peekOpenQualityStreamForTest(t, test.protocol, test.stream)
			if result.replay != nil {
				defer result.replay.Close()
			}
			if result.err != nil {
				t.Fatalf("peek error = %v, want semantic output", result.err)
			}
			if result.verdict != test.wantVerdict {
				t.Fatalf("verdict = %s, want %s", result.verdict, test.wantVerdict)
			}
		})
	}
}

func TestPeekQualityStreamEmptyEOFRequestsAnotherAccount(t *testing.T) {
	t.Parallel()
	replay, verdict, _, _, err := peekQualityStream(
		context.Background(),
		io.NopCloser(strings.NewReader("")),
		qualityProtocolResponses, "",
		QualityRetryRuntime{MinOutputTokens: 32, HoldTimeout: time.Second},
	)
	if replay != nil {
		defer replay.Close()
	}
	if !errors.Is(err, errQualityEmptyStream) {
		t.Fatalf("peek error = %v, want empty stream", err)
	}
	if verdict != QualityWait {
		t.Fatalf("verdict = %s, want wait", verdict)
	}
}

func TestPeekQualityStreamProcessesUnterminatedFinalEvent(t *testing.T) {
	t.Parallel()
	body := io.NopCloser(strings.NewReader(`data: {"type":"response.output_text.delta","delta":"ok"}`))
	replay, verdict, _, _, err := peekQualityStream(
		context.Background(), body, qualityProtocolResponses, "",
		QualityRetryRuntime{MinOutputTokens: 32, HoldTimeout: time.Second},
	)
	if err != nil {
		t.Fatal(err)
	}
	defer replay.Close()
	if verdict != QualityDeliver {
		t.Fatalf("verdict = %s, want deliver for a real short response", verdict)
	}
}

func TestQualityHoldReportedShortResponsesText(t *testing.T) {
	t.Parallel()
	const (
		xhigh     = modeldomain.ReasoningEffortXHigh
		textDelta = `data: {"type":"response.output_text.delta","delta":"甲乙丙丁戊己庚辛壬癸子丑寅卯辰巳"}`
		tool      = `data: {"type":"response.output_item.done","item":{"type":"function_call","id":"fc_1","name":"lookup","arguments":"{}","status":"completed"}}`
		usage16   = `"usage":{"output_tokens":16,"output_tokens_details":{"reasoning_tokens":0}}`
	)
	completion := func(fields string) string {
		return `data: {"type":"response.completed","response":{` + fields + `}}`
	}
	tests := []struct {
		name, effort, prefix, terminal string
		min                            int64
		want                           QualityVerdict
		rule                           string
	}{
		{"xhigh explicit zero", xhigh, textDelta, completion(usage16), 8, QualityWithhold, "missing_reasoning"},
		{"configured threshold inclusive", xhigh, textDelta, completion(usage16), 16, QualityWithhold, "missing_reasoning"},
		{"reported below the regular floor", xhigh, textDelta, completion(usage16), 17, QualityWithhold, qualityShortTextRule},
		{"seven reported tokens", xhigh, textDelta, completion(`"usage":{"output_tokens":7,"output_tokens_details":{"reasoning_tokens":0}}`), 8, QualityWithhold, qualityShortTextRule},
		{"top-level final usage", "high", textDelta, `data: {"type":"response.completed","response":{"id":"r"},"usage":{"input_tokens":53870,"input_tokens_details":{"cached_tokens":53824},"output_tokens":7,"output_tokens_details":{"reasoning_tokens":0}}}`, 8, QualityWithhold, qualityShortTextRule},
		{"explicit alternate final count", "low", textDelta, completion(`"usage":{"outputTokens":7,"completion_tokens_details":{"reasoning_tokens":0}}`), 8, QualityWithhold, qualityShortTextRule},
		{"both envelopes preserve positive reasoning", "high", textDelta, `data: {"type":"response.completed","response":{"usage":{"output_tokens":7,"output_tokens_details":{"reasoning_tokens":2}}},"usage":{"output_tokens":7,"output_tokens_details":{"reasoning_tokens":0}}}`, 8, QualityDeliver, "short_output"},
		{"top-level missing reasoning", "high", textDelta, `data: {"type":"response.completed","usage":{"output_tokens":7}}`, 8, QualityDeliver, "short_output"},
		{"high effort", "high", textDelta, completion(usage16), 8, QualityWithhold, "missing_reasoning"},
		{"effort unspecified", "", textDelta, completion(usage16), 8, QualityDeliver, "short_output"},
		{"missing details", xhigh, textDelta, completion(`"usage":{"output_tokens":16}`), 8, QualityDeliver, "short_output"},
		{"unknown reasoning", xhigh, textDelta, completion(`"usage":{"output_tokens":16,"output_tokens_details":{"reasoning_tokens":null}}`), 8, QualityDeliver, "short_output"},
		{"positive reasoning count", xhigh, textDelta, completion(`"usage":{"output_tokens":16,"output_tokens_details":{"reasoning_tokens":12}}`), 8, QualityDeliver, "short_output"},
		{"zero only on created", xhigh, sse(`data: {"type":"response.created","response":{`+usage16+`}}`, textDelta), completion(`"usage":{"output_tokens":16}`), 8, QualityDeliver, "short_output"},
		{"incomplete response", xhigh, textDelta, `data: {"type":"response.incomplete","response":{` + usage16 + `}}`, 8, QualityDeliver, "short_output"},
		{"real reasoning delta", xhigh, sse(textDelta, `data: {"type":"response.reasoning_text.delta","delta":"observed thinking"}`), completion(usage16), 8, QualityDeliver, "reasoning_delta"},
		{"small encrypted stub", xhigh, sse(`data: {"type":"response.output_item.added","item":{"type":"reasoning","id":"r","summary":[],"encrypted_content":"stub"}}`, textDelta), completion(usage16), 8, QualityWithhold, "missing_reasoning"},
		{"completed tool only", xhigh, tool, completion(usage16), 8, QualityWithhold, qualityZeroReasoningToolRule},
		{"tool plus short text", xhigh, sse(tool, textDelta), completion(usage16), 8, QualityWithhold, qualityZeroReasoningToolRule},
		{"tool below configured minimum", xhigh, tool, completion(usage16), 17, QualityDeliver, "tool_call"},
		{"tool with missing reasoning", xhigh, tool, completion(`"usage":{"output_tokens":43}`), 8, QualityDeliver, "tool_call"},
		{"tool with null reasoning", xhigh, tool, completion(`"usage":{"output_tokens":43,"output_tokens_details":{"reasoning_tokens":null}}`), 8, QualityDeliver, "tool_call"},
		{"tool with reasoning delta", xhigh, sse(`data: {"type":"response.reasoning_text.delta","delta":"plan"}`, tool), completion(usage16), 8, QualityDeliver, "tool_call"},
		{"tool with terminal summary", xhigh, tool, completion(usage16 + `,"output":[{"type":"reasoning","summary":[{"type":"summary_text","text":"plan"}]}]`), 8, QualityDeliver, "tool_call"},
		{"tool with encrypted reasoning", xhigh, tool, completion(usage16 + `,"output":[{"type":"reasoning","encrypted_content":"` + strings.Repeat("e", 256) + `"}]`), 8, QualityDeliver, "tool_call"},
		{"tool with alternate thinking usage", xhigh, tool, completion(`"usage":{"output_tokens":43,"output_tokens_details":{"reasoning_tokens":0,"thinking_tokens":12}}`), 8, QualityDeliver, "tool_call"},
		{"tool with hosted usage", xhigh, tool, completion(`"usage":{"output_tokens":43,"num_server_side_tools_used":1,"output_tokens_details":{"reasoning_tokens":0}}`), 8, QualityDeliver, "tool_call"},
		{"mixed client and hosted outputs", xhigh, tool, completion(usage16 + `,"output":[{"type":"web_search_call","id":"ws"}]`), 8, QualityDeliver, "tool_call"},
		{"custom arguments in chunks", xhigh, sse(`data: {"type":"response.custom_tool_call_input.delta","delta":"argument"}`, `data: {"type":"response.custom_tool_call_input.done","item_id":"c1","input":"argument"}`), completion(usage16), 8, QualityWithhold, qualityZeroReasoningToolRule},
		{"argument deltas then complete tool", xhigh, sse(`data: {"type":"response.function_call_arguments.delta","delta":"{}"}`, tool), completion(usage16), 8, QualityWithhold, qualityZeroReasoningToolRule},
		{"positive reasoning on tool", xhigh, tool, completion(`"usage":{"output_tokens":43,"output_tokens_details":{"reasoning_tokens":12}}`), 8, QualityDeliver, "tool_call"},
		{"tool with only a start marker", xhigh, sse(qualityReasoningSSEComment, tool), completion(usage16), 8, QualityWithhold, qualityZeroReasoningToolRule},
		{"tool announced without completion", xhigh, `data: {"type":"response.output_item.added","item":{"type":"function_call","call_id":"call_1","name":"read_file","arguments":""}}`, completion(usage16), 8, QualityDeliver, "tool_call"},
		{"explicit zero on created only for tool", xhigh, sse(`data: {"type":"response.created","response":{`+usage16+`}}`, tool), completion(`"usage":{"output_tokens":43}`), 8, QualityDeliver, "tool_call"},
		{"pending tool arguments", xhigh, sse(`data: {"type":"response.function_call_arguments.delta","delta":"args"}`, textDelta), completion(usage16), 8, QualityDeliver, "short_output"},
		{"short refusal", xhigh, `data: {"type":"response.refusal.delta","delta":"cannot comply"}`, completion(usage16), 8, QualityDeliver, "short_output"},
		{"terminal summary", xhigh, textDelta, completion(usage16 + `,"output":[{"type":"reasoning","summary":[{"type":"summary_text","text":"thought"}]}]`), 8, QualityDeliver, "reasoning_text"},
		{"hosted tool usage", xhigh, textDelta, completion(`"usage":{"output_tokens":16,"num_server_side_tools_used":1,"output_tokens_details":{"reasoning_tokens":0}}`), 8, QualityDeliver, "short_output"},
		{"reported audio", xhigh, textDelta, completion(`"usage":{"output_tokens":16,"output_tokens_details":{"audio_tokens":12,"reasoning_tokens":0}}`), 8, QualityDeliver, "short_output"},
		{"alternate thinking count", xhigh, textDelta, completion(`"usage":{"output_tokens":16,"output_tokens_details":{"thinking_tokens":12,"reasoning_tokens":0}}`), 8, QualityDeliver, "short_output"},
		{"legacy completion reasoning count", "low", textDelta, completion(`"usage":{"output_tokens":1070,"completion_tokens_details":{"reasoning_tokens":1069}}`), 8, QualityWithhold, qualityUsageOnlyRule},
		{"five-token text", xhigh, `data: {"type":"response.output_text.done","text":"好的"}`, completion(`"usage":{"output_tokens":5,"output_tokens_details":{"reasoning_tokens":0}}`), 8, QualityWithhold, qualityShortTextRule},
		{"whitespace-only text", xhigh, `data: {"type":"response.output_text.delta","delta":" \t\n"}`, completion(usage16 + `,"output":[{"type":"message","content":[{"type":"output_text","text":"  "}]}]`), 8, QualityWithhold, qualityEmptyOutputRule},
		{"whitespace-only reasoning summary", xhigh, "", completion(usage16 + `,"output":[{"type":"reasoning","summary":[{"type":"summary_text","text":"   "}]}]`), 8, QualityWithhold, qualityEmptyOutputRule},
		{"snapshot-only refusal", xhigh, `data: {"type":"response.refusal.done","refusal":"No"}`, completion(usage16), 8, QualityDeliver, "short_output"},
		{"content part with single character", "low", `data: {"type":"response.content_part.done","part":{"type":"output_text","text":"好"}}`, completion(`"usage":{"output_tokens":1070,"output_tokens_details":{"reasoning_tokens":1069}}`), 8, QualityWithhold, qualityUsageOnlyRule},
		{"streamed audio with usage", xhigh, `data: {"type":"response.output_audio.delta","delta":"YQ=="}`, completion(usage16), 8, QualityDeliver, "semantic_output"},
		{"upstream failure with usage", xhigh, "", `data: {"type":"response.failed","response":{"output":[],"error":{"message":"quota exhausted"},"usage":{"output_tokens":5}}}`, 8, QualityDeliver, "semantic_output"},
		{"aggregate text only", xhigh, "", completion(usage16 + `,"output":[{"type":"message","content":[{"type":"output_text","text":"好的"}]}]`), 8, QualityWithhold, "missing_reasoning"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			wire := sse(test.prefix, test.terminal)
			replay, verdict, observation, _, err := peekQualityStream(t.Context(), io.NopCloser(strings.NewReader(wire)), qualityProtocolResponses, test.effort, QualityRetryRuntime{MinOutputTokens: test.min})
			if err != nil {
				t.Fatal(err)
			}
			defer replay.Close()
			if verdict != test.want || observation.rule != test.rule {
				t.Fatalf("verdict %s, observation %+v; want %s with rule %s", verdict, observation, test.want, test.rule)
			}
		})
	}
}

func TestLateShortResponsesText(t *testing.T) {
	t.Parallel()
	const text = `data: {"type":"response.output_text.delta","delta":"OK"}`
	const usage = `"usage":{"output_tokens":7,"output_tokens_details":{"reasoning_tokens":0}}`
	complete := func(fields string) string {
		return `data: {"type":"response.completed","response":{` + fields + `}}`
	}
	check := func(t *testing.T, effort, modelDefault, wire string, headerDelay time.Duration, floor int64, want QualityVerdict) {
		t.Helper()
		scan := qualityScanState{protocol: qualityProtocolResponses, reasoningEffort: effort, defaultReasoningEffort: modelDefault}
		replay, verdict, observation, _, err := scan.peekQualityStream(t.Context(), io.NopCloser(strings.NewReader(wire)), QualityRetryRuntime{LateTextMinOutputTokens: floor}, time.Now().Add(-headerDelay))
		if err != nil {
			t.Fatal(err)
		}
		defer replay.Close()
		if verdict != want {
			t.Fatalf("verdict = %s, rule = %s, want %s", verdict, observation.rule, want)
		}
		wantRule := qualityLateShortTextRule
		if headerDelay < defaultQualityHoldTimeout {
			wantRule = qualityShortTextRule
		}
		if want == QualityWithhold && (observation.rule != wantRule || observation.hasTextForPenalty()) {
			t.Fatalf("unexpected account penalty or rule: %+v", observation)
		}
	}
	const late = 32*time.Second + 200*time.Millisecond
	wire := sse(text, complete(usage))
	for _, effort := range []string{"minimal", "low", "medium", "high", "xhigh", "max", "fixed"} {
		t.Run(effort, func(t *testing.T) { check(t, effort, "", wire, late, 0, QualityWithhold) })
	}
	for _, tc := range []struct {
		name, effort, modelDefault string
		want                       QualityVerdict
	}{
		{"catalog default", "", "low", QualityWithhold},
		{"automatic with default", "auto", "medium", QualityWithhold},
		{"fixed by provider", "", "fixed", QualityWithhold},
		{"explicit none overrides default", "none", "high", QualityDeliver},
		{"default is none", "auto", "none", QualityDeliver},
		{"undeclared default", "", "", QualityDeliver},
		{"automatic without default", "auto", "", QualityDeliver},
	} {
		t.Run(tc.name, func(t *testing.T) { check(t, tc.effort, tc.modelDefault, wire, late, 0, tc.want) })
	}
	for _, tc := range []struct {
		name, prefix, terminal string
		delay                  time.Duration
		floor                  int64
		want                   QualityVerdict
	}{
		{"early first text", text, complete(usage), time.Second, 0, QualityWithhold},
		{"configured floor inclusive", text, complete(usage), late, 7, QualityWithhold},
		{"configured floor above count", text, complete(usage), late, 8, QualityDeliver},
		{"below default floor", text, complete(`"usage":{"output_tokens":3,"output_tokens_details":{"reasoning_tokens":0}}`), late, 0, QualityDeliver},
		{"missing reasoning count", text, complete(`"usage":{"output_tokens":7}`), late, 0, QualityDeliver},
		{"null reasoning count", text, complete(`"usage":{"output_tokens":7,"output_tokens_details":{"reasoning_tokens":null}}`), late, 0, QualityDeliver},
		{"real encrypted reasoning", text, complete(usage + `,"output":[{"type":"reasoning","encrypted_content":"` + strings.Repeat("e", 256) + `"}]`), late, 0, QualityDeliver},
		{"reported reasoning", text, complete(`"usage":{"output_tokens":7,"output_tokens_details":{"reasoning_tokens":3}}`), late, 0, QualityDeliver},
		{"refusal", `data: {"type":"response.refusal.done","refusal":"No"}`, complete(usage), late, 0, QualityDeliver},
		{"mixed tool and text", text, complete(usage + `,"output":[{"type":"function_call","name":"lookup","arguments":"{}","status":"completed"}]`), late, 0, QualityDeliver},
		{"incomplete", text, `data: {"type":"response.incomplete","response":{` + usage + `}}`, late, 0, QualityDeliver},
		{"completed snapshot only", "", complete(usage + `,"output":[{"type":"message","content":[{"type":"output_text","text":"OK"}]}]`), late, 0, QualityWithhold},
	} {
		t.Run(tc.name, func(t *testing.T) { check(t, "low", "", sse(tc.prefix, tc.terminal), tc.delay, tc.floor, tc.want) })
	}
}

func TestShortTextWaitsForSplitCompletion(t *testing.T) {
	const terminal = `data: {"type":"response.completed","response":{"usage":{"input_tokens":114482,"input_tokens_details":{"cached_tokens":114432},"output_tokens":7,"output_tokens_details":{"reasoning_tokens":0}}}}`
	const shortTerminal = `data: {"type":"response.completed","response":{"usage":{"input_tokens":47656,"input_tokens_details":{"cached_tokens":47616},"output_tokens":7,"output_tokens_details":{"reasoning_tokens":0}}}}`
	const longContextTerminal = `data: {"type":"response.completed","response":{"usage":{"input_tokens":53870,"input_tokens_details":{"cached_tokens":53824},"output_tokens":7,"output_tokens_details":{"reasoning_tokens":0}}}}`
	for _, tc := range []struct {
		name, previous, finalFrames string
		firstDelay, tail            time.Duration
		want                        QualityVerdict
	}{
		{"late with explicit zero", "", sse(terminal), 32200 * time.Millisecond, 4 * time.Millisecond, QualityWithhold},
		{"reasoning arrives after late text", "", sse(`data: {"type":"response.reasoning_summary_text.delta","delta":"plan"}`, terminal), 32200 * time.Millisecond, 4 * time.Millisecond, QualityDeliver},
		{"repeated answer at 10.3s", " OK", sse(shortTerminal), 10297 * time.Millisecond, 3 * time.Millisecond, QualityWithhold},
		{"different answer at 10.3s", " Another reply", sse(shortTerminal), 10297 * time.Millisecond, 3 * time.Millisecond, QualityWithhold},
		{"first text before deadline, final usage at 39.6s", "", sse(longContextTerminal), 29 * time.Second, 10600 * time.Millisecond, QualityWithhold},
		{"matching prefix crosses hold deadline", " OK!", sse(`data: {"type":"response.output_text.delta","delta":"!"}`, shortTerminal), 29999 * time.Millisecond, 3 * time.Millisecond, QualityWithhold},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				reader, writer := io.Pipe()
				defer writer.Close()
				defer reader.Close()
				done := make(chan qualityOpenPeekResult, 1)
				start := time.Now()
				go func() {
					scan := qualityScanState{protocol: qualityProtocolResponses, reasoningEffort: "medium", replyMatch: qualityReplyMatch{previous: tc.previous}}
					replay, verdict, _, _, err := scan.peekQualityStream(t.Context(), reader, QualityRetryRuntime{}, start)
					done <- qualityOpenPeekResult{replay, verdict, err}
				}()
				write := func(frames string) {
					t.Helper()
					if _, err := io.WriteString(writer, frames); err != nil {
						t.Fatal(err)
					}
					synctest.Wait()
				}
				preamble := sse(`data: {"type":"response.output_text.delta","delta":" "}`)
				write(preamble)
				time.Sleep(tc.firstDelay)
				firstText := sse(`data: {"type":"response.output_text.delta","delta":"OK"}`)
				write(firstText)
				select {
				case got := <-done:
					got.replay.Close()
					t.Fatalf("released first visible text before final evidence: %s, %v", got.verdict, got.err)
				default:
				}
				time.Sleep(tc.tail)
				select {
				case got := <-done:
					got.replay.Close()
					t.Fatalf("released before the terminal frame: %s, %v", got.verdict, got.err)
				default:
				}
				write(tc.finalFrames)
				writer.Close()
				got := <-done
				defer got.replay.Close()
				wire, err := io.ReadAll(got.replay)
				if got.verdict != tc.want || got.err != nil || err != nil || string(wire) != preamble+firstText+tc.finalFrames {
					t.Fatalf("verdict=%s err=%v, replay=%q err=%v", got.verdict, got.err, wire, err)
				}
			})
		})
	}
}

func TestQualityPeekAbortErrorPrefersIdleCause(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancelCause(context.Background())
	cancel(neterrorpkg.ErrUpstreamStreamIdleTimeout)
	got := qualityPeekAbortError(ctx, context.Canceled)
	if !neterrorpkg.IsUpstreamStreamIdleTimeout(got) {
		t.Fatalf("abort error = %v, want idle timeout", got)
	}
	if isClientRequestCancel(ctx, got) {
		t.Fatal("idle timeout must not look like a client cancel")
	}
	plain, plainCancel := context.WithCancel(context.Background())
	plainCancel()
	if !isClientRequestCancel(plain, context.Canceled) {
		t.Fatal("plain cancel must still be a client cancel")
	}
}

func TestShouldHoldQualityStreamGates(t *testing.T) {
	t.Parallel()
	cfg := QualityRetryRuntime{Enabled: true, MaxAttempts: 2, MinOutputTokens: 32}
	route := modeldomain.Route{Provider: accountdomain.ProviderBuild, UpstreamModel: "grok-4.6", PublicID: "grok-4.6"}
	input := Input{Streaming: true, PublicModel: "grok-4.6"}
	if !shouldHoldQualityStream(input, nil, route, audit.OperationChat, cfg) {
		t.Fatal("expected hold on thinking build chat")
	}
	off := cfg
	off.Enabled = false
	if shouldHoldQualityStream(input, nil, route, audit.OperationChat, off) {
		t.Fatal("disabled must not hold")
	}
	forced := input
	forced.ForcedEgressNodeID = 9
	if shouldHoldQualityStream(forced, nil, route, audit.OperationChat, cfg) {
		t.Fatal("forced egress must not hold")
	}
	owned := inferencedomain.ResponseOwnership{ResponseID: "r1", AccountID: 1}
	if !shouldHoldQualityStream(input, &owned, route, audit.OperationChat, cfg) {
		t.Fatal("pinned previous_response_id must still hold on missing thinking")
	}
	if shouldHoldQualityStream(input, nil, route, audit.OperationImage, cfg) {
		t.Fatal("image must not hold")
	}
	if shouldHoldQualityStream(input, nil, route, audit.OperationCompaction, cfg) {
		t.Fatal("compaction must not enter missing-thinking hold")
	}
	classified := input
	classified.skipQualityHold = true
	if shouldHoldQualityStream(classified, nil, route, audit.OperationResponses, cfg) {
		t.Fatal("explicit skipQualityHold must not hold")
	}
	tui := input
	tui.Body = []byte(`{"input":[{"role":"user","content":"` + tuiCompactionPrompt + `"}]}`)
	if shouldHoldQualityStream(tui, nil, route, audit.OperationResponses, cfg) {
		t.Fatal("tui compaction prompt must not enter missing-thinking hold")
	}
	for _, test := range []struct {
		name string
		body string
	}{
		{name: "chat reasoning none", body: `{"reasoning_effort":"none"}`},
		{name: "responses reasoning none", body: `{"reasoning":{"effort":"none"}}`},
		{name: "messages thinking disabled", body: `{"thinking":{"type":"disabled"}}`},
		{name: "messages zero thinking budget", body: `{"thinking":{"type":"enabled","budget_tokens":0}}`},
	} {
		t.Run(test.name, func(t *testing.T) {
			request := input
			request.Body = []byte(test.body)
			if shouldHoldQualityStream(request, nil, route, audit.OperationChat, cfg) {
				t.Fatal("explicitly disabled reasoning must not be held")
			}
		})
	}
	for _, test := range []struct {
		name string
		body string
	}{
		{name: "client tools schema", body: `{"tools":[{"type":"function","function":{"name":"charge"}}]}`},
		{name: "legacy functions schema", body: `{"functions":[{"name":"charge"}]}`},
		{name: "tui tools schema plus user input", body: `{"model":"grok-4.6","tools":[{"type":"function","name":"read_file"}],"input":[{"role":"user","content":"hello"}]}`},
		{name: "local shell declaration", body: `{"tools":[{"type":"local_shell"}]}`},
		{name: "local environment shell declaration", body: `{"tools":[{"type":"shell","environment":{"type":"local"}}]}`},
		{name: "apply patch declaration", body: `{"tools":[{"type":"apply_patch"}]}`},
		{name: "client namespace", body: `{"tools":[{"type":"namespace","name":"local","tools":[{"type":"function","name":"read_file"}]}]}`},
	} {
		t.Run(test.name, func(t *testing.T) {
			request := input
			request.Body = []byte(test.body)
			if !shouldHoldQualityStream(request, nil, route, audit.OperationChat, cfg) {
				t.Fatal("tools schema alone must still hold so TUI thinking turns are classified")
			}
		})
	}
	for _, test := range []struct {
		name string
		body string
	}{
		{name: "function_call_output", body: `{"input":[{"type":"function_call_output","call_id":"call_1","output":"done"}]}`},
		{name: "tool_result", body: `{"input":[{"type":"tool_result","tool_use_id":"tool_1","content":"done"}]}`},
		{name: "role tool", body: `{"messages":[{"role":"tool","content":"done"}]}`},
	} {
		t.Run(test.name, func(t *testing.T) {
			request := input
			request.Body = []byte(test.body)
			if !shouldHoldQualityStream(request, nil, route, audit.OperationChat, cfg) {
				t.Fatal("in-flight tool results must still be held so 0-thinking agent turns are classified")
			}
		})
	}
	for _, test := range []struct {
		name string
		body string
	}{
		{name: "responses web search", body: `{"tools":[{"type":"web_search"}]}`},
		{name: "versioned web search", body: `{"tools":[{"type":"web_search_2025_08_26"}]}`},
		{name: "x search", body: `{"tools":[{"type":"x_search"}]}`},
		{name: "image generation", body: `{"tools":[{"type":"image_generation"}]}`},
		{name: "file search", body: `{"tools":[{"type":"file_search"}]}`},
		{name: "collections search", body: `{"tools":[{"type":"collections_search"}]}`},
		{name: "code execution", body: `{"tools":[{"type":"code_execution"}]}`},
		{name: "code interpreter", body: `{"tools":[{"type":"code_interpreter"}]}`},
		{name: "hosted shell", body: `{"tools":[{"type":"shell","environment":{"type":"container_auto"}}]}`},
		{name: "future native tool skips replay", body: `{"tools":[{"type":"future_server_tool"}]}`},
		{name: "remote mcp", body: `{"tools":[{"type":"mcp","server_url":"https://example.com"}]}`},
		{name: "mixed client and hosted", body: `{"tools":[{"type":"function","name":"read_file"},{"type":"web_search"}]}`},
		{name: "chat web search options", body: `{"web_search_options":{}}`},
		{name: "messages web search", body: `{"tools":[{"type":"web_search_20250305","name":"web_search"}]}`},
		{name: "messages mcp servers", body: `{"mcp_servers":[{"type":"url","url":"https://example.com"}]}`},
		{name: "deferred hosted tool", body: `{"input":[{"type":"additional_tools","tools":[{"type":"mcp","server_url":"https://example.com"}]}]}`},
		{name: "nested hosted tool", body: `{"tools":[{"type":"namespace","name":"remote","tools":[{"type":"web_search"}]}]}`},
		{name: "after local tool with hosted declaration", body: `{"tools":[{"type":"web_search"}],"input":[{"type":"function_call_output","call_id":"call_1","output":"done"}]}`},
	} {
		t.Run(test.name, func(t *testing.T) {
			request := input
			request.Body = []byte(test.body)
			if !inspectQualityRequest(request.Body, defaultQualityMinOutput).hosted {
				t.Fatal("fixture must be classified as replay-unsafe hosted tooling")
			}
			if !shouldHoldQualityStream(request, nil, route, audit.OperationChat, cfg) {
				t.Fatal("hosted tools must still hold; TUI always declares them")
			}
		})
	}
	for _, body := range []string{
		`{"tools":[{"type":"function","name":"read_file","parameters":{"type":"object","properties":{"tools":{"type":"array"}}}}]}`,
		`{"mcp_servers":[]}`,
		`{"web_search_options":null}`,
	} {
		if inspectQualityRequest([]byte(body), defaultQualityMinOutput).hosted {
			t.Fatalf("safe or empty tool metadata classified as hosted: %s", body)
		}
	}
	toolCache := input
	toolCache.Body = []byte(`{"messages":[{"role":"user","content":"hello"}]}`)
	toolCache.AllowClientToolCacheRoute = true
	if !shouldHoldQualityStream(toolCache, nil, route, audit.OperationChat, cfg) {
		t.Fatal("client identity/cache compatibility alone must not disable the hold")
	}
}

func TestCanReplayQualityHoldAcrossAccounts(t *testing.T) {
	t.Parallel()
	plain := Input{Body: []byte(`{"input":"hello"}`)}
	if !inspectQualityRequest(plain.Body, defaultQualityMinOutput).canReplay(nil) {
		t.Fatal("stateless text request should allow account retry")
	}
	owned := inferencedomain.ResponseOwnership{ResponseID: "resp_1", AccountID: 1}
	if inspectQualityRequest(plain.Body, defaultQualityMinOutput).canReplay(&owned) {
		t.Fatal("stored response must remain pinned to its owner account")
	}
	hosted := Input{Body: []byte(`{"tools":[{"type":"web_search"}],"input":"hello"}`)}
	if inspectQualityRequest(hosted.Body, defaultQualityMinOutput).canReplay(nil) {
		t.Fatal("hosted tool must not be replayed across accounts")
	}
	clientTool := Input{Body: []byte(`{"tools":[{"type":"function","name":"read_file"}],"input":"hello"}`)}
	if !inspectQualityRequest(clientTool.Body, defaultQualityMinOutput).canReplay(nil) {
		t.Fatal("client-executed tool declaration is safe to retry before delivery")
	}
}

func TestAttemptLoopQualityHoldPreservesReplaySafety(t *testing.T) {
	tests := []struct {
		name        string
		previous    bool
		body        string
		onExhausted string
		wantError   bool
		empty       bool
		wantMissing bool
	}{
		{
			name:        "previous response remains account bound",
			previous:    true,
			body:        `{"model":"grok-4.6","previous_response_id":"resp-root","input":"continue","stream":true}`,
			onExhausted: qualityRetryFailClosed,
			wantError:   true,
			wantMissing: true,
		},
		{
			name:        "hosted tool fail closed executes once",
			body:        `{"model":"grok-4.6","tools":[{"type":"web_search"}],"input":"search","stream":true}`,
			onExhausted: qualityRetryFailClosed,
			wantError:   true,
			wantMissing: true,
		},
		{
			name:        "hosted tool fail open delivers same attempt",
			body:        `{"model":"grok-4.6","tools":[{"type":"web_search"}],"input":"search","stream":true}`,
			onExhausted: qualityRetryFailOpen,
			wantMissing: true,
		},
		{
			name:        "hosted tool empty stream executes once",
			body:        `{"model":"grok-4.6","tools":[{"type":"web_search"}],"input":"search","stream":true}`,
			onExhausted: qualityRetryFailClosed,
			wantError:   true,
			empty:       true,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ctx := context.Background()
			database, err := relational.OpenSQLite(ctx, filepath.Join(t.TempDir(), "quality-replay-safety.db"))
			if err != nil {
				t.Fatal(err)
			}
			defer database.Close()
			if err := database.InitializeSchema(ctx); err != nil {
				t.Fatal(err)
			}
			accountRepo := relational.NewAccountRepository(database)
			modelRepo := relational.NewModelRepository(database)
			auditRepo := relational.NewAuditRepository(database)
			responseRepo := relational.NewResponseRepository(database)
			keyRepo := relational.NewClientKeyRepository(database)

			credentials := make([]accountdomain.Credential, 0, 2)
			for index, name := range []string{"quality-safe-a", "quality-safe-b"} {
				credential, _, createErr := accountRepo.UpsertByIdentity(ctx, accountdomain.Credential{
					Provider: accountdomain.ProviderBuild, Name: name, SourceKey: name,
					EncryptedAccessToken: name, EncryptedRefreshToken: "refresh-" + name,
					ExpiresAt: time.Now().Add(time.Hour), Enabled: true,
					AuthStatus: accountdomain.AuthStatusActive, Priority: 200 - index, MaxConcurrent: 1,
				})
				if createErr != nil {
					t.Fatal(createErr)
				}
				credentials = append(credentials, credential)
			}
			if err := modelRepo.UpsertDiscovered(ctx, accountdomain.ProviderBuild, []string{"grok-4.6"}); err != nil {
				t.Fatal(err)
			}
			for _, credential := range credentials {
				if err := modelRepo.ReplaceAccountCapabilities(ctx, credential.ID, []string{"grok-4.6"}, time.Now().UTC()); err != nil {
					t.Fatal(err)
				}
			}
			key, err := keyRepo.Create(ctx, clientkey.Key{
				Name: "quality-safe-key", Prefix: "qsafe", SecretHash: strings.Repeat("8", 64),
				EncryptedSecret: "encrypted", Enabled: true, RPMLimit: 120, MaxConcurrent: 8,
			})
			if err != nil {
				t.Fatal(err)
			}
			if test.previous {
				now := time.Now().UTC()
				if err := responseRepo.Save(ctx, inferencedomain.ResponseOwnership{
					ResponseID: "resp-root", AccountID: credentials[0].ID, ClientKeyID: key.ID,
					Provider: accountdomain.ProviderBuild, PromptCacheKey: "session-root",
					CreatedAt: now, UpdatedAt: now, ExpiresAt: now.Add(time.Hour),
				}); err != nil {
					t.Fatal(err)
				}
			}

			noThinking := sse(
				`data: {"type":"response.created","response":{"id":"resp-bad","model":"grok-4.6"}}`,
				`data: {"type":"response.output_text.delta","delta":"`+strings.Repeat("bad ", 20)+`"}`,
				`data: {"type":"response.completed","response":{"id":"resp-bad","model":"grok-4.6","usage":{"output_tokens":40,"output_tokens_details":{"reasoning_tokens":0}}}}`,
			)
			thinking := sse(
				`data: {"type":"response.created","response":{"id":"resp-good","model":"grok-4.6"}}`,
				`data: {"type":"response.reasoning_summary_text.delta","delta":"real reasoning"}`,
				`data: {"type":"response.output_text.delta","delta":"good answer"}`,
				`data: {"type":"response.completed","response":{"id":"resp-good","model":"grok-4.6","usage":{"output_tokens":40,"output_tokens_details":{"reasoning_tokens":20}}}}`,
			)
			firstBody := noThinking
			if test.empty {
				firstBody = ""
			}
			adapter := &scriptedBuildAdapter{responses: map[uint64][]scriptedBuildResponse{
				credentials[0].ID: {{status: http.StatusOK, body: firstBody}},
				credentials[1].ID: {{status: http.StatusOK, body: thinking}},
			}}
			registry := provider.NewRegistry(adapter)
			sticky := memory.NewStickyStore()
			accountService := accountapp.NewService(accountRepo, auditRepo, memory.NewDeviceSessionStore(), sticky, registry, testCipher(t), nil)
			selector := NewSelector(accountRepo, memory.NewConcurrencyLimiter(), sticky, registry, time.Hour, time.Second, time.Minute)
			service := NewService(modelRepo, auditRepo, accountService, clientkeyapp.NewService(nil, nil, nil, 60, 4, nil), registry, selector, responseRepo, 3)
			service.UpdateQualityRetry(QualityRetryRuntime{
				Enabled: true, MaxAttempts: 2, MinOutputTokens: 8,
				OnExhausted: test.onExhausted, HoldTimeout: time.Second,
			})
			var diagnosticLog strings.Builder
			service.SetLogger(slog.New(slog.NewJSONHandler(&diagnosticLog, nil)))

			input := Input{
				RequestID: "req-quality-safe", ClientKey: key, PublicModel: "grok-4.6",
				Streaming: true, Body: []byte(test.body),
			}
			if test.previous {
				input.PreviousResponseID = "resp-root"
			}
			result, requestErr := service.CreateResponse(ctx, input)
			var responseBody []byte
			if result != nil {
				responseBody, _ = io.ReadAll(result.Body)
				result.Finalize(Usage{}, "", "")
				_ = result.Body.Close()
			}
			if (requestErr != nil) != test.wantError {
				t.Fatalf("request error = %v, wantError=%t", requestErr, test.wantError)
			}
			if test.wantError && test.wantMissing {
				found := false
				for line := range strings.Lines(diagnosticLog.String()) {
					if !strings.Contains(line, `"msg":"quality_degraded_rejected"`) {
						continue
					}
					found = true
					if !strings.Contains(line, `"rule":"missing_reasoning"`) || !strings.Contains(line, `"request_id":"req-quality-safe"`) || strings.Contains(line, "bad bad") || strings.Contains(line, "resp-bad") {
						t.Fatalf("unexpected quality rejection diagnostic: %s", line)
					}
				}
				if !found {
					t.Fatal("missing quality rejection diagnostic")
				}
			}
			if !test.wantError && !strings.Contains(string(responseBody), "bad ") {
				t.Fatalf("fail-open did not deliver the held first attempt: %s", responseBody)
			}
			attempts := adapter.Attempts()
			if len(attempts) != 1 || attempts[0] != credentials[0].ID {
				t.Fatalf("request crossed its replay-safety boundary, attempts=%v", attempts)
			}
			cooled, err := accountRepo.Get(ctx, credentials[0].ID)
			if err != nil {
				t.Fatal(err)
			}
			if cooled.CooldownUntil == nil || (test.wantMissing && cooled.LastError != lastErrorMissingThinking) {
				t.Fatalf("degraded account was not penalized: %#v", cooled)
			}
		})
	}
}

type qualityAttemptFixture struct {
	service     *Service
	adapter     *scriptedBuildAdapter
	accounts    *relational.AccountRepository
	audits      *relational.AuditRepository
	credentials []accountdomain.Credential
	key         clientkey.Key
}

func newQualityAttemptFixture(t *testing.T, responses ...scriptedBuildResponse) qualityAttemptFixture {
	t.Helper()
	ctx := t.Context()
	database, err := relational.OpenSQLite(ctx, filepath.Join(t.TempDir(), "quality-hold-loop.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = database.Close() })
	if err := database.InitializeSchema(ctx); err != nil {
		t.Fatal(err)
	}
	accountRepo := relational.NewAccountRepository(database)
	modelRepo := relational.NewModelRepository(database)
	auditRepo := relational.NewAuditRepository(database)
	responseRepo := relational.NewResponseRepository(database)
	keyRepo := relational.NewClientKeyRepository(database)

	credentials := make([]accountdomain.Credential, 0, len(responses))
	adapter := &scriptedBuildAdapter{responses: make(map[uint64][]scriptedBuildResponse)}
	for index, response := range responses {
		name := fmt.Sprintf("quality-%d", index)
		credential, _, createErr := accountRepo.UpsertByIdentity(ctx, accountdomain.Credential{
			Provider: accountdomain.ProviderBuild, Name: name, SourceKey: name, EncryptedAccessToken: name,
			EncryptedRefreshToken: "refresh-" + name, ExpiresAt: time.Now().Add(time.Hour),
			Enabled: true, AuthStatus: accountdomain.AuthStatusActive, Priority: 200 - index, MaxConcurrent: 1,
		})
		if createErr != nil {
			t.Fatal(createErr)
		}
		credentials = append(credentials, credential)
		adapter.responses[credential.ID] = []scriptedBuildResponse{response}
	}
	supportedModels := []string{"grok-4.6", "grok-4.7"}
	if err := modelRepo.UpsertDiscovered(ctx, accountdomain.ProviderBuild, supportedModels); err != nil {
		t.Fatal(err)
	}
	for _, credential := range credentials {
		if err := modelRepo.ReplaceAccountCapabilities(ctx, credential.ID, supportedModels, time.Now().UTC()); err != nil {
			t.Fatal(err)
		}
	}
	clientKey, err := keyRepo.Create(ctx, clientkey.Key{
		Name: "quality-loop-key", Prefix: "qhold", SecretHash: strings.Repeat("f", 64), EncryptedSecret: "encrypted",
		Enabled: true, RPMLimit: 120, MaxConcurrent: 8,
	})
	if err != nil {
		t.Fatal(err)
	}

	registry := provider.NewRegistry(adapter)
	sticky := memory.NewStickyStore()
	accountService := accountapp.NewService(accountRepo, auditRepo, memory.NewDeviceSessionStore(), sticky, registry, testCipher(t), nil)
	selector := NewSelector(accountRepo, memory.NewConcurrencyLimiter(), sticky, registry, time.Hour, time.Second, time.Minute)
	service := NewService(modelRepo, auditRepo, accountService, clientkeyapp.NewService(nil, nil, nil, 60, 4, nil), registry, selector, responseRepo, len(responses))
	return qualityAttemptFixture{service: service, adapter: adapter, accounts: accountRepo, audits: auditRepo, credentials: credentials, key: clientKey}
}

func TestLateShortTextOnlyRetriesOnceWithoutAccountPenalty(t *testing.T) {
	const request = `{"model":"grok-4.6","input":"hello","reasoning":{"effort":"low"},"stream":true}`
	const hosted = `{"model":"grok-4.6","input":"hello","reasoning":{"effort":"low"},"stream":true,"tools":[{"type":"web_search"}]}`
	const followup = `{"model":"grok-4.6","input":[{"role":"assistant","content":"Prior reply"},{"role":"user","content":"Continue"}],"reasoning":{"effort":"low"},"stream":true}`
	short := scriptedBuildResponse{status: http.StatusOK, reasoningEffort: "low", headerDelay: 12 * time.Millisecond, body: sse(
		`data: {"type":"response.output_text.delta","delta":"OK"}`,
		`data: {"type":"response.completed","response":{"usage":{"output_tokens":7,"output_tokens_details":{"reasoning_tokens":0}}}}`,
	)}
	good := scriptedBuildResponse{status: http.StatusOK, reasoningEffort: "low", body: sse(
		`data: {"type":"response.output_text.delta","delta":"Hello"}`,
		`data: {"type":"response.completed","response":{"usage":{"output_tokens":7,"output_tokens_details":{"reasoning_tokens":3}}}}`,
	)}
	repeated := scriptedBuildResponse{status: http.StatusOK, reasoningEffort: "low", body: sse(
		`data: {"type":"response.output_text.delta","delta":"Prior reply"}`,
		`data: {"type":"response.completed","response":{"usage":{"output_tokens":7,"output_tokens_details":{"reasoning_tokens":0}}}}`,
	)}
	for _, tc := range []struct {
		name, body, policy string
		second             scriptedBuildResponse
		wantAttempts       int
		wantResponse       string
	}{
		{"healthy retry", request, qualityRetryFailClosed, good, 2, good.body},
		{"strict after second short reply", request, qualityRetryFailClosed, short, 2, ""},
		{"late and repeated share one retry", followup, qualityRetryFailClosed, repeated, 2, ""},
		{"fail open after second short reply", request, qualityRetryFailOpen, short, 2, short.body},
		{"hosted tools cannot be replayed", hosted, qualityRetryFailClosed, good, 1, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newQualityAttemptFixture(t, short, tc.second, good)
			f.service.UpdateQualityRetry(QualityRetryRuntime{
				Enabled: true, AutoDisable: true, MaxAttempts: 6, HoldTimeout: time.Millisecond, OnExhausted: tc.policy,
			})
			result, err := f.service.CreateResponse(t.Context(), Input{
				RequestID: "late-short", ClientKey: f.key, PublicModel: "grok-4.6", Streaming: true, Body: []byte(tc.body),
			})
			if tc.wantResponse == "" {
				var failure *UpstreamFailure
				if result != nil || !errors.As(err, &failure) || failure.HTTPStatus != http.StatusServiceUnavailable || failure.Code != ErrorQualityDegraded {
					t.Fatalf("expected quality rejection, result=%v err=%v", result, err)
				}
			} else {
				if err != nil {
					t.Fatal(err)
				}
				defer result.Body.Close()
				wire, err := io.ReadAll(result.Body)
				result.Finalize(Usage{Reported: true, OutputTokens: 7}, "", "")
				if err != nil || result.StatusCode != http.StatusOK || string(wire) != tc.wantResponse {
					t.Fatalf("unexpected delivered stream: %q, err=%v", wire, err)
				}
			}
			attempts := f.adapter.Attempts()
			if len(attempts) != tc.wantAttempts {
				t.Fatalf("attempts=%v, want %d", attempts, tc.wantAttempts)
			}
			for i, id := range attempts {
				credential, err := f.accounts.Get(t.Context(), id)
				if err != nil || id != f.credentials[i].ID || !credential.Enabled || credential.CooldownUntil != nil || credential.LastError == lastErrorMissingThinking {
					t.Fatalf("unexpected account after attempt %d: id=%d, enabled=%t, cooldown=%v, last error=%q, err=%v", i+1, id, credential.Enabled, credential.CooldownUntil, credential.LastError, err)
				}
			}
		})
	}
}

func TestMultiTurnMissingReasoningWithoutToolResultsCoolsDegradedAccounts(t *testing.T) {
	bad := scriptedBuildResponse{status: http.StatusOK, reasoningEffort: "xhigh", body: sse(
		`data: {"type":"response.output_text.delta","delta":"short continuation"}`,
		`data: {"type":"response.completed","response":{"usage":{"output_tokens":42,"output_tokens_details":{"reasoning_tokens":0}}}}`,
	)}
	fixture := newQualityAttemptFixture(t, bad, bad, bad, bad)
	fixture.service.UpdateQualityRetry(QualityRetryRuntime{
		Enabled: true, AutoDisable: true, MaxAttempts: 3, MinOutputTokens: 8,
		OnExhausted: qualityRetryFailOpen, HoldTimeout: time.Second,
	})
	body := []byte(`{"model":"grok-4.7","stream":true,"reasoning":{"effort":"xhigh"},"input":[{"type":"reasoning","encrypted_content":"prior-plan"},{"type":"message","role":"assistant","content":"prior answer"},{"type":"message","role":"user","content":"continue"}]}`)
	result, err := fixture.service.CreateResponse(t.Context(), Input{
		RequestID: "multi-turn-missing-reasoning", ClientKey: fixture.key, PublicModel: "grok-4.7", Streaming: true,
		PromptCacheSeed: "client-session", Body: body,
	})
	var failure *UpstreamFailure
	if result != nil || !errors.As(err, &failure) || failure.Code != ErrorQualityDegraded || failure.HTTPStatus != http.StatusServiceUnavailable {
		t.Fatalf("repeated multi-turn missing reasoning should reject, result=%v err=%v", result, err)
	}
	attempts := fixture.adapter.Attempts()
	if len(attempts) != 3 {
		t.Fatalf("multi-turn missing reasoning must respect max attempts, attempts=%v", attempts)
	}
	keys := fixture.adapter.PromptCacheKeys()
	if len(keys) != len(attempts) || keys[0] == "" {
		t.Fatalf("multi-turn retry lost prompt-cache session: keys=%v attempts=%v", keys, attempts)
	}
	for _, key := range keys[1:] {
		if key != keys[0] {
			t.Fatalf("multi-turn retry changed prompt-cache session: keys=%v", keys)
		}
	}
	idempotencyIDs := fixture.adapter.IdempotencyIDs()
	if len(idempotencyIDs) != len(attempts) || idempotencyIDs[0] == "" {
		t.Fatalf("multi-turn retry lost idempotency identity: ids=%v attempts=%v", idempotencyIDs, attempts)
	}
	for _, id := range idempotencyIDs[1:] {
		if id != idempotencyIDs[0] {
			t.Fatalf("multi-turn retry changed idempotency identity: ids=%v", idempotencyIDs)
		}
	}
	if clears := fixture.adapter.ReasoningReplayClears(); len(clears) != 0 {
		t.Fatalf("multi-turn retry cleared reasoning replay: %v", clears)
	}
	for _, id := range attempts {
		credential, getErr := fixture.accounts.Get(t.Context(), id)
		if getErr != nil {
			t.Fatal(getErr)
		}
		if credential.Enabled || credential.CooldownUntil != nil || credential.LastError != lastErrorMissingThinkingDisabled {
			t.Fatalf("confirmed continuation failure must disable account %d: %+v", id, credential)
		}
	}
}

func TestContinuationRecoveryForksUpstreamIdentityAfterConfirmedFailures(t *testing.T) {
	bad := scriptedBuildResponse{status: http.StatusOK, reasoningEffort: "xhigh", body: sse(
		`data: {"type":"response.output_text.delta","delta":"bad continuation"}`,
		`data: {"type":"response.completed","response":{"usage":{"output_tokens":42,"output_tokens_details":{"reasoning_tokens":0}}}}`,
	)}
	good := scriptedBuildResponse{status: http.StatusOK, reasoningEffort: "xhigh", body: sse(
		`data: {"type":"response.reasoning_text.delta","delta":"recovered plan"}`,
		`data: {"type":"response.output_text.delta","delta":"recovered answer"}`,
		`data: {"type":"response.completed","response":{"usage":{"output_tokens":20,"output_tokens_details":{"reasoning_tokens":5}}}}`,
	)}
	fixture := newQualityAttemptFixture(t, bad, bad, good)
	fixture.service.UpdateQualityRetry(QualityRetryRuntime{
		Enabled: true, AutoDisable: false, MaxAttempts: 3, MinOutputTokens: 8,
		OnExhausted: qualityRetryFailClosed, HoldTimeout: time.Second,
		ContinuationRecoveryEnabled: true, ContinuationRecoveryAfter: 2, ContinuationRecoveryMaxAttempts: 1,
	})
	body := []byte(`{"model":"grok-4.7","stream":true,"reasoning":{"effort":"xhigh"},"input":[{"type":"message","role":"user","content":"continue"},{"type":"reasoning","summary":[{"type":"summary_text","text":"prior plan"}],"encrypted_content":"opaque-reasoning"},{"type":"function_call","call_id":"call_1","name":"bash","arguments":"{}"},{"type":"function_call_output","call_id":"call_1","output":"ok"}]}`)
	result, err := fixture.service.CreateResponse(t.Context(), Input{
		RequestID: "continuation-recovery", ClientKey: fixture.key, PublicModel: "grok-4.7", Streaming: true,
		PromptCacheSeed: "client-session", Body: body,
	})
	if err != nil {
		t.Fatalf("continuation recovery should deliver the recovered response: %v", err)
	}
	defer result.Body.Close()
	wire, readErr := io.ReadAll(result.Body)
	result.Finalize(Usage{Reported: true, OutputTokens: 20, ReasoningTokens: 5}, "", "")
	if readErr != nil || !strings.Contains(string(wire), "recovered answer") {
		t.Fatalf("unexpected recovered response: %q, err=%v", wire, readErr)
	}
	attempts := fixture.adapter.Attempts()
	if len(attempts) != 3 {
		t.Fatalf("attempts=%v, want three bounded attempts", attempts)
	}
	keys := fixture.adapter.PromptCacheKeys()
	if len(keys) != 3 || keys[0] == "" || keys[0] != keys[1] || keys[2] != nextContinuationRecoverySession(keys[0], 1) {
		t.Fatalf("unexpected recovery prompt-cache keys=%v", keys)
	}
	idempotencyIDs := fixture.adapter.IdempotencyIDs()
	if len(idempotencyIDs) != 3 || idempotencyIDs[0] == "" || idempotencyIDs[0] != idempotencyIDs[1] || idempotencyIDs[1] != idempotencyIDs[2] {
		t.Fatalf("recovery changed logical idempotency identity: %v", idempotencyIDs)
	}
	if clears := fixture.adapter.ReasoningReplayClears(); len(clears) != 0 {
		t.Fatalf("recovery cleared encrypted reasoning replay: %v", clears)
	}
	for _, id := range attempts[:2] {
		credential, getErr := fixture.accounts.Get(t.Context(), id)
		if getErr != nil {
			t.Fatal(getErr)
		}
		if !credential.Enabled || credential.CooldownUntil == nil || credential.LastError != lastErrorMissingThinking {
			t.Fatalf("confirmed failed account %d was not cooled before session recovery", id)
		}
	}
	last, getErr := fixture.accounts.Get(t.Context(), attempts[2])
	if getErr != nil {
		t.Fatal(getErr)
	}
	if last.CooldownUntil != nil || last.LastError == lastErrorMissingThinking {
		t.Fatalf("recovered account was penalized: %+v", last)
	}
}

func TestContinuationRecoveryDoesNotTriggerOnObservationTimeout(t *testing.T) {
	timeout := scriptedBuildResponse{status: http.StatusOK, reasoningEffort: "xhigh", headerDelay: 20 * time.Millisecond, body: ""}
	good := scriptedBuildResponse{status: http.StatusOK, reasoningEffort: "xhigh", body: sse(
		`data: {"type":"response.reasoning_text.delta","delta":"plan"}`,
		`data: {"type":"response.output_text.delta","delta":"answer"}`,
		`data: {"type":"response.completed","response":{"usage":{"output_tokens":20,"output_tokens_details":{"reasoning_tokens":5}}}}`,
	)}
	fixture := newQualityAttemptFixture(t, timeout, good)
	fixture.service.UpdateQualityRetry(QualityRetryRuntime{
		Enabled: true, AutoDisable: true, MaxAttempts: 2, MinOutputTokens: 8,
		OnExhausted: qualityRetryFailClosed, HoldTimeout: time.Millisecond,
		ContinuationRecoveryEnabled: true, ContinuationRecoveryAfter: 1, ContinuationRecoveryMaxAttempts: 1,
	})
	body := []byte(`{"model":"grok-4.7","stream":true,"reasoning":{"effort":"xhigh"},"input":[{"type":"message","role":"user","content":"continue"},{"type":"reasoning","encrypted_content":"opaque-reasoning"},{"type":"function_call","call_id":"call_1","name":"bash","arguments":"{}"},{"type":"function_call_output","call_id":"call_1","output":"ok"}]}`)
	result, err := fixture.service.CreateResponse(t.Context(), Input{
		RequestID: "continuation-timeout", ClientKey: fixture.key, PublicModel: "grok-4.7", Streaming: true,
		PromptCacheSeed: "client-session", Body: body,
	})
	if err != nil {
		t.Fatalf("timeout should rotate to healthy account: %v", err)
	}
	defer result.Body.Close()
	_, _ = io.ReadAll(result.Body)
	result.Finalize(Usage{Reported: true, OutputTokens: 20, ReasoningTokens: 5}, "", "")
	keys := fixture.adapter.PromptCacheKeys()
	if len(keys) != 2 || keys[0] == "" || keys[0] != keys[1] {
		t.Fatalf("observation timeout unexpectedly forked session: %v", keys)
	}
}

func TestMultiTurnPureToolZeroReasoningRetriesBeforeDelivery(t *testing.T) {
	badTool := scriptedBuildResponse{status: http.StatusOK, reasoningEffort: "xhigh", body: sse(
		`data: {"type":"response.output_item.added","item":{"id":"fc_bad","type":"function_call","call_id":"call_bad","name":"bash","arguments":"{}"}}`,
		`data: {"type":"response.output_item.done","item":{"id":"fc_bad","type":"function_call","call_id":"call_bad","name":"bash","arguments":"{}"}}`,
		`data: {"type":"response.completed","response":{"usage":{"output_tokens":42,"output_tokens_details":{"reasoning_tokens":0}}}}`,
	)}
	goodTool := scriptedBuildResponse{status: http.StatusOK, reasoningEffort: "xhigh", body: sse(
		`data: {"type":"response.reasoning_text.delta","delta":"plan"}`,
		`data: {"type":"response.output_item.added","item":{"id":"fc_good","type":"function_call","call_id":"call_good","name":"bash","arguments":"{}"}}`,
		`data: {"type":"response.output_item.done","item":{"id":"fc_good","type":"function_call","call_id":"call_good","name":"bash","arguments":"{}"}}`,
		`data: {"type":"response.completed","response":{"usage":{"output_tokens":42,"output_tokens_details":{"reasoning_tokens":5}}}}`,
	)}
	fixture := newQualityAttemptFixture(t, badTool, goodTool)
	fixture.service.UpdateQualityRetry(QualityRetryRuntime{
		Enabled: true, AutoDisable: true, MaxAttempts: 2, MinOutputTokens: 8,
		OnExhausted: qualityRetryFailClosed, HoldTimeout: time.Second,
	})
	body := []byte(`{"model":"grok-4.7","stream":true,"reasoning":{"effort":"xhigh"},"input":[{"type":"message","role":"user","content":"continue"},{"type":"reasoning","summary":[{"type":"summary_text","text":"prior plan"}],"encrypted_content":"opaque-reasoning"},{"type":"function_call","call_id":"call_1","name":"bash","arguments":"{}"},{"type":"function_call_output","call_id":"call_1","output":"ok"}]}`)
	result, err := fixture.service.CreateResponse(t.Context(), Input{
		RequestID: "multi-turn-zero-reasoning-tool", ClientKey: fixture.key, PublicModel: "grok-4.7", Streaming: true,
		PromptCacheKey: "continuation-session", Body: body,
	})
	if err != nil {
		t.Fatalf("quality retry should deliver the reasoned tool call: %v", err)
	}
	if result.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want %d", result.StatusCode, http.StatusOK)
	}
	defer result.Body.Close()
	wire, readErr := io.ReadAll(result.Body)
	result.Finalize(Usage{Reported: true, OutputTokens: 42, ReasoningTokens: 5}, "", "")
	if readErr != nil || !strings.Contains(string(wire), `"call_good"`) || strings.Contains(string(wire), `"call_bad"`) {
		t.Fatalf("client must receive only the reasoned tool call: %q, err = %v", wire, readErr)
	}
	attempts := fixture.adapter.Attempts()
	if len(attempts) != 2 || attempts[0] != fixture.credentials[0].ID || attempts[1] != fixture.credentials[1].ID {
		t.Fatalf("expected one bounded quality retry, attempts=%v", attempts)
	}
	numbers, groups := fixture.adapter.qualityAttempts, fixture.adapter.toolCallGroups
	if len(numbers) != 2 || numbers[0] != 1 || numbers[1] != 2 || len(groups) != 2 || groups[0] == nil || groups[0] != groups[1] {
		t.Fatalf("expected request-scoped tool comparison across quality attempts, got %v", numbers)
	}
	keys := fixture.adapter.PromptCacheKeys()
	if len(keys) != 2 || keys[0] == "" || keys[0] != keys[1] {
		t.Fatalf("quality probe changed prompt-cache session: %v", keys)
	}
	idempotencyIDs := fixture.adapter.IdempotencyIDs()
	if len(idempotencyIDs) != 2 || idempotencyIDs[0] == "" || idempotencyIDs[0] != idempotencyIDs[1] {
		t.Fatalf("quality probe changed idempotency session: %v", idempotencyIDs)
	}
	if clears := fixture.adapter.ReasoningReplayClears(); len(clears) != 0 {
		t.Fatalf("pure tool quality probe cleared reasoning replay: %v", clears)
	}
	for index, id := range attempts {
		credential, getErr := fixture.accounts.Get(t.Context(), id)
		if getErr != nil {
			t.Fatal(getErr)
		}
		if index == 0 {
			if credential.Enabled || credential.CooldownUntil != nil || credential.LastError != lastErrorMissingThinkingDisabled {
				t.Fatalf("zero-reasoning tool account must be disabled %d: %+v", id, credential)
			}
			continue
		}
		if !credential.Enabled || credential.CooldownUntil != nil || credential.LastError == lastErrorMissingThinking {
			t.Fatalf("reasoned replacement account was penalized %d: %+v", id, credential)
		}
	}
}

func TestPreviousShortReply(t *testing.T) {
	const previous = `{"type":"message","role":"assistant","content":[{"type":"output_text","text":"Checks "},{"type":"output_text","text":"complete."}]}`
	const user = `{"role":"user","content":"Continue."}`
	const toolRound = `{"type":"reasoning","id":"rs_1"},{"type":"function_call","name":"lookup","call_id":"c1","arguments":"{}"},{"type":"function_call_output","call_id":"c1","output":"result"}`
	for _, tc := range []struct{ name, items, want string }{
		{"multipart", previous + "," + user, "Checks complete."},
		{"text content", `{"role":"assistant","content":"Done"},` + user, "Done"},
		{"trailing reminders", previous + "," + user + `,{"role":"developer","content":"Reminder"}`, "Checks complete."},
		{"no new user turn", previous, ""},
		{"no earlier assistant", user, ""},
		{"intervening tool", previous + `,{"type":"function_call_output","output":"ok"},` + user, ""},
		{"tool result in the current user turn", previous + "," + user + "," + toolRound, "Checks complete."},
		{"custom tool result", previous + "," + user + `,{"type":"custom_tool_call","call_id":"c2","name":"edit","input":"x"},{"type":"custom_tool_call_output","call_id":"c2","output":"ok"}`, "Checks complete."},
		{"no preceding answer", user + "," + toolRound, ""},
		{"current progress message", previous + "," + user + `,{"type":"message","role":"assistant","phase":"commentary","content":"Looking."},` + toolRound, "Checks complete."},
		{"hosted search before a client result", previous + "," + user + `,{"type":"web_search_call","status":"completed"},` + toolRound, "Checks complete."},
		{"pending call", previous + "," + user + `,{"type":"function_call","call_id":"pending","name":"lookup","arguments":"{}"}`, ""},
		{"compacted history", previous + "," + user + `,{"type":"compaction","encrypted_content":"opaque"},` + toolRound, ""},
		{"current final answer", previous + "," + user + "," + toolRound + `,{"role":"assistant","content":"A new final answer."}`, ""},
		{"explicit final answer before tools", previous + "," + user + `,{"role":"assistant","phase":"final_answer","content":"Already finished."},` + toolRound, ""},
		{"unrecognized item", previous + "," + user + `,{"type":"unknown","content":"opaque"},` + toolRound, ""},
		{"unfinished previous answer", `{"role":"assistant","status":"incomplete","content":"Done"},` + user, ""},
		{"newer answer", previous + "," + user + `,{"role":"assistant","content":"Other"},` + user, "Other"},
		{"refusal", `{"role":"assistant","content":[{"type":"refusal","refusal":"No"}]},` + user, ""},
		{"oversize", `{"role":"assistant","content":"` + strings.Repeat("a", 1024) + `"},` + user, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := inspectQualityRequest([]byte(`{"input":[`+tc.items+`]}`), defaultQualityMinOutput).previousReply
			if got != tc.want {
				t.Fatalf("previous reply = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestRepeatedShortTextEvidence(t *testing.T) {
	const delta = `data: {"type":"response.output_text.delta","delta":"Done"}`
	const done = `data: {"type":"response.output_text.done","text":"Done"}`
	const message = `{"type":"message","content":[{"type":"output_text","text":"Done"}]}`
	const item = `data: {"type":"response.output_item.done","item":` + message + `}`
	const usage = `"usage":{"output_tokens":7,"output_tokens_details":{"reasoning_tokens":0}}`
	complete := func(fields string) string { return `data: {"type":"response.completed","response":{` + fields + `}}` }
	for _, tc := range []struct {
		name, effort, wire, wantRule string
	}{
		{"parts only", "low", sse(done, complete(usage)), qualityRepeatedShortTextRule},
		{"content part only", "low", sse(`data: {"type":"response.content_part.done","part":{"type":"output_text","text":"Done"}}`, complete(usage)), qualityRepeatedShortTextRule},
		{"item only", "low", sse(item, complete(usage)), qualityRepeatedShortTextRule},
		{"final snapshot only", "low", sse(complete(usage + `,"output":[` + message + `]`)), qualityRepeatedShortTextRule},
		{"overlapping representations", "low", sse(delta, done, item, complete(usage+`,"output":[`+message+`]`)), qualityRepeatedShortTextRule},
		{"longer final snapshot", "low", sse(delta, complete(usage+`,"output":[{"type":"message","content":[{"type":"output_text","text":"Done today"}]}]`)), qualityShortTextRule},
		{"prefix only", "low", sse(`data: {"type":"response.output_text.delta","delta":"Do"}`, complete(usage)), qualityShortTextRule},
		{"real reasoning", "low", sse(delta, `data: {"type":"response.reasoning_text.delta","delta":"reviewed"}`, complete(usage)), ""},
		{"missing reasoning count", "low", sse(delta, complete(`"usage":{"output_tokens":7}`)), ""},
		{"below floor", "low", sse(delta, complete(`"usage":{"output_tokens":3,"output_tokens_details":{"reasoning_tokens":0}}`)), ""},
		{"reasoning disabled", "none", sse(delta, complete(usage)), ""},
		{"tool in final output", "low", sse(delta, complete(usage+`,"output":[`+message+`,{"type":"function_call","name":"check","arguments":"{}"}]`)), ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			scan := qualityScanState{protocol: qualityProtocolResponses, reasoningEffort: tc.effort, replyMatch: qualityReplyMatch{previous: "Done"}}
			replay, verdict, obs, _, err := scan.peekQualityStream(t.Context(), io.NopCloser(strings.NewReader(tc.wire)), QualityRetryRuntime{}, time.Now())
			if err != nil {
				t.Fatal(err)
			}
			defer replay.Close()
			want := QualityDeliver
			if tc.wantRule != "" {
				want = QualityWithhold
			}
			if verdict != want || want == QualityWithhold && (obs.rule != tc.wantRule || obs.hasTextForPenalty()) {
				t.Fatalf("verdict=%s, rule=%s, want %s %s", verdict, obs.rule, want, tc.wantRule)
			}
		})
	}
}

func TestRepeatedShortResponsesFollowup(t *testing.T) {
	const start = `{"model":"grok-4.7","reasoning":{"effort":"%s"},"stream":true,"input":[{"role":"assistant","content":[{"type":"output_text","text":"Checks complete."}]},{"role":"user","content":"Continue."}`
	const request = start + `]}`
	const afterTools = start + `,
		{"type":"reasoning","summary":[{"type":"summary_text","text":"Find the entry"}]},
		{"type":"function_call","call_id":"one","name":"find","arguments":"{}"},
		{"type":"function_call_output","call_id":"one","output":"entry"},
		{"type":"reasoning","summary":[{"type":"summary_text","text":"Read the entry"}]},
		{"type":"function_call","call_id":"two","name":"read","arguments":"{}"},
		{"type":"function_call_output","call_id":"two","output":"data"}]`
	const clientTools = afterTools + `,"tools":[{"type":"function","name":"find"},{"type":"function","name":"read"}]}`
	const reply = `data: {"type":"response.output_text.delta","delta":"Checks complete."}`
	const zero = `data: {"type":"response.completed","response":{"usage":{"input_tokens":47656,"input_tokens_details":{"cached_tokens":47616},"output_tokens":7,"output_tokens_details":{"reasoning_tokens":0}}}}`
	bad := sse(reply, zero)
	afterToolsRepeat := sse(reply, `data: {"type":"response.completed","response":{"usage":{"input_tokens":48559,"input_tokens_details":{"cached_tokens":45568},"output_tokens":6,"output_tokens_details":{"reasoning_tokens":0}}}}`)
	reasoned := sse(reply, `data: {"type":"response.completed","response":{"usage":{"output_tokens":7,"output_tokens_details":{"reasoning_tokens":1}}}}`)
	distinctShort := sse(`data: {"type":"response.output_text.delta","delta":"Next check."}`,
		`data: {"type":"response.completed","response":{"usage":{"input_tokens":53870,"input_tokens_details":{"cached_tokens":53824},"output_tokens":7,"output_tokens_details":{"reasoning_tokens":0}}}}`)
	good := sse(`data: {"type":"response.reasoning_summary_text.delta","delta":"reviewed"}`, `data: {"type":"response.output_text.delta","delta":"Next check."}`, zero)
	for _, tc := range []struct {
		name, request, effort, first, second, policy string
		wantAttempts                                 int
		wantBody                                     string
	}{
		{"retry before hold timeout", request, "xhigh", bad, good, qualityRetryFailClosed, 2, good},
		{"second repeat on low effort", request, "low", bad, bad, qualityRetryFailClosed, 2, ""},
		{"fail open after one retry", request, "medium", bad, bad, qualityRetryFailOpen, 2, bad},
		{"different short answer", request, "high", distinctShort, good, qualityRetryFailClosed, 2, good},
		{"distinct short replies exhaust one retry", request, "xhigh", distinctShort, bad, qualityRetryFailClosed, 2, ""},
		{"six-token repeat after two tool rounds", clientTools, "xhigh", afterToolsRepeat, good, qualityRetryFailClosed, 2, good},
		{"second six-token repeat after tools", clientTools, "low", afterToolsRepeat, afterToolsRepeat, qualityRetryFailClosed, 2, ""},
		{"fresh answer after tools", clientTools, "low", good, bad, qualityRetryFailClosed, 1, good},
		{"reasoning on the current call", clientTools, "xhigh", reasoned, bad, qualityRetryFailClosed, 1, reasoned},
		{"hosted tools remain pinned", afterTools + `,"tools":[{"type":"web_search"}]}`, "medium", afterToolsRepeat, good, qualityRetryFailClosed, 1, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			response := func(wire string) scriptedBuildResponse {
				return scriptedBuildResponse{status: http.StatusOK, reasoningEffort: tc.effort, body: wire}
			}
			f := newQualityAttemptFixture(t, response(tc.first), response(tc.second), response(good))
			f.service.UpdateQualityRetry(QualityRetryRuntime{Enabled: true, AutoDisable: true, MaxAttempts: 6, OnExhausted: tc.policy})
			result, err := f.service.CreateResponse(t.Context(), Input{RequestID: "short-followup", ClientKey: f.key, PublicModel: "grok-4.7", Streaming: true, Body: []byte(fmt.Sprintf(tc.request, tc.effort))})
			if tc.wantBody == "" {
				var failure *UpstreamFailure
				if result != nil || !errors.As(err, &failure) || failure.HTTPStatus != http.StatusServiceUnavailable || failure.Code != ErrorQualityDegraded {
					t.Fatalf("expected quality rejection, result present=%t, err=%v", result != nil, err)
				}
			} else {
				if err != nil {
					t.Fatal(err)
				}
				defer result.Body.Close()
				wire, err := io.ReadAll(result.Body)
				result.Finalize(Usage{Reported: true, OutputTokens: 7}, "", "")
				if err != nil || result.StatusCode != http.StatusOK || string(wire) != tc.wantBody {
					t.Fatalf("status=%d, body=%s, err=%v", result.StatusCode, wire, err)
				}
			}
			attempts := f.adapter.Attempts()
			if len(attempts) != tc.wantAttempts {
				t.Fatalf("attempts=%v, want %d", attempts, tc.wantAttempts)
			}
			for _, id := range attempts {
				account, err := f.accounts.Get(t.Context(), id)
				if err != nil || !account.Enabled || account.CooldownUntil != nil {
					t.Fatalf("unexpected account penalty for %d, err=%v", id, err)
				}
			}
		})
	}
}

func TestDeliveredShortResponsesLogDecision(t *testing.T) {
	const request = `{"model":"grok-4.7","reasoning":{"effort":"high"},"stream":true,"input":"go on"}`
	short := scriptedBuildResponse{status: http.StatusOK, reasoningEffort: "high", body: sse(
		`data: {"type":"response.output_text.delta","delta":"Private reply"}`,
		`data: {"type":"response.completed","response":{"usage":{"input_tokens":53870,"output_tokens":7,"output_tokens_details":{"reasoning_tokens":0}}}}`,
	)}
	for _, tc := range []struct {
		name    string
		enabled bool
		floor   int64
		rule    string
	}{
		{"guard disabled", false, 4, ""},
		{"exhaustion permits delivery", true, 4, qualityShortTextRule},
		{"below configured short floor", true, 8, "short_output"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newQualityAttemptFixture(t, short)
			var logs strings.Builder
			f.service.SetLogger(slog.New(slog.NewJSONHandler(&logs, nil)))
			f.service.UpdateQualityRetry(QualityRetryRuntime{Enabled: tc.enabled, LateTextMinOutputTokens: tc.floor, OnExhausted: qualityRetryFailOpen})
			result, err := f.service.CreateResponse(t.Context(), Input{RequestID: "short-200", ClientKey: f.key, PublicModel: "grok-4.7", Streaming: true, Body: []byte(request)})
			if err != nil {
				t.Fatal(err)
			}
			defer result.Body.Close()
			if _, err := io.Copy(io.Discard, result.Body); err != nil {
				t.Fatal(err)
			}
			result.Finalize(Usage{Reported: true, OutputTokens: 7}, "", "")
			for line := range strings.SplitSeq(logs.String(), "\n") {
				if strings.Contains(line, `"msg":"quality_short_response_delivered"`) &&
					strings.Contains(line, `"request_id":"short-200"`) && strings.Contains(line, fmt.Sprintf(`"hold_applied":%t`, tc.enabled)) &&
					strings.Contains(line, fmt.Sprintf(`"rule":%q`, tc.rule)) && !strings.Contains(line, "Private reply") {
					return
				}
			}
			t.Fatalf("missing short-response decision for %s", tc.name)
		})
	}
}

func TestQualityRetryIsolatesUpstreamSession(t *testing.T) {
	const request = `{"model":"grok-4.7","reasoning":{"effort":"high"},"stream":true,"input":"explain the change"}`
	degraded := scriptedBuildResponse{status: http.StatusOK, reasoningEffort: "high", body: sse(
		`data: {"type":"response.output_text.delta","delta":"`+strings.Repeat("abcd", 40)+`"}`,
		`data: {"type":"response.completed","response":{"usage":{"output_tokens":40,"output_tokens_details":{"reasoning_tokens":0}}}}`,
	)}
	healthy := scriptedBuildResponse{status: http.StatusOK, reasoningEffort: "high", body: sse(
		`data: {"type":"response.reasoning_summary_text.delta","delta":"checked"}`,
		`data: {"type":"response.output_text.delta","delta":"healthy answer"}`,
		`data: {"type":"response.completed","response":{"usage":{"output_tokens":20,"output_tokens_details":{"reasoning_tokens":8}}}}`,
	)}
	f := newQualityAttemptFixture(t, degraded, healthy)
	f.service.UpdateQualityRetry(QualityRetryRuntime{Enabled: true, MaxAttempts: 2, MinOutputTokens: 8, OnExhausted: qualityRetryFailClosed})
	result, err := f.service.CreateResponse(t.Context(), Input{
		RequestID: "req-rotate-session", ClientKey: f.key, PublicModel: "grok-4.7", Streaming: true,
		PromptCacheSeed: "client-session", Body: []byte(request),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer result.Body.Close()
	if _, err := io.Copy(io.Discard, result.Body); err != nil {
		t.Fatal(err)
	}
	result.Finalize(Usage{Reported: true, OutputTokens: 20, ReasoningTokens: 8}, "resp-healthy", "")
	keys := f.adapter.PromptCacheKeys()
	idempotency := f.adapter.IdempotencyIDs()
	attempts := f.adapter.Attempts()
	if len(attempts) != 2 || attempts[0] == attempts[1] {
		t.Fatalf("attempts=%v", attempts)
	}
	if len(keys) != 2 || keys[0] == "" || keys[1] != nextQualityRetrySession(keys[0], 1) {
		t.Fatalf("prompt cache keys=%v", keys)
	}
	if len(idempotency) != 2 || idempotency[0] == "" || idempotency[0] == idempotency[1] {
		t.Fatalf("idempotency keys=%v", idempotency)
	}
}

func TestXHighShortTextQualityRequest(t *testing.T) {
	const rejectedText = "甲乙丙丁戊己庚辛壬癸子丑寅卯辰巳"
	const request = `{"model":"grok-4.7","reasoning":{"effort":"xhigh"},"stream":true,"input":[{"role":"user","content":[{"type":"input_text","text":"describe"},{"type":"input_image","image_url":"https://example.test/image"}]}],"tools":[{"type":"function","name":"lookup","parameters":{"type":"object"}}]}`
	shortText := scriptedBuildResponse{status: http.StatusOK, reasoningEffort: modeldomain.ReasoningEffortXHigh, body: sse(
		`data: {"type":"response.output_text.delta","delta":"`+rejectedText+`"}`,
		`data: {"type":"response.completed","response":{"usage":{"input_tokens":110038,"input_tokens_details":{"cached_tokens":110016},"output_tokens":16,"output_tokens_details":{"reasoning_tokens":0}}}}`,
	)}
	toolCall := scriptedBuildResponse{status: http.StatusOK, reasoningEffort: modeldomain.ReasoningEffortXHigh, body: sse(
		`data: {"type":"response.output_item.done","item":{"type":"function_call","id":"call_test","name":"lookup","arguments":"{\"value\":\"secret-test-argument\"}"}}`,
		`data: {"type":"response.completed","response":{"usage":{"output_tokens":16,"output_tokens_details":{"reasoning_tokens":7}}}}`,
	)}
	for _, test := range []struct {
		name          string
		last          scriptedBuildResponse
		wantRejection bool
	}{
		{"valid tool on retry", toolCall, false},
		{"both attempts rejected", shortText, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := newQualityAttemptFixture(t, shortText, test.last)
			f.service.UpdateQualityRetry(QualityRetryRuntime{Enabled: true, MaxAttempts: 2, MinOutputTokens: 8, OnExhausted: qualityRetryFailClosed})
			var logs strings.Builder
			f.service.SetLogger(slog.New(slog.NewJSONHandler(&logs, nil)))
			result, err := f.service.CreateResponse(t.Context(), Input{
				RequestID: "req-short-text", ClientKey: f.key, PublicModel: "grok-4.7", Streaming: true, Body: []byte(request),
			})
			if test.wantRejection {
				var failure *UpstreamFailure
				if result != nil || !errors.As(err, &failure) || failure.HTTPStatus != http.StatusServiceUnavailable || failure.Code != ErrorQualityDegraded {
					t.Fatalf("expected fail-closed quality rejection, got result=%v, error=%v", result, err)
				}
			} else {
				if err != nil {
					t.Fatal(err)
				}
				defer result.Body.Close()
				body, readErr := io.ReadAll(result.Body)
				result.Finalize(Usage{Reported: true, OutputTokens: 16}, "", "")
				if readErr != nil || result.StatusCode != http.StatusOK || string(body) != toolCall.body {
					t.Fatalf("unexpected downstream stream, status=%d, body=%q, err=%v", result.StatusCode, body, readErr)
				}
			}
			attempts := f.adapter.Attempts()
			if len(attempts) != 2 || attempts[0] != f.credentials[0].ID || attempts[1] != f.credentials[1].ID {
				t.Fatalf("unexpected upstream attempts %v", attempts)
			}
			var retry, delivered, rejected bool
			for line := range strings.Lines(logs.String()) {
				switch {
				case strings.Contains(line, `"msg":"quality_degraded_retry"`):
					retry = strings.Contains(line, `"rule":"missing_reasoning"`) && strings.Contains(line, `"estimated_visible_tokens":4`) && strings.Contains(line, `"reported_text_tokens":16`) && strings.Contains(line, `"explicit_zero_reasoning":true`)
				case strings.Contains(line, `"msg":"quality_retry_delivered"`):
					delivered = strings.Contains(line, `"rule":"tool_call"`) && strings.Contains(line, `"request_id":"req-short-text"`) && strings.Contains(line, `"quality_attempt":2`)
				case strings.Contains(line, `"msg":"quality_degraded_rejected"`):
					rejected = strings.Contains(line, `"rule":"missing_reasoning"`)
				}
			}
			if !retry || delivered == test.wantRejection || rejected != test.wantRejection {
				t.Fatalf("unexpected quality decisions: %s", logs.String())
			}
			if strings.Contains(logs.String(), rejectedText) || strings.Contains(logs.String(), "secret-test-argument") || strings.Contains(logs.String(), "example.test/image") {
				t.Fatal("quality diagnostic included request or response content")
			}
		})
	}
}

func TestZeroReasoningClientToolChecksEveryReasoningEffort(t *testing.T) {
	const local = `{"type":"shell","environment":{"type":"local"}}`
	const hosted = `{"type":"shell","environment":{"type":"container_auto"}}`
	const zeroTool = `data: {"type":"response.completed","response":{"output":[{"type":"shell_call","call_id":"unverified","status":"completed","action":{"commands":["pwd"]}}],"usage":{"input_tokens":222569,"input_tokens_details":{"cached_tokens":222528},"output_tokens":43,"output_tokens_details":{"reasoning_tokens":0}}}}`
	for _, tc := range []struct {
		name, effort, tool string
		wantReject         bool
	}{
		{name: "minimal", effort: "minimal", tool: local, wantReject: true},
		{name: "low", effort: "low", tool: local, wantReject: true},
		{name: "medium", effort: "medium", tool: local, wantReject: true},
		{name: "high", effort: "high", tool: local, wantReject: true},
		{name: "xhigh", effort: "xhigh", tool: local, wantReject: true},
		{name: "max", effort: "max", tool: local, wantReject: true},
		{name: "none disables reasoning check", effort: "none", tool: local},
		{name: "hosted shell", effort: "xhigh", tool: hosted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			response := scriptedBuildResponse{status: http.StatusOK, reasoningEffort: tc.effort, body: sse(zeroTool)}
			f := newQualityAttemptFixture(t, response)
			f.service.UpdateQualityRetry(QualityRetryRuntime{
				Enabled: true, MaxAttempts: 2, OnExhausted: qualityRetryFailClosed,
				MinOutputTokens: 8,
			})
			var logs strings.Builder
			f.service.SetLogger(slog.New(slog.NewJSONHandler(&logs, nil)))
			body := `{"model":"grok-4.7","reasoning":{"effort":"` + tc.effort + `"},"stream":true,"input":"inspect","tools":[` + tc.tool + `]}`
			result, err := f.service.CreateResponse(t.Context(), Input{
				RequestID: "tool-policy", ClientKey: f.key, PublicModel: "grok-4.7", Streaming: true, Body: []byte(body),
			})
			if tc.wantReject {
				var failure *UpstreamFailure
				if result != nil || !errors.As(err, &failure) || failure.HTTPStatus != http.StatusServiceUnavailable || failure.Code != ErrorQualityDegraded {
					t.Fatalf("expected pre-delivery quality rejection, result=%v err=%v", result, err)
				}
				if !strings.Contains(logs.String(), qualityZeroReasoningToolRule) {
					t.Fatalf("missing tool quality diagnostic: %s", logs.String())
				}
			} else {
				if err != nil {
					t.Fatal(err)
				}
				defer result.Body.Close()
				wire, readErr := io.ReadAll(result.Body)
				result.Finalize(Usage{Reported: true, OutputTokens: 43}, "", "")
				if readErr != nil || string(wire) != sse(zeroTool) {
					t.Fatalf("unexpected delivered tool turn: %q, %v", wire, readErr)
				}
			}
			if len(f.adapter.Attempts()) != 1 {
				t.Fatalf("single-account tool quality decision retried unexpectedly: attempts=%v", f.adapter.Attempts())
			}
			stored, getErr := f.accounts.Get(t.Context(), f.credentials[0].ID)
			if getErr != nil {
				t.Fatal(getErr)
			}
			if tc.wantReject {
				if !stored.Enabled || stored.CooldownUntil == nil || stored.LastError != lastErrorMissingThinking {
					t.Fatalf("tool quality decision must cool account: enabled=%v cooldown=%v last_error=%q", stored.Enabled, stored.CooldownUntil, stored.LastError)
				}
				records, _, err := f.audits.List(t.Context(), 0, 10)
				if err != nil {
					t.Fatal(err)
				}
				found := false
				for _, r := range records {
					if r.StatusCode == http.StatusOK && r.ErrorCode == ErrorQualityDegraded {
						found = true
						if r.InputTokens != 222569 || r.CachedInputTokens != 222528 {
							t.Fatalf("withheld attempt input=%d cached=%d", r.InputTokens, r.CachedInputTokens)
						}
					}
				}
				if !found {
					t.Fatal("missing withheld attempt audit")
				}
			} else if !stored.Enabled || stored.CooldownUntil != nil || stored.LastError != "" {
				t.Fatalf("reasoning-disabled or hosted tool must not be penalized: enabled=%v cooldown=%v last_error=%q", stored.Enabled, stored.CooldownUntil, stored.LastError)
			}
		})
	}
}

func TestAttemptLoopQualityHold(t *testing.T) {
	ctx := t.Context()
	noThink := sse(
		`data: {"choices":[{"delta":{"content":"`+strings.Repeat("abcd", 40)+`"}}]}`,
		`data: {"usage":{"completion_tokens":40,"completion_tokens_details":{"reasoning_tokens":0}}}`,
		"data: [DONE]",
	)
	thinking := sse(
		`data: {"choices":[{"delta":{"thinking_content":"plan the game"}}]}`,
		`data: {"choices":[{"delta":{"content":"good game after retry"}}]}`,
		`data: {"usage":{"completion_tokens":80,"completion_tokens_details":{"reasoning_tokens":40}}}`,
		"data: [DONE]",
	)
	fixture := newQualityAttemptFixture(t, scriptedBuildResponse{status: http.StatusOK}, scriptedBuildResponse{status: http.StatusOK, body: noThink}, scriptedBuildResponse{status: http.StatusOK, body: thinking})
	fixture.service.UpdateQualityRetry(QualityRetryRuntime{Enabled: true, MaxAttempts: 3, MinOutputTokens: 32, OnExhausted: qualityRetryFailOpen, HoldTimeout: time.Second})

	result, err := fixture.service.CreateChatCompletion(ctx, Input{
		RequestID: "req-quality-hold", ClientKey: fixture.key, PublicModel: "grok-4.6", Streaming: true,
		Body: []byte(`{"model":"grok-4.6","messages":[{"role":"user","content":"write a game"}],"stream":true}`),
	})
	if err != nil {
		t.Fatalf("attempt loop should deliver after withhold retry, err=%v", err)
	}
	if result.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", result.StatusCode)
	}
	body, _ := io.ReadAll(result.Body)
	result.Finalize(Usage{Reported: true, OutputTokens: 80, ReasoningTokens: 40}, "chat-ok", "")
	_ = result.Body.Close()
	if !strings.Contains(string(body), "good game after retry") || !strings.Contains(string(body), "thinking_content") {
		t.Fatalf("client must receive the second attempt body, got %s", body)
	}
	if strings.Contains(string(body), strings.Repeat("abcd", 40)) {
		t.Fatal("first no-think body must not be delivered")
	}
	credentials := fixture.credentials
	attempts := fixture.adapter.Attempts()
	if len(attempts) != 3 || attempts[0] != credentials[0].ID || attempts[1] != credentials[1].ID || attempts[2] != credentials[2].ID {
		t.Fatalf("expected empty+no-think account exclusion and retry, attempts=%#v", attempts)
	}
	if got := fixture.adapter.TransientRetries(); len(got) != 3 || got[0] != 0 || got[1] != 0 || got[2] != 0 {
		t.Fatalf("quality retries must not be reported as transient retries: %#v", got)
	}
	emptyAccount, err := fixture.accounts.Get(ctx, credentials[0].ID)
	if err != nil {
		t.Fatal(err)
	}
	if emptyAccount.FailureCount != 1 || emptyAccount.CooldownUntil == nil {
		t.Fatalf("empty stream account was not cooled: %#v", emptyAccount)
	}
	if remaining := time.Until(*emptyAccount.CooldownUntil); remaining < 14*time.Minute || remaining > 15*time.Minute+time.Minute {
		t.Fatalf("empty stream cooldown = %s, want about 15m", remaining)
	}
	noThinkingAccount, err := fixture.accounts.Get(ctx, credentials[1].ID)
	if err != nil {
		t.Fatal(err)
	}
	if !noThinkingAccount.Enabled || noThinkingAccount.LastError != lastErrorMissingThinking || noThinkingAccount.CooldownUntil == nil {
		t.Fatalf("missing-thinking account was not cooled: %#v", noThinkingAccount)
	}
	if remaining := time.Until(*noThinkingAccount.CooldownUntil); remaining < 11*time.Hour || remaining > 12*time.Hour+time.Minute {
		t.Fatalf("missing-thinking cooldown = %s, want about 12h", remaining)
	}
	logs, total, err := fixture.audits.List(ctx, 0, 20)
	if err != nil {
		t.Fatal(err)
	}
	var degraded, delivered bool
	for _, rec := range logs {
		if rec.ErrorCode == ErrorQualityDegraded && rec.AccountID != nil && *rec.AccountID == credentials[1].ID {
			degraded = true
		}
		if rec.RequestID == "req-quality-hold" && rec.ErrorCode == "" && rec.StatusCode == http.StatusOK {
			delivered = true
		}
	}
	if !degraded {
		t.Fatalf("first withhold must write quality_degraded, audits=%d total=%d", len(logs), total)
	}
	if !delivered {
		t.Fatalf("final delivered attempt missing from audits, total=%d", total)
	}
}

func TestQualityRejectionAfterSpendingLimitKeepsBothAttempts(t *testing.T) {
	ctx := t.Context()
	const requestID = "quality-after-402"
	fixture := newQualityAttemptFixture(t,
		scriptedBuildResponse{status: http.StatusPaymentRequired, body: `{"code":"personal-team-blocked:spending-limit","error":"quota exhausted"}`},
		scriptedBuildResponse{status: http.StatusOK, body: sse(
			`data: {"type":"response.output_text.delta","delta":"`+strings.Repeat("a", 32)+`"}`,
			`data: {"type":"response.completed","response":{"usage":{"output_tokens":38}}}`,
		)},
	)
	fixture.service.UpdateQualityRetry(QualityRetryRuntime{Enabled: true, OnExhausted: qualityRetryFailClosed, AccountCooldown: 24 * time.Hour})
	_, err := fixture.service.CreateResponse(ctx, Input{
		RequestID: requestID, PublicModel: "grok-4.6", ClientKey: fixture.key, Streaming: true,
		Body: []byte(`{"model":"grok-4.6","stream":true,"input":"hello"}`),
	})
	var failure *UpstreamFailure
	if !errors.As(err, &failure) || failure.HTTPStatus != http.StatusServiceUnavailable || failure.Code != ErrorQualityDegraded {
		t.Fatalf("final error = %v", err)
	}
	billingID, qualityID := fixture.credentials[0].ID, fixture.credentials[1].ID
	recoveries, err := fixture.accounts.GetQuotaRecoveries(ctx, []uint64{billingID, qualityID})
	if err != nil || len(recoveries) != 1 || recoveries[billingID].Status != accountdomain.QuotaRecoveryStatusExhausted {
		t.Fatalf("quota recoveries = %+v, error = %v", recoveries, err)
	}
	billing, err := fixture.accounts.Get(ctx, billingID)
	if err != nil || !billing.Enabled || billing.AuthStatus != accountdomain.AuthStatusActive || billing.CooldownUntil != nil || isMissingThinkingStrike(billing.LastError) {
		t.Fatalf("402 account acquired a quality or auth penalty: %+v, %v", billing, err)
	}
	quality, err := fixture.accounts.Get(ctx, qualityID)
	if err != nil || !quality.Enabled || quality.CooldownUntil == nil || time.Until(*quality.CooldownUntil) < 23*time.Hour || quality.LastError != lastErrorMissingThinking {
		t.Fatalf("confirmed quality penalty = %+v, %v", quality, err)
	}

	records, _, err := fixture.audits.List(ctx, 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	for _, record := range records {
		if record.RequestID != requestID || record.StatusCode != http.StatusServiceUnavailable {
			continue
		}
		detail, err := fixture.audits.Get(ctx, record.ID)
		if err != nil || len(detail.Attempts) != 2 {
			t.Fatalf("request audit attempts = %+v, error = %v", detail.Attempts, err)
		}
		first, last := detail.Attempts[0], detail.Attempts[1]
		if first.AccountID == nil || *first.AccountID != billingID || first.UpstreamStatusCode == nil || *first.UpstreamStatusCode != 402 || !strings.Contains(string(first.ResponseBody), "personal-team-blocked:spending-limit") {
			t.Fatalf("billing attempt = %+v", first)
		}
		if last.AccountID == nil || *last.AccountID != qualityID || last.Stage != "quality_hold" || last.TransportError != ErrorQualityDegraded {
			t.Fatalf("quality attempt = %+v", last)
		}
		if len(last.ErrorChain) != 1 || last.ErrorChain[0] != (audit.ErrorFrame{Type: "quality_rule", Message: "missing_reasoning"}) {
			t.Fatalf("missing quality rule in the request audit: %+v", last.ErrorChain)
		}
		return
	}
	t.Fatal("missing final request audit")
}

func TestQualityRequestReasoningAndEmptyOutput(t *testing.T) {
	const request = `{"model":"grok-4.7","reasoning":{"effort":"low"},"stream":true,"input":"hello"}`
	empty := sse(`data: {"type":"response.completed","response":{"output":[],"usage":{"output_tokens":5,"output_tokens_details":{"reasoning_tokens":0}}}}`)
	emptyWithUsage := sse(`data: {"type":"response.completed","response":{"output":[],"usage":{"output_tokens":1070,"output_tokens_details":{"reasoning_tokens":1069}}}}`)
	reasoned := sse(
		`data: {"type":"response.reasoning_summary_text.delta","delta":"checked"}`,
		`data: {"type":"response.output_text.delta","delta":"好"}`,
		`data: {"type":"response.completed","response":{"usage":{"output_tokens":1070,"output_tokens_details":{"reasoning_tokens":1069}}}}`,
	)
	unreasoned := sse(`data: {"type":"response.output_text.delta","delta":"`+strings.Repeat("word ", 40)+`"}`, `data: {"type":"response.completed"}`)
	for _, tc := range []struct {
		name, exhaustion string
		upstreams        []string
		wantBody         string
		wantAttempts     int
	}{
		{"deliver on first attempt", qualityRetryFailClosed, []string{reasoned, empty}, reasoned, 1},
		{"retry blank using another account", qualityRetryFailClosed, []string{empty, reasoned}, reasoned, 2},
		{"all blank fail closed", qualityRetryFailClosed, []string{emptyWithUsage, empty}, "", 2},
		{"all blank fail open", qualityRetryFailOpen, []string{empty, emptyWithUsage}, "", 2},
		{"keep a usable fail-open fallback", qualityRetryFailOpen, []string{unreasoned, empty}, unreasoned, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var upstreams []scriptedBuildResponse
			for _, wire := range tc.upstreams {
				upstreams = append(upstreams, scriptedBuildResponse{status: http.StatusOK, body: wire, reasoningEffort: "low"})
			}
			f := newQualityAttemptFixture(t, upstreams...)
			f.service.UpdateQualityRetry(QualityRetryRuntime{Enabled: true, AutoDisable: true, SoftTPS: 1, HardTPS: 2, OnExhausted: tc.exhaustion, MaxAttempts: 2, MinOutputTokens: 8})
			result, err := f.service.CreateResponse(t.Context(), Input{RequestID: "quality-reasoning", ClientKey: f.key, PublicModel: "grok-4.7", Streaming: true, Body: []byte(request)})
			if tc.wantBody == "" {
				var failure *UpstreamFailure
				if result != nil || !errors.As(err, &failure) || failure.HTTPStatus != http.StatusServiceUnavailable || failure.Code != ErrorQualityDegraded || failure.PublicMessage != errQualityEmptyStream.Error() {
					t.Fatalf("expected quality rejection, got result=%v err=%v", result, err)
				}
			} else {
				if err != nil {
					t.Fatal(err)
				}
				defer result.Body.Close()
				body, readErr := io.ReadAll(result.Body)
				if readErr != nil || string(body) != tc.wantBody {
					t.Fatalf("unexpected delivered body: %q, %v", body, readErr)
				}
				result.MarkFirstToken()
				usage := Usage{Reported: true, OutputTokens: 50}
				if tc.wantBody == reasoned {
					usage.OutputTokens, usage.ReasoningTokens = 1070, 1069
				}
				result.Finalize(usage, "", "")
			}
			if attempts := f.adapter.Attempts(); len(attempts) != tc.wantAttempts {
				t.Errorf("upstream attempts = %v, want %d", attempts, tc.wantAttempts)
			}
			for i, wire := range tc.upstreams[:tc.wantAttempts] {
				if wire == unreasoned {
					continue
				}
				account, err := f.accounts.Get(t.Context(), f.credentials[i].ID)
				if err != nil || !account.Enabled || account.CooldownUntil != nil {
					t.Errorf("account %d enabled=%t cooldown=%v err=%v", i, account.Enabled, account.CooldownUntil, err)
				}
			}
		})
	}
}

func TestQualityPenaltyRequiresCompletedText(t *testing.T) {
	text := sse(`data: {"type":"response.output_text.delta","delta":"` + strings.Repeat("a", 32) + `"}`)
	for _, tc := range []struct {
		name, wire, onExhausted string
		open, penalize, pause   bool
		deliveredUsage          *Usage
	}{
		{name: "stream cut off", wire: text},
		{name: "observation deadline", wire: text, open: true, pause: true},
		{name: "incomplete event", wire: text + sse(`data: {"type":"response.incomplete","response":{"usage":{"output_tokens":38}}}`)},
		{name: "only usage reported", wire: sse(`data: {"type":"response.completed","response":{"usage":{"output_tokens":38}}}`)},
		{name: "tool arguments billed", wire: sse(`data: {"type":"response.completed","response":{"output":[{"type":"function_call","call_id":"call_1","name":"get_time","arguments":"{}"}],"usage":{"output_tokens":38}}}`), deliveredUsage: &Usage{Reported: true, OutputTokens: 38}},
		{name: "short burst on fail-open", onExhausted: qualityRetryFailOpen, wire: sse(
			`data: {"type":"response.output_text.delta","delta":"ok"}`,
			`data: {"type":"response.completed","response":{"usage":{"output_tokens":1093,"output_tokens_details":{"reasoning_tokens":1092}}}}`,
		), deliveredUsage: &Usage{Reported: true, OutputTokens: 1093, ReasoningTokens: 1092}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			upstream := scriptedBuildResponse{status: http.StatusOK, body: tc.wire}
			if tc.open {
				reader, writer := io.Pipe()
				defer reader.Close()
				defer writer.Close()
				upstream.stream = reader
				go func() { _, _ = io.WriteString(writer, tc.wire) }()
			}
			fixture := newQualityAttemptFixture(t, upstream)
			fixture.service.UpdateQualityRetry(QualityRetryRuntime{
				Enabled: true, AutoDisable: true, OnExhausted: tc.onExhausted, HoldTimeout: 30 * time.Millisecond,
				SoftTPS: 1, HardTPS: 2,
			})
			result, err := fixture.service.CreateResponse(t.Context(), Input{
				RequestID: "quality-evidence", PublicModel: "grok-4.6", ClientKey: fixture.key, Streaming: true,
				Body: []byte(`{"model":"grok-4.6","stream":true,"input":"hello"}`),
			})
			if tc.deliveredUsage != nil {
				if err != nil {
					t.Fatal(err)
				}
				defer result.Body.Close()
				body, err := io.ReadAll(result.Body)
				if err != nil || string(body) != tc.wire {
					t.Fatalf("delivered response changed: %q, %v", body, err)
				}
				result.MarkFirstToken()
				time.Sleep(5 * time.Millisecond)
				result.Finalize(*tc.deliveredUsage, "", "")
			} else if !errors.Is(err, errQualityDegraded) {
				t.Fatalf("fail-closed error = %v", err)
			}
			stored, err := fixture.accounts.Get(t.Context(), fixture.credentials[0].ID)
			if err != nil {
				t.Fatal(err)
			}
			penalized := !stored.Enabled && isMissingThinkingStrike(stored.LastError)
			if penalized != tc.penalize {
				t.Fatalf("quality penalty=%v account=%+v", tc.penalize, stored)
			}
			if tc.pause {
				if !stored.Enabled || stored.CooldownUntil == nil || time.Until(*stored.CooldownUntil) > qualityObservationPause+time.Minute || isMissingThinkingStrike(stored.LastError) {
					t.Fatalf("observation pause = enabled %v until %v error %q", stored.Enabled, stored.CooldownUntil, stored.LastError)
				}
			} else if !tc.penalize && stored.CooldownUntil != nil {
				t.Fatalf("unfinished reply cooled the account: %+v", stored)
			}
		})
	}
}

func TestAttemptLoopQualityHoldFailOpenKeepsSingleAccountBody(t *testing.T) {
	ctx := context.Background()
	database, err := relational.OpenSQLite(ctx, filepath.Join(t.TempDir(), "quality-hold-single.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	if err := database.InitializeSchema(ctx); err != nil {
		t.Fatal(err)
	}
	accountRepo := relational.NewAccountRepository(database)
	modelRepo := relational.NewModelRepository(database)
	auditRepo := relational.NewAuditRepository(database)
	responseRepo := relational.NewResponseRepository(database)
	keyRepo := relational.NewClientKeyRepository(database)

	credential, _, err := accountRepo.UpsertByIdentity(ctx, accountdomain.Credential{
		Provider: accountdomain.ProviderBuild, Name: "quality-only", SourceKey: "quality-only",
		EncryptedAccessToken: "quality-only", EncryptedRefreshToken: "refresh-quality-only",
		ExpiresAt: time.Now().Add(time.Hour), Enabled: true, AuthStatus: accountdomain.AuthStatusActive,
		Priority: 200, MaxConcurrent: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := modelRepo.UpsertDiscovered(ctx, accountdomain.ProviderBuild, []string{"grok-4.6"}); err != nil {
		t.Fatal(err)
	}
	if err := modelRepo.ReplaceAccountCapabilities(ctx, credential.ID, []string{"grok-4.6"}, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	clientKey, err := keyRepo.Create(ctx, clientkey.Key{
		Name: "quality-single-key", Prefix: "qsingle", SecretHash: strings.Repeat("e", 64), EncryptedSecret: "encrypted",
		Enabled: true, RPMLimit: 120, MaxConcurrent: 8,
	})
	if err != nil {
		t.Fatal(err)
	}

	content := strings.Repeat("abcd", 40)
	noThink := sse(
		`data: {"choices":[{"delta":{"content":"`+content+`"}}]}`,
		`data: {"usage":{"completion_tokens":40,"completion_tokens_details":{"reasoning_tokens":0}}}`,
		"data: [DONE]",
	)
	adapter := &scriptedBuildAdapter{responses: map[uint64][]scriptedBuildResponse{
		credential.ID: {{status: http.StatusOK, body: noThink}},
	}}
	registry := provider.NewRegistry(adapter)
	sticky := memory.NewStickyStore()
	accountService := accountapp.NewService(accountRepo, auditRepo, memory.NewDeviceSessionStore(), sticky, registry, testCipher(t), nil)
	selector := NewSelector(accountRepo, memory.NewConcurrencyLimiter(), sticky, registry, time.Hour, time.Second, time.Minute)
	service := NewService(modelRepo, auditRepo, accountService, clientkeyapp.NewService(nil, nil, nil, 60, 4, nil), registry, selector, responseRepo, 999)
	service.UpdateQualityRetry(QualityRetryRuntime{
		Enabled: true, MaxAttempts: 6, MinOutputTokens: 32, OnExhausted: qualityRetryFailOpen, HoldTimeout: time.Second,
	})

	result, err := service.CreateChatCompletion(ctx, Input{
		RequestID: "req-quality-single", ClientKey: clientKey, PublicModel: "grok-4.6", Streaming: true,
		Body: []byte(`{"model":"grok-4.6","messages":[{"role":"user","content":"write a game"}],"stream":true}`),
	})
	if err != nil {
		t.Fatalf("fail-open should deliver the only account body, err=%v", err)
	}
	body, err := io.ReadAll(result.Body)
	if err != nil {
		t.Fatal(err)
	}
	result.Finalize(Usage{Reported: true, OutputTokens: 40}, "chat-single", "")
	_ = result.Body.Close()
	if !strings.Contains(string(body), content) {
		t.Fatalf("fail-open lost the held body: %s", body)
	}
	if attempts := adapter.Attempts(); len(attempts) != 1 || attempts[0] != credential.ID {
		t.Fatalf("single-account pool must not enter a fake retry, attempts=%#v", attempts)
	}
	cooled, err := accountRepo.Get(ctx, credential.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !cooled.Enabled || cooled.LastError != lastErrorMissingThinking || cooled.CooldownUntil == nil {
		t.Fatalf("delivered fail-open response must still cool the no-thinking account: %#v", cooled)
	}
}

func TestAttemptLoopQualityFailOpenFallbackAndTotalAttemptCap(t *testing.T) {
	ctx := context.Background()
	database, err := relational.OpenSQLite(ctx, filepath.Join(t.TempDir(), "quality-hold-fallback.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	if err := database.InitializeSchema(ctx); err != nil {
		t.Fatal(err)
	}
	accountRepo := relational.NewAccountRepository(database)
	modelRepo := relational.NewModelRepository(database)
	auditRepo := relational.NewAuditRepository(database)
	responseRepo := relational.NewResponseRepository(database)
	keyRepo := relational.NewClientKeyRepository(database)

	credentials := make([]accountdomain.Credential, 0, 7)
	for index := 0; index < 7; index++ {
		name := fmt.Sprintf("quality-fallback-%d", index)
		credential, _, createErr := accountRepo.UpsertByIdentity(ctx, accountdomain.Credential{
			Provider: accountdomain.ProviderBuild, Name: name, SourceKey: name,
			EncryptedAccessToken: name, EncryptedRefreshToken: "refresh-" + name,
			ExpiresAt: time.Now().Add(time.Hour), Enabled: true, AuthStatus: accountdomain.AuthStatusActive,
			Priority: 300 - index, MaxConcurrent: 1,
		})
		if createErr != nil {
			t.Fatal(createErr)
		}
		credentials = append(credentials, credential)
	}
	if err := modelRepo.UpsertDiscovered(ctx, accountdomain.ProviderBuild, []string{"grok-4.6"}); err != nil {
		t.Fatal(err)
	}
	for _, credential := range credentials {
		if err := modelRepo.ReplaceAccountCapabilities(ctx, credential.ID, []string{"grok-4.6"}, time.Now().UTC()); err != nil {
			t.Fatal(err)
		}
	}
	clientKey, err := keyRepo.Create(ctx, clientkey.Key{
		Name: "quality-fallback-key", Prefix: "qfallback", SecretHash: strings.Repeat("d", 64), EncryptedSecret: "encrypted",
		Enabled: true, RPMLimit: 120, MaxConcurrent: 8,
	})
	if err != nil {
		t.Fatal(err)
	}

	content := strings.Repeat("fallback", 24)
	responses := make(map[uint64][]scriptedBuildResponse, len(credentials))
	responses[credentials[0].ID] = []scriptedBuildResponse{{status: http.StatusOK, body: sse(
		`data: {"choices":[{"delta":{"content":"`+content+`"}}]}`,
		`data: {"usage":{"completion_tokens":48,"completion_tokens_details":{"reasoning_tokens":0}}}`,
		"data: [DONE]",
	)}}
	for _, credential := range credentials[1:] {
		responses[credential.ID] = []scriptedBuildResponse{{status: http.StatusInternalServerError, body: `{"error":"temporary"}`}}
	}
	adapter := &scriptedBuildAdapter{responses: responses}
	registry := provider.NewRegistry(adapter)
	sticky := memory.NewStickyStore()
	accountService := accountapp.NewService(accountRepo, auditRepo, memory.NewDeviceSessionStore(), sticky, registry, testCipher(t), nil)
	selector := NewSelector(accountRepo, memory.NewConcurrencyLimiter(), sticky, registry, time.Hour, time.Second, time.Minute)
	service := NewService(modelRepo, auditRepo, accountService, clientkeyapp.NewService(nil, nil, nil, 60, 4, nil), registry, selector, responseRepo, 999)
	service.UpdateQualityRetry(QualityRetryRuntime{
		Enabled: true, MaxAttempts: 6, MinOutputTokens: 32, OnExhausted: qualityRetryFailOpen, HoldTimeout: time.Second,
	})

	result, err := service.CreateChatCompletion(ctx, Input{
		RequestID: "req-quality-fallback", ClientKey: clientKey, PublicModel: "grok-4.6", Streaming: true,
		Body: []byte(`{"model":"grok-4.6","messages":[{"role":"user","content":"write a game"}],"stream":true}`),
	})
	if err != nil {
		t.Fatalf("fail-open should return the retained response after later failures: %v", err)
	}
	body, err := io.ReadAll(result.Body)
	if err != nil {
		t.Fatal(err)
	}
	result.Finalize(Usage{Reported: true, OutputTokens: 48}, "chat-fallback", "")
	_ = result.Body.Close()
	if !strings.Contains(string(body), content) {
		t.Fatalf("retained fail-open response was lost: %s", body)
	}
	if attempts := adapter.Attempts(); len(attempts) != 6 || attempts[0] != credentials[0].ID {
		t.Fatalf("requestRetry must cap real account attempts at 6, attempts=%#v", attempts)
	}
	logs, _, err := auditRepo.List(ctx, 0, 50)
	if err != nil {
		t.Fatal(err)
	}
	for _, record := range logs {
		if record.ErrorCode == ErrorQualityDegraded && record.AccountID != nil && *record.AccountID == credentials[0].ID {
			t.Fatal("the delivered fallback must not be audited as a discarded quality attempt")
		}
	}
}

func TestNormalizeQualityRetryDefaults(t *testing.T) {
	t.Parallel()
	got := normalizeQualityRetry(QualityRetryRuntime{Enabled: true})
	if !got.Enabled || got.MaxAttempts != 6 || got.MinOutputTokens != 8 || got.OnExhausted != qualityRetryFailClosed || got.HoldTimeout != 30*time.Second || got.AccountCooldown != 12*time.Hour || got.IdleAccountCooldown != 15*time.Minute || got.MinEncryptedBytes != defaultMinEncryptedBytes || got.EncryptedBytesPerReasoningToken != defaultEncryptedBytesPerReasoningToken {
		t.Fatalf("defaults = %#v", got)
	}
}

func TestQualityRequestIsMultiTurnContinuation(t *testing.T) {
	t.Parallel()
	for name, body := range map[string]string{
		"first turn":                 `{"model":"grok-4.7","input":"hello"}`,
		"assistant text only":        `{"model":"grok-4.7","input":[{"role":"assistant","content":"prior"},{"role":"user","content":"next"}]}`,
		"reasoning and tool history": `{"model":"grok-4.7","input":[{"type":"reasoning","encrypted_content":"opaque"},{"type":"function_call","call_id":"c1","name":"bash","arguments":"{}"},{"type":"function_call_output","call_id":"c1","output":"ok"}]}`,
		"previous response":          `{"model":"grok-4.7","previous_response_id":"resp_1","input":"next"}`,
	} {
		want := name == "reasoning and tool history" || name == "previous response"
		t.Run(name, func(t *testing.T) {
			if got := qualityRequestIsMultiTurnContinuation([]byte(body)); got != want {
				t.Fatalf("continuation = %v, want %v", got, want)
			}
		})
	}
}
