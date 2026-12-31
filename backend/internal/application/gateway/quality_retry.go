package gateway

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"

	accountdomain "github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/domain/audit"
	inferencedomain "github.com/chenyme/grok2api/backend/internal/domain/inference"
	modeldomain "github.com/chenyme/grok2api/backend/internal/domain/model"
	infraegress "github.com/chenyme/grok2api/backend/internal/infra/egress"
	neterrorpkg "github.com/chenyme/grok2api/backend/internal/pkg/neterror"
)

const (
	ErrorQualityDegraded                   = "quality_degraded"
	qualityRetryFailOpen                   = "fail_open"
	qualityRetryFailClosed                 = "fail_closed"
	defaultQualityMaxAttempts              = 6
	defaultQualityHoldTimeout              = 30 * time.Second
	defaultContinuationRecoveryAfter       = 2
	defaultContinuationRecoveryMaxAttempts = 1
	// Two accounts can fail on the same tool history before a third succeeds.
	// Beyond that, avoid spending the rest of the pool on this continuation.
	toolContinuationFailureLimit = 3
	// An observation timeout has no usage report, so the account only leaves
	// the current request. A few minutes keeps the next request from drawing it.
	qualityObservationPause = 3 * time.Minute
	// Once a reasoning request has already streamed a full answer with no
	// reasoning evidence, switch accounts without waiting out the rest of the
	// dump or the full hold window. Late reasoning that arrives inside this
	// grace still commits the original attempt.
	qualityDegradedSwitchGrace             = time.Second
	defaultQualityMinOutput                = int64(8)
	defaultLateTextMinOutput               = int64(4)
	defaultMinEncryptedBytes               = 256
	defaultEncryptedBytesPerReasoningToken = 4
	defaultMissingThinkingCooldown         = 12 * time.Hour
	lastErrorMissingThinking               = accountdomain.LastErrorMissingThinking
	lastErrorMissingThinkingDisabled       = accountdomain.LastErrorMissingThinkingDisabled
	// An empty stream that idles while held is treated as an account-quality
	// failure: the request can still rotate before any bytes reach the client.
	qualityIdleAccountCooldown = 15 * time.Minute
)

var (
	errQualityDegraded    = errors.New("上游响应缺少推理")
	errQualityEmptyStream = errors.New("上游流式响应为空")
)

// QualityRetryRuntime is the isolated request-path withhold/retry policy.
// Zero Enabled leaves production behavior unchanged.
type QualityRetryRuntime struct {
	Enabled                 bool
	MaxAttempts             int
	RetryBudget             time.Duration
	HoldTimeout             time.Duration
	MinOutputTokens         int64
	LateTextMinOutputTokens int64
	OnExhausted             string
	AutoDisable             bool
	AccountCooldown         time.Duration
	// IdleAccountCooldown is applied to truly empty upstream streams
	// (idle timeout / empty peek). Missing-thinking still uses AccountCooldown.
	IdleAccountCooldown             time.Duration
	MinEncryptedBytes               int
	EncryptedBytesPerReasoningToken int
	// ContinuationRecoveryEnabled enables one bounded upstream identity fork
	// after confirmed zero-reasoning failures on distinct accounts. It never
	// changes the client-facing session or request history.
	ContinuationRecoveryEnabled     bool
	ContinuationRecoveryAfter       int
	ContinuationRecoveryMaxAttempts int
	SoftTPS                         float64
	HardTPS                         float64
	MinGenerationMS                 int64
	FailClosed                      bool
}

// QualityStreamSignals is the hold classifier input. Tests drive this
// directly and via ObserveQualityChunk on SSE fixtures.
type QualityStreamSignals struct {
	HasThinking          bool
	HasReasoningDelta    bool
	HasReasoningSnapshot bool
	// ReasoningStarted is an empty reasoning item or the Chat SSE stub
	// `: grok2api-reasoning-start`. That is not proof of thinking: 降智
	// still emits the stub, then dumps visible tokens with usage 0.
	ReasoningStarted      bool
	VisibleTokens         int64
	ReportedTextTokens    int64 // Final, explicitly zero-reasoning usage attributable to text on a reasoning request.
	CheckPlainText        bool  // Native Responses text from a turn with an active reasoning effort.
	BareToolFence         bool  // Only a Markdown code fence after a client tool result.
	LatePlainText         bool  // The first text arrived after the upstream attempt's observation window.
	MatchesPreviousReply  bool  // A matching prefix while streaming, an exact match at completion.
	ExplicitZeroReasoning bool  // The completed Responses usage included reasoning_tokens: 0.
	ReasoningExpected     bool  // The selected effort requires reasoning evidence on this client tool turn.
	ReasoningEffort       string
	ReasoningTokens       int64
	OutputTokens          int64
	EncryptedBytes        int
	EncryptedFloor        int64
	UsageReported         bool
	HasTextTiming         bool // The scanner saw actual text, even if the measured span is zero.
	MixedOutput           bool // Tool arguments, refusals and non-text payloads have different usage semantics.
	VisibleFlushMS        int64
	Terminal              bool
	Completed             bool // Explicit successful protocol completion, unlike a cutoff or bare EOF.
	ToolCall              bool // A tool invocation observed in the response.
	OtherOutput           bool // A non-text result, such as media or an explicit protocol error.
	HoldExpired           bool
}

// QualityVerdict is the hold decision for one upstream stream.
type QualityVerdict string

const (
	QualityWait     QualityVerdict = "wait"
	QualityDeliver  QualityVerdict = "deliver"
	QualityWithhold QualityVerdict = "withhold"
)

// QualityRetryAction is what the attempt loop does with a withhold verdict.
type QualityRetryAction string

const (
	QualityActionDeliver     QualityRetryAction = "deliver"
	QualityActionDeliverLast QualityRetryAction = "deliver_last"
	QualityActionRetry       QualityRetryAction = "retry"
	QualityActionReject      QualityRetryAction = "reject"
)

func normalizeQualityRetry(cfg QualityRetryRuntime) QualityRetryRuntime {
	if cfg.MaxAttempts <= 0 {
		cfg.MaxAttempts = defaultQualityMaxAttempts
	}
	if cfg.HoldTimeout <= 0 {
		cfg.HoldTimeout = defaultQualityHoldTimeout
	}
	if cfg.MinOutputTokens <= 0 {
		cfg.MinOutputTokens = defaultQualityMinOutput
	}
	if cfg.LateTextMinOutputTokens <= 0 {
		cfg.LateTextMinOutputTokens = defaultLateTextMinOutput
	}
	if cfg.AccountCooldown <= 0 {
		cfg.AccountCooldown = defaultMissingThinkingCooldown
	}
	if cfg.IdleAccountCooldown <= 0 {
		cfg.IdleAccountCooldown = qualityIdleAccountCooldown
	}
	if cfg.MinEncryptedBytes <= 0 {
		cfg.MinEncryptedBytes = defaultMinEncryptedBytes
	}
	if cfg.EncryptedBytesPerReasoningToken <= 0 {
		cfg.EncryptedBytesPerReasoningToken = defaultEncryptedBytesPerReasoningToken
	}
	if cfg.ContinuationRecoveryAfter <= 0 {
		cfg.ContinuationRecoveryAfter = defaultContinuationRecoveryAfter
	}
	if cfg.ContinuationRecoveryMaxAttempts <= 0 {
		cfg.ContinuationRecoveryMaxAttempts = defaultContinuationRecoveryMaxAttempts
	}
	if cfg.ContinuationRecoveryMaxAttempts > defaultContinuationRecoveryMaxAttempts {
		cfg.ContinuationRecoveryMaxAttempts = defaultContinuationRecoveryMaxAttempts
	}
	if cfg.SoftTPS <= 0 {
		cfg.SoftTPS = audit.DefaultDegradeSoftTPS
	}
	if cfg.HardTPS <= cfg.SoftTPS {
		cfg.HardTPS = audit.DefaultDegradeHardTPS
	}
	if cfg.MinGenerationMS <= 0 {
		cfg.MinGenerationMS = audit.DefaultDegradeMinGenMS
	}
	cfg.OnExhausted = normalizeQualityExhaustionPolicy(cfg.OnExhausted)
	return cfg
}

func (s *Service) UpdateQualityRetry(cfg QualityRetryRuntime) {
	normalized := normalizeQualityRetry(cfg)
	s.qualityRetry.Store(&normalized)
	if s.selector != nil {
		s.selector.SetThinkingRecovery(normalized.Enabled)
	}
}

func (s *Service) qualityRetryConfig() QualityRetryRuntime {
	if s == nil {
		return normalizeQualityRetry(QualityRetryRuntime{})
	}
	if value := s.qualityRetry.Load(); value != nil {
		return *value
	}
	return normalizeQualityRetry(QualityRetryRuntime{})
}

// estimateRetry includes the first attempt and time spent routing. It only
// gates a new attempt, so a slow stream can still finish and be verified.
func (cfg QualityRetryRuntime) estimateRetry(elapsed time.Duration, attempts int) (estimate time.Duration, fits bool) {
	if attempts <= 0 || cfg.RetryBudget <= 0 {
		return 0, true
	}
	estimate = elapsed / time.Duration(attempts)
	return estimate, elapsed < cfg.RetryBudget && estimate <= cfg.RetryBudget-elapsed
}

// encryptedThinkingFloor is max(minBytes, reasoningTokens*bytesPerToken).
// A non-empty stub such as "gAAAA-cipher" is not thinking.
func encryptedThinkingFloor(minBytes, bytesPerToken int, reasoningTokens int64) int64 {
	if minBytes <= 0 {
		minBytes = defaultMinEncryptedBytes
	}
	if bytesPerToken <= 0 {
		bytesPerToken = defaultEncryptedBytesPerReasoningToken
	}
	floor := int64(minBytes)
	if reasoningTokens > 0 {
		if reasoningTokens > math.MaxInt64/int64(bytesPerToken) {
			return math.MaxInt64
		}
		need := reasoningTokens * int64(bytesPerToken)
		if need > floor {
			floor = need
		}
	}
	return floor
}

// ClassifyQualityHold decides whether a held stream may be forwarded.
func ClassifyQualityHold(sig QualityStreamSignals, minOutput int64) QualityVerdict {
	verdict, _ := classifyQualityHold(sig, minOutput, defaultLateTextMinOutput)
	return verdict
}

func classifyQualityHold(sig QualityStreamSignals, minOutput, lateTextMinOutput int64) (QualityVerdict, string) {
	if minOutput <= 0 {
		minOutput = defaultQualityMinOutput
	}
	// A pure client tool call is an intermediate control turn, but every active
	// reasoning effort must be checked before it reaches the client.
	// Once the client executes a bad call, its output becomes part of every later
	// stateless continuation and the original quality failure cannot be undone.
	if sig.ReasoningExpected && !sig.HasThinking && sig.ReasoningTokens == 0 && sig.VisibleTokens < minOutput {
		if !sig.Terminal {
			if sig.HoldExpired {
				return QualityWithhold, "observation_timeout"
			}
			return QualityWait, ""
		}
		if sig.Completed && sig.ToolCall && sig.ExplicitZeroReasoning && sig.OutputTokens >= minOutput {
			return QualityWithhold, qualityZeroReasoningToolRule
		}
	}
	// A completed pure tool call without a zero-reasoning violation is
	// still a valid intermediate control turn and must be delivered unchanged.
	if sig.Completed && sig.ToolCall && sig.VisibleTokens == 0 {
		return QualityDeliver, "tool_call"
	}
	if verdict, rule := checkTextReasoning(sig, minOutput); rule != "" {
		return verdict, rule
	}
	if sig.HasReasoningDelta {
		return QualityDeliver, "reasoning_delta"
	}
	if sig.HasReasoningSnapshot {
		return QualityDeliver, "reasoning_text"
	}
	hasOutput := sig.VisibleTokens > 0 || sig.OtherOutput
	if sig.HasThinking && (hasOutput || sig.Terminal) {
		return QualityDeliver, "encrypted_reasoning"
	}
	if (sig.ToolCall || sig.OtherOutput || sig.MixedOutput) && hasOutput && sig.ReasoningTokens > 0 {
		return QualityDeliver, "non_text_output"
	}
	if sig.VisibleTokens == 0 {
		if sig.Terminal {
			if sig.OtherOutput {
				return QualityDeliver, "semantic_output"
			}
			if sig.OutputTokens > 0 || sig.ReasoningTokens > 0 {
				return QualityWithhold, qualityEmptyOutputRule
			}
		}
		return QualityWait, ""
	}
	// A few visible tokens cannot settle a reasoning request. Its usage or
	// reasoning may arrive in a separate frame after the observation timeout.
	if !sig.Terminal && (sig.LatePlainText || (sig.CheckPlainText && sig.VisibleTokens < minOutput)) {
		return QualityWait, ""
	}
	output := sig.VisibleTokens
	if sig.Completed {
		output = max(output, sig.ReportedTextTokens)
	}
	if !sig.Terminal && !sig.HoldExpired {
		return QualityWait, ""
	}
	if sig.Completed && sig.CheckPlainText && sig.ExplicitZeroReasoning && sig.BareToolFence {
		return QualityWithhold, qualityBareFenceRule
	}
	if output < minOutput {
		if sig.Completed && sig.ExplicitZeroReasoning && sig.ReportedTextTokens >= lateTextMinOutput {
			if sig.MatchesPreviousReply {
				return QualityWithhold, qualityRepeatedShortTextRule
			}
			if sig.LatePlainText {
				return QualityWithhold, qualityLateShortTextRule
			}
			return QualityWithhold, qualityShortTextRule
		}
		return QualityDeliver, "short_output"
	}
	if !sig.Terminal {
		return QualityWithhold, "observation_timeout"
	}
	if sig.EncryptedBytes > 0 && sig.VisibleTokens >= minOutput {
		return QualityWithhold, "cipher_drool"
	}
	return QualityWithhold, "missing_reasoning"
}

// Report only a bounded category. The read error may contain upstream data.
func qualityPeekFailureCode(err error, clientCanceled bool) string {
	switch {
	case clientCanceled:
		return "request_canceled"
	case errors.Is(err, errQualityEmptyStream):
		return "upstream_stream_empty"
	case neterrorpkg.IsUpstreamStreamIdleTimeout(err):
		return "upstream_stream_idle_timeout"
	case neterrorpkg.IsUpstreamResponseEmpty(err):
		return "upstream_response_empty"
	case neterrorpkg.IsUpstreamOutputLoop(err):
		return "upstream_output_loop"
	case errors.Is(err, neterrorpkg.ErrUpstreamStreamIncomplete):
		return "upstream_stream_incomplete"
	case errors.Is(err, context.DeadlineExceeded):
		return "upstream_timeout"
	default:
		return "upstream_stream_interrupted"
	}
}

// qualityPeekAbortError prefers the idle-timeout cause over a plain
// context.Canceled so the attempt loop can retry instead of treating the
// abort as a client 499.
func qualityPeekAbortError(ctx context.Context, err error) error {
	if ctx != nil {
		if cause := context.Cause(ctx); neterrorpkg.IsUpstreamStreamIdleTimeout(cause) {
			return cause
		}
	}
	if neterrorpkg.IsUpstreamStreamIdleTimeout(err) {
		return err
	}
	if err != nil {
		return err
	}
	if ctx != nil {
		return ctx.Err()
	}
	return nil
}

// isClientRequestCancel reports a real client disconnect. Upstream idle
// timeouts cancel the same context and must not be classified as 499.
func isClientRequestCancel(ctx context.Context, err error) bool {
	return neterrorpkg.IsClientRequestCancel(ctx, err)
}

// DecideQualityRetry caps withhold recovery at maxAttempts (default 6:
// original + five extra accounts). The last withhold
// (attemptIndex == maxAttempts-1) is fail-open unless OnExhausted is fail_closed.
func DecideQualityRetry(verdict QualityVerdict, attemptIndex, maxAttempts int, onExhausted string) QualityRetryAction {
	if verdict != QualityWithhold {
		return QualityActionDeliver
	}
	if maxAttempts <= 0 {
		maxAttempts = defaultQualityMaxAttempts
	}
	if attemptIndex < 0 {
		attemptIndex = 0
	}
	if attemptIndex < maxAttempts-1 {
		return QualityActionRetry
	}
	// attemptIndex == maxAttempts-1 (or past it): do not retry again.
	if normalizeQualityExhaustionPolicy(onExhausted) == qualityRetryFailClosed {
		return QualityActionReject
	}
	return QualityActionDeliverLast
}

// BoundQualityRetry turns a Retry into DeliverLast/Reject when the routing
// loop has no remaining account slot, so the already-held body is not dropped
// on continue-into-exhausted-loop.
func BoundQualityRetry(action QualityRetryAction, hasNextRoutingAttempt bool, onExhausted string) QualityRetryAction {
	if action != QualityActionRetry || hasNextRoutingAttempt {
		return action
	}
	if normalizeQualityExhaustionPolicy(onExhausted) == qualityRetryFailClosed {
		return QualityActionReject
	}
	return QualityActionDeliverLast
}

func normalizeQualityExhaustionPolicy(value string) string {
	if strings.EqualFold(strings.TrimSpace(value), qualityRetryFailOpen) {
		return qualityRetryFailOpen
	}
	return qualityRetryFailClosed
}

// QualityCommit is the single attempt-loop decision for a held stream.
type QualityCommit struct {
	Action   QualityRetryAction
	Audit    bool
	KeepBody bool
}

// CommitQualityHold is the shipped withhold/retry/commit unit. The attempt
// loop must not re-derive this from Decide+Bound+switch.
func CommitQualityHold(verdict QualityVerdict, qualityAttempt, maxAttempts int, hasNextRouting bool, onExhausted string) QualityCommit {
	action := BoundQualityRetry(
		DecideQualityRetry(verdict, qualityAttempt, maxAttempts, onExhausted),
		hasNextRouting,
		onExhausted,
	)
	switch action {
	case QualityActionRetry, QualityActionReject:
		return QualityCommit{Action: action, Audit: true, KeepBody: false}
	case QualityActionDeliverLast:
		return QualityCommit{Action: action, Audit: false, KeepBody: true}
	default:
		return QualityCommit{Action: QualityActionDeliver, Audit: false, KeepBody: true}
	}
}

func shouldHoldQualityStream(input Input, ownership *inferencedomain.ResponseOwnership, route modeldomain.Route, operation audit.Operation, cfg QualityRetryRuntime) bool {
	if !cfg.Enabled || !input.Streaming || input.ForcedEgressNodeID != 0 || input.skipQualityHold {
		return false
	}
	switch operation {
	case audit.OperationChat, audit.OperationResponses, audit.OperationMessages, "":
	default:
		return false
	}
	// Context compaction is a system summary operation, not a normal reasoning
	// turn. Holding it can quarantine a healthy account for producing the
	// expected summary without streamed reasoning. Keep both compaction forms
	// excluded even if a caller reaches this gate without skipQualityHold.
	if isResponsesCompactionRequest(input.Body) {
		return false
	}
	if route.Provider != accountdomain.ProviderBuild && route.Provider != accountdomain.ProviderConsole {
		return false
	}
	// TUI commonly declares tools and follow-ups carry previous_response_id.
	// They still need quality classification, but replay safety is decided
	// separately: detecting a degraded response must not imply that an
	// account-bound or side-effecting request can run on another account.
	if qualityRequestDisablesReasoning(input.Body) {
		return false
	}
	if modeldomain.SupportsReasoningForProvider(route.Provider, input.PublicModel) {
		return true
	}
	return modeldomain.SupportsReasoningForProvider(route.Provider, route.UpstreamModel)
}

type qualityRequest struct {
	lastReasoning    [32]byte
	standalone       bool
	store            bool
	checkSummary     bool
	defaultSummary   bool
	requireFunction  bool
	declaresFunction bool
	explicitFunction bool
	hosted           bool
	toolRetryChoice  string
	revision         *toolRevision
	localShell       bool
	hostedShell      bool
	longToolHistory  bool
	coding           bool
	largeToolInput   bool
	preferToolBudget bool
	bareToolResume   bool
	shortFollowup    bool
	handoffFollowup  bool
	agentAction      bool
	agentTools       agentToolSchema
	compatTools      bool
	hasToolResult    bool
	afterToolResult  bool
	evidence         turnEvidence
	hasTestShell     bool
	previousReply    string
}

func (tools qualityRequest) canReplay(ownership *inferencedomain.ResponseOwnership) bool {
	return ownership == nil && !tools.hosted
}

func inspectQualityRequest(body []byte, minOutput int64) qualityRequest {
	var request qualityRequest
	var payload map[string]any
	if json.Unmarshal(body, &payload) != nil || payload == nil {
		return request
	}
	request.store, _ = payload["store"].(bool)
	request.standalone = standaloneUserPrompt(payload)
	if raw, exists := payload["web_search_options"]; exists && raw != nil {
		request.hosted = true
	}
	if raw, exists := payload["mcp_servers"]; exists && raw != nil {
		servers, ok := raw.([]any)
		if !ok || len(servers) > 0 {
			request.hosted = true
		}
	}
	request.observeTools(payload["tools"])
	if payload["tool_choice"] == "none" {
		request.declaresFunction = false
	}
	if reasoning, ok := payload["reasoning"].(map[string]any); ok {
		if reasoning["effort"] == "xhigh" || reasoning["effort"] == "high" {
			summary, explicit := reasoning["summary"]
			request.defaultSummary = !explicit
			switch summary {
			case "auto", "concise", "detailed":
				request.checkSummary = true
			}
		}
	}
	items, _ := payload["input"].([]any)
	if !request.hosted {
		request.toolRetryChoice = requestedToolRetryChoice(payload, items)
		request.explicitFunction = requiresDeclaredFunction(payload)
		request.requireFunction = request.toolRetryChoice == "required" || request.explicitFunction
	}
	request.previousReply = previousShortReply(items, minOutput)
	// Responses Tool Search can load declarations later in the request. Only
	// inspect additional_tools items; arbitrary user/schema objects may also
	// contain a field named "tools" and must not affect the retry policy.
	results := 0
	var lastReasoning string
	for _, rawItem := range items {
		item, _ := rawItem.(map[string]any)
		kind := jsonNodeString(item["type"])
		if kind == "reasoning" {
			lastReasoning, _ = item["encrypted_content"].(string)
		}
		if kind == "additional_tools" {
			request.observeTools(item["tools"])
			continue
		}
		// A later user message starts a new turn, even with tools in the history.
		request.afterToolResult = isQualityToolResult(kind)
		if request.afterToolResult {
			results++
		}
	}
	request.hasToolResult = results > 0
	if lastReasoning != "" && !request.hosted && !request.store && payload["conversation"] == nil && payload["previous_response_id"] == nil {
		request.lastReasoning = sha256.Sum256([]byte(lastReasoning))
	}
	if request.declaresFunction && !request.hosted && !request.store {
		if action := requestedAgentAction(payload, items); action != "" {
			request.agentAction = true
			request.agentTools = agentParameters(payload["tools"], action)
		}
	}
	// Heavily tool-driven conversations are especially sensitive to early
	// text-only stops. Count actual result items, never text inside a message.
	request.preferToolBudget = request.declaresFunction && !request.hosted && !request.store &&
		payload["previous_response_id"] == nil && payload["conversation"] == nil
	request.coding = request.coding && !request.hosted && !request.store && payload["tool_choice"] != "none" &&
		payload["previous_response_id"] == nil && payload["conversation"] == nil
	request.largeToolInput = request.preferToolBudget && len(body) >= 128<<10 && payload["tool_choice"] != "none"
	request.bareToolResume = request.preferToolBudget && request.hasToolResult &&
		bareToolResume(items) && pairedClientFunctions(payload["tools"], items)
	if choice := payload["tool_choice"]; request.preferToolBudget && (request.afterToolResult || request.hasTestShell) && (choice == nil || choice == "auto") {
		if payload["truncation"] != "auto" && payload["context_management"] == nil && payload["background"] == nil &&
			(payload["store"] == nil || payload["store"] == false) {
			if request.afterToolResult {
				request.evidence = inspectTurnEvidence(payload["tools"], items)
			} else if firstVerificationStep(payload, items) {
				request.evidence = missingCheck
			}
		}
	}
	// History volume affects capacity planning only. A short conversation
	// with paired client calls has the same evidence as a long one.
	request.longToolHistory = results >= 64 && request.preferToolBudget
	if request.hasToolResult && request.preferToolBudget {
		if choice := payload["tool_choice"]; choice == nil || choice == "auto" {
			if request.afterToolResult {
				// Only the background monitor can use this signal, and only
				// after the selector confirms a change of bound account.
				request.handoffFollowup = pairedClientFunctions(payload["tools"], items)
			} else {
				// A new user turn following another short assistant message.
				request.shortFollowup = strings.TrimSpace(previousShortReply(items, 64)) != "" && pairedClientFunctions(payload["tools"], items)
			}
		}
	}
	if request.afterToolResult && !request.hosted {
		request.revision = inspectToolRevision(payload, items)
	}
	return request
}

func isQualityToolResult(kind string) bool {
	switch kind {
	case "function_call_output", "custom_tool_call_output", "apply_patch_call_output",
		"local_shell_call_output", "shell_call_output", "tool_search_output", "mcp_tool_call_output":
		return true
	}
	return false
}

// Find the assistant answer immediately before the current user turn. The
// current turn can span several model calls as the client returns tool results.
func previousShortReply(items []any, minOutput int64) string {
	// Longer text already meets the regular floor of one token per four runes.
	maxBytes := minOutput * 4 * utf8.UTFMax
	sawUser := false
	toolContinuation := false
	for i := len(items) - 1; i >= 0; i-- {
		item, _ := items[i].(map[string]any)
		kind := jsonNodeString(item["type"])
		if isQualityToolResult(kind) {
			if sawUser {
				return ""
			}
			toolContinuation = true
			continue
		}
		switch kind {
		case "additional_tools":
			continue
		case "reasoning", "function_call", "custom_tool_call", "apply_patch_call",
			"local_shell_call", "shell_call", "tool_search_call", "file_search_call", "web_search_call",
			"code_interpreter_call", "image_generation_call", "mcp_call", "mcp_list_tools",
			"mcp_approval_request", "mcp_approval_response":
			if sawUser || !toolContinuation {
				return ""
			}
			continue
		case "", "message":
		default:
			return ""
		}
		switch jsonNodeString(item["role"]) {
		case "system", "developer":
			continue
		case "user":
			sawUser = true
			continue
		case "assistant":
			if !sawUser && toolContinuation && jsonNodeString(item["phase"]) != "final_answer" {
				continue
			}
			calls, _ := item["tool_calls"].([]any)
			refusal, _ := item["refusal"].(string)
			if !sawUser || len(calls) > 0 || item["function_call"] != nil || refusal != "" {
				return ""
			}
			if status := jsonNodeString(item["status"]); status != "" && status != "completed" {
				return ""
			}
		default:
			return ""
		}
		if content, ok := item["content"].(string); ok && int64(len(content)) <= maxBytes {
			return content
		}
		parts, _ := item["content"].([]any)
		var text strings.Builder
		for _, raw := range parts {
			part, _ := raw.(map[string]any)
			switch jsonNodeString(part["type"]) {
			case "text", "input_text", "output_text":
			default:
				return ""
			}
			value, ok := part["text"].(string)
			if !ok || int64(len(value))+int64(text.Len()) > maxBytes {
				return ""
			}
			text.WriteString(value)
		}
		return text.String()
	}
	return ""
}

func (tools *qualityRequest) observeTools(value any) {
	declared, _ := value.([]any)
	for _, rawTool := range declared {
		tool, ok := rawTool.(map[string]any)
		if !ok {
			continue
		}
		kind := jsonNodeString(tool["type"])
		tools.coding = tools.coding || codingTool(kind, tool)
		switch kind {
		case "function":
			tools.declaresFunction = true
			tools.hasTestShell = tools.hasTestShell || testShell(jsonNodeString(tool["name"]))
		case "", "custom", "local_shell", "apply_patch", "tool_search":
			// These declarations only ask the model to return a call. Execution
			// happens in the client after the held response is committed.
			continue
		case "shell":
			environment, _ := tool["environment"].(map[string]any)
			if jsonNodeString(environment["type"]) == "local" {
				tools.localShell = true
			} else {
				tools.hostedShell = true
				tools.hosted = true
			}
		case "namespace":
			tools.observeTools(tool["tools"])
		default:
			// Default to no replay for every server/native tool, including types
			// added by future protocol versions that this gateway does not know yet.
			tools.hosted = true
		}
	}
}

func jsonNodeString(value any) string {
	text, _ := value.(string)
	return strings.ToLower(strings.TrimSpace(text))
}

func qualityRequestDisablesReasoning(body []byte) bool {
	var payload map[string]json.RawMessage
	if json.Unmarshal(body, &payload) != nil {
		return false
	}
	if jsonStringEquals(payload["reasoning_effort"], modeldomain.ReasoningEffortNone) {
		return true
	}
	for _, key := range []string{"reasoning", "output_config", "thinking"} {
		var nested map[string]json.RawMessage
		if json.Unmarshal(payload[key], &nested) != nil {
			continue
		}
		if jsonStringEquals(nested["effort"], modeldomain.ReasoningEffortNone) || jsonStringEquals(nested["type"], "disabled") {
			return true
		}
		var budget *int64
		if raw, ok := nested["budget_tokens"]; ok && json.Unmarshal(raw, &budget) == nil && budget != nil && *budget == 0 {
			return true
		}
	}
	return jsonStringEquals(payload["thinking"], "disabled")
}

func jsonStringEquals(raw json.RawMessage, want string) bool {
	var value string
	return json.Unmarshal(raw, &value) == nil && strings.EqualFold(strings.TrimSpace(value), want)
}

// qualityRequestIsMultiTurnContinuation identifies history that needs to
// retain its logical session on retry. Tool results are tracked separately
// because a reasoning item alone is not evidence of a tool continuation.
func qualityRequestIsMultiTurnContinuation(body []byte) bool {
	if len(body) == 0 {
		return false
	}
	var payload map[string]json.RawMessage
	if json.Unmarshal(body, &payload) != nil || payload == nil {
		return false
	}
	var previousID string
	if raw, ok := payload["previous_response_id"]; ok && json.Unmarshal(raw, &previousID) == nil && strings.TrimSpace(previousID) != "" {
		return true
	}
	if rawInput, ok := payload["input"]; ok {
		var items []map[string]json.RawMessage
		if json.Unmarshal(rawInput, &items) == nil {
			for _, item := range items {
				var itemType, role string
				_ = json.Unmarshal(item["type"], &itemType)
				_ = json.Unmarshal(item["role"], &role)
				kind := strings.ToLower(strings.TrimSpace(itemType))
				if isQualityToolResult(kind) {
					return true
				}
				switch kind {
				case "function_call", "custom_tool_call", "reasoning", "compaction", "tool_result", "local_shell_call", "shell_call", "apply_patch_call", "mcp_call":
					return true
				}
				switch strings.ToLower(strings.TrimSpace(role)) {
				case "tool", "function":
					return true
				}
			}
		}
	}
	if rawMessages, ok := payload["messages"]; ok {
		var messages []map[string]json.RawMessage
		if json.Unmarshal(rawMessages, &messages) == nil {
			for _, message := range messages {
				var role string
				_ = json.Unmarshal(message["role"], &role)
				switch strings.ToLower(strings.TrimSpace(role)) {
				case "tool", "function":
					return true
				}
			}
		}
	}
	return false
}

// A configured session recovery still gets its probe within the routing and
// quality budgets, even when it starts after the usual third account.
func (cfg QualityRetryRuntime) toolContinuationLimit(promptCacheKey string) int {
	limit := toolContinuationFailureLimit
	if cfg.ContinuationRecoveryEnabled && promptCacheKey != "" {
		limit = max(limit, cfg.ContinuationRecoveryAfter+1)
	}
	return min(limit, cfg.MaxAttempts)
}

func (s *Service) pauseAfterObservationTimeout(ctx context.Context, requestID string, credential accountdomain.Credential) {
	writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), finalizationTimeout)
	defer cancel()
	if err := s.selector.pauseAfterObservationTimeout(writeCtx, credential, qualityObservationPause); err != nil {
		s.logger.Warn("quality_observation_pause_failed", "request_id", requestID, "account_id", credential.ID, "error", err)
		return
	}
	s.logger.Info("quality_observation_pause", "request_id", requestID, "account_id", credential.ID, "cooldown", qualityObservationPause.String())
}

func (s *Service) applyMissingThinkingPenalty(ctx context.Context, requestID string, credential accountdomain.Credential, cooldown time.Duration, autoDisable bool) {
	writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), finalizationTimeout)
	defer cancel()
	action, err := s.selector.markMissingThinking(writeCtx, credential, cooldown, autoDisable)
	if err != nil {
		s.logger.Error("quality_degraded_penalty_failed", "request_id", requestID, "account_id", credential.ID, "error", err)
		return
	}
	switch action {
	case missingThinkingPenaltyDisabled:
		s.logger.Info("quality_degraded_disabled", "request_id", requestID, "account_id", credential.ID)
	case missingThinkingPenaltyCooled:
		s.logger.Info("quality_degraded_cooldown", "request_id", requestID, "account_id", credential.ID, "cooldown", cooldown.String())
	}
}

func (s *Service) applyOutputSpeedPenalty(ctx context.Context, record audit.Record, credential accountdomain.Credential, cfg QualityRetryRuntime, exempt bool) error {
	// Both explicit and TUI compaction are classified in the audit record.
	// Reported reasoning can account for most of the billed output, even when
	// all visible text arrives in one packet.
	if record.Operation == audit.OperationCompaction || record.ReasoningTokens > 0 {
		return nil
	}
	if !cfg.Enabled || !cfg.AutoDisable || exempt || credential.Provider != accountdomain.ProviderBuild || !record.Streaming || record.FirstTokenMS == nil || record.OutputTokens < cfg.MinOutputTokens || !auditRequestSucceeded(record.StatusCode, record.ErrorCode) {
		return nil
	}
	class, tps, _ := audit.ClassifyOutputSpeed(record.OutputTokens, record.ReasoningTokens, *record.FirstTokenMS, record.DurationMS, cfg.SoftTPS, cfg.HardTPS, cfg.MinGenerationMS, cfg.FailClosed)
	if class == "" {
		return nil
	}
	if err := s.selector.disableAccount(ctx, credential); err != nil {
		return err
	}
	s.logger.Info("quality_degraded_disabled", "request_id", record.RequestID, "account_id", credential.ID, "class", class, "output_tps", tps)
	return nil
}

func (s *Service) recordQualityDegraded(ctx context.Context, base audit.Record, credential accountdomain.Credential, usage Usage, startedAt time.Time, trace *infraegress.Trace, provider accountdomain.Provider) {
	s.recordWithheldResponse(ctx, base, credential, usage, startedAt, trace, provider, ErrorQualityDegraded)
}

func (s *Service) recordWithheldResponse(ctx context.Context, base audit.Record, credential accountdomain.Credential, usage Usage, startedAt time.Time, trace *infraegress.Trace, provider accountdomain.Provider, code string) {
	record := base
	record.EventID = newAuditEventID()
	accountID := credential.ID
	record.AccountID = &accountID
	record.AccountName = credential.Name
	record.StatusCode = http.StatusOK
	record.ErrorCode = code
	recordWithheldUsage(&record, usage)
	record.DurationMS = time.Since(startedAt).Milliseconds()
	record.CreatedAt = time.Now().UTC()
	applyAuditEgress(&record, trace, provider)
	writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), finalizationTimeout)
	defer cancel()
	if err := s.audits.Create(writeCtx, record); err != nil {
		s.logger.Error(code+"_audit_failed", "event_id", record.EventID, "request_id", record.RequestID, "error", err)
	}
}

// Keep upstream consumption visible for diagnostics without charging the client.
func recordWithheldUsage(record *audit.Record, usage Usage) {
	record.OutputTokens = usage.OutputTokens
	record.ReasoningTokens = usage.ReasoningTokens
	record.ReasoningTokensReported = &usage.ReasoningTokensReported
	record.TotalTokens = usage.TotalTokens
	record.InputTokens = usage.InputTokens
	record.CachedInputTokens = usage.CachedInputTokens
	if usage.Reported {
		record.UsageSource = audit.UsageSourceUpstream
	}
}
