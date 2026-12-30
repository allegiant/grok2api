package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/chenyme/grok2api/backend/internal/domain/audit"
	modeldomain "github.com/chenyme/grok2api/backend/internal/domain/model"
	"github.com/chenyme/grok2api/backend/internal/infra/provider"
)

const (
	qualityProtocolChat                = "chat"
	qualityProtocolResponses           = "responses"
	qualityProtocolAnthropic           = "anthropic"
	qualityReasoningSSEComment         = ": grok2api-reasoning-start"
	qualityReasoningEvidenceSSEComment = ": grok2api-reasoning-evidence"
	qualityHoldMaxBufferBytes          = 4 << 20
	qualityBufferLimitRule             = "observation_buffer_limit"
	qualityEmptyOutputRule             = "empty_output"
	qualityBareFenceRule               = "bare_tool_code_fence"
	qualityZeroReasoningToolRule       = "tool_call_zero_reasoning"
	qualityShortTextRule               = "short_text_zero_reasoning"
	qualityLateShortTextRule           = "late_short_text_zero_reasoning"
	qualityRepeatedShortTextRule       = "repeated_short_text_zero_reasoning"
)

type qualityScanState struct {
	continuation                    *continuationSample
	verifyReport                    bool
	strictUsage                     bool
	validCompletion                 bool
	reportDeltas                    strings.Builder
	protocol                        string
	awaitToolChoice                 bool
	completedTextOnly               bool
	reasoningEffort                 string
	defaultReasoningEffort          string
	textDeadline                    time.Time // Set only for native Responses with a known reasoning effort.
	replyMatch                      qualityReplyMatch
	revision                        toolRevisionScan
	fence                           qualityFenceScan
	finalZeroReasoningOutput        *int64
	nonTextOutput                   bool // Non-text evidence other than a client tool call or its arguments.
	clientToolOutput                bool
	completedClientTool             bool
	onlyEncryptedReasoning          bool
	reasoningExpected               bool
	localShell                      bool
	pending                         []byte
	hasReasoningDelta               bool
	hasReasoningSnapshot            bool
	reasoningStarted                bool
	visibleRunes                    int
	aggregateRunes                  int
	hasVisibleText                  bool
	otherOutput                     bool
	toolCall                        bool
	reasoningTokens                 int64
	reportedZeroReasoning           bool
	outputTokens                    int64
	encryptedBytes                  int
	minEncryptedBytes               int
	encryptedBytesPerReasoningToken int
	usage                           Usage
	responseID                      string
	terminal                        bool
	completed                       bool
	messageStopReason               string
	holdExpired                     bool
	firstVisibleAt                  time.Time
	lastVisibleAt                   time.Time
	firstToolAt                     time.Time
}

type qualityObservation struct {
	Usage
	tail                 *qualityTail
	retryToolChoice      bool
	resubmissionWindowMS *int64
	rule                 string
	minOutputTokens      int64
	signals              QualityStreamSignals
}

func (o qualityObservation) hasCompletedText() bool {
	return o.signals.Completed && o.signals.VisibleTokens > 0
}

func (o qualityObservation) hasTextForPenalty() bool {
	return o.hasCompletedText() && o.rule != qualityZeroReasoningToolRule && !o.isShortTextRetry()
}

// penalizesAccount reports a finished reply that explicitly lacked reasoning.
// An observation timeout has no usage report, so it rotates without a cooldown.
func (o qualityObservation) penalizesAccount() bool {
	return !o.needsVerification() && (o.rule == qualityZeroReasoningToolRule || o.hasTextForPenalty())
}

// isConfirmedContinuationFailure requires a completed protocol response with
// explicit zero reasoning. Observation timeouts and incomplete streams do not
// qualify for an upstream identity recovery probe.
func (o qualityObservation) isConfirmedContinuationFailure() bool {
	if o.rule != "missing_reasoning" && o.rule != qualityZeroReasoningToolRule {
		return false
	}
	return o.signals.Terminal && o.signals.Completed && o.signals.UsageReported &&
		o.signals.ExplicitZeroReasoning && o.signals.ReasoningTokens == 0
}

func (o qualityObservation) isShortTextRetry() bool {
	switch o.rule {
	case qualityShortTextRule, qualityLateShortTextRule, qualityRepeatedShortTextRule, qualityBareFenceRule:
		return true
	}
	return false
}

func (o qualityObservation) LogValue() slog.Value {
	var toolWindow slog.Attr
	if o.resubmissionWindowMS != nil {
		toolWindow = slog.Int64("resubmission_window_ms", *o.resubmissionWindowMS)
	}
	return slog.GroupValue(
		slog.String("rule", o.rule),
		toolWindow,
		slog.Bool("reasoning_started", o.signals.ReasoningStarted),
		slog.Bool("reasoning_delta", o.signals.HasReasoningDelta),
		slog.Bool("reasoning_snapshot", o.signals.HasReasoningSnapshot),
		slog.Bool("text_timed", o.signals.HasTextTiming),
		slog.Bool("mixed_output", o.signals.MixedOutput),
		slog.Bool("usage_reported", o.signals.UsageReported),
		slog.Int64("min_output_tokens", o.minOutputTokens),
		slog.Int64("output_tokens", o.signals.OutputTokens),
		slog.Int64("reasoning_tokens", o.signals.ReasoningTokens),
		slog.Bool("explicit_zero_reasoning", o.signals.ExplicitZeroReasoning),
		slog.Bool("plain_text_checked", o.signals.CheckPlainText),
		slog.Bool("late_plain_text", o.signals.LatePlainText),
		slog.Int64("estimated_visible_tokens", o.signals.VisibleTokens),
		slog.Int64("reported_text_tokens", o.signals.ReportedTextTokens),
		slog.String("reasoning_effort", o.signals.ReasoningEffort),
		slog.Int("encrypted_bytes", o.signals.EncryptedBytes),
		slog.Int64("encrypted_floor", o.signals.EncryptedFloor),
		slog.Int64("visible_flush_ms", o.signals.VisibleFlushMS),
		slog.Bool("terminal", o.signals.Terminal),
		slog.Bool("completed", o.signals.Completed),
		slog.Bool("tool_call", o.signals.ToolCall),
		slog.Bool("hold_expired", o.signals.HoldExpired),
	)
}

func (s *qualityScanState) classify(sig QualityStreamSignals, cfg QualityRetryRuntime) (QualityVerdict, qualityObservation) {
	verdict, rule := classifyQualityHold(sig, cfg.MinOutputTokens, cfg.LateTextMinOutputTokens)
	// Only an explicitly rejected answer warrants delaying genuine reasoning
	// to check the final call. Diagnostic matches must not delay handoff.
	checkTool := s.revision.request != nil && s.reasoningExpected && !s.nonTextOutput && !sig.OtherOutput && sig.VisibleTokens == 0
	if checkTool && !sig.Terminal && s.revision.request.onRepeat == qualityRepeatedSubmissionRule {
		if verdict == QualityDeliver {
			verdict, rule = QualityWait, ""
		}
	} else if checkTool && sig.Completed && sig.ReasoningExpected && sig.ToolCall {
		verdict, rule = s.revision.classify(sig, verdict, rule)
	} else if s.awaitToolChoice && sig.HoldExpired && !sig.Terminal && sig.HasReasoningDelta {
		verdict, rule = QualityDeliver, "reasoning_delta"
	}
	// A completed response can spend every output token on private reasoning.
	// Keep the normal empty-output retry and never penalize the account for it.
	if rule == "encrypted_reasoning" && s.onlyEncryptedReasoning && sig.Completed &&
		sig.UsageReported && sig.OutputTokens > 0 && sig.OutputTokens == sig.ReasoningTokens &&
		sig.VisibleTokens == 0 && !sig.OtherOutput && !sig.ToolCall && !s.clientToolOutput {
		verdict, rule = QualityWithhold, qualityEmptyOutputRule
	}
	observation := qualityObservation{Usage: s.usage, rule: rule, minOutputTokens: cfg.MinOutputTokens, signals: sig}
	if rule == qualityRequestedRetryRule && !s.firstToolAt.IsZero() {
		// Measure the upstream tool events before replay. The client-facing
		// first token can be only a millisecond away from finalization.
		ms := time.Since(s.firstToolAt).Milliseconds()
		observation.resubmissionWindowMS = &ms
	}
	// Give an opted-in same-account tool retry priority over a text anomaly.
	if s.awaitToolChoice && (verdict == QualityDeliver || observation.needsVerification()) && !sig.HoldExpired && !s.clientToolOutput &&
		!s.nonTextOutput && !sig.OtherOutput && !sig.ToolCall {
		if !sig.Terminal {
			return QualityWait, observation
		}
		observation.retryToolChoice = sig.Completed && s.completedTextOnly && sig.ReasoningTokens > 0
	}
	if rule == qualityBareFenceRule {
		observation.minOutputTokens = 0 // This rule depends on content alone, regardless of length.
	} else if observation.isShortTextRetry() {
		observation.minOutputTokens = cfg.LateTextMinOutputTokens
	}
	return verdict, observation
}

type qualityReadResult struct {
	data []byte
	err  error
}

// qualityReadPump is the sole reader of the upstream body. It lets the hold
// timer win while an upstream Read is blocked, then remains the continuation
// reader for the response body after the held prefix is replayed.
type qualityReadPump struct {
	source    io.ReadCloser
	results   chan qualityReadResult
	done      chan struct{}
	closeOnce sync.Once
	pending   []byte
	finalErr  error
}

func newQualityReadPump(source io.ReadCloser) *qualityReadPump {
	pump := &qualityReadPump{
		source:  source,
		results: make(chan qualityReadResult),
		done:    make(chan struct{}),
	}
	go pump.run()
	return pump
}

func (p *qualityReadPump) run() {
	defer close(p.results)
	buf := make([]byte, 4096)
	for {
		n, err := p.source.Read(buf)
		if n == 0 && err == nil {
			continue
		}
		result := qualityReadResult{err: err}
		if n > 0 {
			result.data = append([]byte(nil), buf[:n]...)
		}
		select {
		case p.results <- result:
		case <-p.done:
			return
		}
		if err != nil {
			return
		}
	}
}

func (p *qualityReadPump) Read(dst []byte) (int, error) {
	for len(p.pending) == 0 {
		if p.finalErr != nil {
			return 0, p.finalErr
		}
		result, ok := <-p.results
		if !ok {
			p.finalErr = io.EOF
			return 0, io.EOF
		}
		p.pending = result.data
		p.finalErr = result.err
		if len(p.pending) == 0 && p.finalErr != nil {
			return 0, p.finalErr
		}
	}
	n := copy(dst, p.pending)
	p.pending = p.pending[n:]
	return n, nil
}

func (p *qualityReadPump) Close() error {
	var err error
	p.closeOnce.Do(func() {
		close(p.done)
		err = p.source.Close()
	})
	return err
}

func qualityProtocolForOperation(operation audit.Operation) string {
	switch operation {
	case audit.OperationChat:
		return qualityProtocolChat
	case audit.OperationMessages:
		return qualityProtocolAnthropic
	default:
		return qualityProtocolResponses
	}
}

func (s *qualityScanState) signals() QualityStreamSignals {
	// Visible tokens come only from streamed content deltas (chat content /
	// responses output_text / message items). Do not lift from
	// usage.output − usage.reasoning: chat often reports completion_tokens
	// that still include reasoning, which made dumps look like long answers.
	var visible int64
	if s.hasVisibleText {
		visible = int64((max(s.visibleRunes, s.aggregateRunes) + 3) / 4)
	}
	output := s.outputTokens
	if s.usage.Reported && s.usage.OutputTokens > output {
		output = s.usage.OutputTokens
	}
	// Keep stream evidence separate from reported usage so a usage-only frame
	// cannot turn an empty response into a successful reply.
	reasoningTokens := s.reasoningTokens
	floor := encryptedThinkingFloor(s.minEncryptedBytes, s.encryptedBytesPerReasoningToken, reasoningTokens)
	hasThinking := s.hasReasoningDelta || s.hasReasoningSnapshot || int64(s.encryptedBytes) >= floor
	checkPlainText := !s.textDeadline.IsZero() && !s.nonTextOutput && !s.clientToolOutput && !s.otherOutput
	var reportedText int64
	if checkPlainText && s.finalZeroReasoningOutput != nil && visible > 0 && !hasThinking {
		reportedText = *s.finalZeroReasoningOutput
	}
	var flushMS int64
	if !s.firstVisibleAt.IsZero() {
		flushMS = s.lastVisibleAt.Sub(s.firstVisibleAt).Milliseconds()
	}
	return QualityStreamSignals{
		HasThinking:           hasThinking,
		HasReasoningDelta:     s.hasReasoningDelta,
		HasReasoningSnapshot:  s.hasReasoningSnapshot,
		ReasoningStarted:      s.reasoningStarted || hasThinking,
		VisibleTokens:         visible,
		ReportedTextTokens:    reportedText,
		CheckPlainText:        checkPlainText,
		BareToolFence:         s.fence.bare(),
		LatePlainText:         checkPlainText && s.hasVisibleText && !s.firstVisibleAt.Before(s.textDeadline),
		MatchesPreviousReply:  checkPlainText && s.replyMatch.matches(s.terminal),
		ExplicitZeroReasoning: s.finalZeroReasoningOutput != nil || s.completed && s.reportedZeroReasoning && reasoningTokens == 0,
		ReasoningExpected:     s.reasoningExpected && s.clientToolOutput && !s.nonTextOutput && (!s.completed || s.completedClientTool),
		ReasoningEffort:       s.reasoningEffort,
		ReasoningTokens:       reasoningTokens,
		OutputTokens:          output,
		EncryptedBytes:        s.encryptedBytes,
		EncryptedFloor:        floor,
		UsageReported:         s.usage.Reported,
		HasTextTiming:         !s.firstVisibleAt.IsZero(),
		MixedOutput:           s.nonTextOutput || s.clientToolOutput,
		VisibleFlushMS:        flushMS,
		Terminal:              s.terminal,
		Completed:             s.completed,
		ToolCall:              s.toolCall,
		OtherOutput:           s.otherOutput,
		HoldExpired:           s.holdExpired,
	}
}

// ObserveQualityChunk feeds one SSE chunk into the hold classifier state.
// This is the shipped scanner used by peekQualityStream.
func ObserveQualityChunk(state *qualityScanState, chunk []byte) {
	if state == nil || len(chunk) == 0 {
		return
	}
	state.pending = append(state.pending, chunk...)
	for {
		index := bytes.IndexByte(state.pending, '\n')
		if index < 0 {
			if len(state.pending) > 1<<20 && !state.strictUsage {
				if state.continuation != nil {
					state.continuation.invalid = true
				}
				state.nonTextOutput = true
				state.pending = nil
			}
			return
		}
		line := bytes.TrimSpace(state.pending[:index])
		state.pending = state.pending[index+1:]
		if len(line) == 0 {
			continue
		}
		if bytes.Equal(line, []byte(qualityReasoningSSEComment)) {
			// Timing stub only. 降智 still emits this, then usage.reasoning_tokens=0.
			state.reasoningStarted = true
			continue
		}
		if bytes.HasPrefix(line, []byte(qualityReasoningEvidenceSSEComment)) {
			// Protocol converters cannot expose encrypted_content in every public
			// JSON contract. This internal SSE comment preserves its byte length so
			// short stubs cannot bypass the ciphertext floor.
			state.reasoningStarted = true
			value := strings.TrimSpace(strings.TrimPrefix(string(line), qualityReasoningEvidenceSSEComment))
			if count, err := strconv.Atoi(value); err == nil && count > state.encryptedBytes {
				state.encryptedBytes = count
			}
			continue
		}
		if !bytes.HasPrefix(line, []byte("data:")) {
			continue
		}
		payload := bytes.TrimSpace(bytes.TrimPrefix(line, []byte("data:")))
		if bytes.Equal(payload, []byte("[DONE]")) {
			if (state.strictUsage || state.verifyReport) && !state.terminal {
				// Responses still owes a terminal event. A bare sentinel
				// cannot authorize delivery of partial text or arguments.
				continue
			}
			if state.protocol == qualityProtocolChat && !state.terminal {
				state.completed = true
			}
			state.terminal = true
			continue
		}
		observeQualityPayload(state, payload)
	}
}

func observeQualityPayload(state *qualityScanState, payload []byte) {
	switch state.protocol {
	case qualityProtocolChat:
		observeQualityChat(state, payload)
	case qualityProtocolAnthropic:
		observeQualityAnthropic(state, payload)
	default:
		observeQualityResponses(state, payload)
	}
}

func observeQualityChat(state *qualityScanState, payload []byte) {
	var event struct {
		ID      string           `json:"id"`
		Model   string           `json:"model"`
		Error   *json.RawMessage `json:"error"`
		Choices []struct {
			Delta struct {
				Content          string                            `json:"content"`
				Refusal          string                            `json:"refusal"`
				Reasoning        string                            `json:"reasoning"`
				ReasoningContent string                            `json:"reasoning_content"`
				ThinkingContent  string                            `json:"thinking_content"`
				Audio            struct{ Data, Transcript string } `json:"audio"`
				ToolCalls        []struct {
					Function struct{ Name string } `json:"function"`
					Custom   struct{ Name string } `json:"custom"`
				} `json:"tool_calls"`
				FunctionCall struct{ Name string } `json:"function_call"`
			} `json:"delta"`
			FinishReason string `json:"finish_reason"`
		} `json:"choices"`
		Usage *struct {
			PromptTokens            int64 `json:"prompt_tokens"`
			CompletionTokens        int64 `json:"completion_tokens"`
			TotalTokens             int64 `json:"total_tokens"`
			CompletionTokensDetails struct {
				ReasoningTokens *int64 `json:"reasoning_tokens"`
			} `json:"completion_tokens_details"`
		} `json:"usage"`
	}
	if json.Unmarshal(payload, &event) != nil {
		return
	}
	if state.responseID == "" {
		state.responseID = event.ID
	}
	if event.Error != nil {
		state.terminal = true
		state.otherOutput = true
	}
	if event.Usage != nil {
		state.usage.Reported = true
		state.usage.InputTokens = event.Usage.PromptTokens
		state.usage.OutputTokens = event.Usage.CompletionTokens
		if count := event.Usage.CompletionTokensDetails.ReasoningTokens; count != nil {
			state.usage.ReasoningTokensReported = *count >= 0
			state.usage.ReasoningTokens = *count
			state.reportedZeroReasoning = *count == 0
		}
		state.usage.TotalTokens = event.Usage.TotalTokens
		state.usage.ResponseModel = event.Model
		state.outputTokens = event.Usage.CompletionTokens
		state.reasoningTokens = max(state.reasoningTokens, state.usage.ReasoningTokens)
	}
	for _, choice := range event.Choices {
		delta := choice.Delta
		if strings.TrimSpace(delta.Reasoning) != "" || strings.TrimSpace(delta.ReasoningContent) != "" || strings.TrimSpace(delta.ThinkingContent) != "" {
			state.hasReasoningDelta = true
		}
		if delta.Content != "" {
			noteVisibleContent(state, delta.Content)
		}
		if delta.Refusal != "" {
			state.nonTextOutput = true
			noteVisibleContent(state, delta.Refusal)
		}
		if strings.TrimSpace(delta.Audio.Data) != "" || strings.TrimSpace(delta.Audio.Transcript) != "" {
			state.otherOutput = true
		}
		if delta.FunctionCall.Name != "" {
			state.toolCall = true
		}
		for _, call := range delta.ToolCalls {
			if call.Function.Name != "" || call.Custom.Name != "" {
				state.toolCall = true
			}
		}
		if choice.FinishReason != "" {
			state.completed = choice.FinishReason == "stop" || choice.FinishReason == "tool_calls" || choice.FinishReason == "function_call"
			if !state.completed {
				state.otherOutput = true
			}
			// A text completion may have a separate usage chunk before [DONE].
			state.terminal = !state.completed || !state.hasVisibleText || event.Usage != nil
		}
	}
	if state.completed && event.Usage != nil {
		state.terminal = true
	}
}

type qualityResponsesContent struct {
	Type    string `json:"type"`
	Text    string `json:"text"`
	Refusal string `json:"refusal"`
}

type qualityResponsesOutputItem struct {
	ID               string                    `json:"id"`
	Role             string                    `json:"role"`
	CallID           string                    `json:"call_id"`
	Name             string                    `json:"name"`
	Status           string                    `json:"status"`
	Arguments        *json.RawMessage          `json:"arguments"`
	Input            *json.RawMessage          `json:"input"`
	Type             string                    `json:"type"`
	Execution        json.RawMessage           `json:"execution"`
	Environment      json.RawMessage           `json:"environment"`
	EncryptedContent string                    `json:"encrypted_content"`
	Summary          json.RawMessage           `json:"summary"`
	Content          []qualityResponsesContent `json:"content"`
}

// Responses can carry the same text in deltas, completed text parts, and message
// snapshots. Compare each representation independently without retaining a second
// copy of the reply or counting a snapshot twice.
type qualityReplyMatch struct {
	previous     string
	deltas       int
	parts        int
	contentParts int
	items        int
}

func (m *qualityReplyMatch) advance(offset int, fragment string) int {
	if offset < 0 || !strings.HasPrefix(m.previous[offset:], fragment) {
		return -1
	}
	return offset + len(fragment)
}

func (m *qualityReplyMatch) message(offset int, item qualityResponsesOutputItem) int {
	if item.Type == "message" {
		for _, part := range item.Content {
			offset = m.advance(offset, part.Text)
		}
	}
	return offset
}

func (m *qualityReplyMatch) complete(output []qualityResponsesOutputItem) {
	if m.previous == "" || m.items < 0 || len(output) == 0 {
		return
	}
	final := 0
	for _, item := range output {
		final = m.message(final, item)
	}
	if final != len(m.previous) {
		m.items = -1
		return
	}
	m.items = final
}

func (m *qualityReplyMatch) matches(terminal bool) bool {
	if m.previous == "" || min(m.deltas, m.parts, m.contentParts, m.items) < 0 {
		return false
	}
	for _, matched := range [...]int{m.items, m.contentParts, m.parts, m.deltas} {
		if matched > 0 {
			return !terminal || matched == len(m.previous)
		}
	}
	return false
}

func noteEncryptedBytes(state *qualityScanState, blob string) {
	if n := len(strings.TrimSpace(blob)); n > state.encryptedBytes {
		state.encryptedBytes = n
	}
}

func noteResponsesReasoningItem(state *qualityScanState, item qualityResponsesOutputItem) {
	if !strings.EqualFold(strings.TrimSpace(item.Type), "reasoning") {
		return
	}
	if strings.TrimSpace(item.ID) != "" {
		state.reasoningStarted = true
	}
	noteEncryptedBytes(state, item.EncryptedContent)
	// Summary has a different shape on other item types, e.g. compaction.
	if len(item.Summary) != 0 {
		var summary []qualityResponsesContent
		if json.Unmarshal(item.Summary, &summary) != nil {
			state.nonTextOutput = true
		}
		for _, part := range summary {
			if strings.TrimSpace(part.Text) != "" {
				state.hasReasoningSnapshot = true
			}
		}
	}
	for _, content := range item.Content {
		if strings.TrimSpace(content.Text) != "" {
			state.hasReasoningSnapshot = true
		}
	}
}

type qualityResponsesUsage struct {
	provider.ResponseCacheUsage
	CostInUSDTicks         int64 `json:"cost_in_usd_ticks"`
	InputTokens            int64 `json:"input_tokens"`
	InputTokensCamel       int64 `json:"inputTokens"`
	OutputTokens           int64 `json:"output_tokens"`
	OutputTokensCamel      int64 `json:"outputTokens"`
	CompletionTokens       int64 `json:"completion_tokens"`
	TotalTokens            int64 `json:"total_tokens"`
	TotalTokensCamel       int64 `json:"totalTokens"`
	NumSourcesUsed         int64 `json:"num_sources_used"`
	NumServerSideToolsUsed int64 `json:"num_server_side_tools_used"`
	OutputTokensDetails    struct {
		ReasoningTokens *int64 `json:"reasoning_tokens"`
		ThinkingTokens  *int64 `json:"thinking_tokens"`
		AudioTokens     int64  `json:"audio_tokens"`
	} `json:"output_tokens_details"`
	CompletionTokensDetails struct {
		ReasoningTokens *int64 `json:"reasoning_tokens"`
	} `json:"completion_tokens_details"`
}

func (state *qualityScanState) observeResponsesUsage(u *qualityResponsesUsage, completed bool) {
	if u == nil {
		return
	}
	output := u.OutputTokens
	if output == 0 {
		output = u.OutputTokensCamel
	}
	if output == 0 {
		output = u.CompletionTokens
	}
	state.usage.Reported = true
	if completed {
		state.usage.CostInUSDTicks = u.CostInUSDTicks
	}
	state.usage.InputTokens = max(u.InputTokens, u.InputTokensCamel)
	if cached := u.CachedTokens(); cached != nil {
		state.usage.CachedInputTokens = *cached
	}
	state.usage.TotalTokens = max(u.TotalTokens, u.TotalTokensCamel)
	state.usage.OutputTokens = output
	state.outputTokens = output
	hasZero := false
	if completed && state.strictUsage && (u.OutputTokensDetails.ReasoningTokens != nil ||
		u.OutputTokensDetails.ThinkingTokens != nil || u.CompletionTokensDetails.ReasoningTokens != nil) {
		// Counts on response.created or response.in_progress are provisional.
		state.reasoningTokens = 0
	}
	for _, count := range [...]*int64{u.OutputTokensDetails.ReasoningTokens, u.OutputTokensDetails.ThinkingTokens, u.CompletionTokensDetails.ReasoningTokens} {
		if count != nil {
			if *count > 0 || (completed && *count == 0) {
				state.usage.ReasoningTokensReported = true
			}
			hasZero = hasZero || *count == 0
			state.reasoningTokens = max(state.reasoningTokens, *count)
		}
	}
	state.usage.ReasoningTokens = state.reasoningTokens
	if u.NumServerSideToolsUsed > 0 || u.NumSourcesUsed > 0 || u.OutputTokensDetails.AudioTokens > 0 {
		state.nonTextOutput = true
	}
	if completed && hasZero && state.reasoningTokens == 0 {
		state.finalZeroReasoningOutput = &output
	}
}

func observeQualityResponses(state *qualityScanState, payload []byte) {
	var event struct {
		Type      string                     `json:"type"`
		Delta     string                     `json:"delta"`
		Text      string                     `json:"text"`
		Refusal   string                     `json:"refusal"`
		ItemID    string                     `json:"item_id"`
		Arguments *json.RawMessage           `json:"arguments"`
		Input     *json.RawMessage           `json:"input"`
		Part      qualityResponsesContent    `json:"part"`
		Item      qualityResponsesOutputItem `json:"item"`
		Usage     *qualityResponsesUsage     `json:"usage"`
		Response  *struct {
			ID                string                       `json:"id"`
			Model             string                       `json:"model"`
			Status            string                       `json:"status"`
			Error             json.RawMessage              `json:"error"`
			Output            []qualityResponsesOutputItem `json:"output"`
			Usage             *qualityResponsesUsage       `json:"usage"`
			IncompleteDetails struct {
				Reason string `json:"reason"`
			} `json:"incomplete_details"`
		} `json:"response"`
	}
	if json.Unmarshal(payload, &event) != nil {
		if state.continuation != nil {
			state.continuation.invalid = true
		}
		state.nonTextOutput = true
		return
	}
	if sample := state.continuation; sample != nil {
		if state.verifyReport && event.Type == "response.output_text.delta" {
			state.reportDeltas.WriteString(event.Delta)
		}
		if state.terminal {
			sample.invalid = true
		}
		if event.Type == "response.reasoning_summary_text.delta" && strings.TrimSpace(event.Delta) != "" {
			sample.streamedSummary = true
		}
		if event.Type == "response.incomplete" && event.Response != nil && event.Response.Status == "incomplete" &&
			(len(event.Response.Error) == 0 || string(event.Response.Error) == "null") {
			sample.incomplete = true
			if sample.buildRequired && event.Response.IncompleteDetails.Reason == "max_output_tokens" &&
				event.Response.Model == thinkingRecoveryModel && event.Response.ID != "" {
				u := event.Response.Usage
				if event.Usage != nil {
					u = event.Usage
				}
				sample.outputLimit = u != nil && u.InputTokens > 0 && u.OutputTokens > 0
			}
		}
		if event.Type == "response.completed" && event.Response != nil &&
			event.Response.Status == "completed" && (len(event.Response.Error) == 0 || string(event.Response.Error) == "null") {
			state.validCompletion = true
			u := event.Response.Usage
			if event.Usage != nil {
				u = event.Usage
			}
			sample.metered = u != nil && u.InputTokens > 0 && u.OutputTokens > 0 && event.Response.Model == thinkingRecoveryModel
			sample.eligible = sample.metered && u.InputTokens >= 25000
			if sample.metered {
				sample.finalInputTokens = u.InputTokens
			}
			// A missing usage report must not turn an unsupported success
			// claim into an acceptable answer. Keep passive checks metered.
			if state.verifyReport && state.reportDeltas.Len() > 0 && len(event.Response.Output) == 0 {
				// Some final frames contain only usage. Evaluate the actual
				// text that a client would receive, joining split sentences.
				sample.inspectConclusion(state.reportDeltas.String(), false)
			}
			if (sample.metered || state.verifyReport) && completedAssistantText(event.Response.Output) {
				if sample.agentAction || sample.evidence != noEvidence {
					lowCache := false
					if sample.metered {
						cached := u.CachedTokens()
						lowCache = cached != nil && *cached <= 128
					}
					sample.inspectAgentText(event.Response.Output, lowCache)
				}
				for _, item := range event.Response.Output {
					if item.Type == "message" {
						for _, part := range item.Content {
							sample.textRunes += utf8.RuneCountInString(strings.TrimSpace(part.Text))
						}
					}
				}
			}
			if sample.eligible && u.OutputTokensDetails.ReasoningTokens != nil && *u.OutputTokensDetails.ReasoningTokens >= 0 {
				for _, item := range event.Response.Output {
					if item.Type == "function_call" && item.CallID != "" && item.Name != "" &&
						item.Arguments != nil && (item.Status == "" || item.Status == "completed") {
						sample.tool = true
					}
				}
			}
		}
	}
	switch event.Type {
	case "response.created", "response.queued", "response.in_progress", "ping":
	case "response.completed", "response.incomplete", "response.failed", "error":
		state.terminal = true
		state.completed = event.Type == "response.completed"
		if !state.completed {
			state.otherOutput = true
		}
		state.finalZeroReasoningOutput = nil
	case "response.reasoning_text.delta", "response.reasoning_summary_text.delta":
		if strings.TrimSpace(event.Delta) != "" {
			state.hasReasoningDelta = true
		}
	case "response.reasoning_text.done", "response.reasoning_summary_text.done":
		if strings.TrimSpace(event.Text) != "" {
			state.hasReasoningSnapshot = true
		}
	case "response.reasoning_summary_part.added", "response.reasoning_summary_part.done":
		if strings.TrimSpace(event.Part.Text) != "" {
			state.hasReasoningSnapshot = true
		}
	case "response.content_part.added", "response.content_part.done":
		if event.Type == "response.content_part.done" && state.replyMatch.previous != "" {
			state.replyMatch.contentParts = state.replyMatch.advance(state.replyMatch.contentParts, event.Part.Text)
		}
		state.noteAggregateRunes(state.contentPartRunes(event.Part))
	case "response.output_item.added", "response.output_item.done":
		noteResponsesReasoningItem(state, event.Item)
		if event.Type == "response.output_item.done" && event.Item.Type != "reasoning" && state.revision.request != nil {
			state.revision.observe([]qualityResponsesOutputItem{event.Item}, false)
		}
		if state.awaitToolChoice && event.Type == "response.output_item.done" && event.Item.Type == "message" {
			// Some streams only carry usage in response.completed. Accept one
			// complete assistant message from the item stream in that case.
			state.awaitToolChoice = !state.completedTextOnly && completedAssistantText([]qualityResponsesOutputItem{event.Item})
			state.completedTextOnly = state.awaitToolChoice
		}
		if event.Type == "response.output_item.done" && state.replyMatch.previous != "" {
			state.replyMatch.items = state.replyMatch.message(state.replyMatch.items, event.Item)
		}
		state.noteAggregateRunes(observeQualityResponsesOutputItem(state, event.Item, event.Type))
	case "response.output_text.delta", "response.refusal.delta":
		if event.Type == "response.refusal.delta" {
			state.nonTextOutput = true
		} else if state.replyMatch.previous != "" {
			state.replyMatch.deltas = state.replyMatch.advance(state.replyMatch.deltas, event.Delta)
		}
		if event.Delta != "" {
			noteVisibleContent(state, event.Delta)
		}
	case "response.output_text.done":
		if state.replyMatch.previous != "" {
			state.replyMatch.parts = state.replyMatch.advance(state.replyMatch.parts, event.Text)
		}
		state.noteAggregateRunes(state.textRunes(event.Text, false))
	case "response.refusal.done":
		state.nonTextOutput = true
		state.noteAggregateRunes(state.textRunes(event.Refusal, false))
	case "response.output_audio.delta", "response.audio.delta", "response.output_audio_transcript.delta", "response.audio_transcript.delta":
		state.nonTextOutput = true
		if strings.TrimSpace(event.Delta) != "" {
			state.otherOutput = true
		}
	case "response.function_call_arguments.delta", "response.custom_tool_call_input.delta":
		state.clientToolOutput = true
	case "response.function_call_arguments.done", "response.custom_tool_call_input.done":
		state.clientToolOutput = true
		if event.ItemID != "" && (event.Arguments != nil || event.Input != nil) {
			state.toolCall = true
			state.completedClientTool = true
		}
	case "response.mcp_call_arguments.done":
		state.nonTextOutput = true
		if event.ItemID != "" && (event.Arguments != nil || event.Input != nil) {
			state.toolCall = true
		}
	default:
		// An unrecognized event may carry tool arguments, media or other
		// non-text output included in the same usage total.
		state.nonTextOutput = true
	}
	if (state.awaitToolChoice || state.revision.request != nil) && event.Type == "response.completed" {
		if event.Response == nil || event.Response.Status != "" && event.Response.Status != "completed" ||
			len(event.Response.Error) > 0 && string(event.Response.Error) != "null" {
			state.awaitToolChoice = false
			state.revision = toolRevisionScan{}
		} else if len(event.Response.Output) != 0 {
			state.revision.observe(event.Response.Output, true)
			if state.awaitToolChoice {
				state.completedTextOnly = completedAssistantText(event.Response.Output)
			}
		}
	}
	if event.Response != nil {
		if event.Type == "response.completed" {
			state.replyMatch.complete(event.Response.Output)
			state.onlyEncryptedReasoning = len(event.Response.Output) > 0 && (event.Response.Usage != nil || event.Usage != nil)
		}
		if state.responseID == "" {
			state.responseID = event.Response.ID
		}
		for _, item := range event.Response.Output {
			noteResponsesReasoningItem(state, item)
			if item.Type != "reasoning" || strings.TrimSpace(item.EncryptedContent) == "" {
				state.onlyEncryptedReasoning = false
			}
		}
		if event.Response.Model != "" {
			state.usage.ResponseModel = event.Response.Model
		}
		state.observeResponsesUsage(event.Response.Usage, (event.Type == "response.completed" || state.strictUsage && event.Type == "response.incomplete") && event.Usage == nil)
		aggregateRunes := 0
		for _, item := range event.Response.Output {
			aggregateRunes += observeQualityResponsesOutputItem(state, item, event.Type)
		}
		state.noteAggregateRunes(aggregateRunes)
	}
	// The audit reader prefers usage on the event when both envelopes are present.
	state.observeResponsesUsage(event.Usage, event.Type == "response.completed" || state.strictUsage && event.Type == "response.incomplete")
	if state.clientToolOutput && state.firstToolAt.IsZero() {
		state.firstToolAt = time.Now()
	}
}

func observeQualityResponsesOutputItem(state *qualityScanState, item qualityResponsesOutputItem, eventType string) int {
	if state == nil {
		return 0
	}
	visibleRunes := 0
	switch item.Type {
	case "", "reasoning":
		return 0
	case "message":
		for _, content := range item.Content {
			visibleRunes += state.contentPartRunes(content)
		}
	default:
		clientTool := item.isClientTool(state.localShell)
		if clientTool {
			state.clientToolOutput = true
		} else {
			state.nonTextOutput = true
		}
		if strings.HasSuffix(item.Type, "_call") {
			named := item.Type == "function_call" || item.Type == "custom_tool_call" || item.Type == "mcp_call"
			identified := item.ID != "" || item.CallID != ""
			done := eventType == "response.completed" || eventType == "response.output_item.done"
			emitted := done || eventType == "response.output_item.added" && (item.Arguments != nil || item.Input != nil)
			if emitted && identified && (!named || item.Name != "") && (item.Status == "" || item.Status == "completed") {
				state.toolCall = true
				if clientTool && done {
					state.completedClientTool = true
				}
			}
		} else {
			state.otherOutput = true
		}
	}
	return visibleRunes
}

func (item qualityResponsesOutputItem) isClientTool(localShell bool) bool {
	switch item.Type {
	case "function_call", "custom_tool_call", "local_shell_call", "apply_patch_call":
		return true
	case "tool_search_call":
		return jsonStringEquals(item.Execution, "client")
	case "shell_call":
		if len(item.Environment) == 0 {
			return localShell
		}
		var environment struct {
			Type string `json:"type"`
		}
		return json.Unmarshal(item.Environment, &environment) == nil && environment.Type == "local"
	}
	return false
}

func (s *qualityScanState) contentPartRunes(part qualityResponsesContent) int {
	switch part.Type {
	case "", "output_text", "text":
	case "refusal":
		s.nonTextOutput = true
	default:
		s.nonTextOutput = true
		s.otherOutput = true
	}
	if part.Refusal != "" {
		s.nonTextOutput = true
		return s.textRunes(part.Refusal, false)
	}
	return s.textRunes(part.Text, false)
}

func observeQualityAnthropic(state *qualityScanState, payload []byte) {
	var event struct {
		Type         string `json:"type"`
		ContentBlock struct {
			Type     string `json:"type"`
			ID       string `json:"id"`
			Name     string `json:"name"`
			Text     string `json:"text"`
			Thinking string `json:"thinking"`
			Data     string `json:"data"`
		} `json:"content_block"`
		Delta struct {
			Type       string `json:"type"`
			Text       string `json:"text"`
			Thinking   string `json:"thinking"`
			StopReason string `json:"stop_reason"`
			Signature  string `json:"signature"`
		} `json:"delta"`
		Usage *struct {
			OutputTokens        int64 `json:"output_tokens"`
			OutputTokensDetails struct {
				ThinkingTokens *int64 `json:"thinking_tokens"`
			} `json:"output_tokens_details"`
		} `json:"usage"`
	}
	if json.Unmarshal(payload, &event) != nil {
		return
	}
	switch event.Type {
	case "error":
		state.terminal = true
		state.otherOutput = true
	case "message_stop":
		state.terminal = true
		state.completed = state.messageStopReason == "" || state.messageStopReason == "end_turn" || state.messageStopReason == "tool_use" || state.messageStopReason == "stop_sequence"
		if !state.completed {
			state.otherOutput = true
		}
	case "message_delta":
		if event.Delta.StopReason != "" {
			state.messageStopReason = event.Delta.StopReason
		}
	case "content_block_start":
		switch event.ContentBlock.Type {
		case "thinking":
			state.reasoningStarted = true
			if strings.TrimSpace(event.ContentBlock.Thinking) != "" {
				state.hasReasoningSnapshot = true
			}
		case "redacted_thinking":
			state.reasoningStarted = true
			noteEncryptedBytes(state, event.ContentBlock.Data)
		case "tool_use", "server_tool_use":
			if event.ContentBlock.ID != "" && event.ContentBlock.Name != "" {
				state.toolCall = true
			}
		case "text":
			if event.ContentBlock.Text != "" {
				noteVisibleContent(state, event.ContentBlock.Text)
			}
		case "":
		default:
			state.otherOutput = true
		}
	case "content_block_delta":
		if event.Delta.Type == "thinking_delta" && strings.TrimSpace(event.Delta.Thinking) != "" {
			state.hasReasoningDelta = true
		}
		if event.Delta.Type == "signature_delta" && strings.TrimSpace(event.Delta.Signature) != "" {
			// Anthropic Messages represents Responses encrypted_content as a
			// signature delta. Length is judged against the ciphertext floor.
			state.reasoningStarted = true
			noteEncryptedBytes(state, event.Delta.Signature)
		}
		if event.Delta.Type == "text_delta" && event.Delta.Text != "" {
			noteVisibleContent(state, event.Delta.Text)
		}
	}
	if event.Usage != nil {
		state.usage.Reported = true
		state.usage.OutputTokens = event.Usage.OutputTokens
		if count := event.Usage.OutputTokensDetails.ThinkingTokens; count != nil {
			state.usage.ReasoningTokensReported = *count >= 0
			state.usage.ReasoningTokens = *count
			state.reportedZeroReasoning = *count == 0
		}
		state.outputTokens = event.Usage.OutputTokens
		state.reasoningTokens = max(state.reasoningTokens, state.usage.ReasoningTokens)
	}
}

func noteVisibleContent(state *qualityScanState, text string) {
	if text == "" {
		return
	}
	state.visibleRunes += state.textRunes(text, true)
	if state.hasVisibleText {
		state.lastVisibleAt = time.Now()
	}
}

// Deltas may split the delimiter. Snapshots can repeat it several times.
// Any actual content in either representation rules out a bare fence.
type qualityFenceScan struct {
	candidate  bool
	deltaTicks int
	snapshot   bool
}

func (f *qualityFenceScan) observe(text string, delta bool) {
	if !f.candidate {
		return
	}
	ticks := 0
	if delta {
		ticks = f.deltaTicks
	}
	for _, r := range text {
		switch {
		case r == '`' && ticks < 3:
			ticks++
		case (ticks == 0 || ticks == 3) && unicode.IsSpace(r):
			continue
		default:
			f.candidate = false
			return
		}
	}
	if delta {
		f.deltaTicks = ticks
	} else if ticks == 3 {
		f.snapshot = true
	}
}

func (f qualityFenceScan) bare() bool {
	return f.candidate && (f.deltaTicks == 3 || f.snapshot)
}

func (s *qualityScanState) textRunes(text string, delta bool) int {
	s.fence.observe(text, delta)
	if !s.hasVisibleText && strings.TrimSpace(text) != "" {
		s.hasVisibleText = true
		s.firstVisibleAt = time.Now()
		s.lastVisibleAt = s.firstVisibleAt
	}
	return utf8.RuneCountInString(text)
}

func (s *qualityScanState) noteAggregateRunes(total int) {
	// A snapshot can supply the tail of a streamed answer. Repeated snapshots
	// and time spent waiting for the terminal frame add no visible output.
	if total > max(s.visibleRunes, s.aggregateRunes) && !s.firstVisibleAt.IsZero() {
		s.lastVisibleAt = time.Now()
	}
	s.aggregateRunes = max(s.aggregateRunes, total)
}

func (state qualityScanState) peekQualityStream(ctx context.Context, body io.ReadCloser, cfg QualityRetryRuntime, upstreamStartedAt time.Time) (io.ReadCloser, QualityVerdict, qualityObservation, string, error) {
	cfg = normalizeQualityRetry(cfg)
	if body == nil {
		return io.NopCloser(bytes.NewReader(nil)), QualityWait, qualityObservation{}, "", errQualityEmptyStream
	}
	pump := newQualityReadPump(body)
	if state.reasoningEffort == "" || state.reasoningEffort == "auto" {
		state.reasoningEffort = state.defaultReasoningEffort
	}
	holdTimeout := cfg.HoldTimeout
	expectsReasoning := state.reasoningEffort == "fixed" || (state.reasoningEffort != modeldomain.ReasoningEffortNone && modeldomain.IsKnownReasoningEffort(state.reasoningEffort))
	state.reasoningExpected = expectsReasoning
	if state.protocol == qualityProtocolResponses && expectsReasoning {
		state.textDeadline = upstreamStartedAt.Add(cfg.HoldTimeout)
		holdTimeout = time.Until(state.textDeadline)
	}
	state.minEncryptedBytes = cfg.MinEncryptedBytes
	state.encryptedBytesPerReasoningToken = cfg.EncryptedBytesPerReasoningToken
	var held bytes.Buffer
	holdTimer := time.NewTimer(holdTimeout)
	defer holdTimer.Stop()
	var switchTimer *time.Timer
	var switchFired <-chan time.Time
	defer func() {
		if switchTimer != nil {
			switchTimer.Stop()
		}
	}()
	// Only plain text can trigger an early switch. Tool arguments can stream
	// before the final usage or reasoning arrives, so wait for the normal hold.
	shouldSwitchText := func(sig QualityStreamSignals) bool {
		return sig.VisibleTokens >= cfg.MinOutputTokens && !sig.HasThinking && sig.ReasoningTokens == 0 &&
			!state.clientToolOutput && !sig.ToolCall && !state.nonTextOutput && !sig.OtherOutput
	}
	expireHold := func() (io.ReadCloser, QualityVerdict, qualityObservation, string, error, bool) {
		state.holdExpired = true
		sig := state.signals()
		sig.HoldExpired = true
		verdict, observation := state.classify(sig, cfg)
		if verdict == QualityWait {
			return nil, QualityWait, qualityObservation{}, "", nil, false
		}
		return newPrefixReplay(&held, pump), verdict, observation, state.responseID, nil, true
	}
	for {
		sig := state.signals()
		verdict, observation := state.classify(sig, cfg)
		if verdict != QualityWait {
			return newPrefixReplay(&held, pump), verdict, observation, state.responseID, nil
		}
		if !shouldSwitchText(sig) {
			if switchTimer != nil {
				switchTimer.Stop()
				switchTimer = nil
				switchFired = nil
			}
		} else if switchTimer == nil {
			switchTimer = time.NewTimer(qualityDegradedSwitchGrace)
			switchFired = switchTimer.C
		}
		// A completed empty stream must rotate immediately. Waiting for idle
		// timeout after response.completed / [DONE] surfaces HTTP 200 with 0
		// tokens and makes Grok TUI retry for 50–120s.
		if sig.Terminal {
			return finishQualityPeek(&held, pump, &state, cfg)
		}
		if held.Len() > qualityHoldMaxBufferBytes {
			waitingForCipher := observation.rule == qualityAwaitCipherRule
			observation.rule = qualityBufferLimitRule
			verdict = QualityDeliver
			if cfg.OnExhausted == qualityRetryFailClosed {
				verdict = QualityWithhold
			} else if waitingForCipher {
				observation.tail = &qualityTail{ReadCloser: pump, state: &state}
				return newPrefixReplay(&held, observation.tail), verdict, observation, state.responseID, nil
			}
			return newPrefixReplay(&held, pump), verdict, observation, state.responseID, nil
		}

		select {
		case <-ctx.Done():
			_ = pump.Close()
			return io.NopCloser(bytes.NewReader(held.Bytes())), QualityWait, qualityObservation{Usage: state.usage}, state.responseID, qualityPeekAbortError(ctx, ctx.Err())
		case <-holdTimer.C:
			if replay, verdict, observation, responseID, err, done := expireHold(); done {
				return replay, verdict, observation, responseID, err
			}
		case <-switchFired:
			switchTimer = nil
			switchFired = nil
			// A reasoning or tool frame already queued beats the switch.
			// More plain text does not: the degraded answer is ready to rotate.
			select {
			case result, ok := <-pump.results:
				if !ok {
					return finishQualityPeek(&held, pump, &state, cfg)
				}
				if len(result.data) > 0 {
					_, _ = held.Write(result.data)
					ObserveQualityChunk(&state, result.data)
				}
				if result.err == io.EOF {
					return finishQualityPeek(&held, pump, &state, cfg)
				}
				if result.err != nil {
					_ = pump.Close()
					return io.NopCloser(bytes.NewReader(held.Bytes())), QualityWait, qualityObservation{Usage: state.usage}, state.responseID, qualityPeekAbortError(ctx, result.err)
				}
			default:
			}
			if !shouldSwitchText(state.signals()) {
				continue
			}
			if replay, verdict, observation, responseID, err, done := expireHold(); done {
				return replay, verdict, observation, responseID, err
			}
		case result, ok := <-pump.results:
			if !ok {
				return finishQualityPeek(&held, pump, &state, cfg)
			}
			if len(result.data) > 0 {
				_, _ = held.Write(result.data)
				ObserveQualityChunk(&state, result.data)
			}
			if result.err == io.EOF {
				return finishQualityPeek(&held, pump, &state, cfg)
			}
			if result.err != nil {
				_ = pump.Close()
				return io.NopCloser(bytes.NewReader(held.Bytes())), QualityWait, qualityObservation{Usage: state.usage}, state.responseID, qualityPeekAbortError(ctx, result.err)
			}
		}
	}
}

func finishQualityPeek(held *bytes.Buffer, pump *qualityReadPump, state *qualityScanState, cfg QualityRetryRuntime) (io.ReadCloser, QualityVerdict, qualityObservation, string, error) {
	if state == nil {
		return io.NopCloser(bytes.NewReader(nil)), QualityWait, qualityObservation{}, "", errQualityEmptyStream
	}
	if len(state.pending) > 0 {
		// Process a final valid SSE data line even when the upstream omitted its
		// trailing newline.
		ObserveQualityChunk(state, []byte{'\n'})
	}
	state.terminal = true
	signals := state.signals()
	verdict, observation := state.classify(signals, cfg)
	if verdict == QualityWait {
		return newPrefixReplay(held, pump), verdict, observation, state.responseID, errQualityEmptyStream
	}
	return newPrefixReplay(held, pump), verdict, observation, state.responseID, nil
}

func newPrefixReplay(held *bytes.Buffer, rest io.ReadCloser) io.ReadCloser {
	if rest == nil {
		rest = io.NopCloser(bytes.NewReader(nil))
	}
	if held == nil || held.Len() == 0 {
		return rest
	}
	return &replayReadCloser{Reader: io.MultiReader(bytes.NewReader(held.Bytes()), rest), source: rest}
}
