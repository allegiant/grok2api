package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	accountdomain "github.com/chenyme/grok2api/backend/internal/domain/account"
	clientkeydomain "github.com/chenyme/grok2api/backend/internal/domain/clientkey"
	"github.com/chenyme/grok2api/backend/internal/infra/security"
)

type probeOutcome string

const (
	probePassed       probeOutcome = "passed"
	probeWrongAnswer  probeOutcome = "wrong_answer"
	probeWrongTool    probeOutcome = "wrong_tool_call"
	probeNoEvidence   probeOutcome = "unverified_reasoning"
	probeInconclusive probeOutcome = "inconclusive"
)

func eligibleForVerification(c accountdomain.Credential) bool {
	return c.Enabled && c.Provider == accountdomain.ProviderBuild && c.AuthStatus == accountdomain.AuthStatusActive &&
		c.LastError == lastErrorMissingThinking && (c.CooldownUntil == nil || !time.Now().Before(*c.CooldownUntil))
}

func capabilityRequestBody(a, b int) ([]byte, string, error) {
	body, err := json.Marshal(map[string]any{
		"model": thinkingRecoveryModel, "stream": true, "store": false,
		"max_output_tokens": 1024, "reasoning": map[string]string{"effort": "low"},
		"input": fmt.Sprintf("There are %d boxes of %d items each. Remove 17 items, then add 8 items. Reply with only the number of items left, in decimal digits.", a, b),
	})
	return body, strconv.Itoa(a*b - 17 + 8), err
}

// Two independent requests, both pinned to the account being checked. Neither
// replays user content or executes a tool. No fallback to a different account.
func (s *Service) verifyThinkingAccount(ctx context.Context, key clientkeydomain.Key, id uint64, a, b int) {
	body, expected, err := capabilityRequestBody(a, b)
	if err != nil {
		return
	}
	outcome := s.runVerification(ctx, key, id, body, expected)
	if outcome == probePassed && ctx.Err() == nil {
		body, err = thinkingRecoveryRequestBody()
		if err != nil {
			return
		}
		outcome = s.runVerification(ctx, key, id, body, "")
	}
	if ctx.Err() == nil && s.qualityRetryConfig().Enabled {
		s.finishThinkingProbe(ctx, id, outcome)
	}
}

func (s *Service) runVerification(ctx context.Context, key clientkeydomain.Key, id uint64, body []byte, expected string) (outcome probeOutcome) {
	if ctx.Err() != nil || !s.qualityRetryConfig().Enabled || !key.IsAvailable(time.Now().UTC()) {
		return probeInconclusive
	}
	ctx, cancel := context.WithTimeout(ctx, thinkingRecoveryTimeout)
	defer cancel()
	credential, err := s.selector.accounts.Get(ctx, id)
	if err != nil || !eligibleForVerification(credential) {
		return probeInconclusive
	}
	token, err := security.NewOpaqueToken(8)
	if err != nil {
		return probeInconclusive
	}
	kind := "arithmetic"
	if expected == "" {
		kind = "tool"
	}
	defer func() {
		if s.logger != nil {
			s.logger.Info("thinking_verification", "account_id", id, "probe", kind, "outcome", string(outcome))
		}
	}()
	result, err := s.CreateResponse(ctx, Input{
		RequestID: "thinkrec_" + token, ClientKey: key, PublicModel: thinkingRecoveryModel,
		Body: body, Streaming: true, ThinkingRecovery: true, ForcedAccountID: id, skipQualityHold: true,
	})
	if err != nil || result == nil {
		return probeInconclusive
	}
	defer result.Body.Close()
	var usage Usage
	defer func() {
		var code string
		if outcome != probePassed {
			code = "thinking_probe_" + string(outcome)
		}
		result.Finalize(usage, "", code)
	}()
	if result.StatusCode < 200 || result.StatusCode >= 300 {
		return probeInconclusive
	}
	data, err := io.ReadAll(io.LimitReader(result.Body, qualityProbeMaxStreamBytes+1))
	if err != nil || len(data) > qualityProbeMaxStreamBytes || ctx.Err() != nil {
		return probeInconclusive
	}
	outcome, usage = checkVerificationResponse(data, expected, s.qualityRetryConfig())
	return outcome
}

// A progress event or placeholder cannot restore an account. Require exactly
// one successful terminal response and verify the final assistant output.
func checkVerificationResponse(data []byte, expected string, cfg QualityRetryRuntime) (probeOutcome, Usage) {
	state := qualityScanState{protocol: qualityProtocolResponses, minEncryptedBytes: cfg.MinEncryptedBytes, encryptedBytesPerReasoningToken: cfg.EncryptedBytesPerReasoningToken}
	ObserveQualityChunk(&state, data)
	ObserveQualityChunk(&state, []byte{'\n'})
	sig := state.signals()
	if !sig.Completed || sig.OtherOutput {
		return probeInconclusive, state.usage
	}
	final, visible, ok := verificationOutput(data)
	if !ok {
		return probeInconclusive, state.usage
	}
	if expected == "" {
		if len(visible) > 0 || !correctProbeTool(final) {
			return probeWrongTool, state.usage
		}
		if !sig.HasThinking || (sig.ExplicitZeroReasoning && !sig.HasReasoningDelta && !sig.HasReasoningSnapshot) {
			return probeNoEvidence, state.usage
		}
		return probePassed, state.usage
	}
	var answer strings.Builder
	messages := 0
	for _, item := range final {
		if item.Type == "reasoning" {
			continue
		}
		if item.Type != "message" || item.Role != "assistant" || (item.Status != "" && item.Status != "completed") {
			return probeWrongAnswer, state.usage
		}
		messages++
		for _, part := range item.Content {
			if part.Type != "output_text" {
				return probeWrongAnswer, state.usage
			}
			answer.WriteString(part.Text)
		}
	}
	if sig.ToolCall || messages != 1 || strings.TrimSpace(answer.String()) != expected || (len(visible) > 0 && strings.TrimSpace(visible) != expected) {
		return probeWrongAnswer, state.usage
	}
	return probePassed, state.usage
}

func verificationOutput(data []byte) ([]qualityResponsesOutputItem, string, bool) {
	var final []qualityResponsesOutputItem
	var visible strings.Builder
	for line := range bytes.Lines(data) {
		raw, ok := bytes.CutPrefix(bytes.TrimSpace(line), []byte("data:"))
		if !ok {
			continue
		}
		raw = bytes.TrimSpace(raw)
		if bytes.Equal(raw, []byte("[DONE]")) {
			continue
		}
		var evt struct {
			Type     string
			Delta    string
			Response struct {
				Status string
				Error  json.RawMessage
				Output []qualityResponsesOutputItem
			}
		}
		if json.Unmarshal(raw, &evt) != nil || final != nil {
			return nil, "", false
		}
		switch evt.Type {
		case "error", "response.failed", "response.incomplete":
			return nil, "", false
		case "response.output_text.delta":
			visible.WriteString(evt.Delta)
		case "response.completed":
			if evt.Response.Status != "completed" || len(evt.Response.Output) == 0 ||
				(len(evt.Response.Error) > 0 && string(evt.Response.Error) != "null") {
				return nil, "", false
			}
			final = evt.Response.Output
		}
	}
	if len(final) == 0 {
		return nil, "", false
	}
	return final, visible.String(), true
}

func correctProbeTool(items []qualityResponsesOutputItem) bool {
	count := 0
	for _, item := range items {
		if item.Type == "reasoning" {
			continue
		}
		if item.Type != "function_call" || item.Name != "add" || item.CallID == "" || item.Arguments == nil || (item.Status != "" && item.Status != "completed") {
			return false
		}
		var raw string
		var args map[string]int
		if json.Unmarshal(*item.Arguments, &raw) != nil || json.Unmarshal([]byte(raw), &args) != nil ||
			len(args) != 2 || args["a"] != 12 || args["b"] != 9 {
			return false
		}
		count++
	}
	return count == 1
}
