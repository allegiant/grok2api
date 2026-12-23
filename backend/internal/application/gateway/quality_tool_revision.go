package gateway

import (
	"regexp"
	"strings"

	"github.com/chenyme/grok2api/backend/internal/infra/provider"
)

const (
	qualityRepeatedSubmissionRule  = "repeated_tool_submission"
	qualityRepeatedLookupRule      = "repeated_tool_lookup"
	qualityUnchangedSubmissionRule = "unchanged_tool_submission"
	qualityRequestedRetryRule      = "requested_tool_resubmission"
	maxRevisionArguments           = 256 << 10
)

// Use only a short, explicit receipt naming the preceding function. Never
// infer an instruction from user messages, schemas or argument values.
var (
	revisionChange   = regexp.MustCompile(`(?i)修订|改为|调整为|更改为|修改为|修正后|修改后|\b(?:revised|revision|updated|changed|corrected)\b`)
	revisionAction   = regexp.MustCompile(`(?i)重新计算|重算|重新提交|重新生成|提交新版|\b(?:recalculate|recompute|resubmit)\b`)
	revisionSubmit   = regexp.MustCompile(`(?i)提交|上报|\b(?:resubmit|submit)\b`)
	revisionCall     = regexp.MustCompile(`(?i)(?:调用|使用|\b(?:call|invoke|use)\b)\s*[\x60"']?([a-z0-9_-]+(?:\.[a-z0-9_-]+)*)`)
	revisionRetry    = regexp.MustCompile(`(?i)重试|轮询|原样|相同参数|无需|不要调用|禁止调用|\b(?:retry|poll|unchanged|identical|same arguments|do not|don't)\b`)
	revisionRead     = regexp.MustCompile(`(?i)^(?:read|lookup|fetch|load)(?:[_.-]|$)`)
	revisionRefresh  = regexp.MustCompile(`(?i)读取|查询|刷新|获取|\b(?:read|reread|refresh|fetch|reload|look up)\b`)
	revisionRejected = regexp.MustCompile(`(?i)(?:上次|上一版|原|之前的|此前的)(?:提交的?|的)?(?:结果|参数|答案|数值)(?:有误|错误|不正确|无效)|` +
		`(?:结果|参数|答案|数值)必须(?:改变|不同|更改)|\b(?:previous|prior|original|last) (?:result|answer|arguments|values) (?:is|was|are|were) (?:wrong|incorrect|invalid)\b|` +
		`\b(?:arguments|values|result|answer) must (?:change|differ|be different)\b`)
	retryUndelivered = regexp.MustCompile(`(?i)传输失败|发送失败|未送达|未收到提交|\b(?:delivery failed|not delivered|failed to send)\b`)
	retryExactly     = regexp.MustCompile(`(?i)原样(?:重试|重发|重新提交)|(?:使用|按)(?:相同|原)(?:的)?参数重试|\b(?:retry|resend|resubmit|again)\b[^.!?\n]{0,80}\b(?:same|identical) (?:arguments|parameters)\b`)
	retryNegative    = regexp.MustCompile(`(?i)不要|禁止|无需|不能|不应|不必|仅当|如果|若|已经成功|\b(?:no|never|do not|don't|if|unless|already succeeded)\b`)
)

type toolRevision struct {
	submission  [32]byte
	onRepeat    string
	priorCallID string
	lookup      string
}

// Changed inputs need not change the answer. An unchanged submission is
// actionable only if the receipt explicitly invalidates the old values.
// A failed delivery followed by an exact retry is a separate control turn.
func submissionRule(text string) string {
	if len(text) == 0 || len(text) > 4096 || retryNegative.MatchString(text) {
		return ""
	}
	if retryUndelivered.MatchString(text) && retryExactly.MatchString(text) &&
		!revisionChange.MatchString(text) && !revisionRejected.MatchString(text) {
		return qualityRequestedRetryRule
	}
	if !revisionSubmit.MatchString(text) || !revisionAction.MatchString(text) || revisionRetry.MatchString(text) {
		return ""
	}
	if revisionRejected.MatchString(text) {
		return qualityRepeatedSubmissionRule
	}
	if revisionChange.MatchString(text) {
		return qualityUnchangedSubmissionRule
	}
	return ""
}

func revisionText(output any) string {
	if text, ok := output.(string); ok {
		return text
	}
	parts, _ := output.([]any)
	if len(parts) != 1 {
		return ""
	}
	part, _ := parts[0].(map[string]any)
	if part["type"] != "input_text" && part["type"] != "text" {
		return ""
	}
	text, _ := part["text"].(string)
	return text
}

// Only adjacent, completed pairs in a self-contained client-function turn
// qualify. In particular, never replay a hosted operation or a parallel batch.
func inspectToolRevision(payload map[string]any, items []any) *toolRevision {
	n := len(items)
	if n < 2 {
		return nil
	}
	call, _ := items[n-2].(map[string]any)
	result, _ := items[n-1].(map[string]any)
	if result["type"] != "function_call_output" || call["type"] != "function_call" {
		return nil
	}
	text := revisionText(result["output"])
	onRepeat := submissionRule(text)
	if onRepeat == "" {
		return nil
	}
	name, _ := call["name"].(string)
	callID, _ := call["call_id"].(string)
	targets := revisionCall.FindAllStringSubmatch(text, 2)
	if len(targets) != 1 || targets[0][1] != name || callID == "" || result["call_id"] != callID || !canRetryToolChoice(payload, items) {
		return nil
	}
	// The native request encodes arguments as a string. Avoid comparing
	// objects decoded through float64, which could equate different IDs.
	raw, _ := call["arguments"].(string)
	if len(raw) > maxRevisionArguments {
		return nil
	}
	args, ok := provider.FunctionArguments([]byte(raw))
	if !ok || len(args) == 0 {
		return nil
	}
	revision := &toolRevision{submission: provider.FunctionCallDigest(name, args), onRepeat: onRepeat, priorCallID: callID}
	if onRepeat == qualityRequestedRetryRule {
		return revision
	}
	// A return to the immediately preceding empty lookup is a weaker signal.
	// Consider only that one pair, within this turn, and only with explicit
	// zero reasoning. A request to refresh the lookup itself takes precedence.
	i := n - 3
	for i >= 1 {
		item, _ := items[i].(map[string]any)
		if item["type"] != "reasoning" {
			break
		}
		i--
	}
	if i >= 1 {
		prev, _ := items[i-1].(map[string]any)
		out, _ := items[i].(map[string]any)
		lookup, _ := prev["name"].(string)
		encoded, _ := prev["arguments"].(string)
		if prev["type"] == "function_call" && out["type"] == "function_call_output" && prev["call_id"] == out["call_id"] &&
			lookup != name && revisionRead.MatchString(lookup) && !revisionRefresh.MatchString(text) &&
			!strings.Contains(text, lookup) && len(encoded) <= maxRevisionArguments {
			if params, ok := provider.FunctionArguments([]byte(encoded)); ok && len(params) == 0 {
				revision.lookup = lookup
			}
		}
	}
	return revision
}

func (r *toolRevision) match(items []qualityResponsesOutputItem) string {
	rule := ""
	for _, item := range items {
		if item.Type == "reasoning" {
			continue
		}
		if rule != "" || item.Type != "function_call" || item.CallID == "" || item.Name == "" ||
			item.Status != "" && item.Status != "completed" || item.Arguments == nil || len(*item.Arguments) > maxRevisionArguments {
			return ""
		}
		args, ok := provider.FunctionArguments(*item.Arguments)
		if !ok {
			return ""
		}
		switch {
		case len(args) > 0 && provider.FunctionCallDigest(item.Name, args) == r.submission:
			if r.onRepeat == qualityRequestedRetryRule && item.CallID == r.priorCallID {
				return ""
			}
			rule = r.onRepeat
		case len(args) == 0 && item.Name == r.lookup:
			rule = qualityRepeatedLookupRule
		default:
			return ""
		}
	}
	return rule
}

// Only the finalized snapshot (or one completed item if the snapshot is
// omitted) can establish a repeat. Do not count two SSE views as two calls.
type toolRevisionScan struct {
	request *toolRevision
	rule    string
	final   bool
}

func (s *toolRevisionScan) observe(items []qualityResponsesOutputItem, final bool) {
	if s.request == nil {
		return
	}
	rule := s.request.match(items)
	if rule == "" || s.rule != "" && (!final || rule != s.rule) {
		*s = toolRevisionScan{}
		return
	}
	s.rule = rule
	s.final = final
}

func (s toolRevisionScan) classify(sig QualityStreamSignals, verdict QualityVerdict, rule string) (QualityVerdict, string) {
	// Positive confirmation in the final snapshot is mandatory to exempt a
	// zero-reasoning call. Never execute a tool or manufacture a second call.
	if s.rule == qualityRequestedRetryRule && s.final && (rule == qualityZeroReasoningToolRule || rule == "tool_call") {
		return QualityDeliver, s.rule
	}
	if rule != "tool_call" {
		return verdict, rule
	}
	switch s.rule {
	case qualityRepeatedSubmissionRule:
		return QualityWithhold, s.rule
	case qualityUnchangedSubmissionRule:
		return QualityDeliver, s.rule
	case qualityRepeatedLookupRule:
		if sig.ExplicitZeroReasoning && !sig.HasThinking && sig.ReasoningTokens == 0 {
			return QualityWithhold, s.rule
		}
	}
	return verdict, rule
}
