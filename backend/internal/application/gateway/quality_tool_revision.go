package gateway

import (
	"regexp"
	"strings"

	"github.com/chenyme/grok2api/backend/internal/infra/provider"
)

const (
	qualityRepeatedSubmissionRule = "repeated_tool_submission"
	qualityRepeatedLookupRule     = "repeated_tool_lookup"
	maxRevisionArguments          = 256 << 10
)

// A revision is intentionally narrower than a repeated history call. Require
// both a request to recompute changed data and a specific next function.
// Never infer this from user messages, tool descriptions or argument values.
var (
	revisionChange  = regexp.MustCompile(`(?i)修订|改为|调整为|更改为|修改为|修正后|修改后|\b(?:revised|revision|updated|changed|corrected)\b`)
	revisionAction  = regexp.MustCompile(`(?i)重新计算|重算|重新提交|重新生成|提交新版|\b(?:recalculate|recompute|resubmit)\b`)
	revisionSubmit  = regexp.MustCompile(`(?i)提交|上报|\b(?:resubmit|submit)\b`)
	revisionCall    = regexp.MustCompile(`(?i)(?:调用|使用|\b(?:call|invoke|use)\b)\s*[\x60"']?([a-z0-9_-]+(?:\.[a-z0-9_-]+)*)`)
	revisionRetry   = regexp.MustCompile(`(?i)重试|轮询|原样|相同参数|无需|不要调用|禁止调用|\b(?:retry|poll|unchanged|identical|same arguments|do not|don't)\b`)
	revisionRead    = regexp.MustCompile(`(?i)^(?:read|lookup|fetch|load)(?:[_.-]|$)`)
	revisionRefresh = regexp.MustCompile(`(?i)读取|查询|刷新|获取|\b(?:read|reread|refresh|fetch|reload|look up)\b`)
)

type toolRevision struct {
	submission [32]byte
	lookup     string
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
	if len(text) == 0 || len(text) > 4096 || !revisionSubmit.MatchString(text) ||
		!revisionChange.MatchString(text) || !revisionAction.MatchString(text) || revisionRetry.MatchString(text) {
		return nil
	}
	name, _ := call["name"].(string)
	targets := revisionCall.FindAllStringSubmatch(text, 2)
	if len(targets) != 1 || targets[0][1] != name || !canRetryToolChoice(payload, items) || call["call_id"] != result["call_id"] {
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
	revision := &toolRevision{submission: provider.FunctionCallDigest(name, args)}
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
			rule = qualityRepeatedSubmissionRule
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
}
