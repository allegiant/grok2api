package gateway

import (
	"bytes"
	"encoding/json"
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/chenyme/grok2api/backend/internal/domain/audit"
	"github.com/chenyme/grok2api/backend/internal/infra/provider/conversation"
)

// Inspect the same tool history the adapter will see, without restoring cached
// reasoning, changing the client's body, or opting it into legacy quality holds.
func inspectConversationQuality(body []byte, op audit.Operation, model string, minOutput int64) qualityRequest {
	q := inspectQualityRequest(body, minOutput)
	if op != audit.OperationChat && op != audit.OperationMessages {
		return q
	}
	q.evidence = noEvidence
	q.agentAction = false
	if q.hosted || !bytes.Contains(body, []byte(`"tools"`)) {
		return q
	}
	var orig map[string]json.RawMessage
	if json.Unmarshal(body, &orig) != nil || len(orig["tools"]) == 0 {
		return q
	}
	converted, options, err := conversation.ConvertRequestWithOptions(body, model, string(op))
	if err != nil || options.AnthropicWebSearch {
		return q
	}
	shape := inspectQualityRequest(converted, minOutput)
	q.coding = shape.coding && !shape.hosted && !q.store && orig["previous_response_id"] == nil && orig["conversation"] == nil
	q.largeToolInput = shape.largeToolInput && !q.store && orig["previous_response_id"] == nil && orig["conversation"] == nil
	if !shape.declaresFunction || shape.hosted {
		return q
	}
	q.compatTools = shape.hasToolResult || shape.agentAction || shape.evidence == missingCheck
	q.hasTestShell = shape.hasTestShell
	q.preferToolBudget = shape.preferToolBudget && !q.store && orig["previous_response_id"] == nil && orig["conversation"] == nil
	q.longToolHistory, q.shortFollowup = shape.longToolHistory, shape.shortFollowup
	q.handoffFollowup = shape.handoffFollowup
	q.afterToolResult, q.hasToolResult = shape.afterToolResult, shape.hasToolResult
	if q.preferToolBudget && orig["context_management"] == nil && orig["background"] == nil && orig["truncation"] == nil &&
		(orig["store"] == nil || bytes.Equal(orig["store"], []byte("false"))) {
		q.evidence = shape.evidence
	}
	q.agentAction, q.agentTools = shape.agentAction, shape.agentTools
	// Fields some converters intentionally drop are still binding for replay.
	for _, key := range []string{"stop", "stop_sequences", "response_format", "functions", "function_call", "previous_response_id", "conversation", "max_tool_calls", "background", "n", "client_metadata", "container", "context_management"} {
		if orig[key] != nil {
			q.agentAction = false
		}
	}
	if orig["store"] != nil && !bytes.Equal(orig["store"], []byte("false")) {
		q.agentAction = false
	}
	return q
}

var (
	agentActionRequest = regexp.MustCompile(`(?i)^(?:(?:请|帮我|麻烦|现在|你|那你|就|直接|继续|马上|开始|给我|再|先|动手|按照|按|把|将|去).{0,44}?(?:改|修|实现|更新|对齐|重构|替换|写入|编辑|调整|应用|调用)|(?:修复|修改|改成|实现|更新|调整|重构|替换|改吧|改啊|动手|执行|调用)|按.{1,12}来|(?:please\s+)?(?:fix|edit|update|implement|modify|change|refactor|patch|apply|invoke|call)\b)`)
	agentReadOnly      = regexp.MustCompile(`(?i)不要|不许|不需要|不能|不必|先别|别改|别动|别修|暂不|不准|不用|不想|不改|计划|方案|禁止|只(?:看|读|问|需|要|做|分析|解释|回复|对比|告诉)|仅|等我|确认后|先确认|取消|暂停|停止|建议|解释|示例|举例|演示|怎么|如何|为什么|是否|[?？]|(?:吗|没|了吗)[！!。. ]*$|\b(?:no|stop|cancel|only|never|example|demo|don't|do not|read.only|explain|ask|plan|wait|before|permission|approval|without)\b`)
	agentProgressQuery = regexp.MustCompile(`^(?:对比|检查|看|核对)(?:完|好)?了吗[?？。]*$`)
	agentPromise       = regexp.MustCompile(`(?i)(?:^|[\n。！？；.!?，,])\s*(?:(?:接下来|现在|下面|马上|然后|下一步)?我(?:会|将|先|现在|接下来|马上|这就|直接|再|把|按|来|准备)?|接下来|马上|这就|正在)[^，。！？；\n]{0,38}(?:改成|改为|改完|改好|放进|修改|修复|调整|实现|替换|补上|写入|动手|提交|对齐|调用)|\bI(?:'ll|’ll| will| am going to)\s+(?:now\s+)?(?:fix|edit|update|change|implement|patch|modify|refactor|apply|call)\b`)
	agentClaim         = regexp.MustCompile(`(?i)(?:已经|已)(?:完成修改|修复|改好|修改|提交|写入|更新|对齐|改完|应用)|(?:修好|改好|改完)了|\bI(?:'ve| have)?\s+(?:updated|fixed|modified|edited|patched|applied)\b`)
	agentBlocker       = regexp.MustCompile("(?i)无法|不能|没法|未能|权限|批准|请确认|需要你|是否|可以吗|等你|确认|如果|建议|假如|例如|不改|不会|取消|拒绝|失败|还没|尚未|无需|没改|没有(?:对|改|修|执行|提交|写入|权限|工具|办法|完成|更新)|未改|未修改|暂时|不需要|请先|请提供|不建议|不打算|并未|[?？]|" + "`" + `|\b(?:blocked|denied|cannot|can't|if|example|permission|approval|unable|would|could|not|never|failed)\b`)
)

type agentParameter struct{ tool, name string }

type agentToolSchema struct {
	pairs         map[agentParameter]bool
	shorthand     map[string]bool
	listed        map[string]int
	namedAction   bool
	editFeedback  bool
	briefFeedback bool
}

var agentNamedCall = regexp.MustCompile(`(?:调用|(?i:\bcall|\binvoke)\s+)\s*([a-zA-Z_][a-zA-Z_0-9.-]{0,127})(?:$|[\s,，。;；:：!?！？])`)
var agentListedCall = regexp.MustCompile(`(?:先用|使用|调用|(?i:\buse|\bcall|\binvoke)\s+)\s*([a-zA-Z_][a-zA-Z_0-9.-]{0,127})(?:$|[\s,，。;；:：!?！？])`)
var agentNamedClaim = regexp.MustCompile(`已(?:经)?(?:按(?:照)?|根据|依照)[^\n。！？；，]{1,32}(?:修改|改成|调整|更新|修复|提交|写入|替换|实现|应用|对齐)`)

func agentReadTool(name string) bool {
	switch strings.ToLower(name) {
	case "read", "read_file", "readfile", "glob", "grep", "ls", "list_dir", "list_directory", "search", "codebase_search":
		return true
	}
	return false
}

// The history gate has already ruled out prior edits. A promise or claim
// cannot satisfy an explicitly requested client call, regardless of usage.
func (s *continuationSample) unfulfilledCall() bool {
	return s.textTool || s.agentTools.namedAction && s.missedAction
}

// Keep only names, never the user's text or argument values. A shorthand
// without a parameter name needs both an explicit call instruction and a
// single required string parameter on that exact function.
func agentParameters(value any, action string) agentToolSchema {
	tools, _ := value.([]any)
	brief := agentBriefCorrection.MatchString(action)
	keys := agentToolSchema{
		pairs:        make(map[agentParameter]bool, len(tools)),
		editFeedback: brief || agentCorrection.MatchString(action), briefFeedback: brief,
	}
	named := make(map[string]bool)
	for _, call := range agentNamedCall.FindAllStringSubmatch(action, -1) {
		if !agentReadTool(call[1]) {
			named[call[1]] = true
		}
	}
	keys.shorthand = make(map[string]bool, len(named))
	listed := agentListedCall.FindAllStringSubmatch(action, -1)
	keys.listed = make(map[string]int, len(listed))
	for _, call := range listed {
		keys.listed[call[1]] = 0
	}
	for _, raw := range tools {
		tool, _ := raw.(map[string]any)
		name, _ := tool["name"].(string)
		keys.namedAction = keys.namedAction || named[name]
		schema, _ := tool["parameters"].(map[string]any)
		props, _ := schema["properties"].(map[string]any)
		for k := range props {
			keys.pairs[agentParameter{name, k}] = true
		}
		required, _ := schema["required"].([]any)
		if _, ok := keys.listed[name]; ok && len(props) >= 2 && len(required) == len(props) {
			keys.listed[name] = len(props)
		}
		if !named[name] || len(props) != 1 || len(required) != 1 {
			continue
		}
		key, _ := required[0].(string)
		prop, _ := props[key].(map[string]any)
		if key != "" && prop["type"] == "string" {
			keys.shorthand[name] = true
		}
	}
	return keys
}

// "tool call", "tool request" and "invoke" vary between accounts. The
// declared function and parameter are stable. Never execute or copy the value.
var agentTextTool = regexp.MustCompile(
	`^((?:[a-zA-Z][a-zA-Z_-]{0,23}:?[ \t]+){0,3})` +
		`([a-zA-Z_][a-zA-Z_0-9.-]{0,127})[ \t]+(?i:with)[ \t]+` +
		`([a-zA-Z_][a-zA-Z_0-9.-]*)[ \t]+(?i:is|as|=)[ \t]+[^\r\n]+$`)
var agentTextContext = regexp.MustCompile(`(?i)\b(?:no|avoid|don't|without|skip|example|demo|sample|syntax|format|explain|before|instead|maybe|should|why|can|unless|suppose|usage|description)\b`)

// Match only a name and one identifier. An unlabelled fence may wrap one
// line. Never treat a status, labelled snippet or arbitrary code as a call.
var (
	agentSingleLineFence = regexp.MustCompile("^```" + `[ \t]*\r?\n([^\r\n]+)\r?\n[ \t]*` + "```$")
	agentShorthand       = regexp.MustCompile(`^([a-zA-Z_][a-zA-Z_0-9.-]{0,127})[ \t]*(?:[:=]|\r?\n)[ \t]*([a-zA-Z0-9_][a-zA-Z_0-9.-]*)$`)
	agentStatusValue     = regexp.MustCompile(`(?i)^(?:ok|done|completed?|success(?:ful)?|error|pending|skipped|cancelled|canceled|false|true|null|unavailable|unknown|missing)\.?$`)
)

func (tools agentToolSchema) matchesShorthand(text string) bool {
	if len(tools.shorthand) == 0 {
		return false
	}
	if line := agentSingleLineFence.FindStringSubmatch(text); line != nil {
		text = strings.TrimSpace(line[1])
	}
	m := agentShorthand.FindStringSubmatch(text)
	return m != nil && tools.shorthand[m[1]] && !agentBlocker.MatchString(m[2]) && !agentStatusValue.MatchString(m[2])
}

// Recognize a complete, unlabelled block containing only the requested
// function and all its fields. Never parse, log or execute the values.
func (tools agentToolSchema) matchesListedCall(text string) bool {
	if len(tools.listed) == 0 || !strings.HasPrefix(text, "```") {
		return false
	}
	lines := strings.Split(text, "\n")
	if len(lines) < 5 || strings.TrimSpace(lines[0]) != "```" || strings.TrimSpace(lines[len(lines)-1]) != "```" {
		return false
	}
	name := strings.TrimSpace(lines[1])
	fields := lines[2 : len(lines)-1]
	if tools.listed[name] != len(fields) {
		return false
	}
	seen := make(map[string]bool, len(fields))
	for _, line := range fields {
		key, value, ok := strings.Cut(line, ":")
		key = strings.TrimSpace(key)
		if !ok || strings.TrimSpace(value) == "" || seen[key] || !tools.pairs[agentParameter{name, key}] {
			return false
		}
		seen[key] = true
	}
	return true
}

func (tools agentToolSchema) textLimit() int {
	if tools.editFeedback {
		return 512
	}
	return 256
}

func (s *continuationSample) inspectAgentText(items []qualityResponsesOutputItem, lowCache bool) {
	// The caller has verified a single completed assistant message.
	limit := s.agentTools.textLimit()
	if s.evidence != noEvidence {
		limit = 512
	}
	if s.evidence.guardVerification() {
		limit = verificationPrefixLimit
	}
	var b strings.Builder
	for _, item := range items {
		if item.Type != "message" {
			continue
		}
		for _, p := range item.Content {
			if b.Len()+len(p.Text) > limit*utf8.UTFMax {
				return
			}
			b.WriteString(p.Text)
		}
	}
	text := strings.TrimSpace(b.String())
	runes := utf8.RuneCountInString(text)
	if text == "" || runes >= limit {
		return
	}
	if s.evidence != noEvidence {
		s.inspectConclusion(text, lowCache)
		if s.finding != "" {
			return
		}
	}
	if !s.agentAction || runes >= s.agentTools.textLimit() {
		return
	}
	if s.agentTools.matchesListedCall(text) {
		// Observe after delivery only. Do not set replay flags for a block.
		s.finding = listedCallAsText
		return
	}
	if s.agentTools.editFeedback {
		if s.agentTools.briefFeedback {
			// The user gave no new instructions. Only consider a first-person
			// edit claim outside a plain, single-row UI layout. Leave actual
			// code fences and requests for clarification alone.
			plain := agentLayoutRow.ReplaceAllString(text, " ")
			plain = agentInlineLabel.ReplaceAllString(plain, " ")
			s.missedAction = agentDirectEdit.MatchString(plain) && !agentBlocker.MatchString(plain) && !agentRecapOrQuestion.MatchString(plain)
			return
		}
		// A label like `Apply` isn't a code sample. Do not match promises
		// inside quoted labels, code blocks, blockers or questions.
		plain := agentInlineLabel.ReplaceAllString(text, " ")
		s.missedAction = !agentBlocker.MatchString(plain) && (agentPromise.MatchString(plain) || agentClaim.MatchString(plain))
		return
	}
	if s.agentTools.matchesShorthand(text) {
		s.textTool, s.missedAction = true, true
		return
	}
	if agentBlocker.MatchString(text) {
		return
	}
	if m := agentTextTool.FindStringSubmatch(text); m != nil && !agentTextContext.MatchString(m[1]) && s.agentTools.pairs[agentParameter{m[2], m[3]}] {
		s.textTool = true
	}
	s.missedAction = s.textTool || agentPromise.MatchString(text) || agentClaim.MatchString(text) ||
		s.agentTools.namedAction && agentNamedClaim.MatchString(text)
}

func agentUserText(item map[string]any) string {
	text, _ := item["content"].(string)
	if parts, ok := item["content"].([]any); ok {
		var b strings.Builder
		for _, raw := range parts {
			part, _ := raw.(map[string]any)
			if part["type"] == "text" || part["type"] == "input_text" {
				t, _ := part["text"].(string)
				b.WriteString(t)
				b.WriteByte('\n')
			} else if part["type"] != "input_image" {
				return ""
			}
		}
		text = b.String()
	}
	text = strings.TrimSpace(text)
	if strings.HasPrefix(text, "<user_query>") && strings.HasSuffix(text, "</user_query>") && strings.Count(text, "<user_query>") == 1 {
		text = strings.TrimSpace(strings.TrimSuffix(strings.TrimPrefix(text, "<user_query>"), "</user_query>"))
	}
	return text
}

var (
	agentCorrection      = regexp.MustCompile(`^(?:还有问题|还是有问题|仍然有问题|还是不对|还是不行|还没修好|还是没解决)(?:呀|啊|呢)?[，,。！!：:\s]+\S.{2,240}$`)
	agentBriefCorrection = regexp.MustCompile(`^(?:好像|似乎)?(?:还是有问题|仍然有问题|还是不对|还是不行|还没修好|还是没解决)(?:呀|啊|呢|的)?[。！!]*$`)
	agentDirectEdit      = regexp.MustCompile(`(?:^|[\n。！？；.!?])\s*我(?:已经|已|刚刚|刚|又|重新)?(?:把[^，。！？；\n]{1,38}(?:改成|改为|替换成|调整为)|(?:修改|修复|更新|调整|替换|写入)了)`)
	agentRecapOrQuestion = regexp.MustCompile(`之前|上次|上一[轮次]|刚才|原先|当时|先前|此前|请(?:你)?(?:发|贴|说|描述|说明|补充|给)|麻烦|告诉我|能否|可否|能不能|哪[个里]|[“”「」『』]`)
	agentLayoutRow       = regexp.MustCompile(`(?m)^[ \t]*\x60{3}text[ \t]*\r?\n[ \t]*[\p{L}\p{N}_]+(?: [\p{L}\p{N}_]+)*(?:[ \t]{2,}[\p{L}\p{N}_]+(?: [\p{L}\p{N}_]+)*)+[ \t]*\r?\n[ \t]*\x60{3}[ \t]*\r?$`)
	agentDiscussion      = regexp.MustCompile(`能否|可否|可以吗|先说|先看|说说|讨论|思路|原因|分析|等一下|等等|哪[个里]|不动|别|不许|不允许|暂缓|暂停|是否|看看|算了|先这样|先停|不做|不再|不执行|暂时|之后再|稍后`)
	agentInlineLabel     = regexp.MustCompile("\x60" + `[\p{L}\p{N}_./ +:-]{1,72}` + "\x60")
)

// A complaint alone does not request an edit. Only observe a direct
// correction after the preceding turn used a client file editor, got a
// result and finished. Never reach through an intervening user message.
func previousAgentEdit(items []any) bool {
	finished := false
	results := make(map[string]bool)
	for i := len(items) - 1; i >= 0; i-- {
		item, _ := items[i].(map[string]any)
		id, _ := item["call_id"].(string)
		switch item["type"] {
		case "reasoning":
			continue
		case "function_call_output":
			out, ok := item["output"].(string)
			if !finished || !ok || strings.TrimSpace(out) == "" || agentToolError.MatchString(out) {
				return false
			}
			results[id] = true
		case "function_call":
			if agentEditTool(jsonNodeString(item["name"])) {
				return id != "" && results[id]
			}
		default:
			if item["role"] != "assistant" || item["refusal"] != nil {
				return false
			}
			finished = true
		}
	}
	return false
}

// A progress question alone is not an instruction to edit. It can only
// refer back to an explicit action with no intervening side-effecting call.
func requestedAgentAction(p map[string]any, items []any) string {
	if p["store"] != nil && p["store"] != false || p["previous_response_id"] != nil || p["conversation"] != nil ||
		p["background"] != nil || p["client_metadata"] != nil || p["max_tool_calls"] != nil || p["context_management"] != nil ||
		p["text"] != nil || p["truncation"] == "auto" || p["tool_choice"] != nil && p["tool_choice"] != "auto" {
		return ""
	}
	if s, ok := p["input"].(string); ok {
		items = []any{map[string]any{"role": "user", "content": s}}
	}
	if len(items) == 0 || p["n"] != nil || p["stop"] != nil || p["response_format"] != nil || !pairedClientFunctions(p["tools"], items) {
		return ""
	}
	// Grok CLI sends the same user text in a separate title-only request.
	// That request cannot carry out the user's edit.
	if tools, _ := p["tools"].([]any); len(tools) == 1 {
		tool, _ := tools[0].(map[string]any)
		if jsonNodeString(tool["name"]) == "session_title" {
			return ""
		}
	}
	last, _ := items[len(items)-1].(map[string]any)
	if last["role"] != "user" && last["type"] != "function_call_output" {
		return ""
	}
	progress := false
	for i := len(items) - 1; i >= 0; i-- {
		item, _ := items[i].(map[string]any)
		switch item["type"] {
		case "function_call":
			if !agentReadTool(jsonNodeString(item["name"])) {
				return ""
			}
		case "function_call_output":
			result, ok := item["output"].(string)
			if !ok || strings.TrimSpace(result) == "" || agentToolError.MatchString(result) {
				return ""
			}
		case "reasoning":
			continue
		default:
			switch item["role"] {
			case "assistant":
				if item["refusal"] != nil || item["tool_calls"] != nil {
					return ""
				}
			case "user":
				text := agentUserText(item)
				if len(text) > 4096 || text == "" {
					return ""
				}
				if !progress && agentProgressQuery.MatchString(text) {
					progress = true
					continue
				}
				text = strings.ReplaceAll(text, "不需要我再确认", "")
				if agentReadOnly.MatchString(text) {
					return ""
				}
				if agentActionRequest.MatchString(text) ||
					i == len(items)-1 && !progress && (agentCorrection.MatchString(text) || agentBriefCorrection.MatchString(text)) &&
						!agentDiscussion.MatchString(text) && previousAgentEdit(items[:i]) {
					return text
				}
				return ""
			default:
				return ""
			}
		}
	}
	return ""
}

var agentToolError = regexp.MustCompile(`(?i)^\s*(?:error|failed|denied|cancelled|rejected|permission denied|用户拒绝|已取消|失败|错误)`)
