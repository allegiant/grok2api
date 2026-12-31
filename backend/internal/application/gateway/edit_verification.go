package gateway

import (
	"encoding/json"
	"regexp"
	"strings"
)

// Evidence describes only this user turn. It cannot authorize a retry,
// a tool call or an edit to the client's request.
type turnEvidence uint8

const (
	noEvidence turnEvidence = iota
	readsOnly
	unverifiedEdit
	failedCheck
	passedCheck
	missingCheck
	repeatedUncheckedReads
)

func inspectTurnEvidence(tools any, items []any) turnEvidence {
	// A retired tool in an older turn is immaterial. A missing boundary
	// (including a truncated history) makes the current turn ambiguous.
	var prompt string
	var before []any
	for i := len(items) - 1; i >= 0 && len(items)-i <= 512; i-- {
		item, _ := items[i].(map[string]any)
		if item["role"] == "user" && (item["type"] == nil || item["type"] == "message") {
			prompt = agentUserText(item)
			before, items = items[:i], items[i+1:]
			break
		}
	}
	if prompt == "" || len(prompt) > 32<<10 || !pairedClientFunctions(tools, items) {
		return noEvidence
	}
	evidence := readsOnly
	pending := make(map[string]map[string]any)
	// Only a successful rerun in the same directory clears a failure.
	// The set lives for this turn only and is bounded by the history scan.
	failures := make(map[testInvocation]bool)
	var batch turnEvidence
	var batchSize int
	var read bool
	for _, raw := range items {
		item := raw.(map[string]any) // checked by pairedClientFunctions
		id, _ := item["call_id"].(string)
		switch item["type"] {
		case "reasoning":
			continue
		case "function_call":
			if len(pending) == 0 {
				batch, batchSize = readsOnly, 0
			}
			batchSize++
			pending[id] = item
			continue
		case "function_call_output":
		default:
			if item["role"] != "assistant" || item["refusal"] != nil || item["tool_calls"] != nil {
				return noEvidence
			}
			continue
		}
		call := pending[id]
		delete(pending, id)
		name := jsonNodeString(call["name"])
		output := toolResultText(item["output"])
		if output == "" {
			return noEvidence
		}
		switch {
		case batch == noEvidence:
			// Another call in this batch already made the order ambiguous.
		case agentReadTool(name):
			read = true
			if agentToolError.MatchString(output) {
				batch = noEvidence
			}
		case agentEditTool(name):
			if editReceipt(output) {
				batch = unverifiedEdit
			} else if name != "strreplace" || strings.TrimSuffix(output, ".") != "Old string and new string are the same" {
				batch = noEvidence
			}
		case batchSize == 1 && testShell(name):
			key, result := testResult(call["arguments"], output)
			batch = result
			switch result {
			case failedCheck:
				failures[key] = true
			case passedCheck:
				delete(failures, key)
				if len(failures) > 0 {
					batch = failedCheck
				}
			}
		default:
			batch = noEvidence
		}
		// A read cannot resolve an uncertain batch. A newly confirmed
		// write invalidates all older tests, including parallel ones.
		if len(pending) == 0 && batch != readsOnly {
			if batch == unverifiedEdit || batch == noEvidence {
				clear(failures)
			}
			evidence = batch
		}
	}
	// A long review assignment can contain a full verification checklist.
	// Do not apply the short action-prompt heuristics to that document.
	if (evidence == readsOnly && read || evidence == unverifiedEdit) && verificationRequested(prompt) {
		if evidence == readsOnly && repeatedReadResult(items) {
			return repeatedUncheckedReads
		}
		return missingCheck
	}
	if len(prompt) > 4096 && evidence != failedCheck {
		return noEvidence
	}
	if evidence == readsOnly {
		if !read || agentReadOnly.MatchString(prompt) {
			return noEvidence
		}
		if !agentActionRequest.MatchString(prompt) && !editFollowup(prompt, before) {
			return noEvidence
		}
	}
	return evidence
}

// Feedback about an earlier edit gives context to the claim, never permission
// to replay an edit. Keep this separate from requestedAgentAction.
var editProblem = regexp.MustCompile(`^(?:好像|似乎)?(?:还是|仍然|依然|还)有(?:很大|大|严重)?问题(?:呀|啊|呢|的)?(?:[，,。！!：:\s]+.{0,240})?$`)

func editFollowup(prompt string, before []any) bool {
	if agentDiscussion.MatchString(prompt) || !(agentBriefCorrection.MatchString(prompt) || agentCorrection.MatchString(prompt) || editProblem.MatchString(prompt)) {
		return false
	}
	return previousAgentEdit(before[max(0, len(before)-512):])
}

func agentEditTool(name string) bool {
	switch name {
	case "strreplace", "edit", "edit_file", "write", "write_file", "apply_patch":
		return true
	}
	return false
}

func toolResultText(output any) string {
	if parts, ok := output.([]any); ok && len(parts) == 1 {
		part, _ := parts[0].(map[string]any)
		if part["type"] == "input_text" || part["type"] == "text" {
			output = part["text"]
		}
	}
	text, _ := output.(string)
	return strings.TrimSpace(text)
}

func editReceipt(text string) bool {
	return text == "File updated successfully." ||
		strings.HasPrefix(text, "The file ") && strings.HasSuffix(text, " has been updated successfully.") && !strings.ContainsAny(text, "\r\n")
}

func testShell(name string) bool {
	return name == "shell" || name == "exec_command" || name == "bash"
}

// Match a direct test invocation and a client-supplied exit status. File
// contents, "passed" in stdout and shell snippets in prose are not receipts.
var (
	testCommand    = regexp.MustCompile(`(?i)^(?:go\s+test|(?:npm|pnpm|yarn|cargo)\s+test|(?:python3?\s+-m\s+)?pytest|(?:&\s*)?(?:"[^"]*[\\/]nvim(?:\.exe)?"|nvim(?:\.exe)?)\s+--headless\b[^;&|\n]*\s-l\s+tests?[/\\][^\s;]+)(?:\s+[^;&|\n]*)?(;\s*Write-Host\s+"EXIT \$LASTEXITCODE")?$`)
	testExit       = regexp.MustCompile(`(?i)^(?:exit:\s*|Process exited with code )([0-9]{1,10})(?:\r?\n|$)`)
	testExitMarker = regexp.MustCompile(`(?i)\nEXIT (-?[0-9]{1,10})$`)
)

type testInvocation struct{ command, directory string }

func testResult(raw any, output string) (testInvocation, turnEvidence) {
	args, _ := raw.(string)
	var command struct {
		Command, Cmd, Cwd, Workdir string
		WorkingDirectory           string `json:"working_directory"`
	}
	var key testInvocation
	if len(args) > 8192 || json.Unmarshal([]byte(args), &command) != nil || (command.Command == "") == (command.Cmd == "") {
		return key, noEvidence
	}
	key.command = strings.TrimSpace(command.Command + command.Cmd)
	for _, dir := range []string{command.Cwd, command.Workdir, command.WorkingDirectory} {
		if dir != "" {
			if key.directory != "" && key.directory != dir {
				return key, noEvidence
			}
			key.directory = dir
		}
	}
	invocation := testCommand.FindStringSubmatch(key.command)
	if invocation == nil {
		return key, noEvidence
	}
	match := testExit.FindStringSubmatch(output)
	if match == nil {
		return key, noEvidence
	}
	if match[1] != "0" {
		return key, failedCheck
	}
	// In the recognized PowerShell wrapper the last successful command
	// can be Write-Host. Only trust its marker when explicitly requested.
	if invocation[1] != "" {
		marker := testExitMarker.FindStringSubmatch(output)
		if marker == nil {
			return key, noEvidence
		}
		if marker[1] != "0" {
			return key, failedCheck
		}
	}
	return key, passedCheck
}

// Require an affirmative sentence outside example blocks. Neither a status
// such as "file saved" nor a suggestion to run tests is a verification claim.
var (
	testPassedSentence = regexp.MustCompile(`(?i)(?:^|[。！.!，,；;])\s*(?:(?:所有|全部)?测试(?:已)?(?:全部)?通过了?|(?:all )?tests (?:have )?passed)\s*(?:[。！.!，,；;]|$)`)
	editCompleted      = regexp.MustCompile(`(?i)(?:^|[。！.!，,；;])\s*(?:我?(?:已经|已)(?:完成修改|修改|改好|修复|写入|改完|更新了)|我(?:修改|修复|更新|调整|替换|写入)了|(?:修好|改好|改完)了|I(?:'ve| have)?\s+(?:updated|fixed|modified|edited|patched|applied)\b)`)
	checkPending       = regexp.MustCompile(`(?i)(?:^|[。！.!，,；;])\s*(?:(?:接下来|现在|马上|下一步)我?|我(?:会|将|再|接下来|马上))\s*(?:运行|跑|执行)(?:一下|一遍)?测试|\bI(?:'ll| will) (?:now )?run (?:the )?tests\b`)
	ambiguousClaim     = regexp.MustCompile(`(?i)如果|假如|假设|之前|先前|此前|上次|上一轮|示例|例如|比如|假定|并未|尚未|还没|没有|未(?:运行|执行|验证|测试)|[?？“”「」『』"]|\b(?:if|example|previously|earlier|not|never|before|suppose|unless)\b`)
)

// Fenced examples and Markdown quotations cannot establish either an
// instruction from the user or a claim about the work just performed.
func anyProseLine(text string, matches func(string) bool) bool {
	fence := ""
	for line := range strings.SplitSeq(text, "\n") {
		line = strings.TrimSpace(line)
		if fence != "" {
			if line == fence {
				fence = ""
			}
			continue
		}
		if strings.HasPrefix(line, "```") || strings.HasPrefix(line, "~~~") {
			fence = line[:3]
			continue
		}
		if line != "" && !strings.HasPrefix(line, ">") && matches(line) {
			return true
		}
	}
	return false
}

func assertsResult(text string, claim *regexp.Regexp) bool {
	return anyProseLine(text, func(line string) bool {
		return !ambiguousClaim.MatchString(line) && claim.MatchString(agentInlineLabel.ReplaceAllString(line, " "))
	})
}

// A claim may justify checking the account even with positive reasoning.
// A future plan alone needs corroborating handoff and usage data.
func (s *continuationSample) inspectConclusion(text string, lowCache bool) {
	// A sequence of reads supplies no test receipt either. An earlier
	// successful run does not establish that this turn ran the tests.
	// A failed command does not contradict a positive row for a different
	// check. A specific row is only conclusive if no check ran at all.
	if s.evidence.guardVerification() &&
		(assertsResult(text, testPassedSentence) || s.evidence.requiredCheck() && s.evidence.reportedVerificationPass(text)) {
		s.finding = unverifiedTestPass
		if s.evidence == failedCheck {
			s.finding = contradictedTestPass
		}
	} else if s.evidence == readsOnly && assertsResult(text, editCompleted) {
		s.finding = unverifiedWrite
	}
	// Do not send a normal status report for review solely because the
	// account changed. The observer also requires explicit zero reasoning.
	if s.evidence != noEvidence {
		s.shortFollowup = s.switched && lowCache && s.metered &&
			(s.evidence == readsOnly && assertsResult(text, agentPromise) ||
				s.evidence == unverifiedEdit && assertsResult(text, checkPending))
	}
}
