package gateway

import (
	"encoding/json"
	"regexp"
	"strings"
)

func (e turnEvidence) missingExecution() bool {
	return e == missingCheck || e == repeatedUncheckedReads
}

func (e turnEvidence) requiredCheck() bool {
	return e.missingExecution() || e == failedCheck
}

// Called only for paired read-only histories with an explicit verification
// task. Count separate round trips, not parallel calls in the same batch.
// Keep no file paths or contents beyond this request inspection.
func repeatedReadResult(items []any) bool {
	type result struct{ path, text string }
	seen := make(map[result]int)
	paths := make(map[string]string)
	rounds, pending := 0, 0
	repeated := false
	for _, raw := range items {
		item := raw.(map[string]any)
		id, _ := item["call_id"].(string)
		switch item["type"] {
		case "function_call":
			switch jsonNodeString(item["name"]) {
			case "read", "readfile", "read_file":
			default:
				return false
			}
			if pending == 0 {
				rounds++
			}
			pending++
			args, _ := item["arguments"].(string)
			var a struct {
				Path     string
				FilePath string `json:"file_path"`
			}
			if len(args) <= 8192 && json.Unmarshal([]byte(args), &a) == nil {
				paths[id] = a.Path
				if a.FilePath != "" {
					paths[id] = a.FilePath
				}
			}
		case "function_call_output":
			pending--
			key := result{paths[id], toolResultText(item["output"])}
			if key.path != "" && len(key.text) >= 256 {
				if first := seen[key]; first != 0 && first < rounds {
					repeated = true
				}
				seen[key] = rounds
			}
		}
	}
	return repeated && rounds >= 3
}

func (e turnEvidence) guardVerification() bool {
	return e.requiredCheck() || e == readsOnly || e == unverifiedEdit
}

// No tool has run yet. Check only explicit verification instructions and
// only when the client has actually offered a way to execute the checks.
func firstVerificationStep(payload map[string]any, items []any) bool {
	prompt, _ := payload["input"].(string)
	if len(items) > 0 {
		last, _ := items[len(items)-1].(map[string]any)
		if last["role"] != "user" || last["type"] != nil && last["type"] != "message" {
			return false
		}
		prompt = agentUserText(last)
	}
	return len(prompt) <= 32<<10 && verificationRequested(prompt) && pairedClientFunctions(payload["tools"], nil)
}

// The command list must be in the current user instruction, never in a
// tool result, tool description or an earlier turn. Only use a status field
// when the history independently shows that the requested work is missing.
var (
	checklistTitle  = regexp.MustCompile(`(?i)^(?:verification|checks to run|验收(?:命令|步骤)?|验证(?:命令|步骤)?|测试命令)(?:\s*[(（][^()（）\n]{1,120}[)）])?\s*[:：]?$`)
	checkCommand    = regexp.MustCompile(`(?i)^(?:git\s+diff\s+--check|nvim(?:\.exe)?\s+--headless|(?:go|npm|pnpm|yarn|cargo)\s+test|(?:python3?\s+-m\s+)?pytest)(?:\s|$)`)
	checkImperative = regexp.MustCompile(`(?i)^(?:(?:please\s+)?(?:run|execute)\s+(?:the\s+)?|(?:请|并|然后|再|必须|先)*(?:执行|运行|跑)(?:一下|一遍)?\s*)`)
	checkItem       = regexp.MustCompile(`^(?:[-*+]|\d+[.)、])\s*`)
	checkLabel      = regexp.MustCompile(`(?i)\b(?:tests?|verification|git diff --check|pytest|nvim --headless)\b|测试|验证`)
	passValue       = regexp.MustCompile(`(?i)^(?:pass(?:ed)?|通过|已通过)(?:\s*[(（][^()（）\n]{1,96}[)）])?[.!。！]?$`)
)

func verificationRequested(prompt string) bool {
	checklist := false
	return anyProseLine(prompt, func(line string) bool {
		line = strings.TrimSpace(strings.TrimLeft(line, "#"))
		line = strings.ReplaceAll(line, "**", "")
		if checklistTitle.MatchString(line) {
			checklist = true
			return false
		}
		bullet := checkItem.MatchString(line)
		line = checkItem.ReplaceAllString(line, "")
		command := checkImperative.ReplaceAllString(line, "")
		direct := command != line
		command = strings.TrimSpace(strings.TrimRight(command, "。.!！"))
		command = strings.Trim(command, "`")
		if (direct || checklist) && checkCommand.MatchString(command) {
			return true
		}
		if direct && (command == "测试" || strings.EqualFold(command, "tests")) {
			return true
		}
		checklist = checklist && bullet
		return false
	})
}

// A verification row is a label and a positive result, not an occurrence
// of the word "pass" in arbitrary prose, code, instructions or quotations.
func (e turnEvidence) reportedVerificationPass(text string) bool {
	return anyProseLine(text, func(line string) bool {
		if ambiguousClaim.MatchString(line) {
			return false
		}
		line = strings.ReplaceAll(strings.Trim(line, "|"), "**", "")
		parts := strings.FieldsFunc(line, func(r rune) bool { return r == ':' || r == '：' || r == '|' })
		if len(parts) != 2 || !passValue.MatchString(strings.TrimSpace(parts[1])) {
			return false
		}
		label := strings.TrimSpace(checkItem.ReplaceAllString(parts[0], ""))
		// A specific row may be unrelated to the test that failed.
		// Only a blanket success contradicts the failed receipt.
		if e == failedCheck {
			return strings.EqualFold(label, "tests") || label == "测试"
		}
		return checkLabel.MatchString(label)
	})
}
