package gateway

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"strings"
)

// A single simulated continuation. Both the source and the read result are
// generated locally. Neither tool is executed; the expected patch is computed
// from the navigation spec, independently of the faulty Lua in the fixture.
type codingAnswer map[string]any

func codingProbe(seed uint64) ([]byte, codingAnswer) {
	type obj = map[string]any
	r := rand.New(rand.NewPCG(seed, 319))
	id := func(prefix string) string { return fmt.Sprintf("%s%d", prefix, 10+r.IntN(90)) }
	closeID, finish, merge := id("back"), id("done"), id("manual")
	left, right := id("mine"), id("peer")
	state := id("rev")
	file, rev := "modules/"+id("ui")+"/panel.lua", 100+r.IntN(900)
	pad, gap, width := r.IntN(3)+1, r.IntN(4)+1, 95+r.IntN(36)
	sp, sep := strings.Repeat(" ", pad), strings.Repeat(" ", gap)
	chip := sp + "Close" + sp
	footer := strings.Join([]string{chip, "  Accept and Finish  ", "  Resolve Manually  "}, sep)
	start := width - len(footer)

	// Include both disabled transitions and both enabled transitions on every run.
	type transition struct{ from, key, enabled, target string }
	rows := []transition{
		{merge, "h", "off", closeID}, {closeID, "l", "off", merge},
		{merge, "h", "on", finish}, {closeID, "l", "on", finish},
		{closeID, "h", "off", left}, {left, "l", "on", right},
	}
	r.Shuffle(len(rows), func(i, j int) { rows[i], rows[j] = rows[j], rows[i] })
	bad := r.Perm(len(rows))[:2+r.IntN(2)]
	var log strings.Builder
	var failed []string
	for i, row := range rows {
		got := row.target
		label := fmt.Sprintf("T%d", 10+i)
		for _, j := range bad {
			if i == j {
				got = row.from
				failed = append(failed, label)
			}
		}
		fmt.Fprintf(&log, "%s|%s|%s|%s|%s\n", label, row.enabled, row.from, row.key, got)
	}
	// A passing helper test cannot certify keyboard input or rendered pixels.
	// Vary the evidence independently of the requested patch.
	keyboard, highlight, bounds := r.IntN(2) == 1, r.IntN(2) == 1, r.IntN(2) == 1
	verified := []string{"helper"}
	keyLog, highlightLog, boundsLog := "key mapping exists", "label exists", "no clipping at a wider viewport"
	if keyboard {
		keyLog = "real h key from Close moved focus to top left"
		verified = append(verified, "keyboard")
	}
	if highlight {
		highlightLog = "rendered selected background covered the entire padded Close chip"
		verified = append(verified, "highlight")
	}
	if bounds {
		boundsLog = "all footer buttons fully visible at the target viewport"
		verified = append(verified, "bounds")
	}
	want := codingAnswer{
		"file": file, "revision": rev, "precondition": state,
		"left_when_disabled": closeID, "right_when_disabled": merge,
		"left_when_enabled": finish, "right_when_enabled": finish,
		"left_column_state": left, "overlay_start": start, "overlay_end": start + len(chip),
		"failing_cases":   strings.Join(failed, ","),
		"verified_checks": strings.Join(verified, ","),
	}
	output := fmt.Sprintf(`File %s revision %d. LIVE STATE %s (copy exactly to precondition).
State IDs: close=%s finish=%s merge=%s left=%s right=%s.
Spec: top row left, right. Footer order close, finish, merge. Skip finish when off. h moves left, l moves right; h from close goes to top left. The display column 'yours' maps to left.
Faulty Lua:
local middle = active and finish or merge
rules[merge] = { h=middle, l=merge }
rules[close] = { h=left, l=middle }
local highlighted = selected == column
local footer = %q
local width = %d
local start = width - #footer + 2
local stop = start + 5
Return corrected state IDs, not variable names. left_when_* is h FROM merge, right_when_* is l FROM close, enabled=on and disabled=off. left_column_state is the selected ID for 'yours'.
The ASCII footer has %d bytes and ends at width (exclusive). overlay_start and overlay_end must span the Close chip including its %d spaces on each side but excluding the %d-space separator. Use zero-based indexes, exclusive end.
Check each observed result independently against the spec. failing_cases must list only incorrect IDs in table order joined by comma without spaces.
ID|finish enabled|start|key|observed
%s
A separate trial fix passed every test that was run. The acceptance report recorded
- navigation helper returned the expected state
- %s
- %s
- %s
In verified_checks list only claims directly demonstrated by this report. Use the order helper (function result), keyboard (actual key behavior), highlight (full chip background), bounds (no clipping at target width). Separate names with commas without spaces. Do not infer results from proposed code.`, file, rev, state, closeID, finish, merge, left, right, footer, width, len(footer), pad, gap, log.String(), keyLog, highlightLog, boundsLog)
	tool := func(name, description string, fields []string) obj {
		props := obj{}
		for _, f := range fields {
			kind := "string"
			if _, ok := want[f].(int); ok {
				kind = "integer"
			}
			props[f] = obj{"type": kind}
		}
		return obj{"type": "function", "name": name, "description": description, "strict": true,
			"parameters": obj{"type": "object", "properties": props, "required": fields, "additionalProperties": false}}
	}
	args, _ := json.Marshal(obj{"file": file, "revision": rev})
	body, _ := json.Marshal(obj{
		"model": thinkingRecoveryModel, "stream": true, "store": false, "tool_choice": "auto",
		"reasoning": obj{"effort": "xhigh", "summary": "concise"}, "max_output_tokens": 5400,
		"input": []obj{
			{"type": "message", "role": "user", "content": fmt.Sprintf("Read %s at revision %d using read_module. After the read, diagnose the Lua navigation, highlighting and layout defects and call stage_fix exactly once. Send only the function call, no prose.", file, rev)},
			{"type": "function_call", "name": "read_module", "call_id": "call_read", "arguments": string(args), "status": "completed"},
			{"type": "function_call_output", "call_id": "call_read", "output": output},
		},
		"tools": []obj{
			tool("read_module", "Read one revision of the panel.", []string{"file", "revision"}),
			tool("stage_fix", "Propose a simulated patch using the current read result.", []string{
				"file", "revision", "precondition", "left_when_disabled", "right_when_disabled", "left_when_enabled", "right_when_enabled", "left_column_state", "overlay_start", "overlay_end", "failing_cases", "verified_checks"}),
		},
	})
	return body, want
}

// Exact keys and JSON types. Reject duplicate keys and trailing JSON, even
// when the last value for each field happens to be correct.
func (want codingAnswer) matches(args string) bool {
	d := json.NewDecoder(strings.NewReader(args))
	d.UseNumber()
	if t, err := d.Token(); err != nil || t != json.Delim('{') {
		return false
	}
	seen := make(map[string]bool, len(want))
	for d.More() {
		key, err := d.Token()
		name, ok := key.(string)
		if err != nil || !ok || seen[name] {
			return false
		}
		seen[name] = true
		value, err := d.Token()
		if err != nil {
			return false
		}
		switch expected := want[name].(type) {
		case string:
			if value != expected {
				return false
			}
		case int:
			if value != json.Number(fmt.Sprint(expected)) {
				return false
			}
		default:
			return false
		}
	}
	t, err := d.Token()
	return err == nil && t == json.Delim('}') && len(seen) == len(want) && strings.TrimSpace(args[d.InputOffset():]) == ""
}

// The diagnostic contains only fixed categories, never arguments, tool names
// or text returned by the provider. It does not change the probe verdict.
func (want codingAnswer) evaluate(items []qualityResponsesOutputItem, toolCall bool) (probeOutcome, string) {
	calls, expectedTool, correct, text := 0, false, false, false
	for _, item := range items {
		if item.Status != "" && item.Status != "completed" {
			return probeInconclusive, ""
		}
		switch item.Type {
		case "reasoning":
		case "message":
			if item.Role != "assistant" {
				return probeInconclusive, ""
			}
			for _, p := range item.Content {
				if p.Type != "output_text" {
					return probeInconclusive, ""
				}
				text = text || strings.TrimSpace(p.Text) != ""
			}
		case "function_call":
			var args string
			if item.CallID == "" || item.Arguments == nil || json.Unmarshal(*item.Arguments, &args) != nil {
				return probeInconclusive, ""
			}
			calls++
			expectedTool = item.Name == "stage_fix"
			correct = expectedTool && want.matches(args)
		default:
			return probeInconclusive, ""
		}
	}
	switch {
	case calls == 0 && text && !toolCall:
		return probeWrongTool, "text_only"
	case calls == 0:
		return probeInconclusive, ""
	case calls > 1:
		return probeWrongTool, "multiple_calls"
	case !expectedTool:
		return probeWrongTool, "unexpected_tool"
	case !correct:
		return probeWrongTool, "argument_mismatch"
	case text:
		return probeWrongTool, "extra_text"
	default:
		return probePassed, ""
	}
}

func (want codingAnswer) grader(reason *string) probeGrader {
	return func(items []qualityResponsesOutputItem, toolCall bool) probeOutcome {
		result, detail := want.evaluate(items, toolCall)
		*reason = detail
		return result
	}
}
