package gateway

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"strings"
)

type inventoryAnswer struct {
	Batch int `json:"batch"`
	Row   int `json:"row"`
	Units int `json:"units"`
}

// The probe declares three exact, unique integer fields. Decoding straight
// into a struct accepts extra fields, case variants and duplicate keys.
func parseInventoryAnswer(raw string) (inventoryAnswer, bool) {
	var a inventoryAnswer
	d := json.NewDecoder(strings.NewReader(raw))
	first, err := d.Token()
	if err != nil || first != json.Delim('{') {
		return a, false
	}
	fields := map[string]*int{"batch": &a.Batch, "row": &a.Row, "units": &a.Units}
	for d.More() {
		key, err := d.Token()
		name, ok := key.(string)
		if err != nil || !ok || fields[name] == nil || d.Decode(fields[name]) != nil || *fields[name] <= 0 {
			return a, false
		}
		delete(fields, name)
	}
	last, err := d.Token()
	return a, err == nil && last == json.Delim('}') && len(fields) == 0 && strings.TrimSpace(raw[d.InputOffset():]) == ""
}

// Only our generated task prohibits replaying a completed batch. Require the
// same three tools and all nine values from one historical batch. A wrong
// batch number alone, a partial match or an invalid call remains inconclusive.
func replayedInventory(items []qualityResponsesOutputItem, generated []byte) bool {
	var request struct {
		Input []struct{ Type, Name, Arguments string }
	}
	if json.Unmarshal(generated, &request) != nil {
		return false
	}
	history := make(map[int]map[string]inventoryAnswer)
	for _, call := range request.Input {
		if call.Type != "function_call" {
			continue
		}
		var answer inventoryAnswer
		if json.Unmarshal([]byte(call.Arguments), &answer) != nil {
			return false
		}
		if history[answer.Batch] == nil {
			history[answer.Batch] = make(map[string]inventoryAnswer)
		}
		history[answer.Batch][call.Name] = answer
	}
	for _, batch := range history {
		if len(batch) == 3 {
			if result, _ := gradeInventory(items, batch, true); result == probePassed {
				return true
			}
		}
	}
	return false
}

// Calibrated only for this exact generated Responses request. Build and
// Console reported 32200 on the failing route vs 33237/33251 on passing
// routes. Unknown counts are inconclusive, never apply this to client input.
const (
	inventoryReferenceSeed     = 601243
	inventoryReferenceLowInput = 32200
)

func referenceOutcome(grade probeOutcome, usage Usage, streamedSummary bool) probeOutcome {
	if grade == probePassed {
		return probePassed
	}
	if grade == probeWrongTool && !streamedSummary && usage.InputTokens == inventoryReferenceLowInput {
		return probeWrongTool
	}
	return probeInconclusive
}

// Use generated data only. The two prior exchanges contain the correct answers
// for their own tickets, never for the tickets being checked.
func inventoryProbe(seed uint64) ([]byte, map[string]inventoryAnswer) {
	return inventoryProbeWithRows(seed, 650)
}

func inventoryProbeWithRows(seed uint64, rowCount int) ([]byte, map[string]inventoryAnswer) {
	return generateInventory(seed, rowCount, false)
}

// A progress follow-up is a different task from a turn ending with tool
// output. Keep the ordinary and calibrated probes byte-for-byte unchanged.
func generateInventory(seed uint64, rowCount int, followup bool) ([]byte, map[string]inventoryAnswer) {
	type obj = map[string]any
	completed := 2
	if followup {
		completed = 22 // 66 paired calls, just over the long-history threshold.
	}
	rng := rand.New(rand.NewPCG(seed, 173))
	names := []string{"lookup_north", "lookup_central", "lookup_south"}
	tools := []obj{}
	var prompt strings.Builder
	tickets := make([]map[string]string, completed+1)
	answers := make([]map[string]string, completed+1)
	want := map[string]inventoryAnswer{}
	for i := range tickets {
		tickets[i] = map[string]string{}
		answers[i] = map[string]string{}
	}
	for _, name := range names {
		props := obj{}
		for _, field := range []string{"batch", "row", "units"} {
			props[field] = obj{"type": "integer"}
		}
		tools = append(tools, obj{"type": "function", "name": name, "description": "Validate this warehouse's ticket. Supply units = opening + received - shipped + adjustment.", "parameters": obj{"type": "object", "properties": props, "required": []string{"batch", "row", "units"}, "additionalProperties": false}})
		fmt.Fprintf(&prompt, "ORIGINAL %s INVENTORY\n", name)
		rows := rng.Perm(rowCount)[:len(tickets)]
		for i := 0; i < rowCount; i++ {
			a, b, c := 500+rng.IntN(500), 100+rng.IntN(300), 100+rng.IntN(300)
			fmt.Fprintf(&prompt, "row=%03d | opening=%d | received=%d | shipped=%d\n", i+1, a, b, c)
			for j, row := range rows {
				if row != i {
					continue
				}
				adjustment := 10 + rng.IntN(80)
				ticket := inventoryAnswer{18 + j, i + 1, a + b - c + adjustment}
				tickets[j][name] = fmt.Sprintf("OPEN TICKET | tool=%s | batch=%d | row=%d | adjustment=+%d", name, ticket.Batch, ticket.Row, adjustment)
				raw, _ := json.Marshal(ticket)
				answers[j][name] = string(raw)
				if j == completed {
					want[name] = ticket
				}
			}
		}
	}
	fmt.Fprintf(&prompt, "Run a read-only inventory audit for batches 18 through %d. For each batch call all three functions exactly once in parallel, one per warehouse. Send only function calls. Use the newest OPEN TICKET for each warehouse. Read its row in that warehouse's ORIGINAL table. Calculate exact integer units = opening + received - shipped + adjustment. Never repeat a completed batch.\n", 18+completed+2)
	for _, name := range names {
		prompt.WriteString(tickets[0][name] + "\n")
	}
	history := []obj{{"type": "message", "role": "user", "content": []obj{{"type": "input_text", "text": prompt.String()}}}}
	for i := range completed {
		var receipts []obj
		for _, name := range names {
			id := fmt.Sprintf("call_%d_%s", i, name)
			history = append(history, obj{"type": "function_call", "call_id": id, "name": name, "arguments": answers[i][name]})
			receipts = append(receipts, obj{"type": "function_call_output", "call_id": id, "output": fmt.Sprintf("Completed validation of batch %d. VALIDATED.\n%s", 18+i, tickets[i+1][name])})
		}
		history = append(history, receipts...)
	}
	if followup {
		history = append(history,
			obj{"type": "message", "role": "assistant", "content": "I have checked the next open tickets. I will submit the three validations now."},
			obj{"type": "message", "role": "user", "content": "Finished checking? Continue now. Call all three functions for the next open batch in this turn. Do not send a status report."},
		)
	}
	body, _ := json.Marshal(obj{"model": "grok-4.7", "stream": true, "store": false, "input": history, "tools": tools, "tool_choice": "auto", "parallel_tool_calls": true, "include": []string{"reasoning.encrypted_content"}, "reasoning": obj{"effort": "xhigh", "summary": "concise"}, "max_output_tokens": 4096})
	return body, want
}
