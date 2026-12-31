package gateway

import (
	"encoding/json"
	"fmt"
	"maps"
	"math/rand/v2"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/domain/settings"
)

// No example calls, tool outputs or customer content. This checks whether
// the model initiates a structured call on its own. Nothing is executed.
func firstToolProbe(seed uint64) ([]byte, probeGrader) {
	type obj = map[string]any
	rng := rand.New(rand.NewPCG(seed, 73))
	name := fmt.Sprintf("read_batch_%04d", rng.IntN(10000))
	want := inventoryAnswer{10000 + rng.IntN(90000), 1 + rng.IntN(999), 1 + rng.IntN(500)}
	args, _ := json.Marshal(want)
	props := obj{}
	for _, field := range []string{"batch", "row", "units"} {
		props[field] = obj{"type": "integer"}
	}
	tool := obj{"type": "function", "name": name, "strict": true, "description": "Read one simulated stock record.",
		"parameters": obj{"type": "object", "properties": props, "required": []string{"batch", "row", "units"}, "additionalProperties": false}}
	body, _ := json.Marshal(obj{
		"model": thinkingRecoveryModel, "stream": true, "store": false, "tool_choice": "auto", "tools": []obj{tool},
		"input":     []obj{{"type": "message", "role": "user", "content": fmt.Sprintf("请调用 %s 读取这条模拟库存记录，参数为 %s。只调用一次，等待工具返回结果。", name, args)}},
		"reasoning": obj{"effort": "xhigh", "summary": "concise"}, "include": []string{"reasoning.encrypted_content"}, "max_output_tokens": 2500,
	})
	return body, inventoryGrader(nil, map[string]inventoryAnswer{name: want}, nil)
}

// Reuse the existing early review interval. Results are relevant only to
// stateless automatic first turns, never to forced calls or general health.
func firstToolLifetime(c settings.PoolInspectionConfig, r account.PoolInspection) time.Duration {
	if !r.FirstToolPassed {
		return time.Duration(c.SuspectHours) * time.Hour
	}
	return min(time.Duration(c.HealthyHours)*time.Hour/4, 2*time.Hour)
}

func (ranks inspectionRanks) forFirstTool(c settings.PoolInspectionConfig, now time.Time, candidates, records []account.PoolInspection) inspectionRanks {
	eligible := make(map[uint64]account.Provider, len(candidates))
	for _, row := range candidates {
		eligible[row.AccountID] = row.Provider
	}
	out := maps.Clone(ranks)
	for _, r := range records {
		id := r.AccountID
		if eligible[id] != r.Provider || r.Failures > 0 || r.RetryAt.After(now) || r.FirstToolResultAt.IsZero() ||
			!now.Before(r.FirstToolResultAt.Add(firstToolLifetime(c, r))) {
			continue
		}
		switch {
		case !r.FirstToolPassed:
			out[id] = -1
		case !r.CodingPassed && !r.CodingResultAt.IsZero() && now.Before(r.CodingResultAt.Add(time.Duration(c.SuspectHours)*time.Hour)):
			// A simple first call cannot settle a recent failed multi-step
			// check. Keep the base score until recheck or expiry.
			continue
		case ranks[id] > 0:
			out[id] = inspectionBothTools
		case ranks[id] == 0:
			out[id] = inspectionFirstTool
		}
	}
	return out
}

// Run at most one idle sample per interval, paced at one eighth of the
// daily allowance. Never displace a confirmation, a reserved pass sample
// or a coding job. The database enforces the shared cap.
func (p *poolInspector) firstToolSlot(now time.Time, available int, due, records []account.PoolInspection, ranks inspectionRanks, skip map[uint64]time.Time, lookupID uint64) (int, account.PoolInspection) {
	if available <= 0 || p.firstToolRunning || now.Before(p.nextFirstTool) || p.cfg.DailyBudget < inspectionSampleStride {
		return -1, account.PoolInspection{}
	}
	busy := make(map[uint64]bool, len(due))
	for _, r := range due {
		busy[r.AccountID] = true
	}
	var best account.PoolInspection
	consider := func(r account.PoolInspection) {
		id := r.AccountID
		if skip[id].After(now) || r.LeaseUntil.After(now) || r.RetryAt.After(now) || r.Failures > 0 ||
			now.Sub(r.FirstToolProbeAt) < continuationWindow || now.Sub(r.FirstToolResultAt) < firstToolLifetime(p.cfg, r) {
			return
		}
		if best.AccountID != 0 {
			switch {
			case best.Provider != r.Provider && p.nextFirstProvider != "":
				if r.Provider != p.nextFirstProvider {
					return
				}
			case ranks[id] != ranks[best.AccountID]:
				if ranks[id] < ranks[best.AccountID] {
					return
				}
			case !r.FirstToolProbeAt.Before(best.FirstToolProbeAt):
				return
			}
		}
		best = r
	}
	// A newly admitted Console account may be the only eligible one.
	// Reuse its single scheduled lookup and request, even with spare slots.
	slot := min(available-1, len(due))
	if slot < len(due) && due[slot].Verdict() == "" && slot > 0 {
		consider(due[slot])
	}
	lookupSlot := -1
	for i, r := range due[:min(available, len(due))] {
		if r.AccountID == lookupID && r.Verdict() == "" {
			lookupSlot = i
			consider(r)
			break
		}
	}
	if slot == len(due) || due[slot].Verdict() == "" {
		for _, r := range records {
			if !busy[r.AccountID] && ranks[r.AccountID] > 0 {
				consider(r)
			}
		}
	}
	if best.AccountID == 0 {
		return -1, best
	}
	if best.AccountID == lookupID {
		return lookupSlot, best
	}
	return slot, best
}
