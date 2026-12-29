package gateway

import (
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/domain/settings"
)

const (
	// The measured coding continuations took 75–280 seconds. Use the normal
	// inspection budget and at most one idle slot instead of a new worker.
	codingProbeTimeout = 5 * time.Minute
	inspectionCoding   = inspectionRepeated + 1
)

// Review only candidates with a current inventory pass. Publish grades separately
// so that inventory, ordinary chats and a pending recovery cannot inherit a code pass.
func codingPlan(c settings.PoolInspectionConfig, now time.Time, records []account.PoolInspection, ranks inspectionRanks, st *PoolInspectionStatus) map[uint64]bool {
	out := make(map[uint64]bool)
	for _, r := range records {
		if ranks[r.AccountID] <= 0 || r.CodingResultAt.IsZero() || !now.Before(r.CodingResultAt.Add(time.Duration(c.HealthyHours)*time.Hour)) {
			continue
		}
		out[r.AccountID] = r.CodingPassed
		if r.CodingPassed {
			st.CodingPassed++
		} else {
			st.CodingFailed++
		}
	}
	return out
}

// Leave scheduled samples and first-failure confirmations in their original
// positions. At most the last ordinary slot in this batch may be borrowed.
func codingSlot(due []account.PoolInspection, available int) int {
	slot := min(available-1, len(due))
	if slot < 0 || slot < len(due) && (due[slot].Passes > 0 || due[slot].Failures > 0) {
		return -1
	}
	return slot
}

// Alternate providers. Prefer untested accounts, then the oldest attempt.
func (s *Selector) nextCodingCheck(now time.Time, records, due []account.PoolInspection, skip map[uint64]time.Time, p *poolInspector, ranks inspectionRanks) (account.PoolInspection, bool) {
	busy := make(map[uint64]bool, len(due))
	for _, r := range due {
		busy[r.AccountID] = true
	}
	var best account.PoolInspection
	s.selectionMu.RLock()
	defer s.selectionMu.RUnlock()
	for _, r := range records {
		id := r.AccountID
		if ranks[id] <= 0 || skip[id].After(now) || r.LeaseUntil.After(now) || busy[id] || now.Sub(s.lastSuccessAt[id]) < continuationWindow {
			continue
		}
		if passed, ok := p.coding[id]; ok && (passed || now.Sub(r.CodingResultAt) < time.Duration(p.cfg.SuspectHours)*time.Hour) {
			continue
		}
		if now.Sub(r.CodingProbeAt) < continuationWindow {
			continue
		}
		if best.AccountID != 0 {
			if r.Provider != best.Provider {
				if r.Provider != p.nextCodingProvider {
					continue
				}
			} else if r.CodingProbeAt.After(best.CodingProbeAt) || r.CodingProbeAt.Equal(best.CodingProbeAt) && id > best.AccountID {
				continue
			}
		}
		best = r
	}
	return best, best.AccountID != 0
}
