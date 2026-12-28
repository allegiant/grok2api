package gateway

import (
	"container/heap"
	"context"
	"crypto/sha256"
	"encoding/json"
	"slices"
	"time"
)

// A successful inventory check says nothing about retrying this particular
// turn. The sticky key is already scoped by client and model. Keep no text.
type stalledTurn struct {
	input    [sha256.Size]byte
	accounts []uint64
}

func stallInput(body []byte) ([sha256.Size]byte, bool) {
	var req struct {
		Input        json.RawMessage `json:"input"`
		Previous     string          `json:"previous_response_id"`
		Conversation json.RawMessage `json:"conversation"`
	}
	if json.Unmarshal(body, &req) != nil || req.Previous != "" || len(req.Conversation) != 0 || len(req.Input) == 0 {
		return [sha256.Size]byte{}, false
	}
	return sha256.Sum256(req.Input), true
}

func (m *continuationMonitor) rememberStall(session *selectionSession, body []byte, id uint64) {
	if !m.cooldown || m.stalls == nil || session == nil || session.stickyKey == "" {
		return
	}
	digest, ok := stallInput(body)
	if !ok {
		return
	}
	now := time.Now()
	m.mu.Lock()
	defer m.mu.Unlock()
	old, _ := m.stalls.Get(session.stickyKey, now)
	if old.input != digest {
		old = stalledTurn{input: digest}
	}
	if !slices.Contains(old.accounts, id) {
		old.accounts = append(slices.Clone(old.accounts), id)
		if len(old.accounts) > 8 {
			old.accounts = old.accounts[1:]
		}
	}
	m.stalls.Set(session.stickyKey, old, now)
}

// Only displace a matching sticky account after claiming a verified, free
// alternative on this same route. If none is available, normal affinity wins.
// No replay, extra upstream attempt or cross-provider fallback is introduced.
func (s *Service) reserveStallAlternative(ctx context.Context, session *selectionSession, body []byte) *accountLease {
	m := s.continuationCheck
	if m == nil || !m.cooldown || m.stalls == nil || session.stickyKey == "" || s.selector.sticky == nil || len(session.normalCandidates) < 2 {
		return nil
	}
	now := time.Now().UTC()
	turn, ok := m.stalls.Get(session.stickyKey, now)
	if !ok {
		return nil
	}
	digest, ok := stallInput(body)
	if !ok || digest != turn.input {
		return nil
	}
	bound, ok, err := s.selector.sticky.Get(ctx, session.stickyKey, now)
	if err != nil || !ok || !slices.Contains(turn.accounts, bound) {
		return nil
	}
	if _, present := routingCandidateByID(session.values, session.normalCandidates, bound); !present {
		return nil
	}
	ctx = s.pool.rankTools(ctx)
	ranks, _ := ctx.Value(inspectionRanksKey{}).(inspectionRanks)
	stalled := func(index int) bool { return slices.Contains(turn.accounts, session.values[index].Credential.ID) }
	var verified []int
	for _, idx := range session.normalCandidates {
		if !stalled(idx) && ranks[session.values[idx].Credential.ID] > 0 {
			verified = append(verified, idx)
		}
	}
	if len(verified) == 0 {
		return nil
	}
	plan, err := s.selector.planCandidateIndexes(ctx, session.values, verified, now, s.selector.resolveTierOrder(session.provider, session.upstreamModel, session.quotaMode))
	if err != nil {
		return nil
	}
	plan.qualityFirst = true
	heap.Init(plan)
	for candidate, ok := plan.Next(); ok; candidate, ok = plan.Next() {
		if _, limited := s.activeTeamModelRateLimit(candidate.Credential, session.upstreamModel, now); limited {
			continue
		}
		lease, err := s.selector.claimAccountSlotTracked(ctx, candidate.Credential, &session.materialFailures)
		if err != nil {
			return nil
		}
		if lease == nil {
			continue
		}
		// Bind may otherwise undo the selection by reclaiming the stalled ID.
		session.normalCandidates = slices.DeleteFunc(session.normalCandidates, stalled)
		lease.routingCandidate = &candidate
		s.logger.Info("reasoning_stall_rerouted", "provider", session.provider, "account_id", candidate.Credential.ID, "previous_account_id", bound)
		return lease
	}
	return nil
}
