package gateway

import (
	"container/heap"
	"context"
	"crypto/sha256"
	"encoding/json"
	"slices"
	"strings"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/domain/model"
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
	// Encode exactly like the prefix check, including HTML in tool output.
	input, err := json.Marshal(req.Input)
	return sha256.Sum256(input), err == nil
}

// Clients may append the interrupted text and a bare "continue". Require
// the exact original history and never skip a new tool result or attachment.
func resumesStalledToolTurn(body []byte, digest [sha256.Size]byte) bool {
	var req struct {
		Input []json.RawMessage `json:"input"`
	}
	if json.Unmarshal(body, &req) != nil || len(req.Input) < 2 {
		return false
	}
	last := len(req.Input) - 1
	if !bareContinue(stallMessageText(req.Input[last], "user")) {
		return false
	}
	matches := func(n int) bool {
		prefix, err := json.Marshal(req.Input[:n])
		return err == nil && sha256.Sum256(prefix) == digest
	}
	return matches(last) || last > 1 && stallMessageText(req.Input[last-1], "assistant") != "" && matches(last-1)
}

func bareContinue(text string) bool {
	return text == "继续" || strings.EqualFold(text, "continue")
}

// Follow a bare "continue" across its tool-only exchanges. Never cross an
// intervening message. The caller verifies all call IDs and results are paired.
func bareToolResume(items []any) bool {
	last := len(items) - 1
	if last >= 0 {
		tail, _ := items[last].(map[string]any)
		if tail["type"] == "function_call_output" {
			for last >= 0 {
				item, _ := items[last].(map[string]any)
				if item["type"] != "function_call_output" && item["type"] != "function_call" && item["type"] != "reasoning" {
					break
				}
				last--
			}
		}
	}
	i := last
	for ; i >= 0; i-- {
		item, _ := items[i].(map[string]any)
		if !bareContinue(plainStallMessage(item, "user")) {
			break
		}
	}
	if i == last || i < 0 {
		return false
	}
	item, _ := items[i].(map[string]any)
	if item["role"] == "assistant" && i > 0 {
		text := plainStallMessage(item, "assistant")
		if item["phase"] == "final_answer" || text == "" || len(text) > 1024 {
			return false
		}
		item, _ = items[i-1].(map[string]any)
	}
	return item["type"] == "function_call_output"
}

func stallMessageText(item json.RawMessage, role string) string {
	var msg map[string]any
	if len(item) > 4096 || json.Unmarshal(item, &msg) != nil {
		return ""
	}
	return plainStallMessage(msg, role)
}

func plainStallMessage(msg map[string]any, role string) string {
	if msg["role"] != role || msg["type"] != nil && msg["type"] != "message" ||
		msg["tool_calls"] != nil || msg["function_call"] != nil || msg["refusal"] != nil {
		return ""
	}
	if text, ok := msg["content"].(string); ok {
		return strings.TrimSpace(text)
	}
	parts, _ := msg["content"].([]any)
	if len(parts) != 1 {
		return ""
	}
	p, _ := parts[0].(map[string]any)
	if p["type"] == "text" || role == "user" && p["type"] == "input_text" || role == "assistant" && p["type"] == "output_text" {
		text, _ := p["text"].(string)
		return strings.TrimSpace(text)
	}
	return ""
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

func (t *qualityTail) interruptedTextOnly() bool {
	if t == nil {
		return false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	st := t.state
	return st != nil && st.hasVisibleText && !st.terminal && !st.toolCall && !st.clientToolOutput && !st.nonTextOutput
}

// Only react to a client retry while the stalled account is still bound.
func (s *Service) matchingStall(ctx context.Context, session *selectionSession, body []byte, toolResume bool) (stalledTurn, uint64) {
	m := s.continuationCheck
	if m == nil || !m.cooldown || m.stalls == nil || session.stickyKey == "" || s.selector.sticky == nil || len(session.normalCandidates) == 0 {
		return stalledTurn{}, 0
	}
	now := time.Now().UTC()
	turn, ok := m.stalls.Get(session.stickyKey, now)
	if !ok {
		return stalledTurn{}, 0
	}
	digest, ok := stallInput(body)
	if !ok || digest != turn.input && !(toolResume && session.provider == account.ProviderConsole && resumesStalledToolTurn(body, turn.input)) {
		return stalledTurn{}, 0
	}
	bound, ok, err := s.selector.sticky.Get(ctx, session.stickyKey, now)
	if err != nil || !ok || !slices.Contains(turn.accounts, bound) {
		return stalledTurn{}, 0
	}
	if _, present := routingCandidateByID(session.values, session.normalCandidates, bound); !present {
		return stalledTurn{}, 0
	}
	return turn, bound
}

// stallInput already excludes server-side conversation and previous-response
// references. Only self-contained messages may change providers. Tool results,
// encrypted reasoning and file references stay on their original route.
func portableStalledMessages(body []byte) bool {
	var req struct {
		Input any `json:"input"`
	}
	if json.Unmarshal(body, &req) != nil {
		return false
	}
	if text, ok := req.Input.(string); ok {
		return strings.TrimSpace(text) != ""
	}
	items, _ := req.Input.([]any)
	user := false
	for _, raw := range items {
		item, ok := raw.(map[string]any)
		if !ok || item["type"] != nil && item["type"] != "message" {
			return false
		}
		switch item["role"] {
		case "user":
			user = true
		case "system", "developer", "assistant":
		default:
			return false
		}
		if _, ok := item["content"].(string); ok {
			continue
		}
		parts, _ := item["content"].([]any)
		if len(parts) == 0 {
			return false
		}
		for _, part := range parts {
			p, _ := part.(map[string]any)
			if p["type"] != "input_text" && p["type"] != "output_text" && p["type"] != "text" {
				return false
			}
			if _, ok := p["text"].(string); !ok {
				return false
			}
		}
	}
	return user
}

// This is a preselection on already authorized routes. Never send a second
// request, transfer a partial stream or borrow another client's account scope.
func (s *Service) reserveBuildAfterConsoleStall(ctx context.Context, input Input, routes []model.Route, affinityKey string, turn stalledTurn, bound uint64) (conversationChoice, *accountLease) {
	for _, route := range routes {
		if route.Provider != account.ProviderBuild {
			continue
		}
		session, err := s.selector.beginSelectionSessionForKey(ctx, route.Provider, route.ID, route.UpstreamModel,
			s.providers.QuotaMode(route.Provider, route.UpstreamModel), affinityKey, nil, true, input.ClientKey.AccountScope())
		if err != nil {
			continue
		}
		if lease := s.reserveStallAlternative(ctx, session, turn, bound, account.ProviderConsole); lease != nil {
			return conversationChoice{route, session}, lease
		}
	}
	return conversationChoice{}, nil
}

func (s *Service) reserveStallAlternative(ctx context.Context, session *selectionSession, turn stalledTurn, bound uint64, previous account.Provider) *accountLease {
	now := time.Now().UTC()
	ctx = s.pool.rankTools(ctx)
	ranks, _ := ctx.Value(inspectionRanksKey{}).(inspectionRanks)
	crossProvider := session.provider != previous
	minRank := inspectionValid
	if crossProvider {
		minRank = inspectionFresh
	}
	stalled := func(index int) bool { return slices.Contains(turn.accounts, session.values[index].Credential.ID) }
	var verified []int
	for _, idx := range session.normalCandidates {
		credential := session.values[idx].Credential
		if !stalled(idx) && ranks[credential.ID] >= minRank && (!crossProvider || continuationAccount(credential)) {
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
		s.logger.Info("reasoning_stall_rerouted", "provider", session.provider, "account_id", candidate.Credential.ID,
			"previous_provider", previous, "previous_account_id", bound, "cross_provider", crossProvider)
		return lease
	}
	return nil
}
