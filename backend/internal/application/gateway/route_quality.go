package gateway

import (
	"container/heap"
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/domain/audit"
	"github.com/chenyme/grok2api/backend/internal/domain/model"
)

// A content hash can match two independent first turns. Be conservative
// about unknown history items, including tool results and reasoning replay.
func standaloneUserPrompt(payload map[string]any) bool {
	raw := payload["input"]
	if messages, ok := payload["messages"]; ok {
		if raw != nil {
			return false
		}
		raw = messages
	}
	if text, ok := raw.(string); ok {
		return strings.TrimSpace(text) != ""
	}
	items, _ := raw.([]any)
	seen := false
	for _, item := range items {
		msg, _ := item.(map[string]any)
		if kind := jsonNodeString(msg["type"]); kind != "" && kind != "message" {
			return false
		}
		switch jsonNodeString(msg["role"]) {
		case "system", "developer":
			continue
		case "user":
			if seen {
				return false
			}
			seen = true
		default:
			return false
		}
	}
	return seen
}

// Only compare interchangeable targets covered by the same inspection task.
// Explicit, stateful and provider-hosted requests retain the usual route order.
func comparableRoutes(input Input, routes []model.Route, request qualityRequest, operation audit.Operation) bool {
	if len(routes) < 2 || strings.Contains(input.PublicModel, "/") || input.PreviousResponseID != "" ||
		input.ForcedAccountID != 0 || input.ThinkingRecovery || request.hosted || request.store || operation == audit.OperationCompaction {
		return false
	}
	var build, console bool
	for _, route := range routes {
		if route.UpstreamModel != thinkingRecoveryModel {
			return false
		}
		switch route.Provider {
		case account.ProviderBuild:
			build = true
		case account.ProviderConsole:
			console = true
		default:
			return false
		}
	}
	return build && console
}

type conversationChoice struct {
	route   model.Route
	session *selectionSession
}

func (s *Service) preselectConversation(ctx context.Context, input Input, routes []model.Route, scope string, request qualityRequest, operation audit.Operation) (model.Route, *selectionSession, *accountLease, error) {
	var ranks inspectionRanks
	shared := comparableRoutes(input, routes, request, operation)
	if shared {
		ctx = s.pool.rankToolHistory(ctx, request.longToolHistory)
		ranks, _ = ctx.Value(inspectionRanksKey{}).(inspectionRanks)
	}
	fallback := conversationChoice{route: routes[0]}
	var choices []conversationChoice
	for _, route := range routes {
		affinityKey := ""
		var soft bool
		// Build and Console must agree on the last selected account for
		// interchangeable routes. Only Build sends a session ID upstream.
		if route.Provider == account.ProviderBuild || route.Provider == account.ProviderConsole {
			identity := resolveBuildSessionIdentity(input.ClientKey.ID, account.ProviderBuild, route.UpstreamModel, input.PromptCacheKey, input.PromptCacheSeed, input.Body)
			if route.Provider == account.ProviderBuild {
				identity = ensureBuildComposerSessionIdentity(identity, input.ClientKey.ID, route.Provider, route.UpstreamModel, scope)
			}
			affinityKey, soft = identity.affinityKey, identity.soft
		}
		session, err := s.selector.beginSelectionSessionForKey(ctx, route.Provider, route.ID, route.UpstreamModel,
			s.providers.QuotaMode(route.Provider, route.UpstreamModel), affinityKey, nil, true, input.ClientKey.AccountScope())
		if err != nil {
			continue
		}
		if operation == audit.OperationResponses && input.Streaming && !request.hosted && !request.store &&
			input.PreviousResponseID == "" && route.UpstreamModel == thinkingRecoveryModel {
			if turn, bound := s.matchingStall(ctx, session, input.Body, request.preferToolBudget && request.hasToolResult); bound != 0 {
				if shared && route.Provider == account.ProviderConsole && len(ranks) > 0 && portableStalledMessages(input.Body) {
					if alt, lease := s.reserveBuildAfterConsoleStall(ctx, input, routes, affinityKey, turn, bound); lease != nil {
						return alt.route, alt.session, lease, nil
					}
				}
				if lease := s.reserveStallAlternative(session.toolPlanContext(ctx, request.preferToolBudget), session, turn, bound, route.Provider); lease != nil {
					return route, session, lease, nil
				}
			}
		}
		if len(ranks) == 0 && !shared {
			if route.Provider == account.ProviderConsole && soft && request.standalone {
				session.renewSoftBinding, session.stickyTried = true, true
			}
			return route, session, nil, nil
		}
		if fallback.session == nil {
			fallback = conversationChoice{route, session}
		}
		if soft && request.standalone {
			// Do not let an earlier identical first prompt override a fresh
			// selection, either here or during the later atomic Bind.
			session.renewSoftBinding = true
			session.stickyTried = true
		} else if session.stickyKey != "" && s.selector.sticky != nil {
			id, ok, err := s.selector.sticky.Get(ctx, session.stickyKey, time.Now().UTC())
			if err != nil {
				return model.Route{}, nil, nil, fmt.Errorf("读取会话粘滞状态: %w", err)
			}
			if !ok && len(ranks) == 0 {
				return fallback.route, fallback.session, nil, nil
			}
			if ok {
				if _, eligible := routingCandidateByID(session.values, session.normalCandidates, id); eligible {
					return route, session, nil, nil
				}
			}
		}
		if len(ranks) == 0 {
			// Without ranking, keep the original route order except for an
			// existing eligible binding on a later provider.
			if session.stickyKey == "" || s.selector.sticky == nil || soft && request.standalone {
				return fallback.route, fallback.session, nil, nil
			}
			continue
		}
		// A probe-only session must never plan over the entire snapshot (nil indexes).
		if len(session.normalCandidates) == 0 {
			continue
		}
		plan, err := s.selector.planCandidateIndexes(session.toolPlanContext(ctx, request.preferToolBudget), session.values, session.normalCandidates, time.Now().UTC(),
			s.selector.resolveTierOrder(session.provider, session.upstreamModel, session.quotaMode))
		if err != nil || plan.Len() == 0 {
			continue
		}
		plan.qualityFirst = true
		heap.Init(plan)
		session.normalPlan = plan
		choices = append(choices, conversationChoice{route, session})
	}

	// Reserve just the winner. Another request may take its last slot between
	// the concurrency snapshot and the claim, so compare the remaining heads again.
	for {
		best := bestConversationChoice(choices)
		if best == nil {
			// Retain the normal quota-probe and bounded capacity wait paths.
			if fallback.session != nil {
				fallback.session.normalPlan = nil
			}
			return fallback.route, fallback.session, nil, nil
		}
		session := best.session
		if !best.freshConsole() && len(session.probeCandidates) > 0 && !session.preferInspectedPool(ctx, nil) {
			return best.route, session, nil, nil
		}
		candidate, _ := session.normalPlan.Next()
		if _, limited := s.activeTeamModelRateLimit(candidate.Credential, session.upstreamModel, time.Now().UTC()); limited {
			continue
		}
		lease, err := s.selector.claimAccountSlotTracked(ctx, candidate.Credential, &session.materialFailures)
		if errors.Is(err, errRoutingCredentialStale) {
			session.markCandidateStale(candidate.Credential.ID)
			continue
		}
		if err != nil {
			return model.Route{}, nil, nil, err
		}
		if lease != nil {
			lease.routingCandidate = &candidate
			return best.route, session, lease, nil
		}
	}
}

// Only a recent verified Console pass wins across grades. Pending reviews,
// old or low-band passes and failed checks get no cross-grade preference.
func (choice *conversationChoice) freshConsole() bool {
	return choice.route.Provider == account.ProviderConsole &&
		choice.session.normalPlan.scores[0].toolReliability >= inspectionFresh
}

// Preserve rendezvous order between equal targets of the same provider.
func bestConversationChoice(choices []conversationChoice) *conversationChoice {
	var best *conversationChoice
	var rank int
	for i := range choices {
		choice := &choices[i]
		plan := choice.session.normalPlan
		if plan.Len() == 0 {
			continue
		}
		score := plan.scores[0].toolReliability
		if best != nil && max(rank, score) < inspectionRepeated && choice.freshConsole() != best.freshConsole() {
			if choice.freshConsole() {
				best, rank = choice, score
			}
			continue
		}
		if best == nil || score > rank || (score == rank && choice.route.Provider == account.ProviderConsole && best.route.Provider != account.ProviderConsole) {
			best, rank = choice, score
		}
	}
	return best
}
