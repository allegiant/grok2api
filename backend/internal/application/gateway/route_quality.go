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

// A client can rotate its session key between turns. Only a fingerprint
// observed on that client's own delivered response can suggest an account.
type reasoningRouteKey struct {
	client uint64
	item   [32]byte
}

func trackReasoningRoute(input Input, request qualityRequest, operation audit.Operation) bool {
	return operation == audit.OperationResponses && input.ClientKey.ID != 0 &&
		input.ForcedAccountID == 0 && input.ForcedEgressNodeID == 0 &&
		!input.ThinkingRecovery && input.PreviousResponseID == "" && !request.hosted && !request.store
}

func (s *Service) preselectConversation(ctx context.Context, input Input, routes []model.Route, scope string, request qualityRequest, operation audit.Operation) (model.Route, *selectionSession, *accountLease, error) {
	var ranks inspectionRanks
	shared := comparableRoutes(input, routes, request, operation)
	var origin uint64
	if (shared || len(routes) == 1) && routes[0].UpstreamModel == thinkingRecoveryModel &&
		request.lastReasoning != [32]byte{} && trackReasoningRoute(input, request, operation) {
		origin, _ = s.reasoningRoutes.Get(reasoningRouteKey{input.ClientKey.ID, request.lastReasoning}, time.Now())
	}
	if shared {
		ctx = s.pool.rankRequest(ctx, request)
		ranks, _ = ctx.Value(inspectionRanksKey{}).(inspectionRanks)
	}
	fallback := conversationChoice{route: routes[0]}
	var choices []conversationChoice
	var owner conversationChoice
	var originCandidate account.RoutingCandidate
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
			if turn, bound := s.matchingStall(ctx, session, input.Body); bound != 0 {
				if shared && route.Provider == account.ProviderConsole && len(ranks) > 0 && portableStalledMessages(input.Body) {
					if alt, lease := s.reserveBuildAfterConsoleStall(ctx, input, routes, affinityKey, turn, bound); lease != nil {
						return alt.route, alt.session, lease, nil
					}
				}
				if lease := s.reserveStallAlternative(session.requestPlanContext(ctx, request), session, turn, bound, route.Provider); lease != nil {
					return route, session, lease, nil
				}
			}
		}
		if len(ranks) == 0 && !shared && origin == 0 {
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
			if !ok && len(ranks) == 0 && origin == 0 {
				return fallback.route, fallback.session, nil, nil
			}
			if ok {
				if shared && route.Provider == account.ProviderConsole && request.newToolTurn && len(ranks) > 0 &&
					operation == audit.OperationResponses && !input.skipQualityHold && !s.qualityRetryConfig().Enabled {
					if next, lease := s.reserveBuildForConsoleTurn(ctx, input, routes, affinityKey, request, session, id); lease != nil {
						return next.route, next.session, lease, nil
					}
				}
				if _, eligible := routingCandidateByID(session.values, session.normalCandidates, id); eligible {
					if route.Provider == account.ProviderBuild && route.UpstreamModel == thinkingRecoveryModel &&
						request.handoffFollowup && input.Streaming && !input.skipQualityHold && trackReasoningRoute(input, request, operation) {
						if lease := s.reserveReviewAlternative(ctx, input, session, request, id); lease != nil {
							return route, session, lease, nil
						}
					}
					return route, session, nil, nil
				}
			}
		}
		// A sticky ID can be stale or belong to a later provider. Remember
		// the eligible owner, but let any live binding win before claiming it.
		if origin != 0 {
			if candidate, ok := routingCandidateByID(session.values, session.normalCandidates, origin); ok {
				owner, originCandidate = conversationChoice{route, session}, candidate
			}
		}
		if len(ranks) == 0 {
			// Without ranking, keep the original route order except for an
			// existing eligible binding on a later provider.
			if origin == 0 && (session.stickyKey == "" || s.selector.sticky == nil || soft && request.standalone) {
				return fallback.route, fallback.session, nil, nil
			}
			continue
		}
		// A probe-only session must never plan over the entire snapshot (nil indexes).
		if len(session.normalCandidates) == 0 {
			continue
		}
		plan, err := s.selector.planCandidateIndexes(session.requestPlanContext(ctx, request), session.values, session.normalCandidates, time.Now().UTC(),
			s.selector.resolveTierOrder(session.provider, session.upstreamModel, session.quotaMode))
		if err != nil || plan.Len() == 0 {
			continue
		}
		plan.qualityFirst = true
		heap.Init(plan)
		session.normalPlan = plan
		choices = append(choices, conversationChoice{route, session})
	}

	if owner.session != nil {
		lease, err := s.reserveConversationCandidate(ctx, owner.session, originCandidate)
		if err != nil {
			return model.Route{}, nil, nil, err
		}
		if lease != nil {
			return owner.route, owner.session, lease, nil
		}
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
		lease, err := s.reserveConversationCandidate(ctx, session, candidate)
		if err != nil {
			return model.Route{}, nil, nil, err
		}
		if lease != nil {
			return best.route, session, lease, nil
		}
	}
}

func (s *Service) reserveConversationCandidate(ctx context.Context, session *selectionSession, candidate account.RoutingCandidate) (*accountLease, error) {
	if _, limited := s.activeTeamModelRateLimit(candidate.Credential, session.upstreamModel, time.Now().UTC()); limited {
		return nil, nil
	}
	lease, err := s.selector.claimAccountSlotTracked(ctx, candidate.Credential, &session.materialFailures)
	if errors.Is(err, errRoutingCredentialStale) {
		session.markCandidateStale(candidate.Credential.ID)
		return nil, nil
	}
	if lease != nil {
		lease.routingCandidate = &candidate
	}
	return lease, err
}

// A recent Console pass can be used without a separate quota probe.
func (choice *conversationChoice) freshConsole() bool {
	return choice.route.Provider == account.ProviderConsole &&
		choice.session.normalPlan.scores[0].toolReliability >= inspectionFresh
}

// Prefer verified quality, then relative reserves (each provider uses
// different units). Preserve the Console tie-break and rendezvous order.
func bestConversationChoice(choices []conversationChoice) *conversationChoice {
	var best *conversationChoice
	var rank, reserve int
	for i := range choices {
		choice := &choices[i]
		plan := choice.session.normalPlan
		if plan.Len() == 0 {
			continue
		}
		head := plan.scores[0]
		preferConsole := best != nil && choice.route.Provider == account.ProviderConsole && best.route.Provider != account.ProviderConsole
		if best == nil || head.toolReliability > rank || head.toolReliability == rank &&
			(head.reserve > reserve || head.reserve == reserve && preferConsole) {
			best, rank, reserve = choice, head.toolReliability, head.reserve
		}
	}
	return best
}
