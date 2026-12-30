package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
)

// The permitted replay scope is independent of the number of retries.
type deliveryRetry uint8

const (
	noDeliveryRetry deliveryRetry = iota
	retrySameAccount
	retryOtherAccount
)

// Bound even unlimited routing. A portable turn with five slots tries
// A,A,A,B,B. A bound turn keeps all of its slots on A.
const maxZeroReasoningRetries = 4

type deliveryRetryPlan struct {
	scope              deliveryRetry
	used               int
	zeroOnly, switched bool
}

func (p *deliveryRetryPlan) next(input Input, q qualityRequest, signal continuationSignal, remaining int) deliveryRetry {
	remaining = min(remaining, maxZeroReasoningRetries-p.used)
	if remaining <= 0 {
		return noDeliveryRetry
	}
	if p.used == 0 {
		p.scope = deliveryRetryScope(input, q)
		p.zeroOnly = true
	}
	if p.scope == noDeliveryRetry {
		return noDeliveryRetry
	}
	p.zeroOnly = p.zeroOnly && signal == blockedZeroReasoning
	if p.used == 0 {
		return retrySameAccount
	}
	if !p.zeroOnly {
		// A verification failure, including a mixed sequence, retains the
		// original one local retry and at most one portable failover.
		if p.used == 1 && p.scope == retryOtherAccount && !p.switched {
			return retryOtherAccount
		}
		return noDeliveryRetry
	}
	// Do not move a turn for a single remaining call. If no alternative
	// can be reserved, both attempts can still use the current lease.
	if p.scope == retryOtherAccount && !p.switched && remaining == 2 {
		return retryOtherAccount
	}
	return retrySameAccount
}

// Only inspect a request again after a block. Do not search user text, tool
// schemas or JSON arguments for field names, or rewrite the original history.
func deliveryRetryScope(input Input, q qualityRequest) deliveryRetry {
	if q.hosted || q.store || input.PreviousResponseID != "" ||
		input.ForcedAccountID != 0 || input.ForcedEgressNodeID != 0 || input.ThinkingRecovery {
		return noDeliveryRetry
	}
	var body map[string]any
	if json.Unmarshal(input.Body, &body) != nil || body == nil {
		return noDeliveryRetry
	}
	for _, name := range []string{"previous_response_id", "conversation", "web_search_options", "container", "mcp_servers"} {
		if body[name] != nil {
			return noDeliveryRetry
		}
	}
	for _, name := range []string{"store", "background"} {
		if v := body[name]; v != nil && v != false {
			return noDeliveryRetry
		}
	}
	if raw := body["tools"]; raw != nil && !deliveryClientTools(raw) {
		return noDeliveryRetry
	}
	if body["input"] == nil && body["messages"] == nil {
		return noDeliveryRetry
	}
	if accountBoundHistory(body["input"]) || accountBoundHistory(body["messages"]) ||
		accountBoundHistory(body["system"]) || body["prompt"] != nil {
		return retrySameAccount
	}
	return retryOtherAccount
}

// Only allow tools that need the client's participation to run. In particular
// a namespace may contain hosted tools, and shell has both execution modes.
func deliveryClientTools(raw any) bool {
	tools, ok := raw.([]any)
	if !ok {
		return false
	}
	for _, rawTool := range tools {
		tool, _ := rawTool.(map[string]any)
		switch tool["type"] {
		case "function", "custom", "apply_patch", "local_shell":
		case "namespace":
			if !deliveryClientTools(tool["tools"]) {
				return false
			}
		case "shell":
			env, _ := tool["environment"].(map[string]any)
			if env["type"] != "local" {
				return false
			}
		case "tool_search":
			if tool["execution"] != "client" {
				return false
			}
		case nil:
			// Messages client functions have no type.
			if tool["name"] == nil || tool["input_schema"] == nil {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func accountBoundHistory(v any) bool {
	switch item := v.(type) {
	case []any:
		for _, part := range item {
			if accountBoundHistory(part) {
				return true
			}
		}
	case map[string]any:
		for _, key := range []string{"encrypted_content", "signature", "file_id", "container_id", "response_id", "reasoning_details", "thinking_blocks"} {
			if item[key] != nil {
				return true
			}
		}
		switch item["type"] {
		case nil, "message", "input_text", "output_text", "text", "function", "function_call",
			"function_call_output", "custom_tool_call", "custom_tool_call_output",
			"local_shell_call", "local_shell_call_output", "apply_patch_call", "apply_patch_call_output",
			"tool_use", "tool_result", "input_image", "image_url", "image", "base64", "url":
		default:
			// Includes reasoning items, redacted thinking, file and item
			// references, and unknown provider-specific history.
			return true
		}
		return accountBoundHistory(item["content"]) || accountBoundHistory(item["output"]) ||
			accountBoundHistory(item["source"]) || accountBoundHistory(item["tool_calls"])
	}
	return false
}

// Reserve a usable alternative before recording a switch. A normal candidate
// may lack a cached Console key or have no free slots. Neither is an attempt.
func (s *Service) reserveDeliverySwitch(ctx context.Context, session *selectionSession, request qualityRequest, excluded map[uint64]bool) *accountLease {
	if !session.hasAvailableCandidate(excluded, false) {
		return nil
	}
	// Routing snapshots omit credential material. Fetch only the ready IDs
	// once instead of loading credentials for every unprovisioned account.
	var ready map[uint64]bool
	if store, ok := s.selector.accounts.(poolInspectionStore); ok && session.provider == account.ProviderConsole {
		ids, err := store.ConsolePoolInspectionIDs(ctx)
		if err != nil {
			s.logger.Warn("delivery_retry_key_lookup_failed", "provider", session.provider)
			return nil
		}
		ready = make(map[uint64]bool, len(ids))
		for _, id := range ids {
			ready[id] = true
		}
	}
	now := time.Now().UTC()
	indexes := make([]int, 0, len(session.normalCandidates))
	for _, idx := range session.normalCandidates {
		c := session.values[idx].Credential
		if session.candidateExcluded(excluded, c.ID) || ready != nil && !ready[c.ID] {
			continue
		}
		if _, limited := s.activeTeamModelRateLimit(c, session.upstreamModel, now); !limited {
			indexes = append(indexes, idx)
		}
	}
	if len(indexes) == 0 {
		return nil
	}
	ctx = session.requestPlanContext(s.pool.rankRequest(ctx, request), request)
	tiers := s.selector.resolveTierOrder(session.provider, session.upstreamModel, session.quotaMode)
	plan, err := s.selector.planCandidateIndexes(ctx, session.values, indexes, now, tiers)
	if err != nil {
		return nil
	}
	for candidate, ok := plan.Next(); ok && ctx.Err() == nil; candidate, ok = plan.Next() {
		lease, err := s.selector.claimAccountSlotTracked(ctx, candidate.Credential, &session.materialFailures)
		if errors.Is(err, errRoutingCredentialStale) {
			continue
		}
		if err != nil {
			return nil
		}
		if lease == nil {
			continue
		}
		// Recheck after hydration in case the key or Build route changed.
		if !continuationAccount(lease.Credential) {
			lease.Release()
			continue
		}
		session.deferStickyBind = true
		lease.routingCandidate = &candidate
		return lease
	}
	return nil
}
