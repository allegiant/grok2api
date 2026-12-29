package gateway

import (
	"context"
	"net/http"
	"strings"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/infra/provider"
)

type consoleInspectionKeyReader interface {
	LookupInspectionKeyID(context.Context, account.Credential) (string, error)
}

// Called under p.mu. Offer a single idle-time candidate to the existing
// scheduler, with no separate worker, budget or bypass of the shared pause.
func (p *poolInspector) consoleLookupCandidate(now time.Time, ids []uint64, skip map[uint64]time.Time) uint64 {
	if p.keyLookupActive || now.Before(p.nextKeyLookup) || p.load() != 0 {
		return 0
	}
	for id, until := range p.keyRetry {
		if !until.After(now) {
			delete(p.keyRetry, id)
		}
	}
	var first, next uint64
	for _, id := range ids {
		if skip[id].After(now) || p.keyRetry[id].After(now) {
			continue
		}
		if first == 0 || id < first {
			first = id
		}
		if id > p.keyCursor && (next == 0 || id < next) {
			next = id
		}
	}
	if next == 0 {
		next = first
	}
	p.keyCursor = next
	return next
}

// The caller has a pinned account and a shared inspection lease. A lookup
// without an inference leaves LastProbe unchanged, refunding the daily debit.
func (s *Service) prepareConsoleInspection(ctx context.Context, adapter provider.ResponseAdapter, c *account.Credential) (bool, time.Time) {
	reader, ok := adapter.(consoleInspectionKeyReader)
	if !ok || c.Provider != account.ProviderConsole {
		return false, time.Time{}
	}
	if strings.TrimSpace(c.ConsoleAPIKeyID) != "" {
		return true, time.Time{}
	}
	readCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	id, err := reader.LookupInspectionKeyID(readCtx, *c)
	id = strings.TrimSpace(id)
	status := provider.ErrorHTTPStatusOrZero(err)
	now := time.Now().UTC()
	delay := max(continuationWindow, provider.ErrorRetryAfter(err))
	var pause time.Time
	var outcome string
	switch {
	case status == http.StatusTooManyRequests || status == http.StatusPaymentRequired:
		outcome, pause = "limited", now.Add(delay)
		if status == http.StatusPaymentRequired {
			delay = max(delay, defaultFreeQuotaRecoveryPause)
		}
	case ctx.Err() != nil:
		return false, time.Time{}
	case err != nil:
		outcome = "read_failed"
	case id == "":
		outcome, delay = "not_found", 6*time.Hour
	default:
		changed, writeErr := s.pool.store.CacheInspectionConsoleKey(readCtx, *c, id)
		switch {
		case writeErr != nil:
			outcome = "write_failed"
		case !changed:
			outcome = "superseded"
		default:
			c.ConsoleAPIKeyID = id
			outcome = "cached"
		}
	}
	if outcome != "cached" {
		p := s.pool
		p.mu.Lock()
		if p.keyRetry == nil {
			p.keyRetry = make(map[uint64]time.Time)
		}
		p.keyRetry[c.ID] = now.Add(delay)
		p.mu.Unlock()
	}
	s.logger.Info("pool_console_key_lookup", "account_id", c.ID, "outcome", outcome, "status_code", status)
	return outcome == "cached", pause
}
