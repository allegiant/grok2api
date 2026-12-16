package reasoningreplay

import (
	"context"
	"testing"
	"time"

	"github.com/chenyme/grok2api/backend/internal/infra/runtime/memory"
)

func TestStoreSkipsZeroReasoningToolDecision(t *testing.T) {
	replay := New(memory.NewReasoningReplayStore(16), Config{Enabled: true, TTL: time.Hour}, nil)
	replay.StoreFromCompleted(context.Background(), "grok-4.7", "zero-tool", []byte(`{"output":[{"type":"function_call","call_id":"bad_call","name":"lookup","arguments":"{}"}]}`))

	_, diagnostics := replay.ApplyWithDiagnostics(context.Background(), "grok-4.7", "zero-tool", []byte(`{"input":[{"type":"message","role":"user","content":"next"}]}`))
	if diagnostics.CacheHit || diagnostics.CachedItems != 0 || diagnostics.Reason != "not_found" {
		t.Fatalf("zero-reasoning tool decision was cached: %+v", diagnostics)
	}
}
