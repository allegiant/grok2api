package provider

import (
	"log/slog"

	"github.com/chenyme/grok2api/backend/internal/infra/provider/streamidle"
)

// StreamProgressReporter snapshots the final physical attempt's metadata.
// Don't retain the request body or credentials in the stream callback.
func (r ResponseResourceRequest) StreamProgressReporter(logger *slog.Logger, message string) func(string, streamidle.ResponsesProgress) {
	if logger == nil || r.SingleAttempt || r.RequestID == "" {
		return nil
	}
	defaulted := r.NormalizedMetadata != nil && r.NormalizedMetadata.DefaultedReasoningSummary
	log := logger.With("request_id", r.RequestID, "account_id", r.Credential.ID, "operation", r.Operation,
		"defaulted_reasoning_summary", defaulted)
	return func(state string, progress streamidle.ResponsesProgress) {
		log.Info(message, "state", state, "progress", progress)
	}
}
