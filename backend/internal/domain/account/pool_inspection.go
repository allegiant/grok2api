package account

import "time"

// InspectionResumeWindow lets a single probe run before scheduled recovery
// resumes after a shared upstream limit. Both workers use the stored deadline.
const InspectionResumeWindow = time.Minute

// A test without a conclusive answer has no verdict. Use the answer history,
// including on rows written by older token-based classifiers.
const (
	InspectionAvailable   = "available"
	InspectionUnavailable = "unavailable"
)

func (r PoolInspection) Verdict() string {
	switch {
	case r.Failures > 0:
		return InspectionUnavailable
	case r.Passes > 0 && !r.LastPass.IsZero():
		return InspectionAvailable
	default:
		return ""
	}
}

// PoolInspection 是 grok-4.7 账号池巡检记录。LeaseUntil 同时标识本次租约。
type PoolInspection struct {
	AccountID  uint64
	Provider   Provider
	LastProbe  time.Time
	LastPass   time.Time
	Passes     int
	Failures   int
	LeaseUntil time.Time
	// RetryAt delays scheduled inspection only. It does not occupy a slot or change the verdict.
	RetryAt time.Time
	// Coding checks share the lease and budget, never the inventory streak.
	// Inconclusive attempts advance only CodingProbeAt.
	CodingProbeAt  time.Time
	CodingResultAt time.Time
	CodingPassed   bool
	// An automatic first call and a continuation are independent tasks.
	FirstToolProbeAt  time.Time
	FirstToolResultAt time.Time
	FirstToolPassed   bool
}
