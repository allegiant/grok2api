package account

import "time"

// InspectionResumeWindow lets a single probe run before scheduled recovery
// resumes after a shared upstream limit. Both workers use the stored deadline.
const InspectionResumeWindow = time.Minute

// InspectionSignal describes only the metering of our generated inventory
// checks. Empty includes pre-upgrade records and uncalibrated token counts.
type InspectionSignal string

const (
	InspectionHigh         InspectionSignal = "high"
	InspectionRepeatedHigh InspectionSignal = "repeated_high"
	InspectionLow          InspectionSignal = "low"
	InspectionDrop         InspectionSignal = "drop"
)

func (s InspectionSignal) CanConfirm(gap time.Duration) bool {
	return (s == InspectionHigh || s == InspectionRepeatedHigh) && gap > 0 && gap <= 6*time.Hour
}

// With a long gap, a previous high is too old to corroborate a new one.
// A low after a high still merits a follow-up, even if the prior pass aged.
func (s InspectionSignal) Next(measured InspectionSignal, gap time.Duration) InspectionSignal {
	switch measured {
	case InspectionHigh:
		if s.CanConfirm(gap) {
			return InspectionRepeatedHigh
		}
		return InspectionHigh
	case InspectionLow:
		if s == InspectionHigh || s == InspectionRepeatedHigh {
			return InspectionDrop
		}
		return InspectionLow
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
	Signal     InspectionSignal
	LeaseUntil time.Time
}
