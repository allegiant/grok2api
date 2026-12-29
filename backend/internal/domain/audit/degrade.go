package audit

const (
	DegradeClassBurst    = "buffered_burst"
	DegradeClassSoft     = "soft_tps"
	DegradeClassHard     = "hard_tps"
	DegradeClassThinking = "missing_thinking"
	ErrorQualityDegraded = "quality_degraded"
)

const (
	DefaultDegradeSoftTPS   = 500.0
	DefaultDegradeHardTPS   = 1000.0
	DefaultDegradeMinGenMS  = int64(1000)
	DefaultDegradeMinOutput = int64(32)
)

// ClassifyOutputSpeed uses the quality-guard panel measurement.
// In fail-closed mode, short windows at or above the soft threshold
// count as buffered_burst. Otherwise the hard and soft thresholds apply.
func ClassifyOutputSpeed(outputTokens, reasoningTokens, firstTokenMS, durationMS int64, softTPS, hardTPS float64, minGenMS int64, failClosed bool) (class string, tps float64, genMS int64) {
	tps, genMS = MeasureOutputSpeed(outputTokens, reasoningTokens, firstTokenMS, durationMS)
	if genMS <= 0 || outputTokens <= 0 {
		return "", 0, genMS
	}
	if failClosed && minGenMS > 0 && genMS < minGenMS && tps >= softTPS {
		return DegradeClassBurst, tps, genMS
	}
	if tps >= hardTPS {
		return DegradeClassHard, tps, genMS
	}
	if tps >= softTPS {
		return DegradeClassSoft, tps, genMS
	}
	return "", tps, genMS
}

// GenerationWindowMS returns the initial observation window before matching
// the reported reasoning and non-reasoning token counts to their intervals.
//
// Normally that is duration − first token. Older audit rows may have measured
// first token only when buffered reasoning was finally flushed. For rows that
// actually report reasoning tokens, use the full duration when the remaining
// tail is implausibly short. Rows without reasoning evidence retain the tail so
// real buffered output bursts remain visible to the fail-closed guard.
func GenerationWindowMS(firstTokenMS, durationMS, reasoningTokens int64) int64 {
	if durationMS <= 0 {
		return 0
	}
	if firstTokenMS < 0 {
		firstTokenMS = 0
	}
	if firstTokenMS >= durationMS {
		return 0
	}
	generationMS := durationMS - firstTokenMS
	if reasoningTokens > 0 && generationMS < firstTokenMS && generationMS < DefaultDegradeMinGenMS {
		return durationMS
	}
	return generationMS
}

// MeasureOutputSpeed returns the rate and the time window used to compute it.
// When most output is reasoning and the first event arrives past halfway,
// buffered reasoning may already have been generated before the event. Take
// the higher of the whole-request rate and the non-reasoning stream rate so
// a long first-token wait cannot hide fast visible output. Subsecond flushes
// keep GenerationWindowMS's existing full-duration fallback.
func MeasureOutputSpeed(outputTokens, reasoningTokens, firstTokenMS, durationMS int64) (float64, int64) {
	generationMS := GenerationWindowMS(firstTokenMS, durationMS, reasoningTokens)
	if outputTokens <= 0 || generationMS <= 0 {
		return 0, generationMS
	}
	if generationMS < firstTokenMS && reasoningTokens > 0 && reasoningTokens <= outputTokens {
		visible := outputTokens - reasoningTokens
		if reasoningTokens > visible {
			streamRate := float64(visible) * 1000 / float64(generationMS)
			wholeRate := float64(outputTokens) * 1000 / float64(durationMS)
			if streamRate > wholeRate {
				return streamRate, generationMS
			}
			return wholeRate, durationMS
		}
	}
	return float64(outputTokens) * 1000 / float64(generationMS), generationMS
}

// HasOutputSpeedSample excludes the time spent replaying a completed tool call.
// For older short Build responses, a single millisecond without reasoning
// cannot distinguish a buffered flush from clock rounding.
func (r Record) HasOutputSpeedSample() bool {
	if r.ErrorCode != "" || r.FirstTokenMS == nil || r.OutputTokens <= 0 || r.DurationMS <= *r.FirstTokenMS {
		return false
	}
	if r.BufferedToolCall != nil {
		return !*r.BufferedToolCall
	}
	return !(r.Provider == "grok_build" && r.Operation == OperationResponses && r.ReasoningTokens == 0 &&
		r.OutputTokens < DefaultDegradeMinOutput && r.DurationMS-*r.FirstTokenMS == 1)
}

func OutputTokensPerSecond(outputTokens, reasoningTokens, firstTokenMS, durationMS int64) float64 {
	tps, _ := MeasureOutputSpeed(outputTokens, reasoningTokens, firstTokenMS, durationMS)
	return tps
}
