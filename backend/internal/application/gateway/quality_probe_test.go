package gateway

import (
	"errors"
	"testing"

	egressapp "github.com/chenyme/grok2api/backend/internal/application/egress"
)

func TestQualityProbeSelectionFailureCanBeIdentifiedByCaller(t *testing.T) {
	err := normalizeQualityProbeRequestError(errors.Join(ErrNoAvailableAccount, &SelectionUnavailableError{Reason: SelectionCooling}))
	if !errors.Is(err, egressapp.ErrQualityProbeNoAccount) {
		t.Fatalf("error = %v", err)
	}
}

func TestQualityProbeModelIsPinnedToBuildNamespace(t *testing.T) {
	got, ok := qualityProbeBuildPublicModel("grok-shared")
	if !ok || got != "Build/grok-shared" {
		t.Fatalf("Build probe model = %q, valid=%v", got, ok)
	}
	if _, ok := qualityProbeBuildPublicModel("Console/grok-shared"); ok {
		t.Fatal("quality probe must reject an explicitly non-Build model")
	}
}

func TestQualityProbeOutputTokensPerSecondMatchesAuditPanel(t *testing.T) {
	got, _ := qualityProbeThroughput(1335, 1200, 17320, 17100)
	// 17100ms wait vs 220ms tail: use full duration so buffered thinking is
	// not crushed into the flush window.
	want := float64(1335) * 1000 / 17320
	if got != want {
		t.Fatalf("output TPS = %v, want %v", got, want)
	}
}

func TestQualityProbeOutputTokensPerSecondIncludesReasoningTokens(t *testing.T) {
	// The panel reports completion/output tokens, including reasoning tokens.
	// 100ms tail after 1000ms wait is a short flush, so the window is duration.
	got, _ := qualityProbeThroughput(1050, 1000, 1100, 1000)
	want := float64(1050) * 1000 / 1100
	if got != want {
		t.Fatalf("output TPS = %v, want %v", got, want)
	}
}

func TestQualityProbeOutputTokensPerSecondKeepsNormalTail(t *testing.T) {
	got, _ := qualityProbeThroughput(200, 0, 2200, 200)
	if got != 100 {
		t.Fatalf("output TPS = %v, want 100", got)
	}
}

func TestQualityProbeOutputTokensPerSecondKeepsBurstWithoutReasoning(t *testing.T) {
	got, _ := qualityProbeThroughput(2000, 0, 10100, 10000)
	if got != 20000 {
		t.Fatalf("output TPS = %v, want 20000", got)
	}
}

func TestQualityProbeReportsMatchingSpeedAndWindow(t *testing.T) {
	for _, tc := range []struct {
		output, reasoning, duration, first int64
		tokens, window                     int64
	}{
		{1339, 1015, 17981, 14113, 324, 3868},
		{2518, 2312, 23270, 21120, 2518, 23270},
		{1491, 1241, 13193, 10891, 1491, 13193},
		{5000, 3000, 22000, 20000, 2000, 2000},
	} {
		speed, window := qualityProbeThroughput(tc.output, tc.reasoning, tc.duration, tc.first)
		if speed != float64(tc.tokens)*1000/float64(tc.window) || window != tc.window {
			t.Fatalf("%+v: speed = %v, window = %d", tc, speed, window)
		}
	}
}

func TestQualityProbeCountsThinkingContentAsFirstToken(t *testing.T) {
	if reasoning, visible := qualityProbeDeltaKinds("", "", "", ""); reasoning || visible {
		t.Fatal("empty deltas must not mark first token")
	}
	if reasoning, visible := qualityProbeDeltaKinds("", "", "", "hmm"); !reasoning || visible {
		t.Fatal("thinking_content must mark first token so thinking time stays in the generation window")
	}
	if reasoning, visible := qualityProbeDeltaKinds("", "", "hmm", ""); !reasoning || visible {
		t.Fatal("reasoning_content must still mark first token")
	}
	if reasoning, visible := qualityProbeDeltaKinds("text", "hmm", "", ""); !reasoning || !visible {
		t.Fatal("a mixed delta marks both kinds of output")
	}
	if reasoning, visible := qualityProbeDeltaKinds("text", "", "", ""); reasoning || !visible {
		t.Fatal("plain text must not count as reasoning")
	}
}
