package audit

import "testing"

func TestClassifyOutputSpeed(t *testing.T) {
	tests := []struct {
		name                               string
		output, reasoning, first, duration int64
		soft, hard                         float64
		minGen                             int64
		failClosed                         bool
		wantClass                          string
	}{
		{name: "hard", output: 2000, first: 200, duration: 1200, soft: 500, hard: 1000, minGen: 1000, wantClass: DegradeClassHard},
		{name: "soft", output: 600, first: 200, duration: 1400, soft: 500, hard: 1000, minGen: 1000, wantClass: DegradeClassSoft},
		{name: "short window follows hard threshold by default", output: 200, first: 50, duration: 250, soft: 500, hard: 1000, minGen: 1000, wantClass: DegradeClassHard},
		{name: "burst short window when fail closed", output: 200, first: 50, duration: 250, soft: 500, hard: 1000, minGen: 1000, failClosed: true, wantClass: DegradeClassBurst},
		{name: "healthy", output: 100, first: 200, duration: 2200, soft: 500, hard: 1000, minGen: 1000, wantClass: ""},
		{name: "zero generation", output: 100, first: 500, duration: 500, soft: 500, hard: 1000, minGen: 1000, wantClass: ""},
		{name: "late first token with reasoning uses full duration", output: 1511, reasoning: 1400, first: 19763, duration: 19827, soft: 500, hard: 1000, minGen: 1000, wantClass: ""},
		{name: "late first token without reasoning remains burst", output: 2000, first: 10000, duration: 10100, soft: 500, hard: 1000, minGen: 1000, failClosed: true, wantClass: DegradeClassBurst},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			class, tps, genMS := ClassifyOutputSpeed(test.output, test.reasoning, test.first, test.duration, test.soft, test.hard, test.minGen, test.failClosed)
			if class != test.wantClass {
				t.Fatalf("class = %q, want %q", class, test.wantClass)
			}
			if test.name == "late first token with reasoning uses full duration" {
				if genMS != test.duration {
					t.Fatalf("genMS = %d, want duration %d", genMS, test.duration)
				}
				want := float64(test.output) * 1000 / float64(test.duration)
				if tps != want {
					t.Fatalf("tps = %v, want %v", tps, want)
				}
			}
		})
	}
}

func TestGenerationWindowMSFallsBackOnlyWithReasoningEvidence(t *testing.T) {
	if got := GenerationWindowMS(19763, 19827, 1400); got != 19827 {
		t.Fatalf("late first token window = %d", got)
	}
	if got := GenerationWindowMS(19763, 19827, 0); got != 64 {
		t.Fatalf("late first token without reasoning window = %d", got)
	}
	if got := GenerationWindowMS(200, 2200, 100); got != 2000 {
		t.Fatalf("normal window = %d", got)
	}
	if got := GenerationWindowMS(50, 250, 100); got != 200 {
		t.Fatalf("short-but-not-late window = %d", got)
	}
	if got := GenerationWindowMS(500, 500, 100); got != 0 {
		t.Fatalf("zero window = %d", got)
	}
	if got := GenerationWindowMS(2000, 3500, 100); got != 1500 {
		t.Fatalf("think-then-write window must keep the tail: %d", got)
	}
	if got := GenerationWindowMS(400, 1500, 100); got != 1100 {
		t.Fatalf("tail at least 1s keeps after-first-token window: %d", got)
	}
}

func TestBufferedReasoningOutputSpeed(t *testing.T) {
	for _, tc := range []struct {
		name                               string
		output, reasoning, first, duration int64
		tokens, window                     int64
		class                              string
	}{
		{"late reasoning over several seconds", 2518, 2312, 21120, 23270, 2518, 23270, ""},
		{"faster visible output", 1339, 1015, 14113, 17981, 324, 3868, ""},
		{"fast full response", 6000, 5900, 4000, 6000, 6000, 6000, DegradeClassHard},
		{"visible output at soft threshold", 2500, 1500, 10000, 12000, 1000, 2000, DegradeClassSoft},
		{"visible output at hard threshold", 5000, 3000, 10000, 12000, 2000, 2000, DegradeClassHard},
		{"normal first event", 2000, 1900, 200, 2200, 2000, 2000, DegradeClassHard},
		{"half the time before first event", 2000, 1900, 2000, 4000, 2000, 2000, DegradeClassHard},
		{"half reasoning", 2000, 1000, 10000, 12000, 2000, 2000, DegradeClassHard},
		{"missing reasoning", 2000, 0, 10000, 12000, 2000, 2000, DegradeClassHard},
		{"inconsistent usage", 2000, 2100, 10000, 12000, 2000, 2000, DegradeClassHard},
		{"equal speeds prefer full window", 2500, 2000, 4000, 5000, 2500, 5000, DegradeClassSoft},
		{"subsecond flush", 5000, 3000, 11000, 11999, 5000, 11999, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			class, speed, ms := ClassifyOutputSpeed(tc.output, tc.reasoning, tc.first, tc.duration, 500, 1000, 1000, true)
			if class != tc.class || ms != tc.window || speed != float64(tc.tokens)*1000/float64(tc.window) {
				t.Fatalf("class=%q speed=%v window=%d", class, speed, ms)
			}
		})
	}
}
