package inference

import (
	"net/http"
	"testing"
)

func TestExtractGrokContinuationHeader(t *testing.T) {
	headers := http.Header{}
	headers.Set("x-grok-doom-loop-check", "doom-check")
	headers.Set("x-grok-exact-repetition-check", "repeat-check")
	if got := extractGrokContinuationHeader(headers, "x-grok-doom-loop-check"); got != "doom-check" {
		t.Fatalf("doom-loop check = %q", got)
	}
	if got := extractGrokContinuationHeader(headers, "x-grok-exact-repetition-check"); got != "repeat-check" {
		t.Fatalf("exact-repetition check = %q", got)
	}
	for _, value := range []string{"", "bad\nvalue", string(make([]byte, maxGrokContinuationHeaderBytes+1))} {
		headers.Set("x-grok-doom-loop-check", value)
		if got := extractGrokContinuationHeader(headers, "x-grok-doom-loop-check"); got != "" {
			t.Fatalf("invalid continuation header %q was accepted as %q", value, got)
		}
	}
}

func TestExtractGrokTransientRetry(t *testing.T) {
	tests := []struct {
		name  string
		value string
		want  int
	}{
		{name: "missing", want: 0},
		{name: "initial marker", value: "0", want: 0},
		{name: "first retry", value: "1", want: 1},
		{name: "maximum accepted", value: "100", want: 100},
		{name: "above maximum", value: "101", want: 0},
		{name: "negative", value: "-1", want: 0},
		{name: "decimal", value: "1.0", want: 0},
		{name: "too long", value: "1000", want: 0},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			headers := make(http.Header)
			if test.value != "" {
				headers.Set("x-grok-transient-retry", test.value)
			}
			if got := extractGrokTransientRetry(headers); got != test.want {
				t.Fatalf("retry = %d, want %d", got, test.want)
			}
		})
	}
}
