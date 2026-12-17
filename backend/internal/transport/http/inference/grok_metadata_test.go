package inference

import (
	"net/http"
	"testing"
)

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
