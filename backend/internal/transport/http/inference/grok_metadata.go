package inference

import (
	"net/http"
	"strconv"
	"strings"
)

const maxGrokTransientRetry = 100

// extractGrokTransientRetry accepts the official client's one-based retry marker.
// Invalid, negative, zero, or unreasonably large values are omitted before they
// can reach the upstream request headers.
func extractGrokTransientRetry(headers http.Header) int {
	value := strings.TrimSpace(headers.Get("x-grok-transient-retry"))
	if value == "" || len(value) > 3 {
		return 0
	}
	for _, char := range value {
		if char < '0' || char > '9' {
			return 0
		}
	}
	parsed, err := strconv.ParseUint(value, 10, 8)
	if err != nil || parsed == 0 || parsed > maxGrokTransientRetry {
		return 0
	}
	return int(parsed)
}
