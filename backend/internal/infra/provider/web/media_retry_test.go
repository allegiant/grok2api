package web

import (
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/chenyme/grok2api/backend/internal/infra/provider"
)

func TestWebMediaPreservesRetryAfter(t *testing.T) {
	response := &http.Response{StatusCode: 429, Header: http.Header{"Retry-After": {"75"}}, Body: io.NopCloser(strings.NewReader("{}"))}
	_, _, err := parseVideoStream(response, nil)
	if provider.ErrorRetryAfter(err) != 75*time.Second {
		t.Fatalf("video error %v lost Retry-After", err)
	}
	for _, r := range []*provider.Response{
		(&webMediaUpstreamError{status: 429, retryAfter: "75"}).providerResponse(),
		(&liteUpstreamError{StatusCode: 429, RetryAfter: "75"}).Response(),
	} {
		r.Body.Close()
		if r.Header.Get("Retry-After") != "75" {
			t.Fatalf("image Retry-After lost: %v", r.Header)
		}
	}
}
