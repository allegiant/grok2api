package gateway

import "testing"

func TestResponseShowsReasoning(t *testing.T) {
	if responseShowsReasoning([]byte(`data: {"type":"response.output_text.delta","delta":"OK"}`)) {
		t.Fatal("plain text counted as reasoning")
	}
	if !responseShowsReasoning([]byte(`data: {"type":"response.reasoning_summary_text.delta","delta":"checked"}`)) {
		t.Fatal("reasoning delta was missed")
	}
}
