package gateway

import (
	"bytes"
	"testing"
)

func TestThinkingRecoveryRequestMatchesProductionLoad(t *testing.T) {
	body, err := thinkingRecoveryRequestBody()
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{`"effort":"xhigh"`, `"type":"function"`, `"name":"add"`} {
		if !bytes.Contains(body, []byte(want)) {
			t.Fatalf("probe request missing %s: %s", want, body)
		}
	}
}

func TestResponseShowsReasoning(t *testing.T) {
	if responseShowsReasoning([]byte(`data: {"type":"response.output_text.delta","delta":"OK"}`)) {
		t.Fatal("plain text counted as reasoning")
	}
	if !responseShowsReasoning([]byte(`data: {"type":"response.reasoning_summary_text.delta","delta":"checked"}`)) {
		t.Fatal("reasoning delta was missed")
	}
}
