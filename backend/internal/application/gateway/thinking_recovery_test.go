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

func TestProgressCannotRestoreAccount(t *testing.T) {
	for _, body := range []string{`data: {"type":"response.output_text.delta","delta":"OK"}`, `data: {"type":"response.reasoning_summary_text.delta","delta":"checked"}`} {
		if verdict, _ := checkVerificationResponse([]byte(body), "", QualityRetryRuntime{}); verdict != probeInconclusive {
			t.Fatalf("progress without completion: %s", verdict)
		}
	}
}
