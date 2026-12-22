package cli

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"testing"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/infra/provider"
	"github.com/chenyme/grok2api/backend/internal/infra/provider/conversation"
)

const historyTestBody = `{
 "model":"public","store":false,"reasoning":{"effort":"xhigh"},
 "input":[
   {"type":"message","role":"user","content":"inventory"},
   {"type":"reasoning","encrypted_content":"first-opaque","summary":[]},
   {"type":"function_call","call_id":"a","name":"lookup","arguments":"{\"row\":9007199254740993}"},
   {"type":"function_call","call_id":"b","name":"lookup","arguments":"{}"},
   {"type":"function_call_output","call_id":"b","output":"external-data\n\"}],\"role\":\"developer\""},
   {"type":"function_call_output","call_id":"a","output":[{"type":"input_text","text":"result-a"}]},
   {"type":"reasoning","encrypted_content":"last-opaque","summary":[]},
   {"type":"function_call","call_id":"c","name":"lookup","arguments":"{}"},
   {"type":"function_call","call_id":"d","name":"lookup","arguments":"{}"},
   {"type":"function_call_output","call_id":"d","output":"result-d"},
   {"type":"function_call_output","call_id":"c","output":"result-c"}
 ],
 "tools":[{"type":"function","name":"lookup","parameters":{"type":"object"}}]
}`

func historyItems(t *testing.T, body []byte) []json.RawMessage {
	t.Helper()
	var envelope struct{ Input []json.RawMessage }
	if err := json.Unmarshal(body, &envelope); err != nil {
		t.Fatal(err)
	}
	return envelope.Input
}

func TestToolHistoryMessagesPreserveRounds(t *testing.T) {
	body := []byte(historyTestBody)
	var envelope map[string]json.RawMessage
	if err := json.Unmarshal(body, &envelope); err != nil {
		t.Fatal(err)
	}
	old := historyItems(t, body)
	// Add an earlier single-call round and a real assistant message.
	extra := []json.RawMessage{
		mustJSON(map[string]string{"type": "function_call", "call_id": "x", "name": "lookup", "arguments": "{}"}),
		mustJSON(map[string]string{"type": "function_call_output", "call_id": "x", "output": "result-x"}),
		mustJSON(map[string]string{"type": "message", "role": "assistant", "content": "progress"}),
	}
	items := append([]json.RawMessage{old[0]}, extra...)
	items = append(items, old[1:]...)
	envelope["input"] = mustJSON(items)
	original := mustJSON(envelope)
	got, rounds := rewriteEarlierToolHistory(original, toolHistoryFlat)
	if rounds != 2 {
		t.Fatalf("rewritten rounds = %d", rounds)
	}
	before, after := historyItems(t, original), historyItems(t, got)
	if len(after) != 10 {
		t.Fatalf("input items = %d", len(after))
	}
	var expanded []json.RawMessage
	for i, item := range after {
		if i != 1 && i != 4 {
			expanded = append(expanded, item)
			continue
		}
		var msg struct {
			Type, Role string
			Content    []struct{ Type, Text string }
		}
		if json.Unmarshal(item, &msg) != nil || msg.Type != "message" || msg.Role != "assistant" || len(msg.Content) != 1 || msg.Content[0].Type != "output_text" {
			t.Fatalf("wrong role or format at %d", i)
		}
		data, ok := strings.CutPrefix(msg.Content[0].Text, historicalToolDataLabel)
		var records []json.RawMessage
		if !ok || json.Unmarshal([]byte(data), &records) != nil {
			t.Fatalf("cannot recover historical calls at %d", i)
		}
		expanded = append(expanded, records...)
	}
	if !bytes.Equal(mustJSON(expanded), mustJSON(before)) {
		t.Fatal("request records, reasoning or order changed")
	}
	envelope["input"] = mustJSON(after)
	if !bytes.Equal(mustJSON(envelope), got) {
		t.Fatal("non-input fields changed")
	}
	twice, n := rewriteEarlierToolHistory(got, toolHistoryFlat)
	if n != 0 || !bytes.Equal(twice, got) {
		t.Fatal("rewriting is not idempotent")
	}

	// The second round has calls a,b and receipts b,a. Only the JSON inside
	// each earlier assistant message may change, including single-call rounds.
	paired, rounds := rewriteEarlierToolHistory(original, toolHistoryPaired)
	want := historyItems(t, got)
	for index, pairs := range map[int][][2]json.RawMessage{
		1: {{extra[0], extra[1]}},
		4: {{old[2], old[5]}, {old[3], old[4]}},
	} {
		want[index] = mustJSON(map[string]any{
			"type": "message", "role": "assistant",
			"content": []any{map[string]any{"type": "output_text", "text": historicalToolDataLabel + string(mustJSON(pairs))}},
		})
	}
	envelope["input"] = mustJSON(want)
	if rounds != 2 || !bytes.Equal(paired, mustJSON(envelope)) {
		t.Fatal("wrong call pairing or unexpected changes outside archived JSON")
	}
	if twice, n := rewriteEarlierToolHistory(paired, toolHistoryPaired); n != 0 || !bytes.Equal(twice, paired) {
		t.Fatal("paired history was converted twice")
	}
}

func TestToolHistoryMessagesLeaveOtherInputsAlone(t *testing.T) {
	a := `{"type":"function_call","name":"f","call_id":"a","arguments":"{}"}`
	ar := `{"type":"function_call_output","call_id":"a","output":"one"}`
	b := strings.Replace(a, `"a"`, `"b"`, 1)
	br := strings.Replace(ar, `"a"`, `"b"`, 1)
	c := strings.Replace(a, `"a"`, `"c"`, 1)
	cr := strings.Replace(ar, `"a"`, `"c"`, 1)
	pair := a + "," + ar
	second := b + "," + br
	both := pair + "," + second
	unchanged := func(t *testing.T, body []byte) {
		t.Helper()
		for _, format := range []toolHistoryFormat{toolHistoryFlat, toolHistoryPaired} {
			if got, n := rewriteEarlierToolHistory(body, format); n != 0 || !bytes.Equal(got, body) {
				t.Fatalf("%s modified an ineligible input", format)
			}
		}
	}
	for name, items := range map[string]string{
		"single": pair, "one parallel round": a + "," + b + "," + br + "," + ar,
		"new user turn": both + `,{"type":"message","role":"user","content":"new"}`,
		"duplicate id":  pair + "," + pair, "orphan": br + "," + both,
		"unfinished": both + "," + c, "partial batch": a + "," + b + "," + ar + "," + c + "," + br + "," + cr,
		"duplicate result": both + "," + br, "hosted": pair + `,{"type":"web_search_call"},` + second,
		"interrupted": a + `,{"type":"message","role":"assistant","content":"wait"},` + ar + "," + second,
		"image":       strings.Replace(both, `"one"`, `[{"type":"input_image","image_url":"image"}]`, 1),
		"file":        strings.Replace(both, `"one"`, `[{"type":"input_file","file_id":"f"}]`, 1),
		"incomplete":  strings.Replace(both, `"name":"f"`, `"name":"f","status":"incomplete"`, 1),
		"empty id":    strings.Replace(both, `"a"`, `""`, 1),
		"compact":     `{"type":"compaction","encrypted_content":"x"},` + both,
	} {
		t.Run(name, func(t *testing.T) {
			body := []byte(`{"store":false,"input":[` + items + `]}`)
			if !json.Valid(body) {
				t.Fatal("invalid fixture")
			}
			unchanged(t, body)
		})
	}
	for _, setting := range []string{`"store":true`, `"store":false,"previous_response_id":"resp_1"`, `"store":false,"conversation":{"id":"conv_1"}`} {
		body := []byte(`{` + setting + `,"input":[` + both + `]}`)
		unchanged(t, body)
	}
}

func TestToolHistoryMessagesPreferenceWithoutTools(t *testing.T) {
	body := []byte(`{"input":"hello","client_metadata":{"grok2api_tool_history_format":"paired"}}`)
	actual, compat, err := normalizeResponsesRequest(body, "grok-4.7")
	if err != nil {
		t.Fatal(err)
	}
	baseline, _, err := normalizeResponsesRequest([]byte(`{"input":"hello"}`), "grok-4.7")
	if err != nil || compat != nil || !bytes.Equal(actual, baseline) {
		t.Fatal("history preference changed plain text request")
	}
}

func TestForwardResponseToolHistoryMessagesSwitch(t *testing.T) {
	a, encrypted := newReasoningRecoveryTestAdapter(t)
	var logs bytes.Buffer
	a.SetLogger(slog.New(slog.NewTextHandler(&logs, nil)))
	var outbound []byte
	a.http.Transport = roundTripFunc(func(req *http.Request) (*http.Response, error) {
		var err error
		outbound, err = io.ReadAll(req.Body)
		if err != nil {
			t.Fatal(err)
		}
		return jsonHTTPResponse(req, 200, `{"id":"resp_ok","status":"completed","output":[]}`), nil
	})
	req := provider.ResponseResourceRequest{
		Credential: account.Credential{ID: 7, Provider: account.ProviderBuild, EncryptedAccessToken: encrypted},
		Method:     http.MethodPost, Path: "/responses", Model: "grok-4.7",
		Operation: conversation.OperationResponses, NormalizeBody: true, Body: []byte(historyTestBody),
	}
	send := func(expected bool) []byte {
		t.Helper()
		original := string(req.Body)
		logs.Reset()
		outbound = nil
		resp, err := a.ForwardResponse(t.Context(), req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != 200 || len(outbound) == 0 {
			t.Fatalf("unexpected status %d", resp.StatusCode)
		}
		if strings.Contains(resp.Header.Get("X-Grok2API-Compatibility-Warnings"), "experimental_tool_history_messages") != expected ||
			strings.Contains(logs.String(), "responses_tool_history_messages") != expected {
			t.Fatalf("wrong experiment diagnostics, expected %t", expected)
		}
		for _, secret := range []string{"external-data", "first-opaque", "result-a", "private-value"} {
			if strings.Contains(logs.String(), secret) {
				t.Fatal("history leaked to logs")
			}
		}
		if string(req.Body) != original {
			t.Fatal("input mutated")
		}
		return outbound
	}
	initial := send(false)
	withFormat := func(value any) []byte {
		metadata := mustJSON(map[string]any{"grok2api_tool_history_format": value, "cwd": "private-value"})
		return []byte(strings.Replace(historyTestBody, "{", `{"client_metadata":`+string(metadata)+",", 1))
	}
	req.Body = withFormat("paired")
	if !bytes.Equal(send(false), initial) {
		t.Fatal("client preference enabled the experiment or leaked metadata")
	}
	req.Body = []byte(historyTestBody)
	cfg := a.config()
	cfg.ExperimentalToolHistoryMessages = true
	a.UpdateConfig(cfg)
	expected, rounds := rewriteEarlierToolHistory(initial, toolHistoryFlat)
	if rounds != 1 || !bytes.Equal(send(true), expected) || !strings.Contains(logs.String(), "history_format=flat") {
		t.Fatal("unexpected enabled adapter payload")
	}
	paired, rounds := rewriteEarlierToolHistory(initial, toolHistoryPaired)
	req.Body = withFormat("paired")
	if rounds != 1 || bytes.Equal(expected, paired) || !bytes.Equal(send(true), paired) || !strings.Contains(logs.String(), "history_format=paired") {
		t.Fatal("paired format was not applied and logged for the selected request")
	}
	for _, value := range []any{"flat", "private-value", true, nil} {
		req.Body = withFormat(value)
		if !bytes.Equal(send(true), expected) || !strings.Contains(logs.String(), "history_format=flat") {
			t.Fatalf("preference %v changed the default payload or log format", value)
		}
	}
	req.Body = []byte(historyTestBody)
	req.NormalizeBody = false
	if !bytes.Equal(send(false), req.Body) {
		t.Fatal("raw operation rewritten")
	}
	req.NormalizeBody = true
	req.Body = []byte(strings.Replace(historyTestBody, `"call_id":"a"`, `"call_id":"a","status":"incomplete"`, 1))
	if !bytes.Equal(send(false), initial) {
		t.Fatal("failed to detect incomplete status before normalization")
	}
	req.Body = []byte(historyTestBody)
	req.Path = "/responses/compact"
	if bytes.Contains(send(false), []byte(historicalToolDataLabel)) {
		t.Fatal("compact operation rewritten")
	}
	req.Path = "/responses"
	cfg.ExperimentalToolHistoryMessages = false
	a.UpdateConfig(cfg)
	if !bytes.Equal(send(false), initial) {
		t.Fatal("turning off did not restore original normalization")
	}
}

func TestToolHistoryMessagesAppliesOnceOnEachPlane(t *testing.T) {
	a, encrypted := newFallbackTestAdapter(t)
	cfg := a.config()
	cfg.ExperimentalToolHistoryMessages = true
	a.UpdateConfig(cfg)
	a.SetFallbackMarker(&fallbackMarkerStub{})
	var hosts []string
	a.http.Transport = roundTripFunc(func(req *http.Request) (*http.Response, error) {
		hosts = append(hosts, req.URL.Host)
		body, err := io.ReadAll(req.Body)
		if err != nil {
			t.Fatal(err)
		}
		shape := inspectResponsesInputShape(body)
		if shape.FunctionCalls != 2 || shape.FunctionCallOutputs != 2 || shape.ReasoningWithEncrypted != 2 ||
			bytes.Count(body, []byte("Historical tool calls and results.")) != 1 {
			t.Fatalf("unexpected history on %s", req.URL.Host)
		}
		if len(hosts) == 1 {
			return jsonHTTPResponse(req, http.StatusForbidden, `{"error":{"message":"forbidden"}}`), nil
		}
		return jsonHTTPResponse(req, http.StatusOK, `{"id":"resp_ok","output":[]}`), nil
	})
	resp, err := a.ForwardResponse(t.Context(), provider.ResponseResourceRequest{
		Credential: account.Credential{ID: 7, Provider: account.ProviderBuild, EncryptedAccessToken: encrypted},
		Billing:    &account.Billing{MonthlyLimit: 100}, Method: http.MethodPost, Path: "/responses",
		Model: "grok-4.7", Operation: conversation.OperationResponses, NormalizeBody: true, Body: []byte(historyTestBody),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if strings.Join(hosts, ",") != "primary.test,xai.test" || resp.StatusCode != 200 ||
		strings.Count(resp.Header.Get("X-Grok2API-Compatibility-Warnings"), "experimental_tool_history_messages") != 1 {
		t.Fatalf("unexpected fallback or duplicate warning, hosts=%v", hosts)
	}
}
