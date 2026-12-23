package cli

import (
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/chenyme/grok2api/backend/internal/infra/provider"
)

const diagnosticRequestFixture = `{
	"tools":[{"type":"function","name":"private_namespace__lookup","parameters":{
		"type":"object","properties":{"private_number":{"type":"integer"},"note":{"type":"string"}},
		"required":["private_number"],"additionalProperties":false
	}}],
	"input":[
		{"role":"user","content":"private_prompt"},
		{"type":"function_call","name":"private_namespace__lookup","arguments":"{\"private_number\":469}","call_id":"private_id"},
		{"type":"function_call_output","call_id":"private_id","output":"old 469"},
		{"type":"function_call","name":"private_namespace__lookup","arguments":"{\"private_number\":42}","call_id":"private_other"},
		{"type":"function_call_output","call_id":"private_other","output":"private_result 1469 4690 -469 code469 469.0 NEXT=18"}
	]
}`

type diagnosticRecord struct {
	Attempt   int            `json:"quality_attempt"`
	Reasoning *int64         `json:"output_reasoning_tokens"`
	Cached    *int64         `json:"output_cached_input_tokens"`
	Calls     int            `json:"output_function_calls"`
	Complete  bool           `json:"stream_complete"`
	Terminal  bool           `json:"output_terminal"`
	Checks    map[string]any `json:"tool_checks"`
}

func traceToolStream(t *testing.T, req provider.ResponseResourceRequest, outbound, stream string, closeEarly bool) diagnosticRecord {
	t.Helper()
	var logs strings.Builder
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	var input io.Reader = strings.NewReader(stream)
	if len(stream) < 4096 {
		input = iotest.OneByteReader(input)
	}
	tracked := wrapResponsesOutputShape(io.NopCloser(input), logger, req, 200, []byte(outbound))
	var delivered strings.Builder
	if closeEarly {
		if _, err := io.CopyN(&delivered, tracked, int64(len(stream))); err != nil {
			t.Fatal(err)
		}
	} else if _, err := io.Copy(&delivered, tracked); err != nil {
		t.Fatal(err)
	}
	if err := tracked.Close(); err != nil || delivered.String() != stream {
		t.Fatalf("diagnostics changed the stream, close error %v", err)
	}
	if strings.Contains(logs.String(), "private_") || strings.Contains(logs.String(), "1469 4690") {
		t.Fatalf("sensitive data in diagnostics: %s", logs.String())
	}
	var record diagnosticRecord
	if err := json.Unmarshal([]byte(logs.String()), &record); err != nil {
		t.Fatalf("want exactly one log event: %v, %s", err, logs.String())
	}
	return record
}

func (record diagnosticRecord) expect(t *testing.T, fields map[string]any) {
	t.Helper()
	for key, want := range fields {
		got, ok := record.Checks[key]
		if !ok || fmt.Sprint(got) != fmt.Sprint(want) {
			t.Errorf("%s = %v, want %v, checks = %v", key, got, want, record.Checks)
		}
	}
}

func TestToolDiagnosticsDistinguishUnreportedCachedInput(t *testing.T) {
	for _, tc := range []struct {
		name, details string
		want          int64
	}{
		{"positive", `,"input_tokens_details":{"cached_tokens":128,"other":"private_value"}`, 128},
		{"zero", `,"input_tokens_details":{"cached_tokens":0}`, 0},
		{"prompt", `,"prompt_tokens_details":{"cached_tokens":64}`, 64},
		{"absent", "", -1},
		{"negative", `,"input_tokens_details":{"cached_tokens":-5}`, -1},
		{"malformed", `,"input_tokens_details":{"cached_tokens":"private_value"}`, -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stream := `data: {"type":"response.completed","response":{"usage":{"input_tokens":320,"output_tokens_details":{"reasoning_tokens":0}` + tc.details + `}}}` + "\n\n"
			got := traceToolStream(t, provider.ResponseResourceRequest{}, diagnosticRequestFixture, stream, false)
			if !got.Terminal || got.Reasoning == nil || *got.Reasoning != 0 {
				t.Fatal("cache data interfered with terminal reasoning diagnostics")
			}
			if tc.want < 0 && got.Cached != nil || tc.want >= 0 && (got.Cached == nil || *got.Cached != tc.want) {
				t.Fatalf("cached count %v, want %d (-1 means unreported)", got.Cached, tc.want)
			}
		})
	}
}

func TestToolDiagnosticsCompareRetriesWithoutLoggingValues(t *testing.T) {
	request := provider.ResponseResourceRequest{RequestID: "test", QualityAttempt: 1, ToolCallGroups: &provider.ToolCallGroups{}, Body: []byte(`{"input":"private_prompt","tools":[]}`)}
	const item = `{"type":"function_call","name":"private_namespace__lookup","arguments":"{\"private_number\":18}","call_id":"private_call","id":"private_item"}`
	const final = `data: {"type":"response.completed","response":{"output":[%s],"usage":{"output_tokens_details":{"reasoning_tokens":%d}}}}`
	events := strings.Join([]string{
		`data: {"type":"response.output_item.added","item":` + item + `}`,
		`data: {"type":"response.function_call_arguments.done","item_id":"private_item","arguments":"{\"private_number\":18}"}`,
		`data: {"type":"response.output_item.done","item":` + item + `}`,
		fmt.Sprintf(final, item, 0),
		"",
	}, "\r\n")
	// A withheld body may be closed after the terminal event but before EOF.
	first := traceToolStream(t, request, diagnosticRequestFixture, events, true)
	if first.Attempt != 1 || first.Reasoning == nil || *first.Reasoning != 0 || first.Calls != 1 || !first.Terminal || first.Complete {
		t.Fatalf("missing explicit zero or duplicate counts: %+v", first)
	}
	first.expect(t, map[string]any{"source": "output", "partial": false, "calls": 1, "batch_group": 1, "schemas_checked": 1, "undeclared": 0, "last_result_compared": 1, "last_result_matches": 1, "repeated_history_calls": 0})
	request.QualityAttempt++
	replacement := strings.Replace(item, "18", "469", 1)
	second := traceToolStream(t, request, diagnosticRequestFixture, `data: {"type":"response.reasoning_text.delta","delta":"private_reasoning"}`+"\n"+fmt.Sprintf(final, replacement, 1668), false)
	if second.Attempt != 2 || second.Reasoning == nil || *second.Reasoning != 1668 || !second.Complete {
		t.Fatalf("lost final usage: %+v", second)
	}
	second.expect(t, map[string]any{"batch_group": 2, "last_result_compared": 1, "last_result_matches": 0, "repeated_history_calls": 1, "type_mismatches": 0})
	request.QualityAttempt++
	same := `{"type":"function_call","name":"private_namespace__lookup","arguments":{"private_number": 18},"call_id":"private_changed"}`
	third := traceToolStream(t, request, diagnosticRequestFixture, fmt.Sprintf(final, same, 11), false)
	third.expect(t, map[string]any{"batch_group": 1})
	request.ToolCallGroups = &provider.ToolCallGroups{}
	next := traceToolStream(t, request, diagnosticRequestFixture, fmt.Sprintf(final, replacement, 11), false)
	next.expect(t, map[string]any{"batch_group": 1})
}

func TestToolDiagnosticsStructuralChecksAndMissingUsage(t *testing.T) {
	const stream = `data: {"type":"response.output_item.done","item":{"type":"function_call","name":"private_namespace__lookup","arguments":"{\"note\":\"private_arg\",\"private_extra\":1}"}}
data: {"type":"response.output_item.done","item":{"type":"function_call","name":"private_namespace__lookup","arguments":"{\"note\":\"private_arg\",\"private_number\":\"bad\"}"}}
data: {"type":"response.output_item.done","item":{"type":"function_call","name":"private_namespace__lookup","arguments":{"private_number":"bad","note":"private_arg"}}}
data: {"type":"response.output_item.done","item":{"type":"function_call","name":"private_namespace__lookup","arguments":"{\"private_number\":18.0}"}}
data: {"type":"response.output_item.done","item":{"type":"function_call","name":"private_namespace__lookup","arguments":"{} private_trailing"}}
data: {"type":"response.output_item.done","item":{"type":"function_call","name":"private_other","arguments":"null"}}
data: {"type":"response.output_item.done","item":{"type":"function_call","name":"private_other","arguments":"[]"}}
data: {"type":"response.output_item.done","item":{"type":"function_call","name":"private_unknown","arguments":"{}"}}
data: {"type":"response.output_item.done","item":{"type":"private_untrusted"}}
data: {"type":"response.completed","response":{"usage":{"output_tokens":44}}}
data: [DONE]
`
	record := traceToolStream(t, provider.ResponseResourceRequest{ToolCallGroups: &provider.ToolCallGroups{}}, diagnosticRequestFixture, stream, false)
	if record.Reasoning != nil || record.Calls != 8 {
		t.Fatalf("missing reasoning treated as zero or wrong call count: %+v", record)
	}
	record.expect(t, map[string]any{"source": "item", "calls": 8, "invalid_arguments": 3, "undeclared": 3, "missing_required": 1, "unexpected_fields": 1, "type_mismatches": 2, "duplicate_calls": 1, "schemas_checked": 4, "batch_group": 0})
}

func TestToolDiagnosticsArgumentFallbackAndBounds(t *testing.T) {
	req := provider.ResponseResourceRequest{ToolCallGroups: &provider.ToolCallGroups{}}
	const args = `data: {"type":"response.output_item.added","item":{"id":"private_id","type":"function_call","name":"private_namespace__lookup"}}
data: {"type":"response.function_call_arguments.done","item_id":"private_id","arguments":"{\"private_number\":18}"}
`
	const final = `data: {"type":"response.completed","usage":{"output_tokens_details":{"thinking_tokens":32}},"response":{"usage":{"output_tokens_details":{"reasoning_tokens":0}}}}
`
	record := traceToolStream(t, req, diagnosticRequestFixture, args+final, false)
	if record.Reasoning == nil || *record.Reasoning != 32 {
		t.Fatalf("event usage must win: %+v", record)
	}
	record.expect(t, map[string]any{"source": "arguments", "missing_name": 0, "schemas_checked": 1, "batch_group": 1})
	partial := traceToolStream(t, req, diagnosticRequestFixture, args+"data: [DONE]\n", false)
	partial.expect(t, map[string]any{"partial": true, "batch_group": 0})
	bigRequest := traceToolStream(t, req, strings.Repeat(" ", maxDiagnosticToolRequestBytes)+diagnosticRequestFixture, args+final, false)
	bigRequest.expect(t, map[string]any{"request_inspected": false, "schemas_checked": 0, "undeclared": 0, "last_result_compared": 0})
	for _, prefix := range []string{
		"data: " + strings.Repeat("x", 1<<20) + args,
		strings.Repeat(args, maxDiagnosticToolCalls+1),
		strings.Replace(args, "18", strings.Repeat("1", maxDiagnosticToolBytes), 1),
	} {
		truncated := traceToolStream(t, req, diagnosticRequestFixture, prefix+final, false)
		truncated.expect(t, map[string]any{"partial": true})
		if len(truncated.Checks) != 1 || !truncated.Terminal {
			t.Fatalf("truncated data should not produce a match or hide terminal: %+v", truncated)
		}
	}
}

func TestToolDiagnosticsScalarConstraints(t *testing.T) {
	const schema = `{"properties":{"i":{"type":"integer","enum":[10,11]},"s":{"const":"private_expected"},"object":{"enum":[{"x":1}]},"maybe":{"type":["string","null"]}}}`
	for _, tc := range []struct {
		args           string
		types, choices int
	}{
		{`{"i":1e1,"s":"private_expected","object":{"x":2},"maybe":null}`, 0, 0},
		{`{"i":1000e-2}`, 0, 0},
		{`{"i":11.0}`, 0, 0},
		{`{"i":10.01,"s":"private_other"}`, 1, 2},
		{`{"i":1e-1}`, 1, 1},
		{`{"i":10,"s":null}`, 0, 1},
	} {
		args, valid := provider.FunctionArguments(json.RawMessage(tc.args))
		result, checked := checkDiagnosticSchema(json.RawMessage(schema), args)
		if !valid || !checked || result.mismatched != tc.types || result.outsideChoices != tc.choices {
			t.Errorf("constraint result %+v, want types=%d choices=%d", result, tc.types, tc.choices)
		}
	}
}

func TestToolDiagnosticsParallelCallsAndSnapshots(t *testing.T) {
	req := provider.ResponseResourceRequest{ToolCallGroups: &provider.ToolCallGroups{}}
	const snapshot = `data: {"type":"response.completed","response":{"output":[{"type":"function_call","name":"private_namespace__lookup","arguments":{"private_number":9007199254740992}},{"type":"function_call","name":"private_namespace__lookup","arguments":{"private_number":9007199254740993}}]}}
`
	record := traceToolStream(t, req, diagnosticRequestFixture, snapshot+strings.Replace(snapshot, "response.completed", "response.done", 1), false)
	record.expect(t, map[string]any{"batch_group": 1, "calls": 2, "duplicate_calls": 0, "type_mismatches": 0})
	changed := traceToolStream(t, req, diagnosticRequestFixture, strings.Replace(snapshot, "9007199254740993", "9007199254740992", 1), false)
	changed.expect(t, map[string]any{"batch_group": 2, "duplicate_calls": 1})
}

func TestToolDiagnosticsCloseDuringRead(t *testing.T) {
	reader, writer := io.Pipe()
	defer writer.Close()
	var logs strings.Builder
	tracked := wrapResponsesOutputShape(reader, slog.New(slog.NewJSONHandler(&logs, nil)), provider.ResponseResourceRequest{}, 200, nil)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = io.Copy(io.Discard, tracked)
	}()
	if _, err := io.WriteString(writer, `data: {"type":"response.output_item.done","item":{"type":"function_call","name":"private_tool","arguments":"{}"}}`+"\n"); err != nil {
		t.Fatal(err)
	}
	if err := tracked.Close(); err != nil {
		t.Fatal(err)
	}
	<-done
	if !json.Valid([]byte(logs.String())) || strings.Contains(logs.String(), "private_tool") {
		t.Fatalf("expected one sanitized log, got %s", logs.String())
	}
}
