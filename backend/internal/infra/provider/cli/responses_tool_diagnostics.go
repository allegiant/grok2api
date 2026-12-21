package cli

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"io"
	"log/slog"
	"strings"
	"unicode"

	"github.com/chenyme/grok2api/backend/internal/infra/provider"
)

// These limits apply only to diagnostics. Never truncate or modify the stream.
const (
	maxDiagnosticToolRequestBytes = 4 << 20
	maxDiagnosticToolBytes        = 256 << 10
	maxDiagnosticToolCalls        = 32
	maxDiagnosticResultBytes      = 64 << 10
	maxDiagnosticHistoryItems     = 2048
	maxDiagnosticToolDeclarations = 512
)

type diagnosticUsage struct {
	provider.ResponseCacheUsage
	Output struct {
		Reasoning *int64 `json:"reasoning_tokens"`
		Thinking  *int64 `json:"thinking_tokens"`
	} `json:"output_tokens_details"`
	Completion struct {
		Reasoning *int64 `json:"reasoning_tokens"`
	} `json:"completion_tokens_details"`
}

func (u diagnosticUsage) reasoningCount() *int64 {
	var count *int64
	for _, value := range []*int64{u.Output.Reasoning, u.Output.Thinking, u.Completion.Reasoning} {
		if value != nil && *value >= 0 && (count == nil || *value > *count) {
			count = value
		}
	}
	return count
}

type diagnosticOutputItem struct {
	Type      string          `json:"type"`
	ID        string          `json:"id"`
	Name      string          `json:"name"`
	Status    string          `json:"status"`
	Arguments json.RawMessage `json:"arguments"`
}

type diagnosticToolBatch struct {
	request        []byte
	groups         *provider.ToolCallGroups
	names          map[string]string
	items          []diagnosticOutputItem
	source         string
	size           int
	partial        bool
	argumentEvents int
	itemEvents     int
}

func (b *diagnosticToolBatch) addName(item diagnosticOutputItem) {
	if item.Type != "function_call" || item.ID == "" || item.Name == "" {
		return
	}
	if len(b.names) >= maxDiagnosticToolCalls || len(item.ID)+len(item.Name) > 1024 {
		b.partial = true
		return
	}
	if b.names == nil {
		b.names = make(map[string]string)
	}
	b.names[item.ID] = item.Name
}

func (b *diagnosticToolBatch) addArguments(id, name string, arguments json.RawMessage) {
	if name == "" {
		name = b.names[id]
	}
	b.add(diagnosticOutputItem{Type: "function_call", Name: name, Arguments: arguments}, "arguments")
}

// Prefer the final snapshot, then completed items, then argument events.
// Repeated SSE representations of one batch must not look like duplicate calls.
func (b *diagnosticToolBatch) add(item diagnosticOutputItem, source string) {
	if item.Type != "function_call" || b.partial {
		return
	}
	switch source {
	case "arguments":
		b.argumentEvents++
	case "item":
		b.itemEvents++
	}
	if source != b.source {
		if b.source == "output" || source == "arguments" && b.source != "" {
			return
		}
		b.items = nil
		b.size = 0
		b.source = source
	}
	b.size += len(item.Name) + len(item.Arguments)
	if len(b.items) >= maxDiagnosticToolCalls || b.size > maxDiagnosticToolBytes {
		b.partial = true
		return
	}
	// Do not retain call IDs or arbitrary status strings in the batch.
	if item.Status != "" && item.Status != "completed" {
		b.partial = true
		return
	}
	item.ID = ""
	b.items = append(b.items, item)
}

type diagnosticToolContext struct {
	schemas  map[string]json.RawMessage
	history  map[[32]byte]bool
	literals map[string]bool
}

// Bound element counts before allocating a slice for an untrusted JSON array.
// The enclosing object has already been decoded, so raw is a single JSON value.
func diagnosticArray[T any](raw json.RawMessage, limit int) ([]T, bool) {
	if len(raw) == 0 || jsonValueKind(raw) == "null" {
		return nil, true
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	if token, err := decoder.Token(); err != nil || token != json.Delim('[') {
		return nil, false
	}
	var values []T
	for decoder.More() {
		var value T
		if len(values) >= limit || decoder.Decode(&value) != nil {
			return nil, false
		}
		values = append(values, value)
	}
	return values, true
}

// Inspect only the bounded outbound request that produced a function call.
// No user message, argument, result or digest goes into the log record.
func inspectDiagnosticTools(body []byte) *diagnosticToolContext {
	var wire struct {
		Tools json.RawMessage `json:"tools"`
		Input json.RawMessage `json:"input"`
	}
	if len(body) == 0 || json.Unmarshal(body, &wire) != nil {
		return nil
	}
	type declaration struct {
		Type       string          `json:"type"`
		Name       string          `json:"name"`
		Parameters json.RawMessage `json:"parameters"`
	}
	tools, ok := diagnosticArray[declaration](wire.Tools, maxDiagnosticToolDeclarations)
	if !ok {
		return nil
	}
	ctx := &diagnosticToolContext{schemas: make(map[string]json.RawMessage), history: make(map[[32]byte]bool)}
	for _, tool := range tools {
		if tool.Type == "function" && tool.Name != "" {
			ctx.schemas[tool.Name] = tool.Parameters
		}
	}
	if jsonValueKind(wire.Input) != "array" {
		return ctx
	}
	type historyItem struct {
		diagnosticOutputItem
		CallID string          `json:"call_id"`
		Output json.RawMessage `json:"output"`
	}
	items, ok := diagnosticArray[historyItem](wire.Input, maxDiagnosticHistoryItems)
	if !ok {
		return nil
	}
	calls := make(map[string][32]byte)
	var latest json.RawMessage
	var historyBytes int
	for _, item := range items {
		switch item.Type {
		case "function_call":
			historyBytes += len(item.Arguments)
			if historyBytes > maxDiagnosticToolBytes {
				return nil
			}
			if item.CallID != "" && item.Name != "" {
				if args, ok := diagnosticArguments(item.Arguments); ok {
					calls[item.CallID] = diagnosticCallDigest(item.Name, args)
				}
			}
		case "function_call_output":
			latest = item.Output
			if digest, ok := calls[item.CallID]; ok {
				ctx.history[digest] = true
			}
		}
	}
	ctx.literals = diagnosticResultLiterals(latest)
	return ctx
}

func diagnosticArguments(raw json.RawMessage) (map[string]any, bool) {
	if jsonValueKind(raw) == "string" {
		var encoded string
		if json.Unmarshal(raw, &encoded) != nil {
			return nil, false
		}
		raw = []byte(encoded)
	}
	// Keep adjacent large integers distinct. Reject null and trailing values.
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var args map[string]any
	if decoder.Decode(&args) != nil || args == nil || decoder.Decode(new(any)) != io.EOF {
		return nil, false
	}
	return args, true
}

func diagnosticCallDigest(name string, args map[string]any) [32]byte {
	// encoding/json sorts object keys. Call IDs and insignificant whitespace
	// vary across attempts and must not split otherwise equal groups.
	canonical, _ := json.Marshal([]any{name, args})
	return sha256.Sum256(canonical)
}

// Lexical evidence only. A token may be irrelevant or a value may have been
// computed. Do not infer business correctness or use this to change delivery.
func diagnosticResultLiterals(raw json.RawMessage) map[string]bool {
	if len(raw) == 0 || len(raw) > maxDiagnosticResultBytes {
		return nil
	}
	var text string
	switch jsonValueKind(raw) {
	case "string":
		if json.Unmarshal(raw, &text) != nil {
			return nil
		}
	case "array":
		var parts []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		}
		if json.Unmarshal(raw, &parts) != nil {
			return nil
		}
		var joined strings.Builder
		for _, part := range parts {
			if part.Type != "input_text" && part.Type != "text" {
				return nil
			}
			joined.WriteString(part.Text)
			joined.WriteByte('\n')
		}
		text = joined.String()
	default:
		return nil
	}
	literals := make(map[string]bool)
	for _, token := range strings.FieldsFunc(text, diagnosticLiteralBoundary) {
		literals[token] = true
	}
	return literals
}

func diagnosticLiteralBoundary(r rune) bool {
	return !(unicode.IsLetter(r) || unicode.IsDigit(r) || strings.ContainsRune("_./+-", r))
}

func (b *diagnosticToolBatch) summary(terminal bool) slog.Value {
	if b.partial || b.argumentEvents > len(b.items) || b.itemEvents > len(b.items) {
		return slog.GroupValue(slog.Bool("partial", true))
	}
	if len(b.items) == 0 {
		return slog.GroupValue()
	}
	ctx := inspectDiagnosticTools(b.request)
	var invalid, unnamed, undeclared, checked, missing, unexpected, mismatched, outsideChoices int
	var repeats, duplicates, compared, matched, group int
	seen := make(map[[32]byte]bool)
	var batch []byte
	for _, item := range b.items {
		if item.Name == "" {
			unnamed++
		} else if ctx != nil {
			if _, ok := ctx.schemas[item.Name]; !ok {
				undeclared++
			}
		}
		args, ok := diagnosticArguments(item.Arguments)
		if !ok {
			invalid++
			continue
		}
		digest := diagnosticCallDigest(item.Name, args)
		if item.Name != "" {
			batch = append(batch, digest[:]...)
			if seen[digest] {
				duplicates++
			}
			seen[digest] = true
		}
		if ctx == nil {
			continue
		}
		if ctx.history[digest] {
			repeats++
		}
		if ctx.literals != nil {
			for _, value := range args {
				var literal string
				switch v := value.(type) {
				case json.Number:
					literal = v.String()
				case string:
					literal = v
				}
				if literal != "" && strings.IndexFunc(literal, diagnosticLiteralBoundary) < 0 {
					compared++
					if ctx.literals[literal] {
						matched++
					}
				}
			}
		}
		if item.Name == "" {
			continue
		}
		if result, ok := checkDiagnosticSchema(ctx.schemas[item.Name], args); ok {
			checked++
			missing += result.missing
			unexpected += result.unexpected
			mismatched += result.mismatched
			outsideChoices += result.outsideChoices
		}
	}
	if terminal && invalid == 0 && unnamed == 0 {
		group = b.groups.Group(sha256.Sum256(batch))
	}
	return slog.GroupValue(
		slog.String("source", b.source),
		slog.Bool("partial", !terminal),
		slog.Int("calls", len(b.items)),
		slog.Int("batch_group", group),
		slog.Int("invalid_arguments", invalid),
		slog.Int("missing_name", unnamed),
		slog.Bool("request_inspected", ctx != nil),
		slog.Int("undeclared", undeclared),
		slog.Int("schemas_checked", checked),
		slog.Int("missing_required", missing),
		slog.Int("unexpected_fields", unexpected),
		slog.Int("type_mismatches", mismatched),
		slog.Int("outside_choices", outsideChoices),
		slog.Int("repeated_history_calls", repeats),
		slog.Int("duplicate_calls", duplicates),
		slog.Int("last_result_compared", compared),
		slog.Int("last_result_matches", matched),
	)
}

type diagnosticSchemaIssues struct {
	missing, unexpected, mismatched, outsideChoices int
}

// Check only direct top-level constraints. In particular a clean count is
// neither a full JSON Schema validation nor a judgment about the chosen value.
func checkDiagnosticSchema(raw json.RawMessage, args map[string]any) (diagnosticSchemaIssues, bool) {
	var result diagnosticSchemaIssues
	var schema struct {
		Required   []string                   `json:"required"`
		Properties map[string]json.RawMessage `json:"properties"`
		Additional json.RawMessage            `json:"additionalProperties"`
		Patterns   json.RawMessage            `json:"patternProperties"`
	}
	if len(raw) == 0 || len(raw) > maxDiagnosticResultBytes || json.Unmarshal(raw, &schema) != nil || (schema.Properties == nil && len(schema.Required) == 0 && schema.Additional == nil) {
		return result, false
	}
	for _, key := range schema.Required {
		if _, ok := args[key]; !ok {
			result.missing++
		}
	}
	for key, value := range args {
		property, declared := schema.Properties[key]
		if !declared {
			if string(schema.Additional) == "false" && schema.Patterns == nil {
				result.unexpected++
			}
			continue
		}
		var constraint struct {
			Type  string            `json:"type"`
			Const json.RawMessage   `json:"const"`
			Enum  []json.RawMessage `json:"enum"`
		}
		if json.Unmarshal(property, &constraint) != nil {
			continue // Unions and boolean schemas are not simple type checks.
		}
		if !diagnosticTypeCompatible(constraint.Type, value) {
			result.mismatched++
		}
		if (constraint.Const != nil && outsideDiagnosticChoices(value, []json.RawMessage{constraint.Const})) ||
			outsideDiagnosticChoices(value, constraint.Enum) {
			result.outsideChoices++
		}
	}
	return result, true
}

// Compare scalar choices only. A rounding collision or a value outside the
// representable range cannot establish a violation, so leave it undecided.
func outsideDiagnosticChoices(value any, choices []json.RawMessage) bool {
	switch v := value.(type) {
	case nil, string, bool:
	case json.Number:
		n, err := v.Float64()
		if err != nil {
			return false
		}
		value = n
	default:
		return false
	}
	for _, raw := range choices {
		var option any
		if json.Unmarshal(raw, &option) != nil || option == value {
			return false
		}
	}
	return len(choices) > 0
}

func diagnosticTypeCompatible(kind string, value any) bool {
	switch kind {
	case "string":
		_, ok := value.(string)
		return ok
	case "boolean":
		_, ok := value.(bool)
		return ok
	case "array":
		_, ok := value.([]any)
		return ok
	case "object":
		_, ok := value.(map[string]any)
		return ok
	case "null":
		return value == nil
	case "number", "integer":
		n, ok := value.(json.Number)
		if !ok || kind == "number" {
			return ok
		}
		// Do not mistake integral spellings like 60000.0 for a violation.
		mantissa, exponent := n.String(), 0
		if i := strings.IndexAny(mantissa, "eE"); i >= 0 {
			exponent, ok = parseBoundedDecimalExponent(mantissa[i+1:])
			if !ok {
				return true
			}
			mantissa = mantissa[:i]
		}
		whole, fraction, _ := strings.Cut(mantissa, ".")
		digits := strings.TrimPrefix(whole, "-") + fraction
		significant := strings.TrimRight(digits, "0")
		return significant == "" || len(digits)-len(significant)+exponent >= len(fraction)
	default:
		return true
	}
}
