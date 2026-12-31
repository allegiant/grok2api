package web

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"regexp"
	"strings"

	"github.com/chenyme/grok2api/backend/internal/pkg/tooljson"
)

const (
	maxFunctionTools       = 128
	maxToolDescriptionSize = 16 << 10
)

var (
	toolNamePattern      = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)
	toolCallsRootPattern = regexp.MustCompile(`(?is)^<tool_calls\s*>(.*?)</tool_calls\s*>$`)
	toolCallPattern      = regexp.MustCompile(`(?is)^<tool_call\s*>\s*<tool_name\s*>([^<>]+)</tool_name\s*>\s*(?:<parameters\s*>(.*?)</parameters\s*>\s*)?</tool_call\s*>`)
	functionCallPattern  = regexp.MustCompile(`(?is)^<function_call\s*>\s*<name\s*>([^<>]+)</name\s*>\s*(?:<arguments\s*>(.*?)</arguments\s*>\s*)?</function_call\s*>$`)
	invokePattern        = regexp.MustCompile(`(?is)^<invoke\s+name=["']?([A-Za-z0-9_-]+)["']?\s*>(.*?)</invoke\s*>$`)
)

type functionTool struct {
	Name        string
	Description string
	Parameters  json.RawMessage
}

type toolConfiguration struct {
	Functions       []functionTool
	HostedWebSearch bool
	available       map[string]struct{}
	Choice          string
	ForcedName      string
	ResponseTools   []any
	ResponseChoice  any
}

type parsedToolCall struct {
	ID        string
	Name      string
	Arguments string
}

type toolStreamResult struct {
	SafeText string
	Calls    []parsedToolCall
}

type toolStreamSieve struct {
	available map[string]struct{}
	buffer    strings.Builder
	capturing bool
	done      bool
}

// parseToolConfiguration 兼容 Chat Completions 与 Responses 的函数工具结构。
func parseToolConfiguration(rawTools, rawChoice json.RawMessage) (toolConfiguration, error) {
	configuration := toolConfiguration{Choice: "auto", ResponseChoice: "auto"}
	trimmed := bytes.TrimSpace(rawTools)
	if len(trimmed) > 0 && !bytes.Equal(trimmed, []byte("null")) {
		var values []map[string]any
		if err := json.Unmarshal(trimmed, &values); err != nil {
			return toolConfiguration{}, errors.New("tools 必须是数组")
		}
		if len(values) > maxFunctionTools {
			return toolConfiguration{}, fmt.Errorf("tools 不能超过 %d 个", maxFunctionTools)
		}
		configuration.ResponseTools = make([]any, 0, len(values))
		for _, value := range values {
			configuration.ResponseTools = append(configuration.ResponseTools, value)
			function, supported, err := parseFunctionTool(value)
			if err != nil {
				return toolConfiguration{}, err
			}
			if supported {
				configuration.Functions = append(configuration.Functions, function)
				continue
			}
			typeName, _ := value["type"].(string)
			switch strings.ToLower(strings.TrimSpace(typeName)) {
			case "web_search", "web_search_preview":
				// Grok Web 原生搜索始终由上游执行，这两个标准声明无需注入函数提示词。
				configuration.HostedWebSearch = true
			default:
				return toolConfiguration{}, fmt.Errorf("Grok Web 暂不支持 tools.type=%q", typeName)
			}
		}
	}

	choice, forcedName, responseChoice, err := parseToolChoice(rawChoice)
	if err != nil {
		return toolConfiguration{}, err
	}
	configuration.Choice = choice
	configuration.ForcedName = forcedName
	configuration.ResponseChoice = responseChoice
	configuration.available = make(map[string]struct{}, len(configuration.Functions))
	for _, function := range configuration.Functions {
		if _, exists := configuration.available[function.Name]; exists {
			return toolConfiguration{}, fmt.Errorf("function tool 名称 %q 重复", function.Name)
		}
		configuration.available[function.Name] = struct{}{}
	}
	if forcedName != "" {
		if _, ok := configuration.available[forcedName]; !ok {
			return toolConfiguration{}, fmt.Errorf("tool_choice 指定的函数 %q 不存在", forcedName)
		}
	}
	if (choice == "required" || forcedName != "") && len(configuration.Functions) == 0 && !configuration.HostedWebSearch {
		return toolConfiguration{}, errors.New("tool_choice 要求调用函数，但 tools 中没有可用函数")
	}
	return configuration, nil
}

func parseFunctionTool(value map[string]any) (functionTool, bool, error) {
	typeName, _ := value["type"].(string)
	if strings.ToLower(strings.TrimSpace(typeName)) != "function" {
		return functionTool{}, false, nil
	}
	definition := value
	if nested, ok := value["function"].(map[string]any); ok {
		definition = nested
	}
	name, _ := definition["name"].(string)
	name = strings.TrimSpace(name)
	if !toolNamePattern.MatchString(name) {
		return functionTool{}, false, errors.New("function tool 的 name 必须是 1 到 64 位字母、数字、下划线或连字符")
	}
	description, _ := definition["description"].(string)
	if len(description) > maxToolDescriptionSize {
		return functionTool{}, false, fmt.Errorf("函数 %q 的 description 过长", name)
	}
	parameters := json.RawMessage(`{"type":"object","properties":{}}`)
	if raw, ok := definition["parameters"]; ok {
		encoded, err := json.Marshal(raw)
		if err != nil || !json.Valid(encoded) {
			return functionTool{}, false, fmt.Errorf("函数 %q 的 parameters 不是有效 JSON", name)
		}
		parameters = encoded
	}
	return functionTool{Name: name, Description: strings.TrimSpace(description), Parameters: parameters}, true, nil
}

func parseToolChoice(raw json.RawMessage) (string, string, any, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return "auto", "", "auto", nil
	}
	var text string
	if json.Unmarshal(trimmed, &text) == nil {
		text = strings.ToLower(strings.TrimSpace(text))
		switch text {
		case "auto", "none", "required":
			return text, "", text, nil
		default:
			return "", "", nil, errors.New("tool_choice 必须是 auto、none、required 或函数对象")
		}
	}
	var value map[string]any
	if json.Unmarshal(trimmed, &value) != nil {
		return "", "", nil, errors.New("tool_choice 格式无效")
	}
	typeName, _ := value["type"].(string)
	typeName = strings.ToLower(strings.TrimSpace(typeName))
	switch typeName {
	case "none", "auto", "required":
		return typeName, "", value, nil
	case "function":
		name, _ := value["name"].(string)
		if nested, ok := value["function"].(map[string]any); ok {
			name, _ = nested["name"].(string)
		}
		name = strings.TrimSpace(name)
		if !toolNamePattern.MatchString(name) {
			return "", "", nil, errors.New("tool_choice.function.name 无效")
		}
		return "required", name, value, nil
	default:
		return "", "", nil, fmt.Errorf("Grok Web 暂不支持 tool_choice.type=%q", typeName)
	}
}

// injectToolPrompt 将函数定义转换为 Grok Web 可稳定生成的 XML 调用约定。
func injectToolPrompt(prompt string, configuration toolConfiguration) string {
	if len(configuration.Functions) == 0 || configuration.Choice == "none" {
		return prompt
	}
	var definitions strings.Builder
	for index, function := range configuration.Functions {
		if index > 0 {
			definitions.WriteString("\n\n")
		}
		definitions.WriteString("Tool: ")
		definitions.WriteString(function.Name)
		if function.Description != "" {
			definitions.WriteString("\nDescription: ")
			definitions.WriteString(function.Description)
		}
		definitions.WriteString("\nParameters: ")
		definitions.Write(function.Parameters)
	}
	choiceInstruction := "Call a tool when it is clearly needed. Otherwise respond in plain text."
	if configuration.ForcedName != "" {
		choiceInstruction = fmt.Sprintf("You MUST call the tool named %q and must not write a plain-text reply.", configuration.ForcedName)
	} else if configuration.Choice == "required" && !configuration.HostedWebSearch {
		choiceInstruction = "You MUST call at least one available tool and must not write a plain-text reply."
	}
	system := fmt.Sprintf(`You have access to the following tools.

AVAILABLE TOOLS:
%s

TOOL CALL FORMAT - follow these rules exactly:
- When calling a tool, output only the XML block below, with no text before or after it.
- <parameters> must contain one valid JSON object.
- Put multiple calls inside one <tool_calls> element.
- Do not use Markdown code fences.

<tool_calls>
  <tool_call>
    <tool_name>TOOL_NAME</tool_name>
    <parameters>{"key":"value"}</parameters>
  </tool_call>
</tool_calls>

WHEN TO CALL: %s`, definitions.String(), choiceInstruction)
	return "[system]\n" + system + "\n\n" + prompt
}

func toolCallsToXML(raw json.RawMessage) string {
	var values []struct {
		Function struct {
			Name      string `json:"name"`
			Arguments string `json:"arguments"`
		} `json:"function"`
	}
	if json.Unmarshal(raw, &values) != nil || len(values) == 0 {
		return ""
	}
	var builder strings.Builder
	builder.WriteString("<tool_calls>")
	for _, value := range values {
		if !toolNamePattern.MatchString(value.Function.Name) {
			continue
		}
		arguments := normalizeToolArguments(value.Function.Arguments)
		builder.WriteString("\n  <tool_call>\n    <tool_name>")
		builder.WriteString(html.EscapeString(value.Function.Name))
		builder.WriteString("</tool_name>\n    <parameters>")
		builder.WriteString(arguments)
		builder.WriteString("</parameters>\n  </tool_call>")
	}
	builder.WriteString("\n</tool_calls>")
	return builder.String()
}

// Grok Web uses a standalone tool envelope. Examples embedded in prose are
// ordinary text. Reject the entire batch if any call cannot be validated.
func parseToolCalls(text string, available map[string]struct{}) []parsedToolCall {
	text = strings.TrimSpace(text)
	var calls []parsedToolCall
	if root := toolCallsRootPattern.FindStringSubmatch(text); root != nil {
		for rest := strings.TrimSpace(root[1]); rest != ""; {
			match := toolCallPattern.FindStringSubmatch(rest)
			if match == nil || !appendParsedToolCall(&calls, strings.TrimSpace(match[1]), html.UnescapeString(match[2]), available) {
				return nil
			}
			rest = strings.TrimSpace(rest[len(match[0]):])
		}
		return calls
	}
	for _, pattern := range []*regexp.Regexp{functionCallPattern, invokePattern} {
		if match := pattern.FindStringSubmatch(text); match != nil {
			appendParsedToolCall(&calls, strings.TrimSpace(match[1]), html.UnescapeString(match[2]), available)
			return calls
		}
	}
	if !strings.HasPrefix(text, "{") {
		return nil
	}
	var envelope map[string]json.RawMessage
	if json.Unmarshal([]byte(text), &envelope) != nil || len(envelope) != 1 {
		return nil
	}
	var items []map[string]any
	if tooljson.Decode(envelope["tool_calls"], &items) != nil {
		return nil
	}
	for _, value := range items {
		name, _ := value["name"].(string)
		arguments := value["arguments"]
		if function, ok := value["function"].(map[string]any); ok {
			name, _ = function["name"].(string)
			arguments = function["arguments"]
		}
		if name == "" {
			name, _ = value["tool_name"].(string)
		}
		if arguments == nil {
			arguments = value["parameters"]
		}
		argumentText := "{}"
		if text, ok := arguments.(string); ok {
			argumentText = text
		} else if arguments != nil {
			encoded, _ := json.Marshal(arguments)
			argumentText = string(encoded)
		}
		if !appendParsedToolCall(&calls, strings.TrimSpace(name), argumentText, available) {
			return nil
		}
	}
	return calls
}

func appendParsedToolCall(calls *[]parsedToolCall, name, arguments string, available map[string]struct{}) bool {
	if _, ok := available[name]; !ok {
		return false
	}
	arguments = normalizeToolArguments(arguments)
	if !strings.HasPrefix(arguments, "{") || !json.Valid([]byte(arguments)) {
		return false
	}
	*calls = append(*calls, parsedToolCall{ID: newWebID("call"), Name: name, Arguments: arguments})
	return true
}

func normalizeToolArguments(value string) string {
	value = strings.TrimSpace(value)
	if value == "" {
		return "{}"
	}
	var parsed any
	if tooljson.Decode([]byte(value), &parsed) != nil {
		return value
	}
	encoded, err := json.Marshal(parsed)
	if err != nil {
		return value
	}
	return string(encoded)
}

func newToolStreamSieve(available map[string]struct{}) *toolStreamSieve {
	return &toolStreamSieve{available: available}
}

// Only a possible leading tool envelope needs buffering. Wait for the end
// before dispatch so trailing prose has the same effect at any chunk boundary.
func (s *toolStreamSieve) Feed(chunk string) toolStreamResult {
	if s.done || chunk == "" {
		return toolStreamResult{SafeText: chunk}
	}
	s.buffer.WriteString(chunk)
	if !s.capturing {
		const prefix = "<tool_calls"
		text := strings.TrimSpace(s.buffer.String())
		n := min(len(text), len(prefix))
		if !strings.EqualFold(text[:n], prefix[:n]) || len(text) > n && !strings.ContainsAny(text[n:n+1], " \t\r\n>") {
			s.done = true
			raw := s.buffer.String()
			s.buffer.Reset()
			return toolStreamResult{SafeText: raw}
		}
		s.capturing = len(text) > n
	}
	return toolStreamResult{}
}

func (s *toolStreamSieve) Flush() toolStreamResult {
	raw := s.buffer.String()
	s.buffer.Reset()
	s.done = true
	if calls := parseToolCalls(raw, s.available); len(calls) > 0 {
		return toolStreamResult{Calls: calls}
	}
	return toolStreamResult{SafeText: raw}
}
