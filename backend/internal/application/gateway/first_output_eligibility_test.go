package gateway

import "testing"

func TestFirstOutputToolDeclarations(t *testing.T) {
	for _, tc := range []struct {
		name, body               string
		client, buffered, hosted bool
	}{
		{name: "plain text", body: `{"input":"hello","prompt_cache_key":"session"}`},
		{name: "empty tools", body: `{"tools":[],"tool_choice":"none"}`},
		{name: "history only", body: `{"input":[{"type":"apply_patch_call_output","call_id":"1","output":"ok"}]}`},
		{name: "unrelated properties", body: `{"input":[{"role":"user","tools":[{"type":"apply_patch"}]}]}`},
		{name: "function", body: `{"tools":[{"type":"function","name":"apply_patch"}]}`, client: true},
		{name: "custom", body: `{"tools":[{"type":"custom","name":"apply_patch"}]}`, client: true},
		{name: "local shell", body: `{"tools":[{"type":"shell","environment":{"type":"local"}}]}`, client: true},
		{name: "legacy local shell", body: `{"tools":[{"type":"local_shell"}]}`, client: true},
		{name: "tool search", body: `{"tools":[{"type":"tool_search","execution":"client"}]}`, client: true},
		{name: "namespace", body: `{"tools":[{"type":"namespace","tools":[{"type":"function","name":"read"}]}]}`, client: true},
		{name: "schema only", body: `{"tools":[{"type":"function","name":"read","parameters":{"tools":[{"type":"apply_patch"}]}}]}`, client: true},
		{name: "native patch", body: `{"tools":[{"type":"apply_patch"},{"type":"function","name":"read"}]}`, client: true, buffered: true},
		{name: "nested patch", body: `{"tools":[{"type":"namespace","tools":[{"type":"apply_patch"}]}]}`, client: true, buffered: true},
		{name: "added patch", body: `{"input":[{"type":"additional_tools","tools":[{"type":"apply_patch"}]}]}`, client: true, buffered: true},
		{name: "added nested patch", body: `{"input":[{"type":"additional_tools","tools":[{"type":"namespace","tools":[{"type":"apply_patch"}]}]}]}`, client: true, buffered: true},
		{name: "hosted", body: `{"tools":[{"type":"web_search"}]}`, hosted: true},
		{name: "mixed", body: `{"tools":[{"type":"function","name":"read"},{"type":"shell","environment":{"type":"container_auto"}}]}`, client: true, hosted: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := inspectQualityRequest([]byte(tc.body), defaultQualityMinOutput)
			if got.hasClientTools != tc.client || got.hasBufferedTool != tc.buffered || got.hosted != tc.hosted {
				t.Fatalf("client=%t buffered=%t hosted=%t", got.hasClientTools, got.hasBufferedTool, got.hosted)
			}
		})
	}
}

func TestFirstOutputToolSearchOutputLoadsDeclarations(t *testing.T) {
	for _, tc := range []struct {
		tool                     string
		client, buffered, hosted bool
	}{
		{tool: `{"type":"apply_patch"}`, client: true, buffered: true},
		{tool: `{"type":"function","name":"read"}`, client: true},
		{tool: `{"type":"web_search"}`, hosted: true},
	} {
		body := `{"input":[{"type":"tool_search_output","call_id":"1","execution":"client","tools":[` + tc.tool + `]}]}`
		got := inspectQualityRequest([]byte(body), defaultQualityMinOutput)
		if got.hasClientTools != tc.client || got.hasBufferedTool != tc.buffered || got.hosted != tc.hosted {
			t.Fatalf("%s: client=%t buffered=%t hosted=%t", tc.tool, got.hasClientTools, got.hasBufferedTool, got.hosted)
		}
		if !got.afterToolResult || !got.hasToolResult {
			t.Fatalf("%s: lost tool result classification", tc.tool)
		}
	}
}
