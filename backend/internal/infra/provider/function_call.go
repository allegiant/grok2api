package provider

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"

	"github.com/chenyme/grok2api/backend/internal/pkg/tooljson"
)

// FunctionArguments decodes either an inline object or a JSON-encoded object.
// Keep adjacent large integers distinct and reject null and trailing values.
func FunctionArguments(raw json.RawMessage) (map[string]any, bool) {
	raw = bytes.TrimSpace(raw)
	if len(raw) > 0 && raw[0] == '"' {
		var encoded string
		if json.Unmarshal(raw, &encoded) != nil {
			return nil, false
		}
		raw = []byte(encoded)
	}
	var args map[string]any
	if tooljson.Decode(raw, &args) != nil || args == nil {
		return nil, false
	}
	return args, true
}

// FunctionCallDigest compares parsed function calls within a request. Object
// order, whitespace and call IDs may vary across attempts. Never log the digest.
func FunctionCallDigest(name string, args map[string]any) [32]byte {
	canonical, _ := json.Marshal([]any{name, args})
	return sha256.Sum256(canonical)
}
