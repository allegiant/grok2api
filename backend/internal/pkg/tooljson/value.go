// Package tooljson handles untyped JSON without rounding tool arguments.
package tooljson

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"strconv"
	"strings"
)

// ComparisonKey matches values across protocol conversions without retaining
// arguments in a cache. It is only for equality checks, never for forwarding.
func ComparisonKey(raw []byte) [32]byte {
	var value any
	if Decode(raw, &value) == nil {
		if normalized, err := json.Marshal(normalizeNumbers(value)); err == nil {
			raw = normalized
		}
	}
	return sha256.Sum256(raw)
}

func normalizeNumbers(value any) any {
	switch v := value.(type) {
	case json.Number:
		if key, ok := NumberKey(v); ok {
			return json.Number(key)
		}
	case []any:
		for i, field := range v {
			v[i] = normalizeNumbers(field)
		}
	case map[string]any:
		for k, field := range v {
			v[k] = normalizeNumbers(field)
		}
	}
	return value
}

// Decode accepts a single JSON value and retains numeric spelling on the wire.
func Decode(raw []byte, dst any) error {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if err := decoder.Decode(dst); err != nil {
		return err
	}
	if decoder.Decode(new(json.RawMessage)) != io.EOF {
		return errors.New("unexpected trailing JSON data")
	}
	return nil
}

// NumberKey compares decoded JSON numbers exactly, including 2 and 2.0.
// Keep the exponent separate so a large exponent never expands the value.
func NumberKey(n json.Number) (string, bool) {
	mantissa := n.String()
	var exponent int64
	if i := strings.IndexAny(mantissa, "eE"); i >= 0 {
		var err error
		exponent, err = strconv.ParseInt(mantissa[i+1:], 10, 32)
		if err != nil {
			return "", false
		}
		mantissa = mantissa[:i]
	}
	unsigned, negative := strings.CutPrefix(mantissa, "-")
	whole, fraction, _ := strings.Cut(unsigned, ".")
	digits := strings.TrimLeft(whole+fraction, "0")
	if digits == "" {
		return "0", true
	}
	significant := strings.TrimRight(digits, "0")
	exponent += int64(len(digits) - len(significant) - len(fraction))
	if negative {
		significant = "-" + significant
	}
	return significant + "e" + strconv.FormatInt(exponent, 10), true
}
