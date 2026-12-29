package tooljson

import (
	"encoding/json"
	"testing"
)

func TestDecode(t *testing.T) {
	const raw = `{"id":9007199254740993,"value":2.00e1}`
	var v any
	if err := Decode([]byte(raw), &v); err != nil {
		t.Fatal(err)
	}
	if got, err := json.Marshal(v); err != nil || string(got) != raw {
		t.Fatalf("round-trip = %s, err = %v", got, err)
	}
	for _, s := range []string{"", raw + "{}", raw + "!"} {
		if Decode([]byte(s), &v) == nil {
			t.Errorf("accepted invalid JSON %q", s)
		}
	}
}

func TestNumberKey(t *testing.T) {
	for _, tc := range []struct {
		left, right json.Number
		equal       bool
	}{
		{"2", "2.0", true},
		{"-0.01", "-10e-3", true},
		{"-0", "0.0e4", true},
		{"4.20E+3", "4200", true},
		{"4", "-4", false},
		{"9007199254740993", "9007199254740992", false},
		{"1e100000000", "10e99999999", true},
	} {
		a, okA := NumberKey(tc.left)
		b, okB := NumberKey(tc.right)
		if !okA || !okB || (a == b) != tc.equal {
			t.Errorf("%s and %s produced %q and %q", tc.left, tc.right, a, b)
		}
	}
	if _, ok := NumberKey("1e99999999999999"); ok {
		t.Fatal("unbounded exponent")
	}
}
