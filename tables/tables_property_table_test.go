package tables

import (
	"context"
	"testing"

	"github.com/donnyhardyanto/dxlib/log"
)

// BUG-043: GetAsInt, GetAsIntOrDefault and GetAsInt64 decoded the stored JSON
// into float64 and converted it, so an INT64 above 2^53 came back changed and
// a value with a fraction was truncated without an error.
func TestPropertyIntegersKeepEveryDigit(t *testing.T) {
	l := log.NewLog(nil, context.Background(), "property-test")
	cases := []struct {
		typ, stored string
		want        int64
		wantErr     bool
	}{
		{"INT64", `{"value":9007199254740993}`, 9007199254740993, false},
		{"INT64", `{"value":9223372036854775807}`, 9223372036854775807, false},
		{"INT64", `{"value":-9223372036854775808}`, -9223372036854775808, false},
		{"INT64", `{"value":42}`, 42, false},
		{"INT64", `{"value":1.5}`, 0, true},
		{"INT64", `{"value":9223372036854775808}`, 0, true},
		{"INT64", `{"value":"7"}`, 0, true},
		{"INT64", `not json`, 0, true},
		{"INT", `{"value":42}`, 0, true}, // type mismatch for INT64
	}
	for _, c := range cases {
		got, err := propertyGetInt64(&l, "INT64", map[string]any{"type": c.typ, "value": c.stored})
		if c.wantErr {
			if err == nil {
				t.Errorf("%s %s: got %d, want an error", c.typ, c.stored, got)
			}
			continue
		}
		if err != nil || got != c.want {
			t.Errorf("%s %s: got %d, %v; want %d", c.typ, c.stored, got, err, c.want)
		}
	}
	// Stored as bytes, and already decoded by a driver.
	if got, err := propertyGetInt64(&l, "INT64", map[string]any{"type": "INT64", "value": []byte(`{"value":9007199254740993}`)}); err != nil || got != 9007199254740993 {
		t.Errorf("bytes: got %d, %v", got, err)
	}
	if got, err := propertyGetInt64(&l, "INT64", map[string]any{"type": "INT64", "value": map[string]any{"value": float64(12)}}); err != nil || got != 12 {
		t.Errorf("decoded map: got %d, %v", got, err)
	}
	if got, err := propertyGetInt(&l, map[string]any{"type": "INT", "value": `{"value":123}`}); err != nil || got != 123 {
		t.Errorf("INT: got %d, %v", got, err)
	}
}
