package utils

import (
	"math"
	"testing"
	"time"
)

// IsValuesMatch compared every pair of numbers as float64, so two different
// row ids past 2^53 matched, and tables' unique-field check took another
// row's id for the caller's own. Two []byte values panicked on == (BUG-077).
func TestIsValuesMatchComparesIdsExactly(t *testing.T) {
	big := int64(1) << 53
	if IsValuesMatch(big, big+1) {
		t.Error("2^53 and 2^53+1 matched")
	}
	if IsValuesMatch(int64(math.MaxInt64), int64(math.MaxInt64-1)) {
		t.Error("MaxInt64 and MaxInt64-1 matched")
	}
	if !IsValuesMatch(int64(7), 7) || !IsValuesMatch(int32(7), 7.0) || !IsValuesMatch(uint64(7), int64(7)) {
		t.Error("equal numbers of different types did not match")
	}
	if IsValuesMatch(int64(7), 7.5) || IsValuesMatch("7", 7) {
		t.Error("different values matched")
	}
	if IsValuesMatch(float64(big), big+1) {
		t.Error("float64 2^53 matched int64 2^53+1")
	}
	if !IsValuesMatch([]byte("abc"), []byte("abc")) || IsValuesMatch([]byte("abc"), []byte("abd")) {
		t.Error("[]byte comparison")
	}
	if IsValuesMatch(map[string]any{"a": 1}, map[string]any{"a": 1}) {
		t.Error("maps are not values to match")
	}
}

// The ConvertToInterface*FromAny functions switched on go/types.Nil and
// go/types.Array, struct types of the Go type checker that no value here ever
// has: a nil input was refused instead of giving nil, and
// ConvertToInterfaceArrayInterfaceFromAny refused every []any (BUG-078).
func TestConvertToInterfaceFromAnyHandlesNilAndArrays(t *testing.T) {
	for name, f := range map[string]func(any) (any, error){
		"Bool": ConvertToInterfaceBoolFromAny, "Int": ConvertToInterfaceIntFromAny,
		"Int64": ConvertToInterfaceInt64FromAny, "Float64": ConvertToInterfaceFloat64FromAny,
		"Map": ConvertToMapStringInterfaceFromAny,
	} {
		if r, err := f(nil); err != nil || r != nil {
			t.Errorf("%s(nil): got %v, %v; want nil, nil", name, r, err)
		}
	}
	in := []any{1, "a"}
	r, err := ConvertToInterfaceArrayInterfaceFromAny(in)
	if err != nil {
		t.Fatalf("[]any refused: %v", err)
	}
	if got := r.([]any); len(got) != 2 {
		t.Errorf("got %v", got)
	}
	if _, err := ConvertToInterfaceArrayInterfaceFromAny(nil); err == nil {
		t.Error("nil array accepted; it is documented as VALUE_CANT_BE_NIL")
	}
	if _, err := ConvertToInterfaceStringFromAny(nil); err == nil {
		t.Error("nil string accepted; it is documented as VALUE_CANT_BE_NIL")
	}
}

// The integer conversions truncated fractions (ConvertToInt64, ConvertToInt)
// or let a whole float outside the type's range through a bare conversion,
// whose result Go leaves to the platform (BUG-079).
func TestIntegerConversionsRefuseWhatTheTypeCannotHold(t *testing.T) {
	if v, err := ConvertToInt64(1.5); err == nil {
		t.Errorf("ConvertToInt64(1.5) = %d, no error", v)
	}
	if v, err := ConvertToInt(float32(2.5)); err == nil {
		t.Errorf("ConvertToInt(2.5) = %d, no error", v)
	}
	if v, err := ConvertToInt64(1e300); err == nil {
		t.Errorf("ConvertToInt64(1e300) = %d, no error", v)
	}
	if v, err := ConvertToInterfaceInt64FromAny(1e300); err == nil {
		t.Errorf("ConvertToInterfaceInt64FromAny(1e300) = %v, no error", v)
	}
	if v, err := ConvertToInterfaceIntFromAny(math.Inf(1)); err == nil {
		t.Errorf("ConvertToInterfaceIntFromAny(+Inf) = %v, no error", v)
	}
	if v, err := ConvertToInt64(42.0); err != nil || v != 42 {
		t.Errorf("ConvertToInt64(42.0) = %d, %v", v, err)
	}
	if v, err := ConvertToInterfaceInt64FromAny(-3.0); err != nil || v != int64(-3) {
		t.Errorf("ConvertToInterfaceInt64FromAny(-3.0) = %v, %v", v, err)
	}
}

// GetAllActualBindingAddress indexed the part after ':' without checking there
// was one, and TimeSubToString asserted time.Time without checking: both
// panicked on a value they could have refused (BUG-080).
func TestBindingAddressAndTimeSubDoNotPanic(t *testing.T) {
	if got := GetAllActualBindingAddress("8080"); got != nil {
		t.Errorf("no port separator: got %v, want nil", got)
	}
	if got := GetAllActualBindingAddress("[::1]:8080"); len(got) == 0 {
		t.Errorf("bracketed IPv6: got nothing")
	}
	if got := TimeSubToString("yesterday", time.Now()); got != "" {
		t.Errorf("not a time: got %q, want empty", got)
	}
	t1 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	if got := TimeSubToString(t1, t1.Add(90*time.Second)); got != "1m30s" {
		t.Errorf("got %q", got)
	}
}
