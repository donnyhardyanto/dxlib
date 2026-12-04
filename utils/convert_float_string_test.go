package utils

import "testing"

// A float64 turned to text keeps its value: no padding to six decimals, and a
// small non-zero value does not become "0.000000".
func TestConvertToInterfaceStringFromAnyFloatIsExact(t *testing.T) {
	for _, c := range []struct {
		in   float64
		want string
	}{
		{1.5, "1.5"},
		{1e-7, "0.0000001"},
		{0.1234567, "0.1234567"},
		{-2, "-2"},
		{0, "0"},
		{123456789.125, "123456789.125"},
	} {
		got, err := ConvertToInterfaceStringFromAny(c.in)
		if err != nil || got != c.want {
			t.Errorf("ConvertToInterfaceStringFromAny(%v) = %v, %v; want %q", c.in, got, err, c.want)
		}
	}
}
