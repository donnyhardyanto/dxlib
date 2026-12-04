package rand

import (
	"math"
	"testing"
	"unicode/utf8"
)

// Float64 divided a uint64 by 2^64 in float64: every value from 2^64-1024 up
// rounds to 2^64, so it returned 1.0, outside the documented [0, 1) (BUG-082).
func TestFloat64FromBitsStaysBelowOne(t *testing.T) {
	for _, n := range []uint64{math.MaxUint64, math.MaxUint64 - 1023, 1 << 63, 0} {
		if f := float64FromBits(n); f < 0 || f >= 1 {
			t.Errorf("bits %d: got %v, want [0, 1)", n, f)
		}
	}
	for i := 0; i < 1000; i++ {
		if f := Float64(); f < 0 || f >= 1 {
			t.Fatalf("Float64() = %v", f)
		}
	}
}

// RandomString picked bytes of the charset, so a charset with letters past
// ASCII gave invalid UTF-8 and characters it never held; a negative length
// panicked in make (BUG-082).
func TestRandomStringPicksWholeCharacters(t *testing.T) {
	s := RandomString(64, "äöü€")
	if !utf8.ValidString(s) {
		t.Fatalf("invalid UTF-8: %q", s)
	}
	if n := utf8.RuneCountInString(s); n != 64 {
		t.Fatalf("got %d characters, want 64", n)
	}
	for _, r := range s {
		if r != 'ä' && r != 'ö' && r != 'ü' && r != '€' {
			t.Fatalf("character %q is not in the charset", r)
		}
	}
	if got := RandomString(-1); got != "" {
		t.Fatalf("RandomString(-1) = %q", got)
	}
	if got := RandomString(10); len(got) != 10 {
		t.Fatalf("default charset: %q", got)
	}
}
