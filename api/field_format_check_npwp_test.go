package api

import "testing"

// Without separators an NPWP is its digits alone. Any text holding 15 or 16
// digits and no '.' or '-' was accepted, letters and spaces included (BUG-047).
func TestFormatNPWPorNIKCheckValidRefusesTextAroundTheDigits(t *testing.T) {
	cases := []struct {
		in   string
		want bool
	}{
		{"012345678901234", true},
		{"0123456789012345", true},
		{"01.234.567.8-901.234", true},
		{"", false},
		{"01234567890123", false},
		{"abc012345678901234", false},
		{"0123 4567 8901 234", false},
		{"012345678901234\n", false},
		{"0123456789012345<script>", false},
		{"01/234/567/8/901/234", false},
	}
	for _, c := range cases {
		if got := FormatNPWPorNIKCheckValid(c.in); got != c.want {
			t.Errorf("FormatNPWPorNIKCheckValid(%q) = %v, want %v", c.in, got, c.want)
		}
	}
}
