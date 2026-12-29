// Package jsonnumber reads the whole numbers of decoded JSON.
package jsonnumber

import "math"

// Whole is the integer of a JSON number. It is false for a fraction and for a
// number past 2^53-1, which JSON decoding may have rounded already.
func Whole(f float64) (int64, bool) {
	if f != math.Trunc(f) || math.Abs(f) > 1<<53-1 {
		return 0, false
	}
	return int64(f), true
}
