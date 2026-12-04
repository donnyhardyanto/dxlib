package rand

import (
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"math/big"
)

// Int returns a cryptographically secure random integer in [0, max)
// This is a drop-in replacement for math/rand.Intn()
// Uses rejection sampling to avoid modulo bias
func Int(max int) int {
	if max <= 0 {
		return 0
	}

	// Use crypto/rand's built-in unbiased random integer generator
	n, err := rand.Int(rand.Reader, big.NewInt(int64(max)))
	if err != nil {
		// crypto/rand failure is a serious error - panic is appropriate for security-critical code
		panic("crypto/rand failed: " + err.Error())
	}
	return int(n.Int64())
}

// Float64 returns a cryptographically secure random float in [0.0, 1.0)
// This is a drop-in replacement for math/rand.Float64()
func Float64() float64 {
	var n uint64
	err := binary.Read(rand.Reader, binary.BigEndian, &n)
	if err != nil {
		// crypto/rand failure is a serious error - panic is appropriate for security-critical code
		panic("crypto/rand failed: " + err.Error())
	}
	return float64FromBits(n)
}

// float64FromBits keeps the top 53 bits, which a float64 holds exactly, so
// the result is a multiple of 2^-53 in [0, 1). Dividing all 64 bits by 2^64
// rounds every value from 2^64-1024 up to 1.0.
func float64FromBits(n uint64) float64 {
	return float64(n>>11) / (1 << 53)
}

// RandomString returns a cryptographically secure random string of length n from the given charset
// If no charset is provided, it uses alphanumeric characters (a-zA-Z0-9)
func RandomString(n int, charset ...string) string {
	const defaultCharset = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"

	letters := defaultCharset
	if len(charset) > 0 && charset[0] != "" {
		letters = charset[0]
	}

	if n <= 0 {
		return ""
	}
	// Whole characters, so a charset past ASCII gives valid UTF-8.
	runes := []rune(letters)
	b := make([]rune, n)
	for i := range b {
		b[i] = runes[Int(len(runes))]
	}
	return string(b)
}

// RandomData generates a slice of random bytes of a given length.
func RandomData(l int) (r []byte) {
	r = make([]byte, l)
	_, err := rand.Read(r)
	if err != nil {
		panic(fmt.Sprintf("crypto/rand.Read failed: %v", err))
	}
	return r
}
