package jwt

import (
	"testing"
	"time"

	gojwt "github.com/golang-jwt/jwt/v5"
)

func sign(t *testing.T, key string, method gojwt.SigningMethod) string {
	t.Helper()
	tok := gojwt.NewWithClaims(method, gojwt.RegisteredClaims{ExpiresAt: gojwt.NewNumericDate(time.Now().Add(time.Hour))})
	s, err := tok.SignedString([]byte(key))
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// Validate handed the key to the parser as it was, and HMAC with an empty key
// is still an HMAC: with the validation key left blank (a missing
// configuration value), a token anyone signed with an empty key was valid
// (BUG-086).
func TestValidateRefusesAnEmptyKey(t *testing.T) {
	forged := sign(t, "", gojwt.SigningMethodHS256)
	if ok, err := Validate(forged, ""); ok || err == nil {
		t.Fatalf("empty key: got valid=%v, err=%v", ok, err)
	}
}

func TestValidateAcceptsAndRefusesByKey(t *testing.T) {
	good := sign(t, "k3y-of-some-length", gojwt.SigningMethodHS512)
	if ok, err := Validate(good, "k3y-of-some-length"); !ok || err != nil {
		t.Fatalf("right key: got %v, %v", ok, err)
	}
	if ok, _ := Validate(good, "another-key"); ok {
		t.Fatal("wrong key accepted")
	}
}
