package jwt

import (
	"github.com/golang-jwt/jwt/v5"

	"github.com/donnyhardyanto/dxlib/errors"
)

// Validate checks an HMAC-signed (HS256, HS384, HS512) token against
// validationKeyAsString. An empty key is refused: HMAC with an empty key is
// still an HMAC, so it would accept a token anyone signed with an empty key.
func Validate(jwtTokenAsString string, validationKeyAsString string) (isValid bool, err error) {
	if validationKeyAsString == "" {
		return false, errors.New("JWT_VALIDATION_KEY_IS_EMPTY")
	}
	claims := jwt.RegisteredClaims{}
	p := jwt.NewParser(jwt.WithValidMethods([]string{"HS256", "HS384", "HS512"}))
	var token *jwt.Token
	token, err = p.ParseWithClaims(jwtTokenAsString, &claims, func(aToken *jwt.Token) (interface{}, error) {
		validationKey := []byte(validationKeyAsString)
		return validationKey, nil
	})
	if err != nil {
		return false, err
	}
	if !token.Valid {
		return false, nil
	}
	return true, nil
}
