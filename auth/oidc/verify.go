package oidc

import (
	"context"
	"crypto/subtle"
	"errors"
	"fmt"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

// IDToken is a verified ID token.
type IDToken struct {
	Issuer          string
	Subject         string
	Audience        []string
	AuthorizedParty string
	Expiry          time.Time
	IssuedAt        time.Time
	NotBefore       time.Time // zero when the token has no nbf
	Nonce           string
	// Claims holds every claim of the token, the ones above included.
	Claims map[string]any
	// Raw is the token as received, for an id_token_hint at sign-out. Keep
	// it out of logs.
	Raw string
}

// VerifyIDToken checks raw as an ID token of this issuer for this client:
// its algorithm against AllowedAlgorithms, its signature with the issuer's
// key (fetched again once when the key id is unknown), iss, aud (and azp
// when there are several audiences, or azp is present), exp (required),
// iat (required, not in the future), nbf when present, all with ClockSkew,
// and nonce, compared in constant time. An empty nonce means the caller
// expects none: the token must then carry none either.
func (c *Client) VerifyIDToken(ctx context.Context, raw string, nonce string) (*IDToken, error) {
	return c.verifyIDToken(ctx, StageIDToken, raw, func(got string) error {
		if nonce == "" {
			if got != "" {
				return errors.New("token carries a nonce, none was expected")
			}
			return nil
		}
		if subtle.ConstantTimeCompare([]byte(got), []byte(nonce)) != 1 {
			return errors.New("nonce does not match the one sent with the authorization request")
		}
		return nil
	})
}

func (c *Client) verifyIDToken(ctx context.Context, stage Stage, raw string, checkNonce func(string) error) (*IDToken, error) {
	if raw == "" {
		return nil, c.fail(ctx, stage, ReasonIDTokenMissing, errors.New("no ID token"))
	}
	if _, err := c.Discover(ctx); err != nil {
		return nil, err
	}
	unverified, _, err := jwt.NewParser().ParseUnverified(raw, jwt.MapClaims{})
	if err != nil {
		return nil, c.fail(ctx, stage, ReasonTokenMalformed, errors.New("ID token is not a JWS compact token"))
	}
	alg, _ := unverified.Header["alg"].(string)
	if !c.algs[alg] {
		return nil, c.fail(ctx, stage, ReasonAlgNotAllowed, fmt.Errorf("ID token is signed with %q, allowed %v", alg, sortedKeys(c.algs)))
	}
	kid, _ := unverified.Header["kid"].(string)
	keys, err := c.keysFor(ctx, alg, kid)
	if err != nil {
		return nil, err
	}

	parser := jwt.NewParser(
		jwt.WithValidMethods([]string{alg}),
		jwt.WithIssuer(c.cfg.Issuer),
		jwt.WithAudience(c.cfg.ClientID),
		jwt.WithExpirationRequired(),
		jwt.WithIssuedAt(),
		jwt.WithLeeway(c.cfg.ClockSkew),
		jwt.WithTimeFunc(c.cfg.Now),
	)
	var claims jwt.MapClaims
	var lastErr error
	for _, key := range keys {
		claims = jwt.MapClaims{}
		_, lastErr = parser.ParseWithClaims(raw, claims, func(*jwt.Token) (any, error) { return key, nil })
		if lastErr == nil || !errors.Is(lastErr, jwt.ErrTokenSignatureInvalid) {
			break
		}
	}
	if lastErr != nil {
		return nil, c.fail(ctx, stage, classifyJWTError(lastErr), lastErr)
	}

	t := &IDToken{Claims: claims, Raw: raw}
	t.Issuer, _ = claims.GetIssuer()
	t.Subject, _ = claims.GetSubject()
	t.Audience, _ = claims.GetAudience()
	if t.Subject == "" {
		return nil, c.fail(ctx, stage, ReasonClaimMissing, errors.New("ID token has no sub"))
	}
	iat, _ := claims.GetIssuedAt()
	if iat == nil {
		return nil, c.fail(ctx, stage, ReasonClaimMissing, errors.New("ID token has no iat"))
	}
	t.IssuedAt = iat.Time
	if exp, _ := claims.GetExpirationTime(); exp != nil {
		t.Expiry = exp.Time
	}
	if nbf, _ := claims.GetNotBefore(); nbf != nil {
		t.NotBefore = nbf.Time
	}
	if v, present := claims["azp"]; present {
		azp, _ := v.(string)
		if azp != c.cfg.ClientID {
			return nil, c.fail(ctx, stage, ReasonAuthorizedParty, fmt.Errorf("azp %q is not this client %q", azp, c.cfg.ClientID))
		}
		t.AuthorizedParty = azp
	} else if len(t.Audience) > 1 {
		return nil, c.fail(ctx, stage, ReasonAuthorizedParty, fmt.Errorf("ID token has %d audiences and no azp", len(t.Audience)))
	}
	if v, present := claims["nonce"]; present {
		s, ok := v.(string)
		if !ok {
			return nil, c.fail(ctx, stage, ReasonNonceMismatch, errors.New("nonce is not a string"))
		}
		t.Nonce = s
	}
	if err := checkNonce(t.Nonce); err != nil {
		return nil, c.fail(ctx, stage, ReasonNonceMismatch, err)
	}
	return t, nil
}

func classifyJWTError(err error) Reason {
	switch {
	case errors.Is(err, jwt.ErrTokenMalformed):
		return ReasonTokenMalformed
	case errors.Is(err, jwt.ErrTokenSignatureInvalid), errors.Is(err, jwt.ErrTokenUnverifiable):
		return ReasonSignatureInvalid
	case errors.Is(err, jwt.ErrTokenInvalidIssuer):
		return ReasonIssuerInvalid
	case errors.Is(err, jwt.ErrTokenInvalidAudience):
		return ReasonAudienceInvalid
	case errors.Is(err, jwt.ErrTokenExpired):
		return ReasonExpired
	case errors.Is(err, jwt.ErrTokenNotValidYet):
		return ReasonNotYetValid
	case errors.Is(err, jwt.ErrTokenUsedBeforeIssued):
		return ReasonIssuedAtInvalid
	case errors.Is(err, jwt.ErrTokenRequiredClaimMissing):
		return ReasonClaimMissing
	}
	return ReasonTokenMalformed
}

func sortedKeys(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for _, a := range []string{"RS256", "RS384", "RS512", "PS256", "PS384", "PS512", "ES256", "ES384", "ES512", "EdDSA"} {
		if m[a] {
			out = append(out, a)
		}
	}
	return out
}
