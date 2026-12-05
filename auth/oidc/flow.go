package oidc

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// AuthRequest is one sign-in in progress. The caller keeps State, Nonce,
// CodeVerifier and RedirectURL until the callback (they are secrets of this
// sign-in: keep them server side or in a signed, encrypted cookie) and sends
// the browser to URL.
type AuthRequest struct {
	URL          string
	State        string
	Nonce        string
	CodeVerifier string
	RedirectURL  string
}

// AuthOption adds to the authorization request.
type AuthOption func(q url.Values)

// WithAuthParam sets an extra authorization parameter (prompt, login_hint,
// acr_values, ui_locales). The ones the flow owns (response_type,
// client_id, redirect_uri, scope, state, nonce, code_challenge,
// code_challenge_method) cannot be replaced.
func WithAuthParam(name, value string) AuthOption {
	return func(q url.Values) {
		switch name {
		case "response_type", "client_id", "redirect_uri", "scope", "state", "nonce", "code_challenge", "code_challenge_method":
			return
		}
		q.Set(name, value)
	}
}

// NewAuthRequest makes a new state, nonce and PKCE verifier (S256) and the
// authorization URL that carries them, for Config.RedirectURL.
func (c *Client) NewAuthRequest(ctx context.Context, opts ...AuthOption) (*AuthRequest, error) {
	if c.cfg.RedirectURL == "" {
		return nil, c.fail(ctx, StageAuthorize, ReasonConfigInvalid, errors.New("Config.RedirectURL is empty"))
	}
	return c.newAuthRequest(ctx, c.cfg.RedirectURL, opts...)
}

func (c *Client) newAuthRequest(ctx context.Context, redirectURL string, opts ...AuthOption) (*AuthRequest, error) {
	d, err := c.Discover(ctx)
	if err != nil {
		return nil, err
	}
	state, err1 := randomToken()
	nonce, err2 := randomToken()
	verifier, err3 := randomToken()
	if err := errors.Join(err1, err2, err3); err != nil {
		return nil, c.fail(ctx, StageAuthorize, ReasonConfigInvalid, fmt.Errorf("reading random bytes: %v", err))
	}
	u, err := url.Parse(d.AuthorizationEndpoint)
	if err != nil {
		return nil, c.fail(ctx, StageAuthorize, ReasonResponseInvalid, fmt.Errorf("authorization_endpoint: %v", err))
	}
	q := u.Query()
	for _, o := range opts {
		o(q)
	}
	q.Set("response_type", "code")
	q.Set("client_id", c.cfg.ClientID)
	q.Set("redirect_uri", redirectURL)
	q.Set("scope", strings.Join(c.cfg.Scopes, " "))
	q.Set("state", state)
	q.Set("nonce", nonce)
	q.Set("code_challenge", codeChallenge(verifier))
	q.Set("code_challenge_method", "S256")
	u.RawQuery = q.Encode()
	return &AuthRequest{URL: u.String(), State: state, Nonce: nonce, CodeVerifier: verifier, RedirectURL: redirectURL}, nil
}

// Tokens is the answer of the token endpoint, with the ID token verified.
type Tokens struct {
	AccessToken  string
	TokenType    string
	RefreshToken string
	Expiry       time.Time // zero when the issuer gave no expires_in
	Scope        string
	IDToken      *IDToken // nil only on a refresh that returned none
}

// HandleCallback finishes a sign-in from the query the issuer redirected
// back with. It compares state first (in constant time), so a forged
// callback cannot pass an error or a code off as this sign-in's; then it
// takes the error parameter, exchanges the code with the PKCE verifier and
// verifies the ID token against the nonce.
func (c *Client) HandleCallback(ctx context.Context, query url.Values, ar *AuthRequest) (*Tokens, error) {
	return c.handleCallback(ctx, StageCallback, query, ar)
}

func (c *Client) handleCallback(ctx context.Context, stage Stage, query url.Values, ar *AuthRequest) (*Tokens, error) {
	if ar == nil || ar.State == "" {
		return nil, c.fail(ctx, stage, ReasonStateMismatch, errors.New("no sign-in in progress to match the callback with"))
	}
	if subtle.ConstantTimeCompare([]byte(query.Get("state")), []byte(ar.State)) != 1 {
		return nil, c.fail(ctx, stage, ReasonStateMismatch, errors.New("callback state does not match this sign-in"))
	}
	if e := query.Get("error"); e != "" {
		return nil, c.fail(ctx, stage, ReasonAuthorizationDenied,
			fmt.Errorf("issuer answered error=%q error_description=%q", limit(e, 100), limit(query.Get("error_description"), 300)))
	}
	code := query.Get("code")
	if code == "" {
		return nil, c.fail(ctx, stage, ReasonCodeMissing, errors.New("callback has neither code nor error"))
	}
	return c.Exchange(ctx, code, ar.CodeVerifier, ar.RedirectURL, ar.Nonce)
}

// Exchange trades an authorization code and its PKCE verifier for tokens,
// and verifies the ID token against nonce. HandleCallback calls it; call it
// directly only when the callback was read some other way.
func (c *Client) Exchange(ctx context.Context, code, codeVerifier, redirectURL, nonce string) (*Tokens, error) {
	form := url.Values{
		"grant_type":    {"authorization_code"},
		"code":          {code},
		"code_verifier": {codeVerifier},
		"redirect_uri":  {redirectURL},
	}
	tr, err := c.tokenRequest(ctx, StageExchange, form)
	if err != nil {
		return nil, err
	}
	if tr.IDToken == "" {
		return nil, c.fail(ctx, StageExchange, ReasonIDTokenMissing, errors.New("token endpoint answered without id_token"))
	}
	idt, err := c.VerifyIDToken(ctx, tr.IDToken, nonce)
	if err != nil {
		return nil, err
	}
	return c.tokens(tr, idt), nil
}

// Refresh trades a refresh token for new tokens. A new ID token, when the
// issuer sends one, is verified and must keep the previous one's iss, sub
// and aud; it should carry no nonce, and one it carries must equal the
// previous one's (OpenID Connect Core 1.0, section 12.2). previous may be nil
// only when the caller has no ID token to compare with, and then a returned
// ID token is refused for lack of one.
func (c *Client) Refresh(ctx context.Context, refreshToken string, previous *IDToken) (*Tokens, error) {
	if refreshToken == "" {
		return nil, c.fail(ctx, StageRefresh, ReasonConfigInvalid, errors.New("no refresh token"))
	}
	tr, err := c.tokenRequest(ctx, StageRefresh, url.Values{"grant_type": {"refresh_token"}, "refresh_token": {refreshToken}})
	if err != nil {
		return nil, err
	}
	if tr.RefreshToken == "" {
		tr.RefreshToken = refreshToken // the issuer did not rotate it
	}
	if tr.IDToken == "" {
		return c.tokens(tr, nil), nil
	}
	if previous == nil {
		return nil, c.fail(ctx, StageRefresh, ReasonSubjectMismatch, errors.New("refresh returned an ID token and no previous one was given to compare it with"))
	}
	idt, err := c.verifyIDToken(ctx, StageRefresh, tr.IDToken, func(got string) error {
		if got != "" && subtle.ConstantTimeCompare([]byte(got), []byte(previous.Nonce)) != 1 {
			return errors.New("refreshed ID token carries a nonce other than the original's")
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	switch {
	case idt.Issuer != previous.Issuer:
		return nil, c.fail(ctx, StageRefresh, ReasonIssuerInvalid, fmt.Errorf("refreshed ID token's iss %q differs from the original %q", idt.Issuer, previous.Issuer))
	case idt.Subject != previous.Subject:
		return nil, c.fail(ctx, StageRefresh, ReasonSubjectMismatch, errors.New("refreshed ID token's sub differs from the original"))
	case !sameSet(idt.Audience, previous.Audience):
		return nil, c.fail(ctx, StageRefresh, ReasonAudienceInvalid, fmt.Errorf("refreshed ID token's aud %v differs from the original %v", idt.Audience, previous.Audience))
	}
	return c.tokens(tr, idt), nil
}

// UserInfo calls the userinfo endpoint with the access token and returns
// its claims. Their sub must equal the ID token's (OpenID Connect Core 1.0,
// section 5.3.2), or the answer is refused.
func (c *Client) UserInfo(ctx context.Context, accessToken string, idToken *IDToken) (map[string]any, error) {
	d, err := c.Discover(ctx)
	if err != nil {
		return nil, err
	}
	if d.UserInfoEndpoint == "" {
		return nil, c.fail(ctx, StageUserInfo, ReasonConfigInvalid, errors.New("the issuer publishes no userinfo_endpoint"))
	}
	if idToken == nil || idToken.Subject == "" {
		return nil, c.fail(ctx, StageUserInfo, ReasonSubjectMismatch, errors.New("no verified ID token to compare the userinfo sub with"))
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, d.UserInfoEndpoint, nil)
	if err != nil {
		return nil, c.fail(ctx, StageUserInfo, ReasonConfigInvalid, err)
	}
	req.Header.Set("Authorization", "Bearer "+accessToken)
	req.Header.Set("Accept", "application/json")
	endpoint := withoutQuery(d.UserInfoEndpoint)
	body, status, err := c.do(req)
	if err != nil {
		return nil, c.report(ctx, &Error{Stage: StageUserInfo, Issuer: c.cfg.Name, Reason: ReasonHTTPFailed, Endpoint: endpoint, Err: err})
	}
	if status != http.StatusOK {
		return nil, c.report(ctx, &Error{Stage: StageUserInfo, Issuer: c.cfg.Name, Reason: ReasonHTTPStatus, HTTPStatus: status, Endpoint: endpoint,
			Err: fmt.Errorf("userinfo answered HTTP %d", status)})
	}
	var claims map[string]any
	if err := json.Unmarshal(body, &claims); err != nil {
		// A signed or encrypted userinfo answer (application/jwt) is not
		// supported; it is refused rather than read unchecked.
		return nil, c.report(ctx, &Error{Stage: StageUserInfo, Issuer: c.cfg.Name, Reason: ReasonResponseInvalid, Endpoint: endpoint,
			Err: fmt.Errorf("userinfo answer is not a JSON object (%d bytes)", len(body))})
	}
	sub, _ := claims["sub"].(string)
	if sub == "" || subtle.ConstantTimeCompare([]byte(sub), []byte(idToken.Subject)) != 1 {
		return nil, c.fail(ctx, StageUserInfo, ReasonSubjectMismatch, errors.New("userinfo sub is missing or differs from the ID token's"))
	}
	return claims, nil
}

type tokenResponse struct {
	AccessToken  string `json:"access_token"`
	TokenType    string `json:"token_type"`
	RefreshToken string `json:"refresh_token"`
	ExpiresIn    int64  `json:"expires_in"`
	Scope        string `json:"scope"`
	IDToken      string `json:"id_token"`
}

// tokenRequest posts form to the token endpoint with the client's
// authentication: client_secret_basic, or client_secret_post when the issuer
// lists only that; a public client (no secret) sends its client_id alone.
func (c *Client) tokenRequest(ctx context.Context, stage Stage, form url.Values) (*tokenResponse, error) {
	d, err := c.Discover(ctx)
	if err != nil {
		return nil, err
	}
	secret := ""
	if c.cfg.Secrets != nil {
		secret, err = c.cfg.Secrets.GetString(ctx, c.cfg.ClientSecretKey)
		if err != nil || secret == "" {
			cause := fmt.Errorf("client secret %q not found in the secret source", c.cfg.ClientSecretKey)
			if err != nil {
				cause = fmt.Errorf("reading client secret %q from the secret source: %w", c.cfg.ClientSecretKey, err)
			}
			return nil, c.fail(ctx, stage, ReasonSecretUnavailable, cause)
		}
	}
	useBasic := secret != "" && (len(d.TokenEndpointAuthMethodsSupported) == 0 ||
		containsString(d.TokenEndpointAuthMethodsSupported, "client_secret_basic"))
	if !useBasic {
		form.Set("client_id", c.cfg.ClientID)
		if secret != "" {
			form.Set("client_secret", secret)
		}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, d.TokenEndpoint, strings.NewReader(form.Encode()))
	if err != nil {
		return nil, c.fail(ctx, stage, ReasonConfigInvalid, err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")
	if useBasic {
		// RFC 6749 section 2.3.1: both are form-encoded before Basic.
		req.SetBasicAuth(url.QueryEscape(c.cfg.ClientID), url.QueryEscape(secret))
	}
	endpoint := withoutQuery(d.TokenEndpoint)
	body, status, err := c.do(req)
	if err != nil {
		return nil, c.report(ctx, &Error{Stage: stage, Issuer: c.cfg.Name, Reason: ReasonHTTPFailed, Endpoint: endpoint, Err: err})
	}
	if status != http.StatusOK {
		// Only the error members are kept: the body is the issuer's and is
		// not echoed.
		var oe struct {
			Error       string `json:"error"`
			Description string `json:"error_description"`
		}
		_ = json.Unmarshal(body, &oe)
		reason := ReasonHTTPStatus
		if status == http.StatusBadRequest || status == http.StatusUnauthorized {
			reason = ReasonExchangeRefused
		}
		return nil, c.report(ctx, &Error{Stage: stage, Issuer: c.cfg.Name, Reason: reason, HTTPStatus: status, Endpoint: endpoint,
			Err: fmt.Errorf("token endpoint answered error=%q error_description=%q", limit(oe.Error, 100), limit(oe.Description, 300))})
	}
	var tr tokenResponse
	if err := json.Unmarshal(body, &tr); err != nil {
		return nil, c.report(ctx, &Error{Stage: stage, Issuer: c.cfg.Name, Reason: ReasonResponseInvalid, Endpoint: endpoint,
			Err: fmt.Errorf("token answer is not JSON (%d bytes)", len(body))})
	}
	if tr.AccessToken == "" {
		return nil, c.report(ctx, &Error{Stage: stage, Issuer: c.cfg.Name, Reason: ReasonResponseInvalid, Endpoint: endpoint,
			Err: errors.New("token answer has no access_token")})
	}
	if !strings.EqualFold(tr.TokenType, "Bearer") {
		return nil, c.report(ctx, &Error{Stage: stage, Issuer: c.cfg.Name, Reason: ReasonResponseInvalid, Endpoint: endpoint,
			Err: fmt.Errorf("token_type %q is not Bearer", limit(tr.TokenType, 30))})
	}
	return &tr, nil
}

func (c *Client) tokens(tr *tokenResponse, idt *IDToken) *Tokens {
	t := &Tokens{AccessToken: tr.AccessToken, TokenType: tr.TokenType, RefreshToken: tr.RefreshToken, Scope: tr.Scope, IDToken: idt}
	if tr.ExpiresIn > 0 {
		t.Expiry = c.cfg.Now().Add(time.Duration(tr.ExpiresIn) * time.Second)
	}
	return t
}

// randomToken is 32 random bytes, base64url without padding (43 characters,
// within PKCE's 43 to 128).
func randomToken() (string, error) {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(b), nil
}

func codeChallenge(verifier string) string {
	sum := sha256.Sum256([]byte(verifier))
	return base64.RawURLEncoding.EncodeToString(sum[:])
}

func limit(s string, n int) string {
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	return string(r[:n]) + "..."
}

func sameSet(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for _, v := range a {
		if !containsString(b, v) {
			return false
		}
	}
	return true
}
