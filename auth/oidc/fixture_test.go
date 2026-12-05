package oidc

import (
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

// fixtureIssuer is an OpenID provider for the tests, on an httptest TLS
// server, with keys made at test time.
type fixtureIssuer struct {
	t   *testing.T
	srv *httptest.Server

	mu          sync.Mutex
	now         time.Time
	signKid     string                // the key new ID tokens are signed with
	signers     map[string]fixtureKey // kid -> key
	published   []string              // kids in the JWKS
	jwksFetches int
	codes       map[string]fixtureGrant
	refresh     map[string]fixtureGrant
	secret      string // "" = public client
	authMethods []string
	issuerName  string // what discovery says; the server URL by default
	jwksURI     string // override for the discovery document
	userSub     string // userinfo sub; the grant's sub by default
	// mutate changes the claims and header of the next ID token issued.
	mutate func(claims jwt.MapClaims, header map[string]any)
	seq    int
}

type fixtureKey struct {
	alg    string
	method jwt.SigningMethod
	priv   crypto.Signer
}

type fixtureGrant struct {
	challenge, nonce, redirect, sub string
}

const fixtureClientID = "client-1"

func newFixture(t *testing.T) *fixtureIssuer {
	t.Helper()
	f := &fixtureIssuer{
		t: t, now: time.Unix(1_900_000_000, 0),
		signers: map[string]fixtureKey{}, codes: map[string]fixtureGrant{}, refresh: map[string]fixtureGrant{},
		secret: "s3cret+value/with=chars",
	}
	f.addKey("rsa-1", "RS256")
	f.signKid = "rsa-1"
	mux := http.NewServeMux()
	mux.HandleFunc("/.well-known/openid-configuration", f.discovery)
	mux.HandleFunc("/jwks", f.jwks)
	mux.HandleFunc("/token", f.token)
	mux.HandleFunc("/userinfo", f.userinfo)
	f.srv = httptest.NewTLSServer(mux)
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fixtureIssuer) clock() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.now
}

func (f *fixtureIssuer) advance(d time.Duration) {
	f.mu.Lock()
	f.now = f.now.Add(d)
	f.mu.Unlock()
}

// addKey makes a key of alg's kind and publishes it under kid.
func (f *fixtureIssuer) addKey(kid, alg string) {
	f.t.Helper()
	var k fixtureKey
	var err error
	switch alg {
	case "RS256", "PS256":
		var p *rsa.PrivateKey
		p, err = rsa.GenerateKey(rand.Reader, 2048)
		k = fixtureKey{alg, jwt.GetSigningMethod(alg), p}
	case "ES256":
		var p *ecdsa.PrivateKey
		p, err = ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		k = fixtureKey{alg, jwt.SigningMethodES256, p}
	case "EdDSA":
		var p ed25519.PrivateKey
		_, p, err = ed25519.GenerateKey(rand.Reader)
		k = fixtureKey{alg, jwt.SigningMethodEdDSA, p}
	}
	if err != nil {
		f.t.Fatal(err)
	}
	f.mu.Lock()
	f.signers[kid] = k
	f.published = append(f.published, kid)
	f.mu.Unlock()
}

func (f *fixtureIssuer) issuer() string {
	if f.issuerName != "" {
		return f.issuerName
	}
	return f.srv.URL
}

func (f *fixtureIssuer) discovery(w http.ResponseWriter, _ *http.Request) {
	jwks := f.srv.URL + "/jwks"
	if f.jwksURI != "" {
		jwks = f.jwksURI
	}
	_ = json.NewEncoder(w).Encode(map[string]any{
		"issuer":                                f.issuer(),
		"authorization_endpoint":                f.srv.URL + "/authorize",
		"token_endpoint":                        f.srv.URL + "/token",
		"userinfo_endpoint":                     f.srv.URL + "/userinfo",
		"jwks_uri":                              jwks,
		"code_challenge_methods_supported":      []string{"S256"},
		"token_endpoint_auth_methods_supported": f.authMethods,
	})
}

func b64(b []byte) string { return base64.RawURLEncoding.EncodeToString(b) }

func (f *fixtureIssuer) jwks(w http.ResponseWriter, _ *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.jwksFetches++
	keys := []map[string]string{{"kty": "RSA", "kid": "enc-1", "use": "enc", "n": "AQAB", "e": "AQAB"}}
	for _, kid := range f.published {
		k := f.signers[kid]
		switch p := k.priv.(type) {
		case *rsa.PrivateKey:
			keys = append(keys, map[string]string{"kty": "RSA", "kid": kid, "use": "sig", "n": b64(p.N.Bytes()), "e": b64(big.NewInt(int64(p.E)).Bytes())})
		case *ecdsa.PrivateKey:
			pt, _ := p.PublicKey.Bytes() // 0x04 || X || Y
			keys = append(keys, map[string]string{"kty": "EC", "kid": kid, "crv": "P-256", "x": b64(pt[1:33]), "y": b64(pt[33:])})
		case ed25519.PrivateKey:
			keys = append(keys, map[string]string{"kty": "OKP", "kid": kid, "crv": "Ed25519", "x": b64(p.Public().(ed25519.PublicKey))})
		}
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"keys": keys})
}

// idToken signs an ID token for sub with the current signing key.
func (f *fixtureIssuer) idToken(sub, nonce string) string {
	f.mu.Lock()
	now, kid, mutate := f.now, f.signKid, f.mutate
	f.mutate = nil
	f.mu.Unlock()
	claims := jwt.MapClaims{
		"iss": f.issuer(), "sub": sub, "aud": fixtureClientID,
		"exp": now.Add(10 * time.Minute).Unix(), "iat": now.Unix(),
	}
	if nonce != "" {
		claims["nonce"] = nonce
	}
	return f.sign(kid, claims, mutate)
}

func (f *fixtureIssuer) sign(kid string, claims jwt.MapClaims, mutate func(jwt.MapClaims, map[string]any)) string {
	f.t.Helper()
	k := f.signers[kid]
	tok := jwt.NewWithClaims(k.method, claims)
	tok.Header["kid"] = kid
	if mutate != nil {
		mutate(claims, tok.Header)
	}
	s, err := tok.SignedString(k.priv)
	if err != nil {
		f.t.Fatal(err)
	}
	return s
}

func (f *fixtureIssuer) next(prefix string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.seq++
	return fmt.Sprintf("%s-%d-%s", prefix, f.seq, b64([]byte(prefix)))
}

// authorize plays the user signing in at the issuer: it reads the
// authorization URL and returns the redirect the browser would follow.
func (f *fixtureIssuer) authorize(authURL, sub string) string {
	f.t.Helper()
	u, err := url.Parse(authURL)
	if err != nil {
		f.t.Fatal(err)
	}
	q := u.Query()
	if q.Get("code_challenge_method") != "S256" || q.Get("response_type") != "code" || q.Get("client_id") != fixtureClientID {
		f.t.Fatalf("authorization request is not code+PKCE S256 for the client: %v", q)
	}
	code := f.next("code")
	f.mu.Lock()
	f.codes[code] = fixtureGrant{challenge: q.Get("code_challenge"), nonce: q.Get("nonce"), redirect: q.Get("redirect_uri"), sub: sub}
	f.mu.Unlock()
	return q.Get("redirect_uri") + "?" + url.Values{"code": {code}, "state": {q.Get("state")}}.Encode()
}

func oauthError(w http.ResponseWriter, status int, code string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": code, "error_description": "fixture refused: " + code})
}

func (f *fixtureIssuer) token(w http.ResponseWriter, r *http.Request) {
	if err := r.ParseForm(); err != nil {
		oauthError(w, 400, "invalid_request")
		return
	}
	if f.secret != "" {
		id, sec, ok := r.BasicAuth()
		if ok {
			id, _ = url.QueryUnescape(id)
			sec, _ = url.QueryUnescape(sec)
		} else {
			id, sec = r.PostForm.Get("client_id"), r.PostForm.Get("client_secret")
		}
		if id != fixtureClientID || sec != f.secret {
			oauthError(w, 401, "invalid_client")
			return
		}
	} else if r.PostForm.Get("client_id") != fixtureClientID {
		oauthError(w, 401, "invalid_client")
		return
	}
	var g fixtureGrant
	var nonce string
	switch r.PostForm.Get("grant_type") {
	case "authorization_code":
		f.mu.Lock()
		var ok bool
		g, ok = f.codes[r.PostForm.Get("code")]
		delete(f.codes, r.PostForm.Get("code"))
		f.mu.Unlock()
		if !ok || g.redirect != r.PostForm.Get("redirect_uri") || codeChallenge(r.PostForm.Get("code_verifier")) != g.challenge {
			oauthError(w, 400, "invalid_grant")
			return
		}
		nonce = g.nonce
	case "refresh_token":
		f.mu.Lock()
		var ok bool
		g, ok = f.refresh[r.PostForm.Get("refresh_token")]
		f.mu.Unlock()
		if !ok {
			oauthError(w, 400, "invalid_grant")
			return
		}
	default:
		oauthError(w, 400, "unsupported_grant_type")
		return
	}
	rt := f.next("refresh")
	f.mu.Lock()
	f.refresh[rt] = g
	f.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"access_token": "access-" + g.sub + "-" + f.next("at"), "token_type": "Bearer", "expires_in": 300,
		"refresh_token": rt, "id_token": f.idToken(g.sub, nonce),
	})
}

func (f *fixtureIssuer) userinfo(w http.ResponseWriter, r *http.Request) {
	at := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !strings.HasPrefix(at, "access-") {
		w.WriteHeader(401)
		return
	}
	sub := strings.SplitN(strings.TrimPrefix(at, "access-"), "-at-", 2)[0]
	if f.userSub != "" {
		sub = f.userSub
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"sub": sub, "email": sub + "@example.test"})
}

// mapSecrets is a SecretSource over a map.
type mapSecrets map[string]string

func (m mapSecrets) GetString(_ context.Context, key string) (string, error) {
	v, ok := m[key]
	if !ok {
		return "", fmt.Errorf("key %s not found", key)
	}
	return v, nil
}

// failures records what OnFailure was handed.
type failures struct {
	mu   sync.Mutex
	list []*Error
}

func (r *failures) hook(_ context.Context, e *Error) {
	r.mu.Lock()
	r.list = append(r.list, e)
	r.mu.Unlock()
}

func (r *failures) reasons() []Reason {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]Reason, 0, len(r.list))
	for _, e := range r.list {
		out = append(out, e.Reason)
	}
	return out
}

// client makes a confidential client of the fixture, with its failures.
func (f *fixtureIssuer) client(mod func(*Config)) (*Client, *failures) {
	f.t.Helper()
	rec := &failures{}
	cfg := Config{
		Issuer: f.srv.URL, ClientID: fixtureClientID,
		Secrets: mapSecrets{"OIDC_SECRET": f.secret}, ClientSecretKey: "OIDC_SECRET",
		RedirectURL: "https://app.example.test/callback", Scopes: []string{"email"},
		AllowedAlgorithms: []string{"RS256", "PS256", "ES256", "EdDSA"},
		HTTPClient:        f.srv.Client(), OnFailure: rec.hook, Now: f.clock,
	}
	if mod != nil {
		mod(&cfg)
	}
	c, err := New(cfg)
	if err != nil {
		f.t.Fatal(err)
	}
	return c, rec
}

// signIn runs a web sign-in for sub and returns the tokens.
func (f *fixtureIssuer) signIn(c *Client, sub string) *Tokens {
	f.t.Helper()
	ctx := context.Background()
	ar, err := c.NewAuthRequest(ctx)
	if err != nil {
		f.t.Fatal(err)
	}
	back, _ := url.Parse(f.authorize(ar.URL, sub))
	tok, err := c.HandleCallback(ctx, back.Query(), ar)
	if err != nil {
		f.t.Fatal(err)
	}
	return tok
}
