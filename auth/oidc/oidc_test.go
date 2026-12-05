package oidc

import (
	"context"
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

func mustReason(t *testing.T, err error, want Reason) {
	t.Helper()
	if err == nil {
		t.Fatalf("got no error, want %s", want)
	}
	if got := ReasonOf(err); got != want {
		t.Fatalf("reason %s, want %s (%v)", got, want, err)
	}
}

func TestWebSignInUserInfoAndRefresh(t *testing.T) {
	f := newFixture(t)
	c, rec := f.client(nil)
	ctx := context.Background()

	ar, err := c.NewAuthRequest(ctx, WithAuthParam("prompt", "login"), WithAuthParam("state", "forced"))
	if err != nil {
		t.Fatal(err)
	}
	q := mustQuery(t, ar.URL)
	if q.Get("state") != ar.State || q.Get("prompt") != "login" || q.Get("scope") != "openid email" ||
		q.Get("code_challenge") != codeChallenge(ar.CodeVerifier) || len(ar.CodeVerifier) != 43 {
		t.Fatalf("authorization URL: %v", q)
	}
	back, _ := url.Parse(f.authorize(ar.URL, "alice"))
	tok, err := c.HandleCallback(ctx, back.Query(), ar)
	if err != nil {
		t.Fatal(err)
	}
	if tok.IDToken.Subject != "alice" || tok.IDToken.Nonce != ar.Nonce || tok.RefreshToken == "" || tok.Expiry.IsZero() {
		t.Fatalf("tokens: %+v %+v", tok, tok.IDToken)
	}
	info, err := c.UserInfo(ctx, tok.AccessToken, tok.IDToken)
	if err != nil || info["email"] != "alice@example.test" {
		t.Fatalf("userinfo %v %v", info, err)
	}

	// Refresh: the new ID token carries no nonce, same iss/sub/aud.
	f.advance(time.Minute)
	f.mutate = func(c jwt.MapClaims, _ map[string]any) { delete(c, "nonce") }
	r1, err := c.Refresh(ctx, tok.RefreshToken, tok.IDToken)
	if err != nil || r1.IDToken == nil || r1.IDToken.Subject != "alice" || r1.RefreshToken == tok.RefreshToken {
		t.Fatalf("refresh %+v %v", r1, err)
	}
	// One that keeps the original nonce is accepted too.
	f.mutate = func(c jwt.MapClaims, _ map[string]any) { c["nonce"] = ar.Nonce }
	if _, err := c.Refresh(ctx, r1.RefreshToken, tok.IDToken); err != nil {
		t.Fatal(err)
	}
	if len(rec.reasons()) != 0 {
		t.Fatalf("hook called on success: %v", rec.reasons())
	}
}

func mustQuery(t *testing.T, raw string) url.Values {
	t.Helper()
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	return u.Query()
}

func TestNativeSignInIgnoresAStrayCallback(t *testing.T) {
	f := newFixture(t)
	f.secret = "" // a public client
	c, rec := f.client(func(cfg *Config) { cfg.Secrets, cfg.ClientSecretKey, cfg.RedirectURL = nil, "", "" })
	var strayStatus int
	tok, err := c.SignInNative(context.Background(), NativeOptions{
		Timeout: 10 * time.Second,
		OpenBrowser: func(ctx context.Context, authURL string) error {
			redirect := mustQuery(t, authURL).Get("redirect_uri")
			if !strings.HasPrefix(redirect, "http://127.0.0.1:") {
				t.Errorf("redirect_uri %q is not a loopback address", redirect)
			}
			go func() {
				// A stray local request first: wrong state, and an error it
				// must not be able to end the sign-in with.
				resp, err := http.Get(redirect + "?state=forged&error=access_denied")
				if err == nil {
					strayStatus = resp.StatusCode
					resp.Body.Close()
				}
				resp, err = http.Get(f.authorize(authURL, "bob"))
				if err == nil {
					resp.Body.Close()
				}
			}()
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if tok.IDToken.Subject != "bob" || strayStatus != http.StatusBadRequest {
		t.Fatalf("subject %q, stray status %d", tok.IDToken.Subject, strayStatus)
	}
	if got := rec.reasons(); !slices.Equal(got, []Reason{ReasonStateMismatch}) {
		t.Fatalf("hook reasons %v", got)
	}
}

func TestNativeSignInTimesOut(t *testing.T) {
	f := newFixture(t)
	c, rec := f.client(nil)
	_, err := c.SignInNative(context.Background(), NativeOptions{
		Timeout:     200 * time.Millisecond,
		OpenBrowser: func(context.Context, string) error { return nil },
	})
	mustReason(t, err, ReasonTimeout)
	if got := rec.reasons(); !slices.Equal(got, []Reason{ReasonTimeout}) {
		t.Fatalf("hook reasons %v", got)
	}
	_, err = c.SignInNative(context.Background(), NativeOptions{
		OpenBrowser: func(context.Context, string) error { return errors.New("no browser") },
	})
	mustReason(t, err, ReasonBrowserFailed)
}

func TestDefaultBrowserOpenerRefusesNonHTTPS(t *testing.T) {
	for _, u := range []string{"http://example.test/", "file:///etc/passwd", "javascript:alert(1)", "https:///nohost"} {
		if err := DefaultBrowserOpener(context.Background(), u); err == nil {
			t.Errorf("%s was accepted", u)
		}
	}
}

func TestKeyRotation(t *testing.T) {
	f := newFixture(t)
	c, _ := f.client(func(cfg *Config) { cfg.JWKSRefreshInterval = -1 })
	f.signIn(c, "alice")
	f.addKey("rsa-2", "RS256")
	f.signKid = "rsa-2"
	if tok := f.signIn(c, "alice"); tok.IDToken.Subject != "alice" {
		t.Fatal("not signed in after rotation")
	}
	if f.jwksFetches != 2 {
		t.Fatalf("JWKS fetched %d times, want 2 (first use, then the new kid)", f.jwksFetches)
	}
}

func TestUnknownKeyIDFetchesAtMostOncePerInterval(t *testing.T) {
	f := newFixture(t)
	c, rec := f.client(func(cfg *Config) { cfg.JWKSRefreshInterval = 30 * time.Second })
	ctx := context.Background()
	unknown := func() string {
		return f.sign("rsa-1", jwt.MapClaims{"iss": f.issuer(), "sub": "x", "aud": fixtureClientID,
			"exp": f.clock().Add(time.Minute).Unix(), "iat": f.clock().Unix()},
			func(_ jwt.MapClaims, h map[string]any) { h["kid"] = "made-up-" + f.next("kid") })
	}
	_, err := c.VerifyIDToken(ctx, unknown(), "")
	mustReason(t, err, ReasonUnknownKeyID)
	_, err = c.VerifyIDToken(ctx, unknown(), "")
	mustReason(t, err, ReasonUnknownKeyID)
	if f.jwksFetches != 1 {
		t.Fatalf("JWKS fetched %d times inside the interval, want 1", f.jwksFetches)
	}
	f.advance(31 * time.Second)
	var wg sync.WaitGroup
	for range 20 {
		tok := unknown()
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = c.VerifyIDToken(ctx, tok, "")
		}()
	}
	wg.Wait()
	if f.jwksFetches != 2 {
		t.Fatalf("JWKS fetched %d times after a flood of unknown kids, want 2", f.jwksFetches)
	}
	for _, r := range rec.reasons() {
		if r != ReasonUnknownKeyID {
			t.Fatalf("hook reason %s, want only %s", r, ReasonUnknownKeyID)
		}
	}
	if len(rec.reasons()) != 22 {
		t.Fatalf("hook called %d times, want 22", len(rec.reasons()))
	}
}

func TestIDTokenRefusals(t *testing.T) {
	f := newFixture(t)
	f.addKey("ec-1", "ES256")
	f.addKey("ed-1", "EdDSA")
	f.addKey("ps-1", "PS256")
	c, rec := f.client(nil)
	ctx := context.Background()
	now := f.clock()
	base := func() jwt.MapClaims {
		return jwt.MapClaims{"iss": f.issuer(), "sub": "alice", "aud": fixtureClientID, "nonce": "n-1",
			"exp": now.Add(5 * time.Minute).Unix(), "iat": now.Unix()}
	}
	rsaPriv := f.signers["rsa-1"].priv.(*rsa.PrivateKey)
	pubDER, _ := x509.MarshalPKIXPublicKey(&rsaPriv.PublicKey)
	pubPEM := pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: pubDER})
	signed := func(kid string, mut func(jwt.MapClaims, map[string]any)) string {
		cl := base()
		return f.sign(kid, cl, mut)
	}

	for _, kid := range []string{"rsa-1", "ec-1", "ed-1", "ps-1"} {
		if _, err := c.VerifyIDToken(ctx, signed(kid, nil), "n-1"); err != nil {
			t.Fatalf("%s: %v", kid, err)
		}
	}

	hsWithPublicKey := func() string {
		tok := jwt.NewWithClaims(jwt.SigningMethodHS256, base())
		tok.Header["kid"] = "rsa-1"
		s, _ := tok.SignedString(pubPEM)
		return s
	}()
	none := func() string {
		tok := jwt.NewWithClaims(jwt.SigningMethodNone, base())
		s, _ := tok.SignedString(jwt.UnsafeAllowNoneSignatureType)
		return s
	}()
	cases := []struct {
		name  string
		raw   string
		nonce string
		want  Reason
	}{
		{"wrong issuer", signed("rsa-1", func(c jwt.MapClaims, _ map[string]any) { c["iss"] = "https://evil.example.test" }), "n-1", ReasonIssuerInvalid},
		{"wrong audience", signed("rsa-1", func(c jwt.MapClaims, _ map[string]any) { c["aud"] = "other-client" }), "n-1", ReasonAudienceInvalid},
		{"several audiences, no azp", signed("rsa-1", func(c jwt.MapClaims, _ map[string]any) { c["aud"] = []string{fixtureClientID, "other"} }), "n-1", ReasonAuthorizedParty},
		{"azp of another client", signed("rsa-1", func(c jwt.MapClaims, _ map[string]any) { c["azp"] = "other" }), "n-1", ReasonAuthorizedParty},
		{"expired", signed("rsa-1", func(c jwt.MapClaims, _ map[string]any) { c["exp"] = now.Add(-2 * time.Minute).Unix() }), "n-1", ReasonExpired},
		{"no exp", signed("rsa-1", func(c jwt.MapClaims, _ map[string]any) { delete(c, "exp") }), "n-1", ReasonClaimMissing},
		{"no iat", signed("rsa-1", func(c jwt.MapClaims, _ map[string]any) { delete(c, "iat") }), "n-1", ReasonClaimMissing},
		{"iat in the future", signed("rsa-1", func(c jwt.MapClaims, _ map[string]any) { c["iat"] = now.Add(5 * time.Minute).Unix() }), "n-1", ReasonIssuedAtInvalid},
		{"nbf in the future", signed("rsa-1", func(c jwt.MapClaims, _ map[string]any) { c["nbf"] = now.Add(5 * time.Minute).Unix() }), "n-1", ReasonNotYetValid},
		{"no sub", signed("rsa-1", func(c jwt.MapClaims, _ map[string]any) { delete(c, "sub") }), "n-1", ReasonClaimMissing},
		{"nonce mismatch", signed("rsa-1", nil), "n-2", ReasonNonceMismatch},
		{"nonce missing", signed("rsa-1", func(c jwt.MapClaims, _ map[string]any) { delete(c, "nonce") }), "n-1", ReasonNonceMismatch},
		{"nonce not expected", signed("rsa-1", nil), "", ReasonNonceMismatch},
		{"alg none", none, "n-1", ReasonAlgNotAllowed},
		{"HS256 signed with the public key", hsWithPublicKey, "n-1", ReasonAlgNotAllowed},
		{"RS256 token naming the EC key", signed("rsa-1", func(_ jwt.MapClaims, h map[string]any) { h["kid"] = "ec-1" }), "n-1", ReasonKeyTypeMismatch},
		{"RS256 header naming the EC key", signed("ec-1", func(_ jwt.MapClaims, h map[string]any) { h["kid"] = "rsa-1" }), "n-1", ReasonKeyTypeMismatch},
		{"signature of another key", signed("rsa-1", func(_ jwt.MapClaims, h map[string]any) { h["kid"] = "ps-1" }), "n-1", ReasonSignatureInvalid},
		{"not a JWT", "abc.def", "n-1", ReasonTokenMalformed},
	}
	for _, tc := range cases {
		before := len(rec.reasons())
		_, err := c.VerifyIDToken(ctx, tc.raw, tc.nonce)
		if err == nil || ReasonOf(err) != tc.want {
			t.Errorf("%s: reason %s, want %s (%v)", tc.name, ReasonOf(err), tc.want, err)
			continue
		}
		if got := rec.reasons(); len(got) != before+1 || got[before] != tc.want {
			t.Errorf("%s: hook got %v after %d", tc.name, got, before)
		}
	}
}

func TestConfigRefusesSymmetricAndNone(t *testing.T) {
	for _, alg := range []string{"HS256", "none", "HS512"} {
		_, err := New(Config{Issuer: "https://issuer.example.test", ClientID: "c", AllowedAlgorithms: []string{alg}})
		mustReason(t, err, ReasonConfigInvalid)
	}
	_, err := New(Config{Issuer: "http://issuer.example.test", ClientID: "c"})
	mustReason(t, err, ReasonConfigInvalid)
}

func TestDiscoveryRefusals(t *testing.T) {
	f := newFixture(t)
	f.issuerName = f.srv.URL + "/"
	c, rec := f.client(nil)
	_, err := c.NewAuthRequest(context.Background())
	mustReason(t, err, ReasonIssuerMismatch)
	f.issuerName = ""
	f.jwksURI = "http://plain.example.test/jwks"
	_, err = c.NewAuthRequest(context.Background())
	mustReason(t, err, ReasonInsecureURL)
	if got := rec.reasons(); !slices.Equal(got, []Reason{ReasonIssuerMismatch, ReasonInsecureURL}) {
		t.Fatalf("hook reasons %v", got)
	}
}

func TestCallbackChecksStateBeforeError(t *testing.T) {
	f := newFixture(t)
	c, rec := f.client(nil)
	ctx := context.Background()
	ar, _ := c.NewAuthRequest(ctx)
	_, err := c.HandleCallback(ctx, url.Values{"state": {"forged"}, "error": {"access_denied"}}, ar)
	mustReason(t, err, ReasonStateMismatch)
	_, err = c.HandleCallback(ctx, url.Values{"state": {ar.State}, "error": {"access_denied"}}, ar)
	mustReason(t, err, ReasonAuthorizationDenied)
	_, err = c.HandleCallback(ctx, url.Values{"state": {ar.State}}, ar)
	mustReason(t, err, ReasonCodeMissing)
	if got := rec.reasons(); !slices.Equal(got, []Reason{ReasonStateMismatch, ReasonAuthorizationDenied, ReasonCodeMissing}) {
		t.Fatalf("hook reasons %v", got)
	}
}

func TestPKCEWrongVerifierIsRefused(t *testing.T) {
	f := newFixture(t)
	c, rec := f.client(nil)
	ctx := context.Background()
	ar, _ := c.NewAuthRequest(ctx)
	back := mustQuery(t, f.authorize(ar.URL, "alice"))
	other, _ := c.NewAuthRequest(ctx)
	_, err := c.Exchange(ctx, back.Get("code"), other.CodeVerifier, ar.RedirectURL, ar.Nonce)
	mustReason(t, err, ReasonExchangeRefused)
	var e *Error
	if !errors.As(err, &e) || e.HTTPStatus != 400 || !strings.Contains(e.Error(), "invalid_grant") {
		t.Fatalf("error %v", err)
	}
	if got := rec.reasons(); !slices.Equal(got, []Reason{ReasonExchangeRefused}) {
		t.Fatalf("hook reasons %v", got)
	}
}

func TestClientSecretPostAndMissingSecret(t *testing.T) {
	f := newFixture(t)
	f.authMethods = []string{"client_secret_post"}
	c, _ := f.client(nil)
	f.signIn(c, "alice") // the fixture checks the secret in the form

	c2, _ := f.client(func(cfg *Config) { cfg.Secrets = mapSecrets{} })
	ar, _ := c2.NewAuthRequest(context.Background())
	_, err := c2.HandleCallback(context.Background(), mustQuery(t, f.authorize(ar.URL, "alice")), ar)
	mustReason(t, err, ReasonSecretUnavailable)
}

func TestUserInfoSubjectMismatch(t *testing.T) {
	f := newFixture(t)
	c, rec := f.client(nil)
	tok := f.signIn(c, "alice")
	f.userSub = "mallory"
	_, err := c.UserInfo(context.Background(), tok.AccessToken, tok.IDToken)
	mustReason(t, err, ReasonSubjectMismatch)
	if got := rec.reasons(); !slices.Equal(got, []Reason{ReasonSubjectMismatch}) {
		t.Fatalf("hook reasons %v", got)
	}
}

func TestRefreshRefusals(t *testing.T) {
	f := newFixture(t)
	c, _ := f.client(nil)
	ctx := context.Background()
	tok := f.signIn(c, "alice")
	f.mutate = func(c jwt.MapClaims, _ map[string]any) { c["sub"] = "mallory"; delete(c, "nonce") }
	_, err := c.Refresh(ctx, tok.RefreshToken, tok.IDToken)
	mustReason(t, err, ReasonSubjectMismatch)
	f.mutate = func(c jwt.MapClaims, _ map[string]any) { c["nonce"] = "another" }
	_, err = c.Refresh(ctx, tok.RefreshToken, tok.IDToken)
	mustReason(t, err, ReasonNonceMismatch)
	_, err = c.Refresh(ctx, "unknown-refresh-token", tok.IDToken)
	mustReason(t, err, ReasonExchangeRefused)
	_, err = c.Refresh(ctx, tok.RefreshToken, nil)
	mustReason(t, err, ReasonSubjectMismatch)
}

// TestFailuresCarryNoSecrets drives failures at every stage that handles a
// secret and checks that neither the returned errors nor the hook payloads
// hold the code, the verifier, the client secret or any token.
func TestFailuresCarryNoSecrets(t *testing.T) {
	f := newFixture(t)
	c, rec := f.client(nil)
	ctx := context.Background()
	var errs []error
	var secrets []string

	ar, _ := c.NewAuthRequest(ctx)
	back := mustQuery(t, f.authorize(ar.URL, "alice"))
	secrets = append(secrets, back.Get("code"), ar.CodeVerifier, ar.State, ar.Nonce, f.secret)
	_, err := c.Exchange(ctx, back.Get("code"), "wrong-"+ar.CodeVerifier, ar.RedirectURL, ar.Nonce)
	errs = append(errs, err)
	_, err = c.HandleCallback(ctx, url.Values{"state": {ar.State + "x"}, "code": {back.Get("code")}}, ar)
	errs = append(errs, err)

	tok := f.signIn(c, "alice")
	secrets = append(secrets, tok.AccessToken, tok.RefreshToken, tok.IDToken.Raw)
	_, err = c.VerifyIDToken(ctx, tok.IDToken.Raw, "other-nonce")
	errs = append(errs, err)
	f.userSub = "mallory"
	_, err = c.UserInfo(ctx, tok.AccessToken, tok.IDToken)
	errs = append(errs, err)
	f.mutate = func(c jwt.MapClaims, _ map[string]any) { c["sub"] = "mallory" }
	_, err = c.Refresh(ctx, tok.RefreshToken, tok.IDToken)
	errs = append(errs, err)
	bad, _ := f.client(func(cfg *Config) { cfg.Secrets = mapSecrets{"OIDC_SECRET": "wrong-" + f.secret} })
	_, err = bad.Refresh(ctx, tok.RefreshToken, tok.IDToken)
	errs = append(errs, err)

	var texts []string
	for _, e := range errs {
		if e == nil {
			t.Fatal("a failure path did not fail")
		}
		texts = append(texts, e.Error())
	}
	for _, e := range rec.list {
		texts = append(texts, e.Error())
	}
	if len(rec.list) < len(errs)-1 {
		t.Fatalf("hook saw %d failures for %d errors", len(rec.list), len(errs))
	}
	for _, text := range texts {
		for _, s := range secrets {
			if s != "" && strings.Contains(text, s) {
				t.Fatalf("failure text holds a secret: %q", text)
			}
		}
	}
}
