// Package oidc is an OpenID Connect relying party: the authorization code
// flow with PKCE (S256), for a web application and for a native one that
// signs in through the system browser and a loopback redirect (RFC 8252).
//
// One Client serves one issuer. It finds the issuer's endpoints by discovery
// (the issuer named there must match the configured one exactly), keeps the
// issuer's signing keys (JWKS) and fetches them again when a token names a key
// it does not hold, so a key rotation needs no restart. ID tokens are checked
// for their algorithm (only the asymmetric ones configured: RS*, PS*, ES*,
// EdDSA; never none or HS*), signature, iss, aud and azp, exp, iat, nbf and
// nonce.
//
// The client holds no per-sign-in state: NewAuthRequest returns the state,
// nonce and PKCE verifier, and the caller keeps them (a signed cookie, its
// session store) until the callback.
//
// Every refusal is an *Error naming its Stage and Reason, and is also handed
// to Config.OnFailure, so an application can raise its own warning. Neither
// carries a token, an authorization code, a verifier or the client secret.
package oidc

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"
)

// SecretSource gives a secret by its key. vault.DXHashicorpVault satisfies
// it, so the client secret can stay in the vault and is read at each use.
type SecretSource interface {
	GetString(ctx context.Context, key string) (string, error)
}

// Config configures a Client for one issuer.
type Config struct {
	// Name labels this issuer in failures (the issuer URL when empty).
	Name string
	// Issuer is the issuer identifier, an https URL, exactly as the issuer's
	// discovery document names it (a trailing slash counts).
	Issuer string
	// ClientID is this application's client id at the issuer.
	ClientID string
	// Secrets and ClientSecretKey name the client secret, read at each token
	// request. Leave both empty for a public client (a native app), which
	// authenticates by PKCE alone.
	Secrets         SecretSource
	ClientSecretKey string
	// RedirectURL is where the issuer sends the browser back. A native
	// sign-in (SignInNative) uses its own loopback address instead.
	RedirectURL string
	// Scopes asked for; "openid" is added when missing.
	Scopes []string
	// AllowedAlgorithms the ID token may be signed with. Default RS256.
	// Only RS256/384/512, PS256/384/512, ES256/384/512 and EdDSA are taken;
	// none and HS* are refused by New.
	AllowedAlgorithms []string
	// HTTPClient for discovery, JWKS, token and userinfo calls. Default: a
	// client with a 15 second timeout.
	HTTPClient *http.Client
	// ClockSkew allowed on exp, nbf and iat. Default one minute.
	ClockSkew time.Duration
	// JWKSRefreshInterval is the least time between two fetches of the keys
	// caused by an unknown key id, so tokens naming made-up key ids cannot
	// make the client hammer the issuer. Default 30 seconds; 0 keeps the
	// default, a negative value turns the limit off.
	JWKSRefreshInterval time.Duration
	// OnFailure is called with every refusal and failure, after it happens
	// and before it is returned. It must not block for long.
	OnFailure func(ctx context.Context, f *Error)
	// Now is the clock; time.Now when nil.
	Now func() time.Time
}

// Client is a relying party for one issuer. It is safe for concurrent use.
type Client struct {
	cfg        Config
	httpClient *http.Client
	algs       map[string]bool

	discoveryMu sync.Mutex
	discovery   *Discovery

	keys keySet
}

var supportedAlgorithms = map[string]bool{
	"RS256": true, "RS384": true, "RS512": true,
	"PS256": true, "PS384": true, "PS512": true,
	"ES256": true, "ES384": true, "ES512": true,
	"EdDSA": true,
}

// New checks cfg and makes a Client. It does not reach the issuer; discovery
// happens on first use, or when Discover is called.
func New(cfg Config) (*Client, error) {
	label := cfg.Name
	if label == "" {
		label = cfg.Issuer
	}
	bad := func(format string, args ...any) error {
		return &Error{Stage: StageConfig, Issuer: label, Reason: ReasonConfigInvalid, Err: fmt.Errorf(format, args...)}
	}
	if err := requireHTTPS(cfg.Issuer); err != nil {
		return nil, bad("issuer %q: %v", cfg.Issuer, err)
	}
	if cfg.ClientID == "" {
		return nil, bad("ClientID is empty")
	}
	if (cfg.Secrets == nil) != (cfg.ClientSecretKey == "") {
		return nil, bad("Secrets and ClientSecretKey are set together or not at all")
	}
	algs := map[string]bool{}
	if len(cfg.AllowedAlgorithms) == 0 {
		algs["RS256"] = true
	}
	for _, a := range cfg.AllowedAlgorithms {
		if !supportedAlgorithms[a] {
			return nil, bad("algorithm %q is not allowed (only RS*, PS*, ES* and EdDSA; never none or HS*)", a)
		}
		algs[a] = true
	}
	if cfg.ClockSkew == 0 {
		cfg.ClockSkew = time.Minute
	}
	if cfg.JWKSRefreshInterval == 0 {
		cfg.JWKSRefreshInterval = 30 * time.Second
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	cfg.Name = label
	if !containsString(cfg.Scopes, "openid") {
		cfg.Scopes = append([]string{"openid"}, cfg.Scopes...)
	}
	hc := cfg.HTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: 15 * time.Second}
	}
	return &Client{cfg: cfg, httpClient: hc, algs: algs}, nil
}

// Issuer returns the configured issuer identifier.
func (c *Client) Issuer() string { return c.cfg.Issuer }

// Stage names the step of the flow a failure happened in.
type Stage string

const (
	StageConfig    Stage = "config"
	StageDiscovery Stage = "discovery"
	StageJWKS      Stage = "jwks"
	StageAuthorize Stage = "authorize"
	StageCallback  Stage = "callback"
	StageExchange  Stage = "token_exchange"
	StageIDToken   Stage = "id_token"
	StageUserInfo  Stage = "userinfo"
	StageRefresh   Stage = "refresh"
	StageNative    Stage = "native"
)

// Reason classifies a failure, so an application can tell a refusal that
// points at an attack (a wrong state, a forged token) from an outage.
type Reason string

const (
	ReasonConfigInvalid       Reason = "CONFIG_INVALID"
	ReasonHTTPFailed          Reason = "HTTP_FAILED"           // the call did not complete (network, TLS, timeout)
	ReasonHTTPStatus          Reason = "HTTP_STATUS"           // the issuer answered with a non-2xx status
	ReasonResponseInvalid     Reason = "RESPONSE_INVALID"      // the answer could not be read or lacks a member
	ReasonIssuerMismatch      Reason = "ISSUER_MISMATCH"       // discovery named another issuer
	ReasonInsecureURL         Reason = "INSECURE_URL"          // an endpoint that is not https
	ReasonPKCEUnsupported     Reason = "PKCE_S256_UNSUPPORTED" // the issuer lists PKCE methods without S256
	ReasonSecretUnavailable   Reason = "CLIENT_SECRET_UNAVAILABLE"
	ReasonStateMismatch       Reason = "STATE_MISMATCH"
	ReasonAuthorizationDenied Reason = "AUTHORIZATION_ERROR" // the callback carried an error parameter
	ReasonCodeMissing         Reason = "CODE_MISSING"
	ReasonExchangeRefused     Reason = "EXCHANGE_REFUSED" // the token endpoint refused the code (or verifier)
	ReasonIDTokenMissing      Reason = "ID_TOKEN_MISSING"
	ReasonTokenMalformed      Reason = "TOKEN_MALFORMED"
	ReasonAlgNotAllowed       Reason = "ALG_NOT_ALLOWED"
	ReasonUnknownKeyID        Reason = "UNKNOWN_KEY_ID"
	ReasonKeyTypeMismatch     Reason = "KEY_TYPE_MISMATCH"
	ReasonSignatureInvalid    Reason = "SIGNATURE_INVALID"
	ReasonIssuerInvalid       Reason = "ISSUER_INVALID"
	ReasonAudienceInvalid     Reason = "AUDIENCE_INVALID"
	ReasonAuthorizedParty     Reason = "AZP_INVALID"
	ReasonExpired             Reason = "TOKEN_EXPIRED"
	ReasonNotYetValid         Reason = "TOKEN_NOT_YET_VALID"
	ReasonIssuedAtInvalid     Reason = "IAT_INVALID"
	ReasonClaimMissing        Reason = "CLAIM_MISSING"
	ReasonNonceMismatch       Reason = "NONCE_MISMATCH"
	ReasonSubjectMismatch     Reason = "SUBJECT_MISMATCH"
	ReasonBrowserFailed       Reason = "BROWSER_OPEN_FAILED"
	ReasonTimeout             Reason = "TIMEOUT"
	ReasonListenFailed        Reason = "LISTEN_FAILED"
)

// Error is every failure the client returns and hands to OnFailure. Its
// text never holds a token, a code, a verifier or a secret.
type Error struct {
	Stage      Stage
	Issuer     string // Config.Name, or the issuer URL
	Reason     Reason
	HTTPStatus int    // the issuer's status, when it answered one
	Endpoint   string // the URL called, when there was one (no query)
	Err        error  // the cause
}

func (e *Error) Error() string {
	var b strings.Builder
	fmt.Fprintf(&b, "oidc %s at %s: %s", e.Stage, e.Issuer, e.Reason)
	if e.HTTPStatus != 0 {
		fmt.Fprintf(&b, " (HTTP %d", e.HTTPStatus)
		if e.Endpoint != "" {
			fmt.Fprintf(&b, " from %s", e.Endpoint)
		}
		b.WriteString(")")
	} else if e.Endpoint != "" {
		fmt.Fprintf(&b, " (%s)", e.Endpoint)
	}
	if e.Err != nil {
		b.WriteString(": ")
		b.WriteString(e.Err.Error())
	}
	return b.String()
}

func (e *Error) Unwrap() error { return e.Err }

// ReasonOf returns the Reason of err when it is (or wraps) an *Error.
func ReasonOf(err error) Reason {
	var e *Error
	if errors.As(err, &e) {
		return e.Reason
	}
	return ""
}

// fail builds an *Error, reports it and returns it.
func (c *Client) fail(ctx context.Context, stage Stage, reason Reason, cause error) *Error {
	return c.report(ctx, &Error{Stage: stage, Issuer: c.cfg.Name, Reason: reason, Err: cause})
}

// report hands e to OnFailure and returns it. A step that gets an *Error
// from a lower step returns it as it is, so each failure is reported once.
func (c *Client) report(ctx context.Context, e *Error) *Error {
	if c.cfg.OnFailure != nil {
		c.cfg.OnFailure(ctx, e)
	}
	return e
}

func containsString(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}
