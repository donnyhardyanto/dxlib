package oidc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
)

// maxResponseBytes caps every body read from the issuer.
const maxResponseBytes = 1 << 20

// Discovery is the part of the issuer's metadata the client uses
// (OpenID Connect Discovery 1.0, section 3).
type Discovery struct {
	Issuer                            string   `json:"issuer"`
	AuthorizationEndpoint             string   `json:"authorization_endpoint"`
	TokenEndpoint                     string   `json:"token_endpoint"`
	UserInfoEndpoint                  string   `json:"userinfo_endpoint"`
	JWKSURI                           string   `json:"jwks_uri"`
	EndSessionEndpoint                string   `json:"end_session_endpoint"`
	CodeChallengeMethodsSupported     []string `json:"code_challenge_methods_supported"`
	TokenEndpointAuthMethodsSupported []string `json:"token_endpoint_auth_methods_supported"`
	IDTokenSigningAlgValuesSupported  []string `json:"id_token_signing_alg_values_supported"`
}

// Discover fetches the issuer's discovery document, checks it and keeps it.
// A document already held is returned without a call; a failed fetch is not
// kept, so the next call tries again.
func (c *Client) Discover(ctx context.Context) (*Discovery, error) {
	c.discoveryMu.Lock()
	defer c.discoveryMu.Unlock()
	if c.discovery != nil {
		return c.discovery, nil
	}
	endpoint := strings.TrimSuffix(c.cfg.Issuer, "/") + "/.well-known/openid-configuration"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, c.fail(ctx, StageDiscovery, ReasonConfigInvalid, err)
	}
	req.Header.Set("Accept", "application/json")
	body, status, err := c.do(req)
	if err != nil {
		return nil, c.report(ctx, &Error{Stage: StageDiscovery, Issuer: c.cfg.Name, Reason: ReasonHTTPFailed, Endpoint: endpoint, Err: err})
	}
	if status != http.StatusOK {
		return nil, c.report(ctx, &Error{Stage: StageDiscovery, Issuer: c.cfg.Name, Reason: ReasonHTTPStatus, HTTPStatus: status, Endpoint: endpoint,
			Err: fmt.Errorf("discovery answered HTTP %d", status)})
	}
	var d Discovery
	if err := json.Unmarshal(body, &d); err != nil {
		return nil, c.report(ctx, &Error{Stage: StageDiscovery, Issuer: c.cfg.Name, Reason: ReasonResponseInvalid, Endpoint: endpoint,
			Err: fmt.Errorf("discovery document is not JSON (%d bytes): %v", len(body), err)})
	}
	if d.Issuer != c.cfg.Issuer {
		return nil, c.fail(ctx, StageDiscovery, ReasonIssuerMismatch,
			fmt.Errorf("discovery names issuer %q, configured %q (they must match exactly)", d.Issuer, c.cfg.Issuer))
	}
	for _, f := range []struct{ name, value string }{
		{"authorization_endpoint", d.AuthorizationEndpoint},
		{"token_endpoint", d.TokenEndpoint},
		{"jwks_uri", d.JWKSURI},
	} {
		if f.value == "" {
			return nil, c.fail(ctx, StageDiscovery, ReasonResponseInvalid, fmt.Errorf("discovery document lacks %s", f.name))
		}
		if err := requireHTTPS(f.value); err != nil {
			return nil, c.fail(ctx, StageDiscovery, ReasonInsecureURL, fmt.Errorf("%s %q: %v", f.name, f.value, err))
		}
	}
	if d.UserInfoEndpoint != "" {
		if err := requireHTTPS(d.UserInfoEndpoint); err != nil {
			return nil, c.fail(ctx, StageDiscovery, ReasonInsecureURL, fmt.Errorf("userinfo_endpoint %q: %v", d.UserInfoEndpoint, err))
		}
	}
	if len(d.CodeChallengeMethodsSupported) > 0 && !containsString(d.CodeChallengeMethodsSupported, "S256") {
		return nil, c.fail(ctx, StageDiscovery, ReasonPKCEUnsupported,
			fmt.Errorf("code_challenge_methods_supported is %v, without S256", d.CodeChallengeMethodsSupported))
	}
	c.discovery = &d
	return c.discovery, nil
}

// do sends req and reads at most maxResponseBytes of the answer.
func (c *Client) do(req *http.Request) ([]byte, int, error) {
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return nil, resp.StatusCode, fmt.Errorf("reading the answer (HTTP %d): %v", resp.StatusCode, err)
	}
	if len(body) > maxResponseBytes {
		return nil, resp.StatusCode, fmt.Errorf("answer larger than %d bytes", maxResponseBytes)
	}
	return body, resp.StatusCode, nil
}

// requireHTTPS refuses a URL that is not absolute https.
func requireHTTPS(raw string) error {
	u, err := url.Parse(raw)
	if err != nil {
		return err
	}
	if u.Scheme != "https" || u.Host == "" {
		return errors.New("must be an absolute https URL")
	}
	return nil
}

// withoutQuery is a URL for an error text: no query, no fragment, no user info.
func withoutQuery(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return "(unparsable URL)"
	}
	u.RawQuery, u.Fragment, u.User = "", "", nil
	return u.String()
}
