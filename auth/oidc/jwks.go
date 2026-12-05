package oidc

import (
	"context"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"net/http"
	"sync"
	"time"
)

// jwk is one key of a JWK Set (RFC 7517) as the issuer sends it.
type jwk struct {
	Kty string `json:"kty"`
	Kid string `json:"kid"`
	Use string `json:"use"`
	Alg string `json:"alg"`
	N   string `json:"n"`
	E   string `json:"e"`
	Crv string `json:"crv"`
	X   string `json:"x"`
	Y   string `json:"y"`
}

// publicKey is a parsed signing key.
type publicKey struct {
	kid string
	alg string // the key's own alg, when the set names one
	key any    // *rsa.PublicKey, *ecdsa.PublicKey or ed25519.PublicKey
}

// keySet holds the issuer's keys. Readers take the lock shortly; a fetch is
// serialised by fetchMu so concurrent unknown-kid tokens cause one fetch.
type keySet struct {
	mu        sync.RWMutex
	keys      []publicKey
	fetchedAt time.Time
	fetches   int // how many fetches were made, for tests and diagnostics

	fetchMu sync.Mutex
}

func (s *keySet) snapshot() ([]publicKey, time.Time) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.keys, s.fetchedAt
}

// keysFor returns the keys that may verify a token signed with alg and
// naming kid. When none is held it fetches the set again, at most once per
// JWKSRefreshInterval (the first fetch is never limited).
func (c *Client) keysFor(ctx context.Context, alg, kid string) ([]any, error) {
	keys, fetchedAt := c.keys.snapshot()
	if fetchedAt.IsZero() {
		if err := c.refreshKeys(ctx, fetchedAt); err != nil {
			return nil, err
		}
		keys, fetchedAt = c.keys.snapshot()
	}
	found, typeErr := matchKeys(keys, alg, kid)
	if len(found) > 0 {
		return found, nil
	}
	if typeErr != nil {
		// The key id is known but its type cannot verify alg: a fetch
		// would not change that.
		return nil, c.fail(ctx, StageIDToken, ReasonKeyTypeMismatch, typeErr)
	}
	limit := c.cfg.JWKSRefreshInterval
	if limit < 0 || c.cfg.Now().Sub(fetchedAt) >= limit {
		if err := c.refreshKeys(ctx, fetchedAt); err != nil {
			return nil, err
		}
		keys, _ = c.keys.snapshot()
		found, typeErr = matchKeys(keys, alg, kid)
		if len(found) > 0 {
			return found, nil
		}
		if typeErr != nil {
			return nil, c.fail(ctx, StageIDToken, ReasonKeyTypeMismatch, typeErr)
		}
		return nil, c.fail(ctx, StageIDToken, ReasonUnknownKeyID,
			fmt.Errorf("no %s key with kid %q in the issuer's key set, fetched again just now", alg, kid))
	}
	return nil, c.fail(ctx, StageIDToken, ReasonUnknownKeyID,
		fmt.Errorf("no %s key with kid %q in the issuer's key set; not fetched again, the last fetch was %s ago (limit %s)",
			alg, kid, c.cfg.Now().Sub(fetchedAt).Round(time.Millisecond), limit))
}

// refreshKeys fetches the key set unless another caller did since seen.
func (c *Client) refreshKeys(ctx context.Context, seen time.Time) error {
	c.keys.fetchMu.Lock()
	defer c.keys.fetchMu.Unlock()
	if _, at := c.keys.snapshot(); !at.Equal(seen) {
		return nil
	}
	d, err := c.Discover(ctx)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, d.JWKSURI, nil)
	if err != nil {
		return c.fail(ctx, StageJWKS, ReasonConfigInvalid, err)
	}
	req.Header.Set("Accept", "application/json")
	body, status, err := c.do(req)
	endpoint := withoutQuery(d.JWKSURI)
	if err != nil {
		return c.report(ctx, &Error{Stage: StageJWKS, Issuer: c.cfg.Name, Reason: ReasonHTTPFailed, Endpoint: endpoint, Err: err})
	}
	if status != http.StatusOK {
		return c.report(ctx, &Error{Stage: StageJWKS, Issuer: c.cfg.Name, Reason: ReasonHTTPStatus, HTTPStatus: status, Endpoint: endpoint,
			Err: fmt.Errorf("key set answered HTTP %d", status)})
	}
	var set struct {
		Keys []jwk `json:"keys"`
	}
	if err := json.Unmarshal(body, &set); err != nil {
		return c.report(ctx, &Error{Stage: StageJWKS, Issuer: c.cfg.Name, Reason: ReasonResponseInvalid, Endpoint: endpoint,
			Err: fmt.Errorf("key set is not JSON (%d bytes): %v", len(body), err)})
	}
	keys := make([]publicKey, 0, len(set.Keys))
	for _, k := range set.Keys {
		if k.Use != "" && k.Use != "sig" {
			continue
		}
		pk, err := parseJWK(k)
		if err != nil {
			// A key of a kind this client does not use is skipped, not fatal:
			// the set may carry encryption keys or newer key types.
			continue
		}
		keys = append(keys, pk)
	}
	c.keys.mu.Lock()
	c.keys.keys = keys
	c.keys.fetchedAt = c.cfg.Now()
	if c.keys.fetchedAt.Equal(seen) {
		// A frozen test clock: make sure the next caller sees a change.
		c.keys.fetchedAt = c.keys.fetchedAt.Add(time.Nanosecond)
	}
	c.keys.fetches++
	c.keys.mu.Unlock()
	return nil
}

// matchKeys returns the keys that can verify alg for kid. A kid that names a
// key of the wrong type gives an error instead.
func matchKeys(keys []publicKey, alg, kid string) ([]any, error) {
	var found []any
	var typeErr error
	for _, k := range keys {
		if kid != "" && k.kid != kid {
			continue
		}
		if k.alg != "" && k.alg != alg {
			if kid != "" {
				typeErr = fmt.Errorf("key %q is for %s, the token is signed with %s", kid, k.alg, alg)
			}
			continue
		}
		if err := keyFitsAlg(k.key, alg); err != nil {
			if kid != "" {
				typeErr = fmt.Errorf("key %q: %v", kid, err)
			}
			continue
		}
		found = append(found, k.key)
	}
	return found, typeErr
}

// keyFitsAlg checks the key's type, and for EC its curve, against alg.
func keyFitsAlg(key any, alg string) error {
	switch alg {
	case "RS256", "RS384", "RS512", "PS256", "PS384", "PS512":
		if _, ok := key.(*rsa.PublicKey); !ok {
			return fmt.Errorf("%s needs an RSA key, got %T", alg, key)
		}
	case "ES256", "ES384", "ES512":
		k, ok := key.(*ecdsa.PublicKey)
		if !ok {
			return fmt.Errorf("%s needs an EC key, got %T", alg, key)
		}
		want := map[string]elliptic.Curve{"ES256": elliptic.P256(), "ES384": elliptic.P384(), "ES512": elliptic.P521()}[alg]
		if k.Curve != want {
			return fmt.Errorf("%s needs curve %s, the key is on %s", alg, want.Params().Name, k.Curve.Params().Name)
		}
	case "EdDSA":
		if _, ok := key.(ed25519.PublicKey); !ok {
			return fmt.Errorf("EdDSA needs an Ed25519 key, got %T", key)
		}
	default:
		return fmt.Errorf("algorithm %s is not supported", alg)
	}
	return nil
}

func parseJWK(k jwk) (publicKey, error) {
	pk := publicKey{kid: k.Kid, alg: k.Alg}
	switch k.Kty {
	case "RSA":
		n, err := b64BigInt(k.N)
		if err != nil {
			return pk, err
		}
		e, err := b64BigInt(k.E)
		if err != nil {
			return pk, err
		}
		if !e.IsInt64() || e.Int64() < 3 || e.Int64() > 1<<31-1 {
			return pk, errors.New("RSA exponent out of range")
		}
		if n.BitLen() < 2048 {
			return pk, fmt.Errorf("RSA key of %d bits is too short", n.BitLen())
		}
		pk.key = &rsa.PublicKey{N: n, E: int(e.Int64())}
	case "EC":
		var curve elliptic.Curve
		switch k.Crv {
		case "P-256":
			curve = elliptic.P256()
		case "P-384":
			curve = elliptic.P384()
		case "P-521":
			curve = elliptic.P521()
		default:
			return pk, fmt.Errorf("EC curve %q is not supported", k.Crv)
		}
		size := (curve.Params().BitSize + 7) / 8
		x, err1 := base64.RawURLEncoding.DecodeString(k.X)
		y, err2 := base64.RawURLEncoding.DecodeString(k.Y)
		if err1 != nil || err2 != nil || len(x) != size || len(y) != size {
			return pk, errors.New("EC key members are malformed")
		}
		point := append(append([]byte{4}, x...), y...)
		// ParseUncompressedPublicKey refuses a point not on the curve.
		key, err := ecdsa.ParseUncompressedPublicKey(curve, point)
		if err != nil {
			return pk, fmt.Errorf("EC key: %v", err)
		}
		pk.key = key
	case "OKP":
		if k.Crv != "Ed25519" {
			return pk, fmt.Errorf("OKP curve %q is not supported", k.Crv)
		}
		x, err := base64.RawURLEncoding.DecodeString(k.X)
		if err != nil || len(x) != ed25519.PublicKeySize {
			return pk, errors.New("Ed25519 key is malformed")
		}
		pk.key = ed25519.PublicKey(x)
	default:
		return pk, fmt.Errorf("key type %q is not supported", k.Kty)
	}
	return pk, nil
}

func b64BigInt(s string) (*big.Int, error) {
	b, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil || len(b) == 0 {
		return nil, errors.New("key member is not base64url")
	}
	return new(big.Int).SetBytes(b), nil
}
