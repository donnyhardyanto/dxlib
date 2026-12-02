package vault

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// countingRoundTripper stands in for a process-wide http.DefaultTransport
// that is not an *http.Transport.
type countingRoundTripper struct {
	next http.RoundTripper
	hits atomic.Int32
}

func (c *countingRoundTripper) RoundTrip(r *http.Request) (*http.Response, error) {
	c.hits.Add(1)
	return c.next.RoundTrip(r)
}

func TestAppRoleIgnoresTheProcessDefaultTransport(t *testing.T) {
	orig := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = orig })

	// A wrapped DefaultTransport: NewAppRoleClient must not assume an
	// *http.Transport, and no request may pass through the wrapper.
	wrapped := &countingRoundTripper{next: orig}
	http.DefaultTransport = wrapped
	f := newFakeKV()
	c, _ := newTestClient(t, f, "sid-1")
	if err := c.Login(context.Background()); err != nil {
		t.Fatalf("login with a wrapped http.DefaultTransport: %v", err)
	}
	if _, err := c.KVWrite(context.Background(), "secret", "app/db", map[string]any{"k": "v"}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.KVRead(context.Background(), "secret", "app/db"); err != nil {
		t.Fatal(err)
	}
	if n := wrapped.hits.Load(); n != 0 {
		t.Fatalf("%d requests went through the process http.DefaultTransport", n)
	}

	// An *http.Transport with its own settings: none may reach the client.
	var proxied atomic.Int32
	http.DefaultTransport = &http.Transport{
		Proxy: func(*http.Request) (*url.URL, error) {
			proxied.Add(1)
			return nil, nil
		},
		TLSClientConfig: &tls.Config{InsecureSkipVerify: true, ServerName: "wrong.example"}, //nolint:gosec // the setting must not reach the client
	}
	c2, _ := newTestClient(t, f, "sid-2")
	tr := c2.Client().CloneConfig().HttpClient.Transport.(*http.Transport)
	if tr == http.DefaultTransport || tr.TLSClientConfig.InsecureSkipVerify || tr.TLSClientConfig.ServerName != "" {
		t.Fatal("the client's transport carries settings of the process http.DefaultTransport")
	}
	if err := c2.Login(context.Background()); err != nil {
		t.Fatal(err)
	}
	if n := proxied.Load(); n != 0 {
		t.Fatalf("the proxy function of the process http.DefaultTransport was called %d times", n)
	}
}

// envSpy records, per request, every header or TLS property the environment
// could have added.
type envSpy struct {
	next  http.Handler
	mu    sync.Mutex
	found []string
}

func (h *envSpy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h.mu.Lock()
	for _, name := range []string{"X-Vault-Namespace", "X-Env-Header", "X-Vault-Wrap-TTL", "X-Vault-MFA"} {
		if v := r.Header.Get(name); v != "" {
			h.found = append(h.found, r.Method+" "+r.URL.Path+" "+name+"="+v)
		}
	}
	if strings.HasSuffix(r.URL.Path, "/login") && r.Header.Get("X-Vault-Token") != "" {
		h.found = append(h.found, "login carried a token")
	}
	if r.TLS != nil && len(r.TLS.PeerCertificates) != 0 {
		h.found = append(h.found, r.URL.Path+" client certificate "+r.TLS.PeerCertificates[0].Subject.CommonName)
	}
	h.mu.Unlock()
	// A path that answers with a redirect: followed only while the client
	// keeps redirects on (VAULT_DISABLE_REDIRECTS ignored).
	if r.URL.Path == "/v1/secret/data/redirect-me" {
		w.Header().Set("Location", "/v1/secret/data/app/db")
		w.WriteHeader(http.StatusTemporaryRedirect)
		return
	}
	h.next.ServeHTTP(w, r)
}

func TestAppRoleWrapTTLEnvironmentWrapsNothing(t *testing.T) {
	f := newFakeKV()
	clearVaultEnv(t)
	t.Setenv("VAULT_WRAP_TTL", "5m")
	spy := &envSpy{next: f}
	srv, ca := tlsFixture(t, spy)
	files := writeCredFiles(t, "sid-1")
	c, err := NewAppRoleClient(AppRoleConfig{Address: srv.URL, CAFile: ca, RoleIDFile: files.role, SecretIDFile: files.secret, Timeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Login(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := c.KVWrite(context.Background(), "secret", "app/db", map[string]any{"k": "v"}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.KVRead(context.Background(), "secret", "app/db"); err != nil {
		t.Fatal(err)
	}
	spy.mu.Lock()
	defer spy.mu.Unlock()
	if len(spy.found) != 0 {
		t.Fatalf("VAULT_WRAP_TTL reached the server: %v", spy.found)
	}
}

// clientCertFiles writes a self-signed client certificate and its key.
func clientCertFiles(t *testing.T) (certFile, keyFile string) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "environment client"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	certFile, keyFile = filepath.Join(dir, "client.pem"), filepath.Join(dir, "client-key.pem")
	if err := os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600); err != nil {
		t.Fatal(err)
	}
	return certFile, keyFile
}

// vaultAPIEnvNames reads the names of every environment variable the Vault
// API client defines, from the source of the version this module builds with.
func vaultAPIEnvNames(t *testing.T) []string {
	out, err := exec.Command("go", "list", "-m", "-f", "{{.Dir}}", "github.com/hashicorp/vault/api").Output()
	if err != nil {
		t.Fatalf("go list -m github.com/hashicorp/vault/api: %v", err)
	}
	dir := strings.TrimSpace(string(out))
	src, err := os.ReadFile(filepath.Join(dir, "client.go"))
	if err != nil {
		t.Fatalf("read the Vault API client source: %v", err)
	}
	seen := map[string]bool{}
	for _, m := range regexp.MustCompile(`(?m)^\s*Env\w+\s*=\s*"(VAULT_\w+)"`).FindAllStringSubmatch(string(src), -1) {
		seen[m[1]] = true
	}
	if len(seen) == 0 {
		t.Fatalf("no VAULT_* constants found in %s/client.go", dir)
	}
	names := make([]string, 0, len(seen))
	for n := range seen {
		names = append(names, n)
	}
	sort.Strings(names)
	return names
}

// TestAppRoleIgnoresEveryVaultEnvironmentVariable sets every VAULT_* variable
// the Vault API client defines to a hostile, well-formed value. A variable
// added in a new API version and not given a value here fails the test, so it
// is looked at before it is trusted to be ignored.
func TestAppRoleIgnoresEveryVaultEnvironmentVariable(t *testing.T) {
	f := newFakeKV()
	spy := &envSpy{next: f}
	srv := httptest.NewUnstartedServer(spy)
	srv.TLS = &tls.Config{ClientAuth: tls.RequestClientCert, MinVersion: tls.VersionTLS12}
	srv.StartTLS()
	t.Cleanup(srv.Close)
	ca := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), 0o600); err != nil {
		t.Fatal(err)
	}

	var trapHits atomic.Int32
	trap := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		trapHits.Add(1)
		w.WriteHeader(500)
	}))
	t.Cleanup(trap.Close)
	badCA := unrelatedCAFile(t)
	badCABytes, err := os.ReadFile(badCA)
	if err != nil {
		t.Fatal(err)
	}
	clientCert, clientKey := clientCertFiles(t)

	hostile := map[string]string{
		"VAULT_ADDR":              trap.URL,
		"VAULT_AGENT_ADDR":        trap.URL,
		"VAULT_PROXY_ADDR":        trap.URL,
		"VAULT_HTTP_PROXY":        trap.URL,
		"VAULT_CACERT":            badCA,
		"VAULT_CACERT_BYTES":      string(badCABytes),
		"VAULT_CAPATH":            filepath.Dir(badCA),
		"VAULT_CLIENT_CERT":       clientCert,
		"VAULT_CLIENT_KEY":        clientKey,
		"VAULT_SKIP_VERIFY":       "true",
		"VAULT_TLS_SERVER_NAME":   "wrong.example",
		"VAULT_CLIENT_TIMEOUT":    "1ms",
		"VAULT_MAX_RETRIES":       "7",
		"VAULT_RATE_LIMIT":        "0.0001:1",
		"VAULT_SRV_LOOKUP":        "true",
		"VAULT_DISABLE_REDIRECTS": "true",
		"VAULT_TOKEN":             "ambient-token",
		"VAULT_NAMESPACE":         "env-namespace",
		"VAULT_HEADERS":           `{"X-Env-Header":"from-env"}`,
		"VAULT_WRAP_TTL":          "5m",
		"VAULT_MFA":               "env-mfa",
	}
	for _, name := range vaultAPIEnvNames(t) {
		if _, ok := hostile[name]; !ok {
			t.Errorf("the Vault API client defines %s, which this test gives no hostile value: add one, and make sure the client ignores it", name)
		}
	}
	if t.Failed() {
		return
	}
	for k, v := range hostile {
		t.Setenv(k, v)
	}

	files := writeCredFiles(t, "sid-1")
	c, err := NewAppRoleClient(AppRoleConfig{Address: srv.URL, CAFile: ca, RoleIDFile: files.role, SecretIDFile: files.secret, Timeout: 5 * time.Second})
	if err != nil {
		t.Fatalf("NewAppRoleClient with every VAULT_* variable set: %v", err)
	}
	cfg := c.Client().CloneConfig()
	// CloneConfig starts from DefaultConfig and does not copy
	// DisableRedirects, so that one is checked by a redirect below.
	if cfg.Address != srv.URL || cfg.AgentAddress != "" || cfg.MaxRetries != 2 || cfg.Timeout != 5*time.Second ||
		cfg.Limiter != nil || cfg.SRVLookup {
		t.Fatalf("client configuration taken from the environment: address %q, agent %q, retries %d, timeout %s, limiter %v, SRV %v",
			cfg.Address, cfg.AgentAddress, cfg.MaxRetries, cfg.Timeout, cfg.Limiter != nil, cfg.SRVLookup)
	}
	tc := cfg.HttpClient.Transport.(*http.Transport).TLSClientConfig
	if tc.InsecureSkipVerify || tc.ServerName != "" || len(tc.Certificates) != 0 || tc.GetClientCertificate != nil {
		t.Fatal("the transport carries TLS settings from the environment")
	}
	if c.Client().Token() != "" || c.Client().Namespace() != "" {
		t.Fatal("the client took a token or a namespace from the environment")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := c.Login(ctx); err != nil {
		t.Fatalf("login with every VAULT_* variable set: %v", err)
	}
	if _, err := c.KVWrite(ctx, "secret", "app/db", map[string]any{"k": "v"}); err != nil {
		t.Fatalf("KV write with every VAULT_* variable set: %v", err)
	}
	if _, err := c.KVRead(ctx, "secret", "app/db"); err != nil {
		t.Fatalf("KV read with every VAULT_* variable set: %v", err)
	}
	if got, err := c.KVRead(ctx, "secret", "redirect-me"); err != nil || got.Data["k"] != "v" {
		t.Fatalf("KV read through a redirect with VAULT_DISABLE_REDIRECTS=true: want the redirect followed, got %v, %v", got, err)
	}
	if n := trapHits.Load(); n != 0 {
		t.Fatalf("%d requests went to the address or proxy named in the environment", n)
	}
	if len(f.logins) != 1 {
		t.Fatalf("logins at the configured server: %v, want 1", f.logins)
	}
	spy.mu.Lock()
	defer spy.mu.Unlock()
	if len(spy.found) != 0 {
		t.Fatalf("the environment reached the server: %v", spy.found)
	}
}
