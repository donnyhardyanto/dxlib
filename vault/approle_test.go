package vault

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakeKV is a KV v2 mount "secret" plus an AppRole login and token renewal,
// enough of the Vault/OpenBao HTTP API for the client's calls.
type fakeKV struct {
	mu          sync.Mutex
	logins      []string // secret_ids seen, in order
	tokenSeq    int
	validTokens map[string]bool
	ttl         int
	renewable   bool
	renewTTL    int  // TTL a renewal returns; 0 = ttl
	failRenew   bool // renewals answer 403
	failLogin   bool // logins answer 400
	renews      int
	// versions[path][v-1] = data; deleted[path][v] = true
	versions map[string][]map[string]any
	deleted  map[string]map[int]bool
}

func newFakeKV() *fakeKV {
	return &fakeKV{validTokens: map[string]bool{}, ttl: 30, renewable: true,
		versions: map[string][]map[string]any{}, deleted: map[string]map[int]bool{}}
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func (f *fakeKV) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	p := strings.TrimPrefix(r.URL.Path, "/v1/")
	switch {
	case p == "auth/approle/login":
		var body map[string]string
		_ = json.NewDecoder(r.Body).Decode(&body)
		f.logins = append(f.logins, body["secret_id"])
		if f.failLogin || body["role_id"] != "role-1" {
			writeJSON(w, 400, map[string]any{"errors": []string{"invalid role or secret ID"}})
			return
		}
		f.tokenSeq++
		tok := "tok-" + strconv.Itoa(f.tokenSeq)
		f.validTokens[tok] = true
		writeJSON(w, 200, map[string]any{"auth": map[string]any{
			"client_token": tok, "lease_duration": f.ttl, "renewable": f.renewable}})
		return
	}
	if !f.validTokens[r.Header.Get("X-Vault-Token")] {
		writeJSON(w, 403, map[string]any{"errors": []string{"permission denied"}})
		return
	}
	switch {
	case p == "auth/token/renew-self":
		f.renews++
		if f.failRenew {
			writeJSON(w, 403, map[string]any{"errors": []string{"permission denied"}})
			return
		}
		ttl := f.ttl
		if f.renewTTL > 0 {
			ttl = f.renewTTL
		}
		writeJSON(w, 200, map[string]any{"auth": map[string]any{
			"client_token": r.Header.Get("X-Vault-Token"), "lease_duration": ttl, "renewable": f.renewable}})
	case strings.HasPrefix(p, "secret/data/"):
		path := strings.TrimPrefix(p, "secret/data/")
		if r.Method == http.MethodGet {
			vs := f.versions[path]
			if len(vs) == 0 {
				writeJSON(w, 404, map[string]any{"errors": []string{}})
				return
			}
			v := len(vs)
			if q := r.URL.Query().Get("version"); q != "" {
				v, _ = strconv.Atoi(q)
			}
			if v < 1 || v > len(vs) {
				writeJSON(w, 404, map[string]any{"errors": []string{}})
				return
			}
			meta := map[string]any{"version": v, "created_time": "2026-12-01T10:00:00Z", "deletion_time": "", "destroyed": false}
			var data any = vs[v-1]
			if f.deleted[path][v] {
				meta["deletion_time"] = "2026-12-01T11:00:00Z"
				data = nil
			}
			writeJSON(w, 200, map[string]any{"data": map[string]any{"data": data, "metadata": meta}})
			return
		}
		var body struct {
			Data map[string]any `json:"data"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		f.versions[path] = append(f.versions[path], body.Data)
		writeJSON(w, 200, map[string]any{"data": map[string]any{
			"version": len(f.versions[path]), "created_time": "2026-12-01T10:00:00Z", "deletion_time": "", "destroyed": false}})
	case strings.HasPrefix(p, "secret/metadata/"):
		path := strings.TrimPrefix(p, "secret/metadata/")
		vs := f.versions[path]
		if len(vs) == 0 {
			writeJSON(w, 404, map[string]any{"errors": []string{}})
			return
		}
		writeJSON(w, 200, map[string]any{"data": map[string]any{
			"current_version": len(vs), "oldest_version": 1, "max_versions": 0,
			"created_time": "2026-12-01T10:00:00Z", "updated_time": "2026-12-01T10:00:00Z", "versions": map[string]any{}}})
	case strings.HasPrefix(p, "secret/delete/"):
		path := strings.TrimPrefix(p, "secret/delete/")
		var body struct {
			Versions []json.Number `json:"versions"` // the client sends strings
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		if f.deleted[path] == nil {
			f.deleted[path] = map[int]bool{}
		}
		for _, n := range body.Versions {
			v, _ := strconv.Atoi(n.String())
			f.deleted[path][v] = true
		}
		w.WriteHeader(204)
	default:
		writeJSON(w, 404, map[string]any{"errors": []string{"no handler for " + p}})
	}
}

func clearVaultEnv(t *testing.T) {
	for _, k := range []string{"VAULT_TOKEN", "VAULT_ADDR", "VAULT_CACERT", "VAULT_CAPATH", "VAULT_SKIP_VERIFY", "VAULT_NAMESPACE", "VAULT_CLIENT_CERT", "VAULT_CLIENT_KEY"} {
		t.Setenv(k, "")
	}
}

type credFiles struct{ role, secret string }

func writeCredFiles(t *testing.T, secretID string) credFiles {
	dir := t.TempDir()
	c := credFiles{role: filepath.Join(dir, "role_id"), secret: filepath.Join(dir, "secret_id")}
	if err := os.WriteFile(c.role, []byte("role-1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(c.secret, []byte(secretID+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return c
}

// tlsFixture starts the fake behind TLS and writes its certificate out as the
// CA file.
func tlsFixture(t *testing.T, f http.Handler) (*httptest.Server, string) {
	srv := httptest.NewTLSServer(f)
	t.Cleanup(srv.Close)
	ca := filepath.Join(t.TempDir(), "ca.pem")
	pemBytes := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})
	if err := os.WriteFile(ca, pemBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	return srv, ca
}

func newTestClient(t *testing.T, f *fakeKV, secretID string) (*DXAppRoleClient, credFiles) {
	clearVaultEnv(t)
	srv, ca := tlsFixture(t, f)
	files := writeCredFiles(t, secretID)
	c, err := NewAppRoleClient(AppRoleConfig{Address: srv.URL, CAFile: ca, RoleIDFile: files.role, SecretIDFile: files.secret, Timeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	return c, files
}

func TestAppRoleTLSNeedsTheCAFile(t *testing.T) {
	f := newFakeKV()
	clearVaultEnv(t)
	srv, _ := tlsFixture(t, f)
	files := writeCredFiles(t, "sid-1")
	c, err := NewAppRoleClient(AppRoleConfig{Address: srv.URL, RoleIDFile: files.role, SecretIDFile: files.secret, Timeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	err = c.Login(context.Background())
	if err == nil || !strings.Contains(err.Error(), "certificate") {
		t.Fatalf("login without the CA file: want a certificate error, got %v", err)
	}
	if _, err := NewAppRoleClient(AppRoleConfig{Address: srv.URL, CAFile: filepath.Join(t.TempDir(), "missing.pem"), RoleIDFile: files.role, SecretIDFile: files.secret}); err == nil || !strings.Contains(err.Error(), "missing.pem") {
		t.Fatalf("missing CA file: want an error naming it, got %v", err)
	}
}

func TestAppRoleLoginReadsTheFilesAtEveryLogin(t *testing.T) {
	f := newFakeKV()
	clearVaultEnv(t)
	srv, ca := tlsFixture(t, f)
	files := writeCredFiles(t, "sid-1")
	t.Setenv("VAULT_TOKEN", "ambient-token")
	c, err := NewAppRoleClient(AppRoleConfig{Address: srv.URL, CAFile: ca, RoleIDFile: files.role, SecretIDFile: files.secret})
	if err != nil {
		t.Fatal(err)
	}
	if c.Client().Token() != "" {
		t.Fatalf("an ambient VAULT_TOKEN was taken: %q", c.Client().Token())
	}
	if err := c.Login(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(files.secret, []byte("sid-2"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := c.Login(context.Background()); err != nil {
		t.Fatal(err)
	}
	if strings.Join(f.logins, ",") != "sid-1,sid-2" {
		t.Fatalf("secret_ids seen by the server: %v, want sid-1,sid-2", f.logins)
	}
	if c.Client().Token() != "tok-2" {
		t.Fatalf("token after the second login: %q", c.Client().Token())
	}
	if ttl, renewable := c.TokenTTL(); ttl != 30*time.Second || !renewable {
		t.Fatalf("TTL %v renewable %v", ttl, renewable)
	}
}

// fakeAfter replaces time.After: each call records its duration and waits
// for the test to fire it.
type fakeAfter struct {
	calls chan time.Duration
	fire  chan time.Time
}

func newFakeAfter() *fakeAfter {
	return &fakeAfter{calls: make(chan time.Duration, 16), fire: make(chan time.Time)}
}

func (a *fakeAfter) after(d time.Duration) <-chan time.Time {
	a.calls <- d
	return a.fire
}

func (a *fakeAfter) next(t *testing.T) time.Duration {
	select {
	case d := <-a.calls:
		return d
	case <-time.After(5 * time.Second):
		t.Fatal("the renewal loop did not wait again")
		return 0
	}
}

func TestAppRoleRenewsAtTwoThirdsAndLogsInAgainOnFailure(t *testing.T) {
	f := newFakeKV()
	c, _ := newTestClient(t, f, "sid-1")
	a := newFakeAfter()
	c.after = a.after
	var errs []string
	var errMu sync.Mutex
	c.cfg.OnAuthError = func(err error) { errMu.Lock(); errs = append(errs, err.Error()); errMu.Unlock() }
	if err := c.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer c.Stop()

	if d := a.next(t); d != 20*time.Second {
		t.Fatalf("first wait %v, want 20s (2/3 of 30s)", d)
	}
	a.fire <- time.Now() // renewal succeeds
	if d := a.next(t); d != 20*time.Second {
		t.Fatalf("wait after renewal %v, want 20s", d)
	}
	f.mu.Lock()
	renews := f.renews
	f.failRenew = true
	f.mu.Unlock()
	if renews != 1 {
		t.Fatalf("renewals %d, want 1", renews)
	}
	a.fire <- time.Now() // renewal fails, the client logs in again
	if d := a.next(t); d != 20*time.Second {
		t.Fatalf("wait after the new login %v, want 20s", d)
	}
	if c.Client().Token() != "tok-2" {
		t.Fatalf("token after the failed renewal: %q, want tok-2 from a new login", c.Client().Token())
	}
	errMu.Lock()
	defer errMu.Unlock()
	if len(errs) != 1 || !strings.Contains(errs[0], "renewal") {
		t.Fatalf("reported errors %v, want one renewal error", errs)
	}
}

func TestAppRoleLogsInAgainNearMaxTTLAndRetriesFailedLogins(t *testing.T) {
	f := newFakeKV()
	f.renewTTL = 6 // under a third of 30: near the max TTL
	c, _ := newTestClient(t, f, "sid-1")
	a := newFakeAfter()
	c.after = a.after
	var logins atomic.Int32
	c.cfg.OnLogin = func() { logins.Add(1) }
	reported := make(chan string, 8)
	c.cfg.OnAuthError = func(err error) { reported <- err.Error() }
	if err := c.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer c.Stop()
	a.next(t)
	a.fire <- time.Now() // renewal returns 6s
	if d := a.next(t); d != 4*time.Second {
		t.Fatalf("wait after a short renewal %v, want 4s", d)
	}
	f.mu.Lock()
	f.failLogin = true
	f.mu.Unlock()
	a.fire <- time.Now() // a login is due, and fails
	if d := a.next(t); d != time.Second {
		t.Fatalf("backoff after a failed login %v, want 1s", d)
	}
	if msg := <-reported; !strings.Contains(msg, "approle login") || strings.Contains(msg, "sid-1") {
		t.Fatalf("login failure report %q: must name the login and never the secret_id", msg)
	}
	a.fire <- time.Now()
	if d := a.next(t); d != 2*time.Second {
		t.Fatalf("second backoff %v, want 2s", d)
	}
	f.mu.Lock()
	f.failLogin = false
	f.mu.Unlock()
	a.fire <- time.Now() // login succeeds
	if d := a.next(t); d != 20*time.Second {
		t.Fatalf("wait after the login %v, want 20s", d)
	}
	if logins.Load() != 1 {
		t.Fatalf("OnLogin calls %d, want 1", logins.Load())
	}
}

func TestAppRoleStopWithoutStart(t *testing.T) {
	f := newFakeKV()
	c, _ := newTestClient(t, f, "sid-1")
	done := make(chan struct{})
	go func() { c.Stop(); close(done) }()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Stop without Start blocked")
	}
}

func TestKVReadWriteVersionsMetadataDelete(t *testing.T) {
	f := newFakeKV()
	c, _ := newTestClient(t, f, "sid-1")
	ctx := context.Background()
	if err := c.Login(ctx); err != nil {
		t.Fatal(err)
	}
	const path = "apps/alpha/fcm"
	v1, err := c.KVWrite(ctx, "secret", path, map[string]any{"key": "value-one"})
	if err != nil || v1 != 1 {
		t.Fatalf("first write: version %d, %v", v1, err)
	}
	v2, err := c.KVWrite(ctx, "secret", path, map[string]any{"key": "value-two"})
	if err != nil || v2 != 2 {
		t.Fatalf("second write: version %d, %v", v2, err)
	}
	cur, err := c.KVCurrentVersion(ctx, "secret", path)
	if err != nil || cur != 2 {
		t.Fatalf("current version %d, %v", cur, err)
	}
	latest, err := c.KVRead(ctx, "secret", path)
	if err != nil || latest.Version != 2 || latest.Data["key"] != "value-two" {
		t.Fatalf("latest: %+v, %v", latest, err)
	}
	old, err := c.KVReadVersion(ctx, "secret", path, 1)
	if err != nil || old.Version != 1 || old.Data["key"] != "value-one" {
		t.Fatalf("version 1: %+v, %v", old, err)
	}
	if err := c.KVDeleteVersions(ctx, "secret", path, 1); err != nil {
		t.Fatal(err)
	}
	gone, err := c.KVReadVersion(ctx, "secret", path, 1)
	if err != nil {
		if !strings.Contains(err.Error(), path) {
			t.Fatalf("deleted version: error %q does not name the path", err)
		}
	} else if !gone.Deleted || gone.Data != nil {
		t.Fatalf("deleted version read back as %+v", gone)
	}
	if err := c.KVDeleteVersions(ctx, "secret", path); err == nil {
		t.Fatal("delete with no version: want an error")
	}
}

func TestKVErrorsNamePathNeverValue(t *testing.T) {
	f := newFakeKV()
	c, files := newTestClient(t, f, "sid-secret-value")
	ctx := context.Background()
	if err := c.Login(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := c.KVWrite(ctx, "secret", "apps/beta/db", map[string]any{"password": "pw-secret-value"}); err != nil {
		t.Fatal(err)
	}
	var errs []error
	_, err := c.KVRead(ctx, "secret", "apps/missing")
	errs = append(errs, err)
	_, err = c.KVReadVersion(ctx, "secret", "apps/beta/db", 9)
	errs = append(errs, err)
	_, err = c.KVMetadata(ctx, "secret", "apps/missing")
	errs = append(errs, err)
	c.Client().SetToken("revoked")
	_, err = c.KVWrite(ctx, "secret", "apps/beta/db", map[string]any{"password": "pw-secret-value"})
	errs = append(errs, err)
	err = c.KVDeleteVersions(ctx, "secret", "apps/beta/db", 1)
	errs = append(errs, err)
	f.mu.Lock()
	f.failLogin = true
	f.mu.Unlock()
	errs = append(errs, c.Login(ctx))
	_ = os.Remove(files.secret)
	errs = append(errs, c.Login(ctx))
	for i, err := range errs {
		if err == nil {
			t.Fatalf("case %d: want an error", i)
		}
		msg := fmt.Sprintf("%+v", err)
		if strings.Contains(msg, "secret-value") {
			t.Fatalf("case %d: error carries a value: %s", i, msg)
		}
		if !strings.Contains(msg, "apps/") && !strings.Contains(msg, "approle") {
			t.Fatalf("case %d: error names no path: %s", i, msg)
		}
	}
}

// unrelatedCAFile writes a CA certificate that signed nothing the tests serve.
func unrelatedCAFile(t *testing.T) string {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "unrelated test CA"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "unrelated-ca.pem")
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestAppRoleIgnoresTLSEnvironment(t *testing.T) {
	f := newFakeKV()
	clearVaultEnv(t)
	srv, serverCA := tlsFixture(t, f)
	files := writeCredFiles(t, "sid-1")

	// VAULT_SKIP_VERIFY must not turn verification off: a CA that did not
	// sign the server's certificate fails the login.
	t.Setenv("VAULT_SKIP_VERIFY", "true")
	c, err := NewAppRoleClient(AppRoleConfig{Address: srv.URL, CAFile: unrelatedCAFile(t), RoleIDFile: files.role, SecretIDFile: files.secret, Timeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	err = c.Login(context.Background())
	if err == nil || !strings.Contains(err.Error(), "certificate") {
		t.Fatalf("VAULT_SKIP_VERIFY=true with a CA that did not sign the server: want a certificate error, got %v", err)
	}
	if tc := c.Client().CloneConfig().HttpClient.Transport.(*http.Transport).TLSClientConfig; tc.InsecureSkipVerify {
		t.Fatal("the transport has InsecureSkipVerify set")
	}

	// VAULT_CACERT must not stand in for an empty CAFile: the system roots
	// did not sign the test server either.
	t.Setenv("VAULT_SKIP_VERIFY", "")
	t.Setenv("VAULT_CACERT", serverCA)
	c, err = NewAppRoleClient(AppRoleConfig{Address: srv.URL, RoleIDFile: files.role, SecretIDFile: files.secret, Timeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	err = c.Login(context.Background())
	if err == nil || !strings.Contains(err.Error(), "certificate") {
		t.Fatalf("VAULT_CACERT set, CAFile empty: want a certificate error, got %v", err)
	}
	if len(f.logins) != 0 {
		t.Fatalf("the server saw logins %v; none may get through", f.logins)
	}
}

// headerSpy records the namespace header and any VAULT_HEADERS header seen.
type headerSpy struct {
	next       http.Handler
	mu         sync.Mutex
	namespaces []string
	extra      []string
}

func (h *headerSpy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h.mu.Lock()
	if ns := r.Header.Get("X-Vault-Namespace"); ns != "" {
		h.namespaces = append(h.namespaces, r.URL.Path+"="+ns)
	}
	if v := r.Header.Get("X-Env-Header"); v != "" {
		h.extra = append(h.extra, r.URL.Path+"="+v)
	}
	h.mu.Unlock()
	h.next.ServeHTTP(w, r)
}

func TestAppRoleIgnoresAddressAndNamespaceEnvironment(t *testing.T) {
	f := newFakeKV()
	clearVaultEnv(t)
	spy := &headerSpy{next: f}
	srv, ca := tlsFixture(t, spy)
	var trapHits atomic.Int32
	trap := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		trapHits.Add(1)
		w.WriteHeader(500)
	}))
	t.Cleanup(trap.Close)
	t.Setenv("VAULT_AGENT_ADDR", trap.URL)
	t.Setenv("VAULT_ADDR", trap.URL)
	t.Setenv("VAULT_NAMESPACE", "env-namespace")
	t.Setenv("VAULT_HEADERS", `{"X-Env-Header":"from-env"}`)
	t.Setenv("VAULT_MAX_RETRIES", "7")
	files := writeCredFiles(t, "sid-1")
	c, err := NewAppRoleClient(AppRoleConfig{Address: srv.URL, CAFile: ca, RoleIDFile: files.role, SecretIDFile: files.secret, Timeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if got := c.Client().Address(); got != srv.URL {
		t.Fatalf("client address %q, want the configured %q", got, srv.URL)
	}
	if ns := c.Client().Namespace(); ns != "" {
		t.Fatalf("namespace %q taken from VAULT_NAMESPACE", ns)
	}
	if n := c.Client().MaxRetries(); n != 2 {
		t.Fatalf("max retries %d, want the default 2, not VAULT_MAX_RETRIES", n)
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
	if n := trapHits.Load(); n != 0 {
		t.Fatalf("%d requests went to the VAULT_AGENT_ADDR/VAULT_ADDR server", n)
	}
	if len(f.logins) != 1 {
		t.Fatalf("logins at the configured server: %v, want 1", f.logins)
	}
	spy.mu.Lock()
	defer spy.mu.Unlock()
	if len(spy.namespaces) != 0 || len(spy.extra) != 0 {
		t.Fatalf("environment headers reached the server: namespace %v, VAULT_HEADERS %v", spy.namespaces, spy.extra)
	}
}

func TestAppRoleStartAfterStopIsRefused(t *testing.T) {
	f := newFakeKV()
	c, _ := newTestClient(t, f, "sid-1")
	if err := c.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	c.Stop()
	err := c.Start(context.Background())
	if err == nil || !strings.Contains(err.Error(), c.Address()) || !strings.Contains(err.Error(), "Start after Stop") {
		t.Fatalf("Start after Start and Stop: want an error naming %s, got %v", c.Address(), err)
	}

	c2, _ := newTestClient(t, f, "sid-1")
	c2.Stop()
	if err := c2.Start(context.Background()); err == nil || !strings.Contains(err.Error(), c2.Address()) {
		t.Fatalf("Start after Stop without a Start: want an error naming %s, got %v", c2.Address(), err)
	}
	if len(f.logins) != 1 {
		t.Fatalf("logins %v: a refused Start must not log in", f.logins)
	}
}
