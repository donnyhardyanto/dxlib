package vault

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/donnyhardyanto/dxlib/log"
)

func kvServer(t *testing.T, status int, body string) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(srv.Close)
	return srv
}

// BUG-101: VaultMapString and VaultMapping panicked on a client that was not
// started and on a path that does not exist, the crash VaultGetData was fixed
// for. They return an error naming the path.
func TestVaultMappingFailsNeverPanics(t *testing.T) {
	absent := kvServer(t, http.StatusNotFound, `{"errors":[]}`)
	started := NewHashiCorpVault(absent.URL, "t", "VAULT:", "secret/data/absent")
	if err := started.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	cases := map[string]*DXHashicorpVault{
		"not started": NewHashiCorpVault(absent.URL, "t", "VAULT:", "secret/data/absent"),
		"path absent": started,
	}
	for name, hv := range cases {
		for op, call := range map[string]func() error{
			"VaultMapString": func() error {
				_, err := hv.VaultMapString(context.Background(), &log.Log, "dsn=VAULT:DB")
				return err
			},
			"VaultMapping": func() error {
				_, err := hv.VaultMapping(context.Background(), &log.Log, "VAULT:DB")
				return err
			},
		} {
			func() {
				defer func() {
					if p := recover(); p != nil {
						t.Fatalf("%s, %s panicked: %v", name, op, p)
					}
				}()
				err := call()
				if err == nil || !strings.Contains(err.Error(), "secret/data/absent") {
					t.Fatalf("%s, %s: want an error naming the path, got %v", name, op, err)
				}
			}()
		}
	}
}

// BUG-102: VaultMapString replaced the keys one after another in map order,
// so VAULT:DB_PASS came out as the value of DB followed by "_PASS" on some
// runs, and a value holding a placeholder was replaced again.
func TestVaultMapStringLongestKeyAndNoSecondPass(t *testing.T) {
	srv := kvServer(t, http.StatusOK,
		`{"data":{"data":{"DB":"dbhost","DB_PASS":"pw","A":"VAULT:B","B":"b-value"},"metadata":{"version":1}}}`)
	hv := NewHashiCorpVault(srv.URL, "t", "VAULT:", "secret/data/app")
	if err := hv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	for i := 0; i < 50; i++ {
		got, err := hv.VaultMapString(context.Background(), &log.Log, "host=VAULT:DB pass=VAULT:DB_PASS a=VAULT:A")
		if err != nil {
			t.Fatalf("VaultMapString: %v", err)
		}
		if want := "host=dbhost pass=pw a=VAULT:B"; got != want {
			t.Fatalf("run %d: got %q, want %q", i, got, want)
		}
	}
}

// BUG-103: the reads ignored the caller's context, so a cancelled or timed
// out caller waited for the Vault client's own timeout (60 s by default).
func TestVaultReadsHonourContext(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	t.Cleanup(func() { close(release); srv.Close() })
	hv := NewHashiCorpVault(srv.URL, "t", "VAULT:", "secret/data/slow")
	if err := hv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	for op, call := range map[string]func(ctx context.Context) error{
		"VaultGetData": func(ctx context.Context) error { _, err := hv.VaultGetData(ctx, &log.Log); return err },
		"VaultMapString": func(ctx context.Context) error {
			_, err := hv.VaultMapString(ctx, &log.Log, "VAULT:X")
			return err
		},
		"VaultMapping": func(ctx context.Context) error { _, err := hv.VaultMapping(ctx, &log.Log, "VAULT:X"); return err },
	} {
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		done := make(chan error, 1)
		go func() { done <- call(ctx) }()
		select {
		case err := <-done:
			if err == nil {
				t.Fatalf("%s: want an error after the context ended", op)
			}
		case <-time.After(3 * time.Second):
			cancel()
			t.Fatalf("%s did not return within 3 s of a 100 ms context", op)
		}
		cancel()
	}
}

// BUG-112: Stop waited for a renewal or login the loop had in flight until
// cfg.Timeout ran out (30 s by default), since those requests did not end
// with Stop; and the cancel Stop causes is not an auth error to report.
func TestAppRoleStopEndsARenewalInFlight(t *testing.T) {
	f := newFakeKV()
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	hang := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/auth/token/renew-self") {
			select {
			case entered <- struct{}{}:
			default:
			}
			select {
			case <-r.Context().Done():
			case <-release:
			}
			return
		}
		f.ServeHTTP(w, r)
	})
	clearVaultEnv(t)
	srv, ca := tlsFixture(t, hang)
	t.Cleanup(func() { close(release) })
	files := writeCredFiles(t, "sid-1")
	c, err := NewAppRoleClient(AppRoleConfig{Address: srv.URL, CAFile: ca, RoleIDFile: files.role, SecretIDFile: files.secret, Timeout: 10 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	a := newFakeAfter()
	c.after = a.after
	var reported []string
	var mu sync.Mutex
	c.cfg.OnAuthError = func(err error) { mu.Lock(); reported = append(reported, err.Error()); mu.Unlock() }
	if err := c.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	a.next(t)
	a.fire <- time.Now()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the renewal did not reach the server")
	}
	start := time.Now()
	c.Stop()
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("Stop took %v with a renewal in flight, want it to end the renewal", d)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(reported) != 0 {
		t.Fatalf("Stop's cancel was reported as an auth error: %v", reported)
	}
}
