package vault

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/log"
)

// startedVaultWith is a started client whose path holds the JSON data.
func startedVaultWith(t *testing.T, prefix, data string) *DXHashicorpVault {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"data":{"data":` + data + `,"metadata":{"version":1}}}`))
	}))
	t.Cleanup(srv.Close)
	hv := NewHashiCorpVault(srv.URL, "test-token", prefix, "secret/data/app")
	if err := hv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	return hv
}

// A placeholder whose key is not in Vault must give an error that names the
// key. Without it the placeholder itself, or the value of a key that starts
// the name, is used as the password.
func TestVaultMapStringRefusesAKeyThatIsNotThere(t *testing.T) {
	hv := startedVaultWith(t, "VAULT:", `{"DB":"value-of-db","DB-MAIN":"value-of-main"}`)
	for text, name := range map[string]string{
		"VAULT:REDIS_PASS":            "REDIS_PASS",
		"VAULT:DB_PASS":               "DB_PASS",
		"VAULT:DB2":                   "DB2",
		"VAULT:db":                    "db",
		"VAULT:DB-MAIN2":              "DB-MAIN2",
		"a=VAULT:DB b=VAULT:MISSING;": "MISSING",
	} {
		got, err := hv.VaultMapString(context.Background(), &log.Log, text)
		if err == nil {
			t.Errorf("%s: no error, the text used is %q", text, got)
			continue
		}
		if got != "" || !strings.Contains(err.Error(), "key "+name+" ") || !strings.Contains(err.Error(), "secret/data/app") {
			t.Errorf("%s: %q and the error %v; want no text and an error that names the key %s and the path", text, got, err, name)
		}
		if strings.Contains(err.Error(), "value-of") {
			t.Errorf("%s: the error holds a secret: %v", text, err)
		}
	}
}

// What stands behind a placeholder and what is no placeholder stays as it is.
func TestVaultMapStringKeepsTheTextAroundAPlaceholder(t *testing.T) {
	const data = `{"USER":"ani","PASS":"p1","HOST":"h1","DB":"d1","DB-MAIN":"m1"}`
	hv := startedVaultWith(t, "VAULT:", data)
	for text, want := range map[string]string{
		"postgres://VAULT:USER:VAULT:PASS@VAULT:HOST:5432/VAULT:DB?x=1": "postgres://ani:p1@h1:5432/d1?x=1",
		"VAULT:HOST.example.com": "h1.example.com",
		"VAULT:DB-old":           "d1-old",
		"VAULT:USERVAULT:PASS":   "anip1",
		"VAULT:DB-MAIN":          "m1",
		"see VAULT: docs":        "see VAULT: docs",
		"VAULT:":                 "VAULT:",
		"no placeholder":         "no placeholder",
	} {
		if got, err := hv.VaultMapString(context.Background(), &log.Log, text); err != nil || got != want {
			t.Errorf("%q gives %q, %v; want %q", text, got, err, want)
		}
	}
	// With no prefix each key is replaced where it stands.
	if got, err := startedVaultWith(t, "", data).VaultMapString(context.Background(), &log.Log, "to HOST as USER now"); err != nil || got != "to h1 as ani now" {
		t.Errorf("without a prefix: %q, %v", got, err)
	}
}
