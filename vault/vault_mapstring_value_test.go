package vault

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/log"
)

// BUG-010: a value that is not a string went into VaultMapString's error with
// %v, so a numeric or structured secret reached logs. The error names the
// key, the path and the type only.
func TestVaultMapStringErrorHoldsNoValue(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"data":{"data":{"PIN":987654321},"metadata":{"version":1}}}`))
	}))
	defer srv.Close()

	hv := NewHashiCorpVault(srv.URL, "test-token", "VAULT:", "secret/data/app")
	if err := hv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	_, err := hv.VaultMapString(context.Background(), &log.Log, "pin=VAULT:PIN")
	if err == nil {
		t.Fatal("want an error for a value that is not a string")
	}
	if strings.Contains(err.Error(), "987654321") {
		t.Fatalf("error holds the value: %v", err)
	}
	if !strings.Contains(err.Error(), "PIN") || !strings.Contains(err.Error(), "secret/data/app") {
		t.Fatalf("error does not name the key and the path: %v", err)
	}
}
