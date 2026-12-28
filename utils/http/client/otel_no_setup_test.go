package client

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/donnyhardyanto/dxlib/core"
)

// BUG-192: with OpenTelemetry on and SetupOpenTelemetry not called, the call
// panicked after the answer had arrived.
func TestHTTPClientWithOtelOnAndNoSetup(t *testing.T) {
	core.IsOtelEnabled = true
	t.Cleanup(func() { core.IsOtelEnabled = false })
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer s.Close()
	defer func() {
		if p := recover(); p != nil {
			t.Errorf("HTTPClient: panic: %v", p)
		}
	}()
	_, response, err := HTTPClient(context.Background(), http.MethodGet, s.URL, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusNoContent {
		t.Errorf("status: got %d", response.StatusCode)
	}
}
