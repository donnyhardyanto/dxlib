package vault

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/core"
	dxlibOtel "github.com/donnyhardyanto/dxlib/otel"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

// BUG-170: the span of a failed read had the text of the error in its status:
// the URL and the text of the server.
func TestAFailedVaultReadPutsNoServerTextIntoTheSpan(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	savedTP, savedEnabled := otel.GetTracerProvider(), core.IsOtelEnabled
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	core.IsOtelEnabled = true
	t.Cleanup(func() {
		otel.SetTracerProvider(savedTP)
		core.IsOtelEnabled = savedEnabled
	})
	if dxlibOtel.HTTPClientDuration == nil {
		if err := dxlibOtel.InitMetrics(); err != nil {
			t.Fatal(err)
		}
	}

	const serverText = "refused-for-alice-4711"
	answer := func(code int, body string) string {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(code)
			_, _ = fmt.Fprint(w, body)
		}))
		t.Cleanup(srv.Close)
		return srv.URL
	}
	for _, tc := range []struct {
		name, address string
		returned      string // in the returned error
		status        string // of the span
	}{
		{"a refused read", answer(http.StatusForbidden, `{"errors":["`+serverText+`"]}`), serverText,
			"vault READ: HTTP 403 (the text of the server is left out)"},
		{"an answer that is not JSON", answer(http.StatusBadRequest, "<p>"+serverText+"</p>"), serverText,
			"vault READ: HTTP 400 (the text of the server is left out)"},
		{"a server that is not there", "http://127.0.0.1:1", "connection refused",
			"vault READ: dial tcp 127.0.0.1:1: connect: connection refused"},
		{"an answer that cannot be read", answer(http.StatusOK, "@"+serverText), "invalid character",
			"vault READ: error of type *json.SyntaxError; its text is left out, it can hold a private value"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hv := NewHashiCorpVault(tc.address, "test-token", "", "secret/data/the-service")
			if err := hv.Start(); err != nil {
				t.Fatal(err)
			}
			hv.Client.SetMaxRetries(0)
			before := len(rec.Ended())
			_, err := hv.readData(context.Background())
			if err == nil || !strings.Contains(err.Error(), tc.returned) || !strings.Contains(err.Error(), "secret/data/the-service") {
				t.Errorf("the returned error lost its detail: %v", err)
			}
			spans := rec.Ended()[before:]
			if len(spans) != 1 {
				t.Fatalf("%d spans, want 1", len(spans))
			}
			if st := spans[0].Status(); st.Code != codes.Error || st.Description != tc.status {
				t.Errorf("status %v %q, want Error %q", st.Code, st.Description, tc.status)
			}
		})
	}
}
