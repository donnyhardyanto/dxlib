package client

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

// A body of a type the client cannot send is refused with its type, not its
// value: the value may hold a password or a token, and the error is logged.
func TestHTTPClientRefusalNamesTypeNotValue(t *testing.T) {
	type login struct{ User, Password string }
	_, _, err := HTTPClient(context.Background(), http.MethodPost, "http://127.0.0.1:1/", nil, login{"alice", "s3cret-pass"})
	if err == nil {
		t.Fatal("a struct body was accepted")
	}
	if strings.Contains(err.Error(), "s3cret-pass") {
		t.Errorf("the error carries the body's value: %v", err)
	}
	if !strings.Contains(err.Error(), "client.login") {
		t.Errorf("the error does not name the body's type: %v", err)
	}
}

// A nil body sends a request without one, as a GET or DELETE usually is.
func TestHTTPClientNilBody(t *testing.T) {
	var gotLen atomic.Int64
	gotLen.Store(-1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		gotLen.Store(int64(len(b)))
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()
	_, resp, err := HTTPClientReadAll(context.Background(), http.MethodGet, srv.URL, nil, nil)
	if err != nil {
		t.Fatalf("nil body: %v", err)
	}
	if resp.StatusCode != http.StatusNoContent || gotLen.Load() != 0 {
		t.Errorf("status %d, body length %d", resp.StatusCode, gotLen.Load())
	}
}
