package testing

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
)

func errorServer(t *testing.T, status int, body string) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = fmt.Fprint(w, body)
	}))
	t.Cleanup(srv.Close)
	return srv
}

// A negative test (mustSuccess false) against an endpoint that answers an
// error with a JSON body failed every time: Style0 and Style1 read the body
// with ResponseBodyToJSON, which fails the test on any status but 200
// (BUG-085).
func TestNegativeTestsPassOnAnErrorAnswerWithABody(t *testing.T) {
	srv := errorServer(t, http.StatusUnprocessableEntity, `{"code":"INVALID","reason":"bad input"}`)
	r := Style1HTTPClientTest(t, false, "negative style1", http.MethodPost, srv.URL, "application/json", []byte(`{}`))
	if r["code"] != "INVALID" {
		t.Fatalf("Style1: got %v", r)
	}
	r = Style0HTTPClientTest(t, false, "negative style0", http.MethodPost, srv.URL, "application/json", []byte(`{}`))
	if r["reason"] != "bad input" {
		t.Fatalf("Style0: got %v", r)
	}
}

// A body sent without a Content-Length (chunked) was skipped, so a positive
// Style1 test passed without its code being checked (BUG-085).
func TestStyle1ReadsAChunkedBody(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprint(w, `{"code":"OK",`)
		w.(http.Flusher).Flush()
		_, _ = fmt.Fprint(w, `"data":1}`)
	}))
	t.Cleanup(srv.Close)
	r := Style1HTTPClientTest(t, true, "chunked", http.MethodGet, srv.URL, "application/json", nil)
	if r["code"] != "OK" {
		t.Fatalf("got %v", r)
	}
}

// THTTPClient incremented the package Counter without a lock, a data race
// under t.Parallel (BUG-085).
func TestTHTTPClientFromParallelGoroutines(t *testing.T) {
	srv := errorServer(t, http.StatusOK, `{}`)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			THTTPClient(t, http.StatusOK, http.MethodGet, srv.URL, "application/json", "")
		}()
	}
	wg.Wait()
}
