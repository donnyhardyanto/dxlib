package api

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	"github.com/donnyhardyanto/dxlib/utils"
)

// A GET sends its parameters in the query string, and each key and value is
// escaped there.
//
// They were joined as raw "k=v" pairs, so a value holding '&', '=' or '#' added
// parameters of its own or cut the rest off: a caller's "a&role=admin" reached
// the downstream service as two parameters, and "x#y" lost everything after the
// '#'. A space or a non-ASCII value made http.NewRequest refuse the URL.
func TestHTTPClientDoEscapesGETParameters(t *testing.T) {
	var got url.Values
	var rawQuery string
	downstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.URL.Query()
		rawQuery = r.URL.RawQuery
		w.WriteHeader(http.StatusOK)
	}))
	defer downstream.Close()

	parameters := utils.JSON{
		"q":    "a&role=admin",
		"frag": "x#y",
		"name": "two words",
		"n":    42,
	}
	aepr, _ := proxyRequest(t)
	response, err := aepr.HTTPClientDo(http.MethodGet, downstream.URL, parameters, nil)
	if err != nil {
		t.Fatalf("HTTPClientDo: %v", err)
	}
	_ = response.Body.Close()

	want := url.Values{
		"q":    {"a&role=admin"},
		"frag": {"x#y"},
		"name": {"two words"},
		"n":    {"42"},
	}
	if len(got) != len(want) {
		t.Errorf("downstream saw %d parameters %v from query %q, want %d %v", len(got), got, rawQuery, len(want), want)
	}
	for k, v := range want {
		if got.Get(k) != v[0] {
			t.Errorf("parameter %q reached the downstream as %q (query %q), want %q", k, got.Get(k), rawQuery, v[0])
		}
	}
	if got.Has("role") {
		t.Errorf("a value's '&' added a parameter of its own: role=%q (query %q)", got.Get("role"), rawQuery)
	}
}
