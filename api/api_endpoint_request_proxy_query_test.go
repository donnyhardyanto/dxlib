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

// A GET to a url that already carries a query keeps that query and adds the
// parameters after '&'; with no parameters the url goes out as it was given.
//
// The two were joined with a bare '?': "?a=1" plus b=2 went out as "?a=1?b=2",
// so the downstream read a as "1?b=2" and never saw b, and an empty parameter
// map left a trailing '?'.
func TestHTTPClientDoKeepsAQueryTheUrlAlreadyCarries(t *testing.T) {
	var rawQuery string
	var got url.Values
	var requestURI string
	downstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.URL.Query()
		rawQuery = r.URL.RawQuery
		requestURI = r.RequestURI
		w.WriteHeader(http.StatusOK)
	}))
	defer downstream.Close()

	cases := []struct {
		name       string
		path       string
		parameters utils.JSON
		want       url.Values
		wantURI    string
	}{
		{"query and parameters", "/p?a=1", utils.JSON{"b": 2}, url.Values{"a": {"1"}, "b": {"2"}}, "/p?a=1&b=2"},
		{"query kept as written", "/p?x=a%20b", utils.JSON{"y": "c d"}, url.Values{"x": {"a b"}, "y": {"c d"}}, "/p?x=a%20b&y=c+d"},
		{"query, no parameters", "/p?a=1", utils.JSON{}, url.Values{"a": {"1"}}, "/p?a=1"},
		{"no query, empty parameters", "/p", utils.JSON{}, url.Values{}, "/p"},
		{"no query, nil parameters", "/p", nil, url.Values{}, "/p"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, rawQuery, requestURI = nil, "", ""
			aepr, _ := proxyRequest(t)
			response, err := aepr.HTTPClientDo(http.MethodGet, downstream.URL+c.path, c.parameters, nil)
			if err != nil {
				t.Fatalf("HTTPClientDo: %v", err)
			}
			_ = response.Body.Close()
			if requestURI != c.wantURI {
				t.Errorf("downstream saw %q, want %q", requestURI, c.wantURI)
			}
			if len(got) != len(c.want) {
				t.Errorf("downstream saw %d parameters %v from query %q, want %d %v", len(got), got, rawQuery, len(c.want), c.want)
			}
			for k, v := range c.want {
				if got.Get(k) != v[0] {
					t.Errorf("parameter %q reached the downstream as %q (query %q), want %q", k, got.Get(k), rawQuery, v[0])
				}
			}
		})
	}
}
