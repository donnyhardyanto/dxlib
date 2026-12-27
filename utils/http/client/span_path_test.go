package client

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

// privatePathPart is a part of a URL. It must not be in any part of a span.
const privatePathPart = "alice-private-4711"

// recordSpans turns tracing on for one test and returns the recorder.
func recordSpans(t *testing.T) *tracetest.SpanRecorder {
	t.Helper()
	rec := tracetest.NewSpanRecorder()
	savedTP := otel.GetTracerProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	savedEnabled := core.IsOtelEnabled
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
	return rec
}

// BUG-169: the span of an outbound call had the path of the URL in http.url,
// and the text of the error, which repeats the URL, in its status.
func TestTheSpanOfAnOutboundCallHasNoPath(t *testing.T) {
	rec := recordSpans(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/moved/") {
			http.Redirect(w, r, "http://127.0.0.1:1/new/"+privatePathPart, http.StatusFound)
		}
	}))
	defer srv.Close()

	for _, tc := range []struct {
		name, url string
		httpURL   string // the attribute http.url
		reason    string // in the status; "" for a call that succeeds
	}{
		{"a call that succeeds", srv.URL + "/objects/" + privatePathPart + "?name=" + privatePathPart, srv.URL, ""},
		{"a server that is not there", "http://127.0.0.1:1/objects/" + privatePathPart, "http://127.0.0.1:1", "connection refused"},
		{"a redirect to a server that is not there", srv.URL + "/moved/x", srv.URL, "connection refused"},
		{"a user in the URL", "http://" + privatePathPart + ":pw@127.0.0.1:1/x", "http://127.0.0.1:1", "connection refused"},
		{"a scheme that is not known", "ftp://127.0.0.1:1/objects/" + privatePathPart, "ftp://127.0.0.1:1", "text is left out"},
		{"a URL without a scheme", "objects:" + privatePathPart, "(url without a host)", "text is left out"},
		{"a URL that cannot be read", "http://127.0.0.1:1/%zz" + privatePathPart, "(unparsable url)", "text is left out"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := len(rec.Ended())
			_, resp, err := HTTPClient(context.Background(), "GET", tc.url, nil, nil)
			if err == nil {
				_ = resp.Body.Close()
			}
			if (err != nil) != (tc.reason != "") {
				t.Fatalf("error %v, want one: %v", err, tc.reason != "")
			}
			spans := rec.Ended()[before:]
			if len(spans) != 1 {
				t.Fatalf("%d spans, want 1", len(spans))
			}
			s := spans[0]
			text := fmt.Sprintln(s.Name(), s.Status().Description, s.Events())
			httpURL := ""
			for _, a := range s.Attributes() {
				text += fmt.Sprintln(a.Key, a.Value.Emit())
				if a.Key == "http.url" {
					httpURL = a.Value.Emit()
				}
			}
			if strings.Contains(text, privatePathPart) {
				t.Errorf("the span holds a part of the URL:\n%s", text)
			}
			if httpURL != tc.httpURL {
				t.Errorf("http.url %q, want %q", httpURL, tc.httpURL)
			}
			st := s.Status()
			if tc.reason == "" {
				if st.Code != codes.Unset || st.Description != "" {
					t.Errorf("status %v %q, want none", st.Code, st.Description)
				}
				return
			}
			if st.Code != codes.Error || !strings.HasPrefix(st.Description, "http client GET: ") || !strings.Contains(st.Description, tc.reason) {
				t.Errorf("status %v %q, want Error with the method and %q", st.Code, st.Description, tc.reason)
			}
			// The caller still gets the URL that failed.
			if !strings.Contains(err.Error(), "127.0.0.1:1") && !strings.Contains(err.Error(), "objects:") {
				t.Errorf("the returned error lost the URL: %v", err)
			}
		})
	}
}
