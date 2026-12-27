package api

import (
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/donnyhardyanto/dxlib/core"
	"github.com/donnyhardyanto/dxlib/errors"
	dxlibOtel "github.com/donnyhardyanto/dxlib/otel"
	"github.com/donnyhardyanto/dxlib/utils"
	utilsHttp "github.com/donnyhardyanto/dxlib/utils/http"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

// privatePathPart is a part of a URL path. It must not be in any part of a span.
const privatePathPart = "alice-private-4711"

// recordAPISpans turns tracing on for one test and returns the recorder.
func recordAPISpans(t *testing.T) *tracetest.SpanRecorder {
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
	if dxlibOtel.HTTPRequestDuration == nil {
		if err := dxlibOtel.InitMetrics(); err != nil {
			t.Fatal(err)
		}
	}
	return rec
}

// apiSpanText is everything a span carries, as one text.
func apiSpanText(s sdktrace.ReadOnlySpan) string {
	var b strings.Builder
	fmt.Fprintln(&b, s.Name(), s.Status().Code, s.Status().Description)
	for _, a := range s.Attributes() {
		fmt.Fprintln(&b, a.Key, a.Value.Emit())
	}
	for _, e := range s.Events() {
		fmt.Fprintln(&b, e.Name)
		for _, a := range e.Attributes {
			fmt.Fprintln(&b, a.Key, a.Value.Emit())
		}
	}
	return b.String()
}

func apiSpanAttribute(s sdktrace.ReadOnlySpan, key string) string {
	for _, a := range s.Attributes() {
		if string(a.Key) == key {
			return a.Value.Emit()
		}
	}
	return ""
}

// spansOfRequest returns the spans that ended since before. The span of the
// server ends last, and after the client has the answer, so this waits for it.
func spansOfRequest(t *testing.T, rec *tracetest.SpanRecorder, before int) []sdktrace.ReadOnlySpan {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		spans := rec.Ended()[before:]
		if n := len(spans); n > 0 && spans[n-1].SpanKind() == trace.SpanKindServer {
			return spans
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("the span of the server did not end")
	return nil
}

// BUG-169: the path of a request was in the attribute http.url of the span of
// the endpoint, and in url.path of the span that otelhttp writes around the
// whole server, also for a request that no endpoint takes.
func TestTheSpansOfARequestHaveNoPath(t *testing.T) {
	rec := recordAPISpans(t)
	a := openAPIStartAPI(t, "span-path", func(a *DXAPI) {
		ok := func(aepr *DXAPIEndPointRequest) error {
			aepr.WriteResponseAsJSON(http.StatusOK, nil, utils.JSON{"ok": true})
			return nil
		}
		fails := func(aepr *DXAPIEndPointRequest) error {
			return errors.Errorf("cannot read %s", aepr.Request.URL.Path)
		}
		for uri, run := range map[string]DXAPIEndPointExecuteFunc{
			"/members": ok, "/files/{name}": ok, "/tree/": ok, "/broken/{name}": fails,
		} {
			a.NewEndPoint(uri, "", uri, "GET", EndPointTypeHTTPJSON, utilsHttp.RequestContentTypeNone, nil, run, nil, nil, nil, nil, 0, "")
		}
		a.RegisterRawHandler("/raw/", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(r.URL.Path))
		}))
	})
	for _, tc := range []struct {
		method, path string
		code         int
		route        string // of the span of the endpoint; "" when no endpoint takes the request
	}{
		{"GET", "/members", http.StatusOK, "/members"},
		{"GET", "/files/" + privatePathPart, http.StatusOK, "/files/{name}"},
		{"GET", "/tree/a/" + privatePathPart, http.StatusOK, "/tree/"},
		{"GET", "/broken/" + privatePathPart, http.StatusInternalServerError, "/broken/{name}"},
		{"POST", "/files/" + privatePathPart, http.StatusMethodNotAllowed, "/files/{name}"},
		{"OPTIONS", "/files/" + privatePathPart, http.StatusOK, ""},
		{"GET", "/raw/" + privatePathPart, http.StatusOK, ""},
		{"GET", "/nothing/" + privatePathPart, http.StatusNotFound, ""},
		{"GET", "/x/../raw/" + privatePathPart, http.StatusTemporaryRedirect, ""},
	} {
		t.Run(tc.method+" "+tc.path, func(t *testing.T) {
			before := len(rec.Ended())
			if got := outerDo(t, tc.method, "http://"+a.Address+tc.path, true); got.code != tc.code {
				t.Fatalf("answer %+v, want %d", got, tc.code)
			}
			route := ""
			for _, s := range spansOfRequest(t, rec, before) {
				if text := apiSpanText(s); strings.Contains(text, privatePathPart) {
					t.Errorf("the span holds the path:\n%s", text)
				}
				if s.SpanKind() == trace.SpanKindServer {
					continue
				}
				route = apiSpanAttribute(s, "http.route")
				if got := apiSpanAttribute(s, "http.url"); got != tc.route {
					t.Errorf("http.url %q, want the route %q", got, tc.route)
				}
			}
			if route != tc.route {
				t.Errorf("http.route %q, want %q", route, tc.route)
			}
		})
	}
}
