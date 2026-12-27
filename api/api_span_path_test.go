package api

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/donnyhardyanto/dxlib/core"
	"github.com/donnyhardyanto/dxlib/errors"
	dxlibOtel "github.com/donnyhardyanto/dxlib/otel"
	"github.com/donnyhardyanto/dxlib/utils"
	utilsHttp "github.com/donnyhardyanto/dxlib/utils/http"
	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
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

// recordAPIMetrics turns the metrics on for one test and returns their reader.
// otelhttp takes its meter when the server starts, so call this before that.
func recordAPIMetrics(t *testing.T) *sdkmetric.ManualReader {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	saved := otel.GetMeterProvider()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	t.Cleanup(func() { otel.SetMeterProvider(saved) })
	return reader
}

// serverMetricRoutes returns http.route of each point of the duration that
// otelhttp measures, by the method of the request.
func serverMetricRoutes(t *testing.T, reader *sdkmetric.ManualReader) map[string][]string {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatal(err)
	}
	routes := map[string][]string{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			h, ok := m.Data.(metricdata.Histogram[float64])
			if !ok || m.Name != "http.server.request.duration" {
				continue
			}
			for _, p := range h.DataPoints {
				method, _ := p.Attributes.Value("http.request.method")
				route, _ := p.Attributes.Value("http.route")
				routes[method.AsString()] = append(routes[method.AsString()], route.AsString())
			}
		}
	}
	return routes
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
// whole server, also for a request that no endpoint takes. For a CONNECT request
// that the mux redirects to the final slash, the path was also in the name of
// that span and in http.route of its metrics.
func TestTheSpansOfARequestHaveNoPath(t *testing.T) {
	metrics := recordAPIMetrics(t)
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
			"/members": ok, "/files/{name}": ok, "/tree/": ok, "/broken/{name}": fails, "/folders/{name}/": ok,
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
		serverSpan   string // the name of the span around the server
	}{
		{"GET", "/members", http.StatusOK, "/members", "GET /members"},
		{"GET", "/files/" + privatePathPart, http.StatusOK, "/files/{name}", "GET /files/{name}"},
		{"GET", "/tree/a/" + privatePathPart, http.StatusOK, "/tree/", "GET /tree/"},
		{"GET", "/broken/" + privatePathPart, http.StatusInternalServerError, "/broken/{name}", "GET /broken/{name}"},
		{"POST", "/files/" + privatePathPart, http.StatusMethodNotAllowed, "/files/{name}", "POST /files/{name}"},
		{"OPTIONS", "/files/" + privatePathPart, http.StatusOK, "", "OPTIONS /files/{name}"},
		{"GET", "/raw/" + privatePathPart, http.StatusOK, "", "GET /raw/"},
		{"GET", "/nothing/" + privatePathPart, http.StatusNotFound, "", "GET"},
		{"GET", "/x/../raw/" + privatePathPart, http.StatusTemporaryRedirect, "", "GET /raw/"},
		{"GET", "/folders/" + privatePathPart, http.StatusTemporaryRedirect, "", "GET /folders/{name}/"},
		{"CONNECT", "/folders/" + privatePathPart, http.StatusTemporaryRedirect, "", "CONNECT"},
		{"CONNECT", "/folders/" + privatePathPart + "/", http.StatusMethodNotAllowed, "/folders/{name}/", "CONNECT"},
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
					if s.Name() != tc.serverSpan {
						t.Errorf("the name of the span of the server is %q, want %q", s.Name(), tc.serverSpan)
					}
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

	routes := serverMetricRoutes(t, metrics)
	for method, rs := range routes {
		for _, route := range rs {
			if strings.Contains(route, privatePathPart) {
				t.Errorf("http.route of the metrics of %s holds the path: %q", method, route)
			}
		}
	}
	if !slices.Contains(routes["GET"], "/folders/{name}/") || len(routes["CONNECT"]) == 0 {
		t.Errorf("the metrics have the routes %v, want /folders/{name}/ for GET and a point for CONNECT", routes)
	}
}
