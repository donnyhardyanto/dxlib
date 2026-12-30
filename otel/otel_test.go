package otel

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/donnyhardyanto/dxlib/core"
	"go.opentelemetry.io/otel"
)

const (
	testSpanName   = "span-before-the-stop"
	testMetricName = "http.server.request.count"
)

// testCollector is a collector of one signal. It keeps the body of each request that it accepts.
type testCollector struct {
	server *httptest.Server
	mu     sync.Mutex
	bodies [][]byte
}

func newTestCollector(t *testing.T) *testCollector {
	t.Helper()
	c := &testCollector{}
	c.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		c.mu.Lock()
		c.bodies = append(c.bodies, body)
		c.mu.Unlock()
	}))
	t.Cleanup(c.server.Close)
	return c
}

// has says whether an accepted request holds the name. A name is plain text in the protobuf body.
func (c *testCollector) has(name string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, body := range c.bodies {
		if bytes.Contains(body, []byte(name)) {
			return true
		}
	}
	return false
}

// refusedURL is an address at which nothing listens.
func refusedURL(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := l.Addr().String()
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	return "http://" + address
}

// unavailableURL is a collector that answers 503 to each request, so an exporter tries again until its time is over.
func unavailableURL(t *testing.T) string {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(server.Close)
	return server.URL
}

// stopWithOneSpanAndOneMetric starts OpenTelemetry with the two collectors, makes one span and one metric, and gives the
// time that the stop took.
func stopWithOneSpanAndOneMetric(t *testing.T, tracesURL, metricsURL string) time.Duration {
	t.Helper()
	for _, entry := range os.Environ() {
		name, value, _ := strings.Cut(entry, "=")
		if strings.HasPrefix(name, "OTEL_") {
			t.Setenv(name, value) // puts the value back after the test
			if err := os.Unsetenv(name); err != nil {
				t.Fatal(err)
			}
		}
	}
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", tracesURL+"/v1/traces")
	t.Setenv("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", metricsURL+"/v1/metrics")

	oldEnabled, oldTracer, oldMeter := core.IsOtelEnabled, tracerProvider, meterProvider
	oldGlobalTracer, oldGlobalMeter := otel.GetTracerProvider(), otel.GetMeterProvider()
	oldPropagator := otel.GetTextMapPropagator()
	t.Cleanup(func() {
		core.IsOtelEnabled, tracerProvider, meterProvider = oldEnabled, oldTracer, oldMeter
		otel.SetTracerProvider(oldGlobalTracer)
		otel.SetMeterProvider(oldGlobalMeter)
		otel.SetTextMapPropagator(oldPropagator)
	})

	core.IsOtelEnabled = true
	if err := SetupOpenTelemetry("otel-stop-test"); err != nil {
		t.Fatal(err)
	}
	if !core.IsOtelEnabled {
		t.Fatal("SetupOpenTelemetry turned OpenTelemetry off")
	}

	ctx := context.Background()
	_, span := tracerProvider.Tracer("otel-stop-test").Start(ctx, testSpanName)
	span.End()
	HTTPRequestCount.Add(ctx, 1)

	start := time.Now()
	if err := ShutdownOpenTelemetry(); err != nil {
		t.Fatal(err)
	}
	return time.Since(start)
}

func TestShutdownSendsTheLastMetricsWhenTheTraceCollectorIsDown(t *testing.T) {
	for name, tracesURL := range map[string]func(*testing.T) string{
		"nothing listens": refusedURL,
		"answers 503":     unavailableURL,
	} {
		t.Run(name, func(t *testing.T) {
			metrics := newTestCollector(t)
			took := stopWithOneSpanAndOneMetric(t, tracesURL(t), metrics.server.URL)
			if !metrics.has(testMetricName) {
				t.Errorf("the metric %s did not arrive at its collector; the stop took %s", testMetricName, took)
			}
		})
	}
}

func TestShutdownSendsTheLastTracesWhenTheMetricCollectorIsDown(t *testing.T) {
	traces := newTestCollector(t)
	took := stopWithOneSpanAndOneMetric(t, traces.server.URL, unavailableURL(t))
	if !traces.has(testSpanName) {
		t.Errorf("the span %s did not arrive at its collector; the stop took %s", testSpanName, took)
	}
}

// The limit of a stop is 5 seconds for both signals together: an operator sets the kill time of the host by it.
func TestShutdownWithBothCollectorsDownStaysWithinOneLimit(t *testing.T) {
	took := stopWithOneSpanAndOneMetric(t, unavailableURL(t), unavailableURL(t))
	if took > 8*time.Second {
		t.Errorf("the stop took %s, want about 5 s", took)
	}
}
