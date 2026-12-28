package otel

import (
	"context"
	"testing"

	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// BUG-192: core.IsOtelEnabled follows the environment, and a program that
// does not use app never calls SetupOpenTelemetry. Each request, query and
// Redis call of such a program recorded into a nil handle.
func TestMetricsCanBeRecordedBeforeSetup(t *testing.T) {
	ctx := context.Background()
	record := func() {
		HTTPRequestDuration.Record(ctx, 1)
		HTTPRequestCount.Add(ctx, 1)
		DBQueryDuration.Record(ctx, 1)
		DBQueryCount.Add(ctx, 1)
		RedisOpDuration.Record(ctx, 1)
		RedisOpCount.Add(ctx, 1)
		HTTPClientDuration.Record(ctx, 1)
		HTTPClientCount.Add(ctx, 1)
	}
	func() {
		defer func() {
			if p := recover(); p != nil {
				t.Fatalf("a metric recorded before the setup: panic: %v", p)
			}
		}()
		record()
	}()

	// After the setup the metrics are exported, each once.
	reader := sdkmetric.NewManualReader()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	if err := InitMetrics(); err != nil {
		t.Fatal(err)
	}
	record()
	var data metricdata.ResourceMetrics
	if err := reader.Collect(ctx, &data); err != nil {
		t.Fatal(err)
	}
	seen := map[string]int{}
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			seen[m.Name]++
			if sum, ok := m.Data.(metricdata.Sum[int64]); ok && (len(sum.DataPoints) != 1 || sum.DataPoints[0].Value != 1) {
				t.Errorf("%s: got %+v, want one point of 1", m.Name, sum.DataPoints)
			}
		}
	}
	if len(seen) != 8 {
		t.Errorf("exported metrics: got %v, want 8", seen)
	}
	for name, n := range seen {
		if n != 1 {
			t.Errorf("%s: exported %d times", name, n)
		}
	}
}
