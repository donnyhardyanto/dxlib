package db_test

import (
	"context"
	"testing"

	"github.com/donnyhardyanto/dxlib/databases/db"
	"github.com/donnyhardyanto/dxlib/internal/fakesql"
	dxlibOtel "github.com/donnyhardyanto/dxlib/otel"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// recordMetrics sends the metrics of one test to the returned reader.
func recordMetrics(t *testing.T) *sdkmetric.ManualReader {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	saved := otel.GetMeterProvider()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	if err := dxlibOtel.InitMetrics(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		otel.SetMeterProvider(saved)
		if err := dxlibOtel.InitMetrics(); err != nil {
			t.Error(err)
		}
	})
	return reader
}

// metricEngines are the values of db.system in all database metrics, with the
// number of calls that the counter has for each.
func metricEngines(t *testing.T, reader *sdkmetric.ManualReader) (histogram, counter map[string]int64) {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatal(err)
	}
	histogram, counter = map[string]int64{}, map[string]int64{}
	engine := func(set attribute.Set) string {
		v, _ := set.Value("db.system")
		return v.AsString()
	}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			switch data := m.Data.(type) {
			case metricdata.Histogram[float64]:
				for _, p := range data.DataPoints {
					histogram[engine(p.Attributes)] += int64(p.Count)
				}
			case metricdata.Sum[int64]:
				for _, p := range data.DataPoints {
					counter[engine(p.Attributes)] += p.Value
				}
			}
		}
	}
	return histogram, counter
}

// BUG-168: the spans and the metrics of each engine said "postgresql".
func TestTheSpanAndTheMetricsNameTheEngine(t *testing.T) {
	for _, tc := range []struct{ driverName, engine string }{
		{"postgres", "postgresql"},
		{"postgresql", "postgresql"},
		{"postgres_v2", "postgresql"},
		{"mysql", "mariadb"},
		{"mariadb", "mariadb"},
		{"sqlserver", "mssql"},
		{"oracle", "oracle"},
		{"another", "other_sql"},
	} {
		t.Run(tc.driverName, func(t *testing.T) {
			rec := recordSpans(t)
			reader := recordMetrics(t)
			d, _ := fakesql.Open(tc.driverName, nil)
			defer func() { _ = d.Close() }()
			calls := dbCalls()
			for _, c := range calls {
				s := lastSpan(t, rec, func() {
					if err := c.run(context.Background(), d, "select id from users"); err != nil {
						t.Fatalf("%s: %v", c.name, err)
					}
				})
				for _, key := range []string{"db.system", "peer.service"} {
					if got := spanAttribute(s, key); got != tc.engine {
						t.Errorf("%s: %s %q, want %q", c.name, key, got, tc.engine)
					}
				}
			}
			histogram, counter := metricEngines(t, reader)
			want := int64(len(calls))
			if len(histogram) != 1 || histogram[tc.engine] != want || len(counter) != 1 || counter[tc.engine] != want {
				t.Errorf("the metrics have the engines %v and %v, want %d calls of %q only", histogram, counter, want, tc.engine)
			}
		})
	}
}

// DbOtelStart does not know the engine, so it must not name one.
func TestASpanWithoutADriverNameNamesNoEngine(t *testing.T) {
	rec := recordSpans(t)
	s := lastSpan(t, rec, func() {
		_, end := db.DbOtelStart(context.Background(), "db.OWN", "select id from users", 1)
		end(nil, 0)
	})
	for _, key := range []string{"db.system", "peer.service"} {
		if got := spanAttribute(s, key); got != "other_sql" {
			t.Errorf("%s %q, want other_sql", key, got)
		}
	}
}
