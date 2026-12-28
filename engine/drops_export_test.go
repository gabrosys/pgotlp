package engine

import (
	"context"
	"fmt"
	"time"

	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/gabrosys/pgotlp/internal/metrictest"
	"github.com/gabrosys/pgotlp/internal/snapshot"
	"github.com/gabrosys/pgotlp/queries"
)

// DroppedSeries stores two entries with a series in common and a histogram without data, collects the
// engine's metrics, and returns pgotlp_query_dropped_series_total by reason.
func DroppedSeries(ctx context.Context) (map[string]int64, error) {
	e, err := newEngine(ctx, Options{Config: FileConfig("engine.yaml")}, nil)
	if err != nil {
		return nil, err
	}
	at := time.Now()
	gauge := queries.Sample{Metric: "shared", Kind: queries.KindGauge, Value: 1}
	if err := e.store.Put(snapshot.Key{Query: "a", Database: "app"}, "f", []queries.Sample{gauge}, at, time.Time{}); err != nil {
		return nil, fmt.Errorf("put a: %w", err)
	}
	empty := queries.Sample{Metric: "h", Kind: queries.KindHistogram}
	if err := e.store.Put(snapshot.Key{Query: "b", Database: "app"}, "f", []queries.Sample{gauge, empty}, at, time.Time{}); err != nil {
		return nil, fmt.Errorf("put b: %w", err)
	}

	// The producer counts the drops while a collection runs, so the second collection reports them.
	var rm metricdata.ResourceMetrics
	for range 2 {
		if err := e.reader.Collect(ctx, &rm); err != nil {
			return nil, fmt.Errorf("collect: %w", err)
		}
	}
	got := map[string]int64{}
	for _, m := range metrictest.Metrics(rm) {
		if m.Name != "pgotlp_query_dropped_series_total" {
			continue
		}
		for _, p := range metrictest.Points(m) {
			reason, _ := p.Attributes.Value("reason")
			got[reason.AsString()] += int64(p.Value)
		}
	}

	return got, e.mp.Shutdown(ctx)
}
