package producer_test

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/gabrosys/pgotlp/internal/producer"
	"github.com/gabrosys/pgotlp/internal/snapshot"
	"github.com/gabrosys/pgotlp/queries"
)

// BenchmarkProduce exports a snapshot of 50000 gauge series with no extra samples.
func BenchmarkProduce(b *testing.B) {
	store := snapshot.New(0)
	samples := make([]queries.Sample, 50000)
	for i := range samples {
		samples[i] = queries.Sample{
			Metric: "pg_x_n", Kind: queries.KindGauge, Value: 1,
			Labels: []queries.Label{{Key: "relname", Value: "table_" + strconv.Itoa(i)}},
		}
	}
	if err := store.Put(snapshot.Key{Query: "pg_x", Database: "app"}, "fp", samples, time.Unix(0, 0), time.Time{}); err != nil {
		b.Fatal(err)
	}
	prod := producer.New(store, nil, nil)
	b.ReportAllocs()
	for b.Loop() {
		if _, err := prod.Produce(context.Background()); err != nil {
			b.Fatal(err)
		}
	}
}
