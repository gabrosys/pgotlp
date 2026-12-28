package events_test

import (
	"context"
	"sync"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/gabrosys/pgotlp/events"
	"github.com/gabrosys/pgotlp/selfmetrics"
)

// memQueue is a Queue that holds at most max bytes of records, all of a run or none.
type memQueue struct {
	mu      sync.Mutex // guards records and bytes
	max     int
	records []events.Record
	bytes   int
}

func (q *memQueue) Enqueue(records []events.Record) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	size := 0
	for _, r := range records {
		size += r.Size
	}
	if q.bytes+size > q.max {
		return false
	}
	q.bytes += size
	q.records = append(q.records, records...)
	return true
}

// len returns how many records are queued.
func (q *memQueue) len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.records)
}

// take returns the records queued since the last take.
func (q *memQueue) take() []events.Record {
	q.mu.Lock()
	defer q.mu.Unlock()
	out := q.records
	q.records, q.bytes = nil, 0
	return out
}

// newStats returns self-metrics whose values counter reads.
func newStats() (*selfmetrics.Stats, func(name string, attrs ...attribute.KeyValue) int64) {
	GinkgoHelper()
	stats := selfmetrics.NewStats()
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	DeferCleanup(provider.Shutdown)
	Expect(selfmetrics.Register(provider.Meter("test"), stats)).To(Succeed())
	counter := func(name string, attrs ...attribute.KeyValue) int64 {
		GinkgoHelper()
		var rm metricdata.ResourceMetrics
		Expect(reader.Collect(context.Background(), &rm)).To(Succeed())
		want := attribute.NewSet(attrs...)
		for _, sm := range rm.ScopeMetrics {
			for _, m := range sm.Metrics {
				sum, ok := m.Data.(metricdata.Sum[int64])
				if m.Name != name || !ok {
					continue
				}
				for _, dp := range sum.DataPoints {
					if dp.Attributes.Equals(&want) {
						return dp.Value
					}
				}
			}
		}
		return 0
	}
	return stats, counter
}

// dropped is the attribute set of pgotlp_event_records_dropped_total for query ev on database and reason.
func dropped(database string, reason events.DropReason) []attribute.KeyValue {
	return []attribute.KeyValue{
		attribute.String("query", "ev"), attribute.String("database", database), attribute.String("reason", string(reason)),
	}
}

// queryDB is the attribute set of query ev on database.
func queryDB(database string) []attribute.KeyValue {
	return []attribute.KeyValue{attribute.String("query", "ev"), attribute.String("database", database)}
}

// body returns the body of rec by column name.
func body(rec events.Record) map[string]attribute.Value {
	GinkgoHelper()
	b := rec.Record.Body()
	Expect(b.Type()).To(Equal(attribute.MAP))
	out := map[string]attribute.Value{}
	for _, kv := range b.AsMap() {
		out[string(kv.Key)] = kv.Value
	}
	return out
}
