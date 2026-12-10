package export

import (
	"context"
	"runtime"
	"time"
	"unsafe"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/gabrosys/pgotlp/selfmetrics"
	"github.com/gabrosys/pgotlp/settings"
)

// heapAlloc is the heap in use; the second GC empties the sync.Pool victim caches.
func heapAlloc() uint64 {
	runtime.GC()
	runtime.GC()
	var s runtime.MemStats
	runtime.ReadMemStats(&s)
	return s.HeapAlloc
}

// blockingExporter signals each Export on started and returns once release is closed.
type blockingExporter struct {
	started chan struct{}
	release chan struct{}
}

func (e *blockingExporter) Export(context.Context, []sdklog.Record) error {
	e.started <- struct{}{}
	<-e.release
	return nil
}

func (*blockingExporter) Shutdown(context.Context) error { return nil }

func (*blockingExporter) ForceFlush(context.Context) error { return nil }

var _ = Describe("The event queue's backing array", Serial, func() {
	It("holds no slot of a moved array while a request is sent", func() {
		const slot = int(unsafe.Sizeof(EventRecord{}))
		records := func(n int) []EventRecord {
			recs := make([]EventRecord, n)
			for i := range recs {
				recs[i].Size = slot
			}
			return recs
		}
		q := NewEventQueue(1<<30, selfmetrics.NewStats())
		exp := &blockingExporter{started: make(chan struct{}), release: make(chan struct{})}
		l := NewEventLoop(q, &LogExporter{
			link: link{s: settings.Exporter{Protocol: settings.ProtocolHTTP, Interval: time.Hour}}, exp: exp,
		}, nil, selfmetrics.NewStats(), time.Minute, 1)

		before := heapAlloc()
		Expect(q.Enqueue(records(2000))).To(BeTrue())
		drained := make(chan struct{})
		go func() {
			defer close(drained)
			l.drain(context.Background())
		}()
		<-exp.started
		// Enqueue moves the queue to a new array while the first request is sent.
		q.mu.Lock()
		old := cap(q.recs)
		q.mu.Unlock()
		for moved := false; !moved; {
			Expect(q.Enqueue(records(1))).To(BeTrue())
			q.mu.Lock()
			moved = cap(q.recs) != old
			q.mu.Unlock()
		}
		growth := int64(heapAlloc()) - int64(before)
		q.mu.Lock()
		held := q.held()
		q.mu.Unlock()
		Expect(growth).To(BeNumerically(">", 0))
		Expect(growth).To(BeNumerically("<=", held+64<<10))

		close(exp.release)
		for {
			select {
			case <-exp.started:
				continue
			case <-drained:
			}
			break
		}
		runtime.KeepAlive(q)
	})

	It("keeps no sent slot after a partial export and a refill", func() {
		const slot = int(unsafe.Sizeof(EventRecord{}))
		records := func(n int) []EventRecord {
			recs := make([]EventRecord, n)
			for i := range recs {
				recs[i].Size = 1
			}
			return recs
		}
		q := NewEventQueue(1<<20, selfmetrics.NewStats())
		before := heapAlloc()
		Expect(q.Enqueue(records(10000))).To(BeTrue())

		q.remove(6000)
		Expect(q.queued()).To(Equal(4000))
		// At most the 4000 queued slots and a quarter more, plus 64 KiB of noise.
		growth := int64(heapAlloc()) - int64(before)
		Expect(growth).To(BeNumerically(">", 0))
		Expect(growth).To(BeNumerically("<=", 5000*slot+64<<10))

		Expect(q.Enqueue(records(1000))).To(BeTrue())
		Expect(q.queued()).To(Equal(5000))
		growth = int64(heapAlloc()) - int64(before)
		Expect(growth).To(BeNumerically(">", 0))
		Expect(growth).To(BeNumerically("<=", 5000*slot+64<<10))
		runtime.KeepAlive(q)
	})

	It("counts its unused slots in its bytes and refuses a record they push over the cap", func() {
		const slot = int(unsafe.Sizeof(EventRecord{}))
		records := func(n, size int) []EventRecord {
			recs := make([]EventRecord, n)
			for i := range recs {
				recs[i].Size = size
			}
			return recs
		}
		q := NewEventQueue(10000*slot, selfmetrics.NewStats())
		before := heapAlloc()
		Expect(q.Enqueue(records(8000, slot))).To(BeTrue())
		// The array grows to 10000 slots: 9000 queued and 1000 spare.
		Expect(q.Enqueue(records(1000, slot))).To(BeTrue())
		q.remove(1000)
		Expect(q.queued()).To(Equal(8000))
		Expect(q.held()).To(Equal(10000 * slot))
		growth := int64(heapAlloc()) - int64(before)
		Expect(growth).To(BeNumerically(">", 0))
		Expect(growth).To(BeNumerically("<=", q.held()+64<<10))

		Expect(q.Enqueue(records(1, slot))).To(BeTrue())
		Expect(q.Enqueue(records(1, 2*slot))).To(BeFalse())
		Expect(q.held()).To(BeNumerically("<=", 10000*slot))
		runtime.KeepAlive(q)
	})

	It("compacts its sent slots before it refuses a record", func() {
		const slot = int(unsafe.Sizeof(EventRecord{}))
		records := func(n, size int) []EventRecord {
			recs := make([]EventRecord, n)
			for i := range recs {
				recs[i].Size = size
			}
			return recs
		}
		q := NewEventQueue(10000*slot, selfmetrics.NewStats())
		Expect(q.Enqueue(records(8000, slot))).To(BeTrue())
		Expect(q.Enqueue(records(1000, slot))).To(BeTrue())
		// 5000 queued, 4000 sent and 1000 spare slots; compacted, 5000 queued and 1250 spare.
		q.remove(4000)
		Expect(q.held()).To(Equal(10000 * slot))

		Expect(q.Enqueue(records(1, 3752*slot))).To(BeFalse())
		Expect(q.Enqueue(records(1, 3751*slot))).To(BeTrue())
		Expect(q.held()).To(Equal(10000 * slot))
	})
})

// nopExporter accepts every request.
type nopExporter struct{}

func (nopExporter) Export(context.Context, []sdklog.Record) error { return nil }

func (nopExporter) Shutdown(context.Context) error { return nil }

func (nopExporter) ForceFlush(context.Context) error { return nil }

var _ = Describe("The log queue", func() {
	It("log queue bytes", func() {
		stats := selfmetrics.NewStats()
		reader := sdkmetric.NewManualReader()
		provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
		DeferCleanup(provider.Shutdown)
		Expect(selfmetrics.Register(provider.Meter("test"), stats)).To(Succeed())
		// gauge returns the points of the gauge called name.
		gauge := func(name string) []float64 {
			GinkgoHelper()
			var rm metricdata.ResourceMetrics
			Expect(reader.Collect(context.Background(), &rm)).To(Succeed())
			var out []float64
			for _, sm := range rm.ScopeMetrics {
				for _, m := range sm.Metrics {
					if g, ok := m.Data.(metricdata.Gauge[float64]); ok && m.Name == name {
						for _, p := range g.DataPoints {
							out = append(out, p.Value)
						}
					}
				}
			}
			return out
		}
		rec := func() []EventRecord { return []EventRecord{{Size: 40000}} }

		q := NewLogQueue(64<<10, stats)
		Expect(gauge("pgotlp_log_queue_bytes")).To(Equal([]float64{0}))
		Expect(q.Enqueue(rec())).To(BeTrue())
		Expect(gauge("pgotlp_log_queue_bytes")).To(Equal([]float64{40000}))
		Expect(q.Enqueue(rec())).To(BeFalse())
		Expect(gauge("pgotlp_log_queue_bytes")).To(Equal([]float64{40000}))

		l := NewLogLoop(q, &LogExporter{
			link: link{s: settings.Exporter{Protocol: settings.ProtocolHTTP, Interval: time.Hour}}, exp: nopExporter{},
		}, nil, stats, time.Minute, 1000)
		l.drain(context.Background())
		Expect(gauge("pgotlp_log_queue_bytes")).To(Equal([]float64{0}))
		Expect(q.Enqueue(rec())).To(BeTrue())
		Expect(gauge("pgotlp_log_queue_bytes")).To(Equal([]float64{40000}))
		Expect(gauge("pgotlp_event_queue_bytes")).To(BeEmpty())
	})
})
