package export

import (
	"context"
	"runtime"
	"time"
	"unsafe"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	sdklog "go.opentelemetry.io/otel/sdk/log"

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
		Expect(q.head()).To(HaveLen(4000))
		// At most the 4000 queued slots and a quarter more, plus 64 KiB of noise.
		growth := int64(heapAlloc()) - int64(before)
		Expect(growth).To(BeNumerically(">", 0))
		Expect(growth).To(BeNumerically("<=", 5000*slot+64<<10))

		Expect(q.Enqueue(records(1000))).To(BeTrue())
		Expect(q.head()).To(HaveLen(5000))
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
		Expect(q.head()).To(HaveLen(8000))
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
