package export

import (
	"context"
	"sync"
	"unsafe"

	"go.opentelemetry.io/otel/log"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	"go.opentelemetry.io/otel/sdk/resource"

	"github.com/gabrosys/pgotlp/internal/version"
	"github.com/gabrosys/pgotlp/selfmetrics"
)

// EventRecord is a record of an event run with the query and database it came from.
type EventRecord struct {
	Record   sdklog.Record
	Query    string
	Database string
	Size     int // computed by the caller, events.Size
}

// RunBuffer holds the records emitted with a context that carries it.
type RunBuffer struct {
	mu   sync.Mutex // guards recs
	recs []sdklog.Record
}

type runBufferKey struct{}

// WithRunBuffer returns ctx carrying a new RunBuffer, and the buffer.
func WithRunBuffer(ctx context.Context) (context.Context, *RunBuffer) {
	b := &RunBuffer{}
	return context.WithValue(ctx, runBufferKey{}, b), b
}

// Records returns the records emitted since the last call, in order, and empties the buffer. The slice is
// valid until the next Emit with the buffer.
func (b *RunBuffer) Records() []sdklog.Record {
	b.mu.Lock()
	defer b.mu.Unlock()
	recs := b.recs
	b.recs = b.recs[:0]
	return recs
}

func runBufferFrom(ctx context.Context) *RunBuffer {
	b, _ := ctx.Value(runBufferKey{}).(*RunBuffer)
	return b
}

// runProcessor clones each record emitted with a RunBuffer in its context into that buffer, and drops the others.
type runProcessor struct{}

func (runProcessor) Enabled(ctx context.Context, _ sdklog.EnabledParameters) bool {
	return runBufferFrom(ctx) != nil
}

func (runProcessor) OnEmit(ctx context.Context, r *sdklog.Record) error {
	if b := runBufferFrom(ctx); b != nil {
		b.mu.Lock()
		b.recs = append(b.recs, r.Clone())
		b.mu.Unlock()
	}
	return nil
}

func (runProcessor) Shutdown(context.Context) error { return nil }

func (runProcessor) ForceFlush(context.Context) error { return nil }

// EventPipeline gives the event records the resource and the scope of the metrics: an sdk/log record
// gets them only from the Logger that emits it.
type EventPipeline struct {
	logger log.Logger
}

// NewEventPipeline returns a pipeline whose records carry res and the scope ScopeName.
func NewEventPipeline(res *resource.Resource) *EventPipeline {
	provider := sdklog.NewLoggerProvider(
		// WithResource adds the OTEL_RESOURCE_ATTRIBUTES and OTEL_SERVICE_NAME attributes res lacks.
		sdklog.WithResource(res),
		sdklog.WithProcessor(runProcessor{}),
		// Explicit, so OTEL_LOGRECORD_ATTRIBUTE_* never apply.
		sdklog.WithAttributeCountLimit(-1),
		sdklog.WithAttributeValueLengthLimit(-1),
	)
	return &EventPipeline{logger: provider.Logger(ScopeName, log.WithInstrumentationVersion(version.Version))}
}

// Logger returns the Logger of the event records. Emit keeps a record only in the RunBuffer of its context.
func (p *EventPipeline) Logger() log.Logger { return p.logger }

// EventQueue holds the records waiting for export, at most maxBytes of record sizes and unused slots.
type EventQueue struct {
	mu       sync.Mutex // guards recs, sent, bytes, maxBytes and closed
	recs     []EventRecord
	sent     int // the cleared slots at the start of recs, whose records were sent
	bytes    int
	maxBytes int
	closed   bool // set by Close: Enqueue refuses every record
	stats    signalStats

	sending sync.Mutex // held while an export sends from the head, so two loops never send the same records
}

// NewEventQueue returns an empty queue of at most maxBytes, which reports its bytes to stats.
func NewEventQueue(maxBytes int, stats *selfmetrics.Stats) *EventQueue {
	return newQueue(maxBytes, eventStats(stats))
}

// NewLogQueue returns an empty queue of server log records of at most maxBytes, which reports its bytes to
// stats as pgotlp_log_queue_bytes. Its records carry no query or database.
func NewLogQueue(maxBytes int, stats *selfmetrics.Stats) *EventQueue {
	return newQueue(maxBytes, logStats(stats))
}

func newQueue(maxBytes int, stats signalStats) *EventQueue {
	stats.queueBytes(0)
	return &EventQueue{maxBytes: maxBytes, stats: stats}
}

// Enqueue appends recs if they all fit in the queue and reports whether it did; it adds none otherwise.
func (q *EventQueue) Enqueue(recs []EventRecord) bool {
	n := 0
	for _, r := range recs {
		n += r.Size
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return false
	}
	// The unused slots after the append: the spare and sent ones in place, max(len(recs), queued/4) − len(recs) after realloc.
	inPlace := cap(q.recs) - len(q.recs) + q.sent - len(recs)
	moved := max(len(recs), (len(q.recs)-q.sent)/4) - len(recs)
	switch {
	case len(q.recs)+len(recs) <= cap(q.recs) && q.bytes+n+inPlace*slotSize <= q.maxBytes:
	case q.bytes+n+moved*slotSize <= q.maxBytes:
		q.realloc(len(recs))
	default:
		return false
	}
	q.recs = append(q.recs, recs...)
	q.bytes += n
	q.stats.queueBytes(q.held())
	return true
}

// Close makes later Enqueue calls refuse their records and report no bytes.
func (q *EventQueue) Close() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.closed = true
}

// SetMaxBytes makes maxBytes the cap of later Enqueue calls; the records queued stay.
func (q *EventQueue) SetMaxBytes(maxBytes int) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.maxBytes = maxBytes
}

// realloc moves the queued records to a new array with room for more and a quarter of spare slots, which
// held counts; the sent slots stay behind.
func (q *EventQueue) realloc(more int) {
	queued := q.recs[q.sent:]
	recs := make([]EventRecord, len(queued), len(queued)+max(more, len(queued)/4))
	copy(recs, queued)
	q.recs, q.sent = recs, 0
}

// slotSize is the memory of one slot of the queue's array.
const slotSize = int(unsafe.Sizeof(EventRecord{}))

// held is the bytes the queue holds: its records' sizes and its array's unused slots, sent or spare.
func (q *EventQueue) held() int {
	return q.bytes + (cap(q.recs)-len(q.recs)+q.sent)*slotSize
}

// head returns the records queued now, oldest first. A remove invalidates it.
func (q *EventQueue) head() []EventRecord {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.recs[q.sent:len(q.recs):len(q.recs)]
}

// next copies the oldest records that go in one request, out of the n oldest: at most maxRecords, and at least
// one, within maxBytes by record size. It returns them and their queries and databases; the copies keep no
// array of the queue alive.
func (q *EventQueue) next(n, maxRecords, maxBytes int) ([]sdklog.Record, []selfmetrics.QueryDatabase) {
	q.mu.Lock()
	defer q.mu.Unlock()
	recs := q.recs[q.sent : q.sent+n]
	k, size := 0, 0
	for k < len(recs) && k < maxRecords && (k == 0 || size+recs[k].Size <= maxBytes) {
		size += recs[k].Size
		k++
	}
	batch := make([]sdklog.Record, k)
	keys := make([]selfmetrics.QueryDatabase, k)
	for i, r := range recs[:k] {
		batch[i], keys[i] = r.Record, selfmetrics.QueryDatabase{Query: r.Query, Database: r.Database}
	}
	return batch, keys
}

// remove drops the n oldest records, and compacts the array once its sent slots pass half of it.
func (q *EventQueue) remove(n int) {
	if n == 0 {
		return
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	sent := q.recs[q.sent : q.sent+n]
	for _, r := range sent {
		q.bytes -= r.Size
	}
	clear(sent)
	q.sent += n
	switch {
	case q.sent == len(q.recs):
		q.recs, q.sent = nil, 0
	case q.sent > len(q.recs)/2:
		q.realloc(0)
	}
	q.stats.queueBytes(q.held())
}
