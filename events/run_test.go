package events_test

import (
	"runtime"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"go.opentelemetry.io/otel/attribute"

	"github.com/gabrosys/pgotlp/events"
	"github.com/gabrosys/pgotlp/queries"
	"github.com/gabrosys/pgotlp/selfmetrics"
	"github.com/gabrosys/pgotlp/settings"
	"github.com/gabrosys/pgotlp/sources"
)

// window is a Windows with one planned job and the numbers it counts.
type window struct {
	events.Windows
	def     events.Definition
	key     events.Key
	stats   *selfmetrics.Stats
	counter func(name string, attrs ...attribute.KeyValue) int64
	hashes  int // the room for them
}

// newWindow plans ev with an interval of 10 s and a tolerance of 2 s.
func newWindow() *window {
	GinkgoHelper()
	w := &window{key: events.Key{Query: "ev", Database: "app"}, hashes: 100}
	w.def = events.Define("ev", sources.EventQuery{
		Query: "SELECT now() AS ts", TimestampColumn: "ts", Interval: 10 * time.Second, Tolerance: 2 * time.Second,
	}, queries.Options{})
	w.Plan(map[events.Key]string{w.key: w.def.Fingerprint})
	w.stats, w.counter = newStats()
	return w
}

// begin starts a run at now.
func (w *window) begin(now time.Time) *events.Run {
	GinkgoHelper()
	run := w.Begin(w.key, &w.def, now, now)
	Expect(run).NotTo(BeNil())
	return run
}

// finish ends run into q and returns whether it left rows.
func (w *window) finish(run *events.Run, q events.Queue) bool {
	GinkgoHelper()
	left, ok := w.Finish(run, q, w.hashes, w.stats)
	Expect(ok).To(BeTrue())
	return left
}

func (w *window) state() events.State {
	GinkgoHelper()
	s, ok := w.Get(w.key, w.def.Fingerprint)
	Expect(ok).To(BeTrue())
	return s
}

var _ = Describe("Finish", func() {
	It("keeps the window of a run the queue refuses", func() {
		w := newWindow()
		q := &memQueue{max: 65536}
		upper := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
		run := w.begin(upper)
		run.Records = []events.Record{{Query: "ev", Database: "app", Size: 40000}, {Query: "ev", Database: "app", Size: 40000}}
		run.Dropped[events.DropConversion] = 1
		Expect(w.finish(run, q)).To(BeTrue())

		Expect(q.take()).To(BeEmpty())
		Expect(w.counter("pgotlp_event_records_total", queryDB("app")...)).To(BeZero())
		Expect(w.counter("pgotlp_event_records_dropped_total", dropped("app", events.DropConversion)...)).To(BeZero())
		next := w.begin(upper.Add(time.Minute))
		Expect(next.Lower).To(Equal(upper.Add(-12 * time.Second)))
		Expect(next.Upper).To(Equal(upper.Add(time.Minute)))
	})
})

// row is a row of the table that a run reads.
type row struct {
	id int64
	at time.Time
}

// rows returns n rows from id first on, the first at from and each step after the one before.
func rows(first, n int, from time.Time, step time.Duration) []row {
	out := make([]row, n)
	for i := range out {
		out[i] = row{int64(first + i), from.Add(time.Duration(i) * step)}
	}
	return out
}

// read runs the job at now over the rows of table inside the window, in the table's order, and keeps at most 50 of them.
func (w *window) read(now time.Time, table []row, q events.Queue) (left bool) {
	GinkgoHelper()
	run := w.begin(now)
	m := pgtype.NewMap()
	fields := []pgconn.FieldDescription{
		{Name: "id", DataTypeOID: pgtype.Int8OID, Format: pgtype.BinaryFormatCode},
		{Name: "ts", DataTypeOID: pgtype.TimestamptzOID, Format: pgtype.BinaryFormatCode},
	}
	limits := settings.EventLimits{MaxRowsPerRun: 50, MaxRecordBytes: 4096, MaxBytesPerRun: 1 << 20, MaxQueuedBytes: 1 << 20}
	Expect(run.Columns(m, fields, limits)).To(Succeed())
	for _, row := range table {
		if row.at.Before(run.Lower) || !row.at.Before(run.Upper) {
			continue
		}
		id, err := m.Encode(pgtype.Int8OID, pgtype.BinaryFormatCode, row.id, nil)
		Expect(err).NotTo(HaveOccurred())
		ts, err := m.Encode(pgtype.TimestamptzOID, pgtype.BinaryFormatCode, row.at, nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(run.Row([][]byte{id, ts})).To(BeTrue())
	}
	return w.finish(run, q)
}

// discard is a Queue that takes every record and keeps none.
type discard struct{}

func (discard) Enqueue([]events.Record) bool { return true }

var _ = Describe("A backlog", func() {
	start := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

	// arrivals finishes a window at start, then runs the job every 10 s from resume on until nothing is left, and returns
	// how often each id was queued.
	arrivals := func(w *window, resume time.Time, table []row) map[int64]int {
		GinkgoHelper()
		q := &memQueue{max: 1 << 30}
		for i := range 100 {
			if !w.read(resume.Add(time.Duration(i)*10*time.Second), table, q) {
				break
			}
			Expect(i).To(BeNumerically("<", 99))
		}
		ids := map[int64]int{}
		for _, rec := range q.take() {
			ids[body(rec)["id"].AsInt64()]++
		}
		return ids
	}
	once := func(n int) map[int64]int {
		ids := map[int64]int{}
		for i := range n {
			ids[int64(i+1)] = 1
		}
		return ids
	}

	It("arrives once when the query returns the newest rows first", func() {
		w := newWindow()
		w.finish(w.begin(start), &memQueue{})
		var table []row // four transactions, one time each
		for i := range 4 {
			table = append(table, rows(60*i+1, 60, start.Add(time.Duration(40-10*i)*time.Second), 0)...)
		}
		Expect(arrivals(w, start.Add(10*time.Minute), table)).To(Equal(once(240)))
	})

	It("arrives once when its rows were committed inside the tolerance and need more hashes than there are", func() {
		w := newWindow()
		w.finish(w.begin(start), &memQueue{})
		table := rows(1, 200, start.Add(-1900*time.Millisecond), time.Millisecond)
		Expect(arrivals(w, start.Add(10*time.Second), table)).To(Equal(once(200)))
	})

	It("arrives once when one instant fits the hashes the last window left free", func() {
		w := newWindow()
		old := rows(1000, 30, start.Add(-time.Second), 0)
		w.read(start, old, &memQueue{max: 1 << 30})
		burst := rows(1, 95, start.Add(500*time.Millisecond), 0)
		Expect(arrivals(w, start.Add(10*time.Second), append(old, burst...))).To(Equal(once(95)))
	})

	It("arrives when newer rows already sent fill the hashes, and sends some of those again", func() {
		w := newWindow()
		w.finish(w.begin(start), &memQueue{})
		q := &memQueue{max: 1 << 30}
		sent := rows(1000, 90, start.Add(-500*time.Millisecond), 0)
		w.read(start.Add(time.Millisecond), sent, q)
		w.read(start.Add(2*time.Millisecond), sent, q)
		Expect(q.take()).To(HaveLen(90))

		late := rows(1, 60, start.Add(-1500*time.Millisecond), 0)
		ids := arrivals(w, start.Add(100*time.Millisecond), append(sent, late...))
		for i := range int64(60) {
			Expect(ids[i+1]).To(Equal(1))
		}
		Expect(ids).To(HaveLen(60 + 40))
		Expect(w.counter("pgotlp_event_overlap_unkept_total", queryDB("app")...)).To(Equal(int64(40)))
	})

	It("arrives once without room for a hash when no two rows share a time", func() {
		w := newWindow()
		w.hashes = 0
		w.finish(w.begin(start), &memQueue{})
		Expect(arrivals(w, start.Add(10*time.Minute), rows(1, 200, start.Add(3*time.Second), time.Second))).To(Equal(once(200)))
	})

	It("needs one hash for all rows with the same values", func() {
		w := newWindow()
		w.hashes = 2
		w.finish(w.begin(start), &memQueue{})
		table := append(make([]row, 0, 52), rows(2, 1, start.Add(9*time.Second), 0)...)
		for range 51 {
			table = append(table, rows(1, 1, start.Add(9*time.Second), 0)...)
		}
		Expect(arrivals(w, start.Add(10*time.Second), table)).To(HaveKeyWithValue(int64(2), 1))
		Expect(w.counter("pgotlp_event_overlap_unkept_total", queryDB("app")...)).To(BeZero())
	})

	It("holds no more memory than its hashes need", func() {
		heapNow := func() int64 {
			runtime.GC()
			var m runtime.MemStats
			runtime.ReadMemStats(&m)
			return int64(m.HeapAlloc)
		}
		w := newWindow()
		w.def.Tolerance = time.Hour
		w.hashes = 1
		w.finish(w.begin(start), &memQueue{})
		run := w.begin(start.Add(10 * time.Second))
		m := pgtype.NewMap()
		fields := []pgconn.FieldDescription{
			{Name: "id", DataTypeOID: pgtype.Int8OID, Format: pgtype.BinaryFormatCode},
			{Name: "ts", DataTypeOID: pgtype.TimestamptzOID, Format: pgtype.BinaryFormatCode},
		}
		limits := settings.EventLimits{MaxRowsPerRun: 100000, MaxRecordBytes: 4096, MaxBytesPerRun: 1 << 30, MaxQueuedBytes: 1 << 30}
		Expect(run.Columns(m, fields, limits)).To(Succeed())
		ts, err := m.Encode(pgtype.TimestamptzOID, pgtype.BinaryFormatCode, start.Add(time.Second), nil)
		Expect(err).NotTo(HaveOccurred())
		before := heapNow()
		for i := range int64(50000) {
			id, err := m.Encode(pgtype.Int8OID, pgtype.BinaryFormatCode, i, nil)
			Expect(err).NotTo(HaveOccurred())
			Expect(run.Row([][]byte{id, ts})).To(BeTrue())
		}
		w.finish(run, discard{})
		run = nil
		Expect(heapNow() - before).To(BeNumerically("<", 256<<10))
		Expect(w.state().Overlap).To(HaveLen(1))
	})

	It("reads up to now() again right after it gave up an instant with more rows than the hashes", func() {
		w := newWindow()
		w.finish(w.begin(start), &memQueue{})
		q := &memQueue{max: 1 << 30}
		burst := rows(1, 300, start.Add(time.Millisecond), 0)
		Expect(w.read(start.Add(10*time.Second), burst, q)).To(BeTrue())
		Expect(w.read(start.Add(20*time.Second), burst, q)).To(BeTrue())
		Expect(q.take()).To(HaveLen(100))
		Expect(w.read(start.Add(5*time.Minute), append(burst, row{301, start.Add(4 * time.Minute)}), q)).To(BeFalse())
		recs := q.take()
		Expect(recs).To(HaveLen(1))
		Expect(body(recs[0])["id"].AsInt64()).To(Equal(int64(301)))
	})

	It("isn't read as a whole by the runs that send it", func() {
		w := newWindow()
		w.finish(w.begin(start), &memQueue{})
		table := rows(1, 1000, start, time.Second)
		Expect(w.read(start.Add(20*time.Minute), table, &memQueue{max: 1 << 30})).To(BeTrue())
		next := w.begin(start.Add(20 * time.Minute))
		Expect(next.Lower).To(Equal(start.Add(48 * time.Second)))
		Expect(next.Upper).To(Equal(start.Add(150 * time.Second)))
	})
})

var _ = Describe("Shorten", func() {
	start := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

	It("halves the span of a run that timed out, not below one interval, and doubles it after a finished one", func() {
		w := newWindow()
		Expect(w.finish(w.begin(start), &memQueue{})).To(BeFalse())
		at := func(s int) time.Time { return start.Add(time.Duration(s) * time.Second) }

		Expect(w.begin(at(50)).Upper).To(Equal(at(50)))
		w.Shorten(w.key, &w.def)
		Expect(w.begin(at(50)).Upper).To(Equal(at(25)))
		w.Shorten(w.key, &w.def)
		Expect(w.begin(at(50)).Upper).To(Equal(start.Add(12500 * time.Millisecond)))
		w.Shorten(w.key, &w.def)
		run := w.begin(at(50))
		Expect(run.Upper).To(Equal(at(10)))
		Expect(run.Lower).To(Equal(at(-2)))

		Expect(w.finish(run, &memQueue{})).To(BeTrue(), "now() is later than the end of the window")
		run = w.begin(at(50))
		Expect(run.Lower).To(Equal(at(8)))
		Expect(run.Upper).To(Equal(at(30)))
		Expect(w.finish(run, &memQueue{})).To(BeTrue())
		run = w.begin(at(50))
		Expect(run.Upper).To(Equal(at(50)))
		Expect(w.finish(run, &memQueue{})).To(BeFalse())
		Expect(w.state().Span).To(BeZero())
	})

	It("halves the span once per run that began", func() {
		w := newWindow()
		w.finish(w.begin(start), &memQueue{})
		w.begin(start.Add(80 * time.Second))
		w.Shorten(w.key, &w.def)
		w.Shorten(w.key, &w.def) // a run that timed out before it read the server's time
		Expect(w.state().Span).To(Equal(40 * time.Second))
	})
})

var _ = Describe("Row", func() {
	DescribeTable("maxRecordBytes limits the body's JSON length", func(text int, kept bool) {
		d := events.Define("ev", sources.EventQuery{
			Query: "SELECT now() AS ts", TimestampColumn: "ts", Interval: 10 * time.Second, Tolerance: 2 * time.Second,
		}, queries.Options{})
		key := events.Key{Query: "ev", Database: "app"}
		var w events.Windows
		w.Plan(map[events.Key]string{key: d.Fingerprint})
		upper := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
		run := w.Begin(key, &d, upper, upper)
		Expect(run).NotTo(BeNil())

		m := pgtype.NewMap()
		fields := []pgconn.FieldDescription{
			{Name: "b", DataTypeOID: pgtype.TextOID, Format: pgtype.BinaryFormatCode},
			{Name: "ts", DataTypeOID: pgtype.TimestamptzOID, Format: pgtype.BinaryFormatCode},
		}
		Expect(run.Columns(m, fields, settings.EventLimits{MaxRowsPerRun: 10, MaxRecordBytes: 1024, MaxBytesPerRun: 1 << 20, MaxQueuedBytes: 1 << 20})).To(Succeed())
		ts, err := m.Encode(pgtype.TimestamptzOID, pgtype.BinaryFormatCode, upper.Add(-time.Second), nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(run.Row([][]byte{[]byte(strings.Repeat("x", text)), ts})).To(BeTrue())
		run.End()

		if kept {
			Expect(run.Records).To(HaveLen(1))
			Expect(run.Dropped[events.DropTooLarge]).To(BeZero())
		} else {
			Expect(run.Records).To(BeEmpty())
			Expect(run.Dropped[events.DropTooLarge]).To(Equal(1))
		}
	},
		// {"b":"…","ts":"2026-01-02T03:04:04Z"} is 36 bytes besides the text.
		Entry("a body of 1024 bytes", 988, true),
		Entry("a body of 1025 bytes", 989, false),
	)

	It("drops a record larger than maxQueuedBytes as too_large and goes on", func() {
		d := events.Define("ev", sources.EventQuery{
			Query: "SELECT now() AS ts", TimestampColumn: "ts", Interval: 10 * time.Second, Tolerance: 2 * time.Second,
		}, queries.Options{})
		key := events.Key{Query: "ev", Database: "app"}
		var w events.Windows
		w.Plan(map[events.Key]string{key: d.Fingerprint})
		upper := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
		run := w.Begin(key, &d, upper, upper)
		Expect(run).NotTo(BeNil())

		m := pgtype.NewMap()
		fields := []pgconn.FieldDescription{
			{Name: "b", DataTypeOID: pgtype.TextOID, Format: pgtype.BinaryFormatCode},
			{Name: "ts", DataTypeOID: pgtype.TimestamptzOID, Format: pgtype.BinaryFormatCode},
		}
		Expect(run.Columns(m, fields, settings.EventLimits{MaxRowsPerRun: 10, MaxRecordBytes: 4096, MaxBytesPerRun: 1 << 20, MaxQueuedBytes: 2048})).To(Succeed())
		ts, err := m.Encode(pgtype.TimestamptzOID, pgtype.BinaryFormatCode, upper.Add(-time.Second), nil)
		Expect(err).NotTo(HaveOccurred())

		// A body of 1536 bytes, within maxRecordBytes; the record costs more than maxQueuedBytes.
		Expect(run.Row([][]byte{[]byte(strings.Repeat("x", 1500)), ts})).To(BeTrue())
		Expect(run.Dropped[events.DropTooLarge]).To(Equal(1))

		Expect(run.Row([][]byte{[]byte("y"), ts})).To(BeTrue())
		run.End()
		Expect(run.Records).To(HaveLen(1))
	})
})
