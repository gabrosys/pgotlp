package events_test

import (
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/gabrosys/pgotlp/events"
	"github.com/gabrosys/pgotlp/queries"
	"github.com/gabrosys/pgotlp/settings"
	"github.com/gabrosys/pgotlp/sources"
)

var _ = Describe("Finish", func() {
	It("queue full", func() {
		d := events.Define("ev", sources.EventQuery{
			Query: "SELECT now() AS ts", TimestampColumn: "ts", Interval: 10 * time.Second, Tolerance: 2 * time.Second,
		}, queries.Options{})
		key := events.Key{Query: "ev", Database: "app"}
		var w events.Windows
		w.Plan(map[events.Key]string{key: d.Fingerprint})
		stats, counter := newStats()
		q := &memQueue{max: 65536}

		upper := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
		run := w.Begin(key, &d, upper, upper)
		Expect(run).NotTo(BeNil())
		run.Records = []events.Record{{Query: "ev", Database: "app", Size: 40000}, {Query: "ev", Database: "app", Size: 40000}}
		Expect(w.Finish(run, q, 50000, stats)).To(BeTrue())

		Expect(q.take()).To(BeEmpty())
		Expect(counter("pgotlp_event_records_dropped_total", dropped("app", events.DropQueueFull)...)).To(Equal(int64(2)))
		Expect(counter("pgotlp_event_records_total", queryDB("app")...)).To(BeZero())
		s, ok := w.Get(key, d.Fingerprint)
		Expect(ok).To(BeTrue())
		Expect(s.Lower).To(Equal(upper.Add(-2 * time.Second)))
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
		Expect(run.Columns(m, fields, settings.EventLimits{MaxRowsPerRun: 10, MaxRecordBytes: 1024, MaxBytesPerRun: 1 << 20})).To(Succeed())
		ts, err := m.Encode(pgtype.TimestamptzOID, pgtype.BinaryFormatCode, upper.Add(-time.Second), nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(run.Row([][]byte{[]byte(strings.Repeat("x", text)), ts})).To(BeTrue())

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

	It("drops a record larger than maxBytesPerRun as too_large and goes on", func() {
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
		Expect(run.Columns(m, fields, settings.EventLimits{MaxRowsPerRun: 10, MaxRecordBytes: 4096, MaxBytesPerRun: 2048})).To(Succeed())
		ts, err := m.Encode(pgtype.TimestamptzOID, pgtype.BinaryFormatCode, upper.Add(-time.Second), nil)
		Expect(err).NotTo(HaveOccurred())

		// A body of 1536 bytes, within maxRecordBytes; the record costs more than maxBytesPerRun.
		Expect(run.Row([][]byte{[]byte(strings.Repeat("x", 1500)), ts})).To(BeTrue())
		Expect(run.Records).To(BeEmpty())
		Expect(run.Dropped[events.DropTooLarge]).To(Equal(1))

		Expect(run.Row([][]byte{[]byte("y"), ts})).To(BeTrue())
		Expect(run.Records).To(HaveLen(1))
	})
})
