package serverlog_test

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/log"

	"github.com/gabrosys/pgotlp/internal/serverlog"
)

// attributes returns rec's attributes by key, as string or int64.
func attributes(rec serverlog.Record) map[string]any {
	out := map[string]any{}
	rec.Record.WalkAttributes(func(kv attribute.KeyValue) bool {
		out[string(kv.Key)] = kv.Value.AsInterface()
		return true
	})
	return out
}

var _ = Describe("NewRecord", func() {
	observed := time.Date(2026, 12, 5, 19, 42, 0, 0, time.UTC)

	newRecord := func(e serverlog.Entry) serverlog.Record {
		rec, err := serverlog.NewRecord(e, observed)
		Expect(err).NotTo(HaveOccurred())
		Expect(rec.Record.ObservedTimestamp()).To(BeTemporally("==", observed))
		return rec
	}

	DescribeTable("timestamp",
		func(ts string, want time.Time) {
			e := serverlog.Entry{}
			if ts != "" {
				e["timestamp"] = ts
			}
			rec := newRecord(e)
			got := rec.Record.Timestamp()
			if want.IsZero() {
				Expect(got.IsZero()).To(BeTrue(), "got %s", got)
				return
			}
			Expect(got).To(BeTemporally("==", want))
		},
		Entry("UTC", "2026-12-05 19:41:01.206 UTC", time.Date(2026, 12, 5, 19, 41, 1, 206e6, time.UTC)),
		Entry("GMT", "2026-12-05 19:41:01.206 GMT", time.Date(2026, 12, 5, 19, 41, 1, 206e6, time.UTC)),
		Entry("-03", "2026-12-05 16:41:12.157 -03", time.Date(2026, 12, 5, 19, 41, 12, 157e6, time.UTC)),
		Entry("+0545", "2026-12-06 01:26:01.206 +0545", time.Date(2026, 12, 5, 19, 41, 1, 206e6, time.UTC)),
		Entry("CET", "2026-12-05 20:41:01.206 CET", time.Time{}),
		Entry("IST", "2026-12-06 01:11:01.206 IST", time.Time{}),
		Entry("missing", "", time.Time{}),
		Entry("month 13", "2026-13-01 19:41:01.206 UTC", time.Time{}),
		Entry("February 30", "2026-02-30 19:41:01.206 UTC", time.Time{}),
		Entry("hour 24", "2026-12-05 24:41:01.206 UTC", time.Time{}),
		Entry("no milliseconds", "2026-12-05 19:41:01 UTC", time.Time{}),
		Entry("offset minutes 60", "2026-12-05 19:41:01.206 +0560", time.Time{}),
		Entry("offset of 3 digits", "2026-12-05 19:41:01.206 +055", time.Time{}),
		Entry("sign in a digit", "2026-12-05 19:41:01.2-6 UTC", time.Time{}),
	)

	DescribeTable("severity",
		func(text string, number log.Severity) {
			rec := newRecord(serverlog.Entry{"error_severity": text})
			Expect(rec.Record.SeverityText()).To(Equal(text))
			Expect(rec.Record.Severity()).To(Equal(number))
		},
		Entry("DEBUG", "DEBUG", log.Severity(5)),
		Entry("LOG", "LOG", log.Severity(9)),
		Entry("INFO", "INFO", log.Severity(10)),
		Entry("NOTICE", "NOTICE", log.Severity(11)),
		Entry("WARNING", "WARNING", log.Severity(13)),
		Entry("ERROR", "ERROR", log.Severity(17)),
		Entry("FATAL", "FATAL", log.Severity(21)),
		Entry("PANIC", "PANIC", log.Severity(24)),
		Entry("???", "???", log.Severity(0)),
	)

	It("attributes", func() {
		// Every key of PostgreSQL 18 and 19's jsonlog.c, plus one PostgreSQL could add.
		line := `{"timestamp":"2026-12-05 19:41:01.206 UTC","user":"u","dbname":"d","pid":42,` +
			`"remote_host":"10.0.0.1","remote_port":5433,"session_id":"s","line_num":3,"ps":"idle",` +
			`"session_start":"2026-12-05 19:40:00 UTC","vxid":"3/4","txid":5,"error_severity":"ERROR",` +
			`"state_code":"22012","message":"division by zero","detail":"de","hint":"hi","internal_query":"iq",` +
			`"internal_position":6,"context":"co","statement":"select 1/0","cursor_position":8,` +
			`"func_name":"int4div","file_name":"int.c","file_line_num":841,"application_name":"psql",` +
			`"backend_type":"client backend","leader_pid":9,"query_id":-123,"new_key":1}`
		e, err := serverlog.Parse([]byte(line))
		Expect(err).NotTo(HaveOccurred())
		rec := newRecord(e)
		Expect(rec.Record.Body().AsString()).To(Equal("division by zero"))
		Expect(rec.Record.EventName()).To(BeEmpty())
		Expect(rec.Size).To(BeNumerically(">", len(line)))
		Expect(attributes(rec)).To(Equal(map[string]any{
			"db.system.name":               "postgresql",
			"db.namespace":                 "d",
			"db.response.status_code":      "22012",
			"db.query.text":                "select 1/0",
			"client.address":               "10.0.0.1",
			"client.port":                  int64(5433),
			"process.pid":                  int64(42),
			"code.function.name":           "int4div",
			"code.file.path":               "int.c",
			"code.line.number":             int64(841),
			"postgresql.user":              "u",
			"postgresql.session_id":        "s",
			"postgresql.line_num":          int64(3),
			"postgresql.ps":                "idle",
			"postgresql.session_start":     "2026-12-05 19:40:00 UTC",
			"postgresql.vxid":              "3/4",
			"postgresql.txid":              int64(5),
			"postgresql.detail":            "de",
			"postgresql.hint":              "hi",
			"postgresql.internal_query":    "iq",
			"postgresql.internal_position": int64(6),
			"postgresql.context":           "co",
			"postgresql.cursor_position":   int64(8),
			"postgresql.application_name":  "psql",
			"postgresql.backend_type":      "client backend",
			"postgresql.leader_pid":        int64(9),
			"postgresql.query_id":          int64(-123),
			"postgresql.new_key":           int64(1),
		}))
	})

	It("has an empty body without message", func() {
		rec := newRecord(serverlog.Entry{})
		Expect(rec.Record.Body().Type()).To(Equal(attribute.STRING))
		Expect(rec.Record.Body().AsString()).To(BeEmpty())
	})
})

var _ = Describe("Parse", func() {
	DescribeTable("invalid lines",
		func(line string) {
			_, err := serverlog.Parse([]byte(line))
			Expect(err).To(MatchError(serverlog.ErrInvalid))
		},
		Entry("array", `[]`),
		Entry("string", `"x"`),
		Entry("unterminated object", `{`),
		Entry("empty line", ``),
		Entry("null", `null`),
		Entry("trailing data", `{} {}`),
	)

	It("parses an empty object", func() {
		e, err := serverlog.Parse([]byte(`{}`))
		Expect(err).NotTo(HaveOccurred())
		Expect(e).To(BeEmpty())
	})

	It("keeps JSON integers as int64 and the rest as strings", func() {
		e, err := serverlog.Parse([]byte(`{"pid":42,"message":"m","f":1.5,"b":true}`))
		Expect(err).NotTo(HaveOccurred())
		Expect(e).To(Equal(serverlog.Entry{"pid": int64(42), "message": "m", "f": "1.5", "b": "true"}))
	})

	It("replaces invalid UTF-8 in a value with U+FFFD", func() {
		e, err := serverlog.Parse([]byte("{\"message\":\"a\xffb\"}"))
		Expect(err).NotTo(HaveOccurred())
		rec, err := serverlog.NewRecord(e, time.Unix(0, 0))
		Expect(err).NotTo(HaveOccurred())
		Expect(rec.Record.Body().AsString()).To(Equal("a�b"))
	})
})
