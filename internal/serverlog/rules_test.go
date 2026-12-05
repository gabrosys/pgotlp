package serverlog_test

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/gabrosys/pgotlp/internal/serverlog"
	"github.com/gabrosys/pgotlp/settings"
)

// selects reports whether rules include: [rule] select e.
func selects(rule settings.LogRule, e serverlog.Entry) bool {
	r, err := serverlog.NewRules(settings.Logs{Include: []settings.LogRule{rule}})
	Expect(err).NotTo(HaveOccurred())
	return r.Select(e)
}

var _ = Describe("Rules", func() {
	DescribeTable("one key",
		func(rule settings.LogRule, key string, selected, rejected []any) {
			for _, v := range selected {
				Expect(selects(rule, serverlog.Entry{key: v})).To(BeTrue(), "%s %v", key, v)
			}
			for _, v := range rejected {
				Expect(selects(rule, serverlog.Entry{key: v})).To(BeFalse(), "%s %v", key, v)
			}
			Expect(selects(rule, serverlog.Entry{"other": "x"})).To(BeFalse(), "absent %s", key)
		},
		Entry("minSeverity", settings.LogRule{MinSeverity: "ERROR"}, "error_severity",
			[]any{"ERROR", "LOG", "FATAL", "PANIC"}, []any{"WARNING", "DEBUG", "???"}),
		Entry("backendTypes", settings.LogRule{BackendTypes: []string{"client*"}}, "backend_type",
			[]any{"client backend"}, []any{"checkpointer"}),
		Entry("databases", settings.LogRule{Databases: []string{"app?"}}, "dbname",
			[]any{"app1"}, []any{"app", "app12", "postgres"}),
		Entry("users", settings.LogRule{Users: []string{"app?"}}, "user",
			[]any{"app1"}, []any{"app", "app12", "postgres"}),
		Entry("applicationNames", settings.LogRule{ApplicationNames: []string{"app?"}}, "application_name",
			[]any{"app1"}, []any{"app", "app12", "psql"}),
		Entry("sqlstates class", settings.LogRule{Sqlstates: []string{"28"}}, "state_code",
			[]any{"28P01", "28000"}, []any{"22012"}),
		Entry("sqlstates code", settings.LogRule{Sqlstates: []string{"28P01"}}, "state_code",
			[]any{"28P01"}, []any{"28000"}),
		Entry("message", settings.LogRule{Message: "^conn"}, "message",
			[]any{"connection received"}, []any{"a connection"}),
	)

	It("include and exclude", func() {
		r, err := serverlog.NewRules(settings.Logs{
			Include: []settings.LogRule{{MinSeverity: "WARNING"}, {Sqlstates: []string{"28"}}},
			Exclude: []settings.LogRule{{ApplicationNames: []string{"pgotlp"}}},
		})
		Expect(err).NotTo(HaveOccurred())
		Expect(r.Select(serverlog.Entry{"error_severity": "ERROR", "application_name": "psql"})).To(BeTrue())
		Expect(r.Select(serverlog.Entry{"error_severity": "LOG", "state_code": "28P01"})).To(BeTrue())
		Expect(r.Select(serverlog.Entry{"error_severity": "ERROR", "application_name": "pgotlp"})).To(BeFalse())
		// LOG ranks above WARNING in the order of log_min_messages, so minSeverity WARNING selects it.
		Expect(r.Select(serverlog.Entry{"error_severity": "LOG"})).To(BeTrue())
		Expect(r.Select(serverlog.Entry{"error_severity": "NOTICE"})).To(BeFalse())

		empty, err := serverlog.NewRules(settings.Logs{})
		Expect(err).NotTo(HaveOccurred())
		Expect(empty.Select(serverlog.Entry{"error_severity": "LOG"})).To(BeTrue())

		both := settings.LogRule{MinSeverity: "ERROR", Databases: []string{"app"}}
		Expect(selects(both, serverlog.Entry{"error_severity": "ERROR", "dbname": "app"})).To(BeTrue())
		Expect(selects(both, serverlog.Entry{"error_severity": "ERROR", "dbname": "other"})).To(BeFalse())
		Expect(selects(both, serverlog.Entry{"error_severity": "LOG"})).To(BeFalse())
		Expect(selects(both, serverlog.Entry{"error_severity": "WARNING", "dbname": "app"})).To(BeFalse())
	})

	It("dropFields", func() {
		r, err := serverlog.NewRules(settings.Logs{DropFields: []string{"statement", "pid"}})
		Expect(err).NotTo(HaveOccurred())
		e := serverlog.Entry{"message": "m", "statement": "select 1", "pid": int64(7), "dbname": "d", "user": "u"}
		r.Drop(e)
		rec, err := serverlog.NewRecord(e, time.Unix(0, 0))
		Expect(err).NotTo(HaveOccurred())
		attrs := attributes(rec)
		Expect(attrs).NotTo(HaveKey("db.query.text"))
		Expect(attrs).NotTo(HaveKey("process.pid"))
		Expect(attrs).To(HaveKeyWithValue("db.namespace", "d"))
		Expect(attrs).To(HaveKeyWithValue("postgresql.user", "u"))
		Expect(attrs).To(HaveKeyWithValue("db.system.name", "postgresql"))
		Expect(rec.Record.Body().AsString()).To(Equal("m"))
	})

	It("rejects an invalid message expression", func() {
		_, err := serverlog.NewRules(settings.Logs{Exclude: []settings.LogRule{{Message: "("}}})
		Expect(err).To(MatchError(ContainSubstring("logs.exclude[0].message")))
	})

	It("ranks minSeverity in the order settings validates", func() {
		Expect(serverlog.Severities).To(Equal([]string{"DEBUG", "INFO", "NOTICE", "WARNING", "ERROR", "LOG", "FATAL", "PANIC"}))
		for i, s := range serverlog.Severities {
			for j, v := range serverlog.Severities {
				Expect(selects(settings.LogRule{MinSeverity: s}, serverlog.Entry{"error_severity": v})).To(Equal(j >= i), "%s >= %s", v, s)
			}
		}
	})
})
