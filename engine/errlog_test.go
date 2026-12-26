package engine_test

import (
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/gabrosys/pgotlp/engine"
	"github.com/gabrosys/pgotlp/internal/executor"
	"github.com/gabrosys/pgotlp/internal/logctx"
	"github.com/gabrosys/pgotlp/internal/logtest"
	"github.com/gabrosys/pgotlp/planner"
	"github.com/gabrosys/pgotlp/selfmetrics"
)

var _ = Describe("errorLog", func() {
	var (
		lines  []string
		logger *slog.Logger
		l      *engine.ErrorLog
	)

	BeforeEach(func() {
		lines = nil
		logger = logtest.Func(func(args string) { lines = append(lines, args) })
		l = &engine.ErrorLog{}
	})

	It("logs ten identical failures once", func() {
		for range 10 {
			l.Failed(logger, "backends", "app", selfmetrics.OutcomeError, errors.New("connection refused"), false)
		}
		Expect(lines).To(HaveLen(1))
		Expect(lines[0]).To(And(
			ContainSubstring(`error="connection refused"`),
			ContainSubstring(`query=backends`),
			ContainSubstring(`database=app`),
		))
	})

	It("logs ten failures whose messages differ by an ephemeral port once", func() {
		for i := range 10 {
			l.Failed(logger, "backends", "app", selfmetrics.OutcomeError, fmt.Errorf("dial tcp 10.0.0.1:%d: connection refused", 40000+i), false)
		}
		Expect(lines).To(HaveLen(1))
	})

	It("forgets a failure whatever its outcome when the query succeeds", func() {
		err := errors.New("boom")
		l.Failed(logger, "backends", "app", selfmetrics.Outcome("some-later-outcome"), err, false)
		l.Succeeded(logger, "backends", "app")
		Expect(lines).To(HaveLen(2), "the failure and its recovery")
		l.Failed(logger, "backends", "app", selfmetrics.Outcome("some-later-outcome"), err, false)
		Expect(lines).To(HaveLen(3))
	})

	It("logs a new line when the outcome changes", func() {
		err := errors.New("boom")
		l.Failed(logger, "backends", "app", selfmetrics.OutcomeError, err, false)
		l.Failed(logger, "backends", "app", selfmetrics.OutcomeTimeout, err, false)
		l.Failed(logger, "backends", "app", selfmetrics.OutcomeError, err, false)
		l.Failed(logger, "backends", "app", selfmetrics.OutcomeTimeout, err, false)
		Expect(lines).To(HaveLen(2))

		l.Succeeded(logger, "backends", "app")
		Expect(lines).To(HaveLen(3), "one recovery for every outcome")
		l.Failed(logger, "backends", "app", selfmetrics.OutcomeError, err, false)
		Expect(lines).To(HaveLen(4))
	})

	It("logs one recovery line, and the next failure again", func() {
		l.Failed(logger, "backends", "app", selfmetrics.OutcomeError, errors.New("connection refused"), false)
		l.Succeeded(logger, "backends", "app")
		l.Succeeded(logger, "backends", "app")
		Expect(lines).To(HaveLen(2))
		Expect(lines[1]).To(And(ContainSubstring(`query=backends`), ContainSubstring(`database=app`)))
		Expect(lines[1]).NotTo(ContainSubstring(`"error"`))

		l.Failed(logger, "backends", "app", selfmetrics.OutcomeError, errors.New("connection refused"), false)
		Expect(lines).To(HaveLen(3))
	})

	It("logs nothing for a success without a failure", func() {
		l.Succeeded(logger, "backends", "app")
		Expect(lines).To(BeEmpty())
	})

	It("keeps each query and database apart", func() {
		err := errors.New("connection refused")
		l.Failed(logger, "backends", "app", selfmetrics.OutcomeError, err, false)
		l.Failed(logger, "backends", "postgres", selfmetrics.OutcomeError, err, false)
		l.Failed(logger, "pg_database", "app", selfmetrics.OutcomeError, err, false)
		Expect(lines).To(HaveLen(3))

		l.Succeeded(logger, "backends", "postgres")
		Expect(lines).To(HaveLen(4))
		Expect(lines[3]).To(ContainSubstring(`database=postgres`))
		l.Failed(logger, "backends", "app", selfmetrics.OutcomeError, err, false)
		Expect(lines).To(HaveLen(4))
	})
})

var _ = DescribeTable("A query failing with a PostgreSQL error",
	func(ctx SpecContext, source string, quoted bool) {
		var lines []string
		logger := logtest.Func(func(args string) { lines = append(lines, args) })
		pgErr := &pgconn.PgError{Severity: "ERROR", Code: "42P01", Message: `relation "secret_table" does not exist`, Detail: "secret_detail"}
		res := executor.Result{
			Job:     planner.Job{Query: "q", Database: "app", Fingerprint: "f"},
			Outcome: selfmetrics.OutcomeError,
			Err:     fmt.Errorf("query transaction: run query: %w", pgErr),
		}

		Expect(engine.RecordFromSource(logctx.Into(ctx, logger), secretConfig{Config: engine.FileConfig("/x")}, source, res)).To(Succeed())

		var failed []string
		for _, l := range lines {
			if strings.Contains(l, `"query failed"`) {
				failed = append(failed, l)
			}
		}
		Expect(failed).To(HaveLen(1), "%v", lines)
		Expect(failed[0]).To(And(ContainSubstring("42P01"), ContainSubstring(`outcome=error`)))
		if quoted {
			Expect(failed[0]).To(ContainSubstring("secret_table"))
		} else {
			Expect(failed[0]).NotTo(Or(ContainSubstring("secret_table"), ContainSubstring("secret_detail"), ContainSubstring("does not exist")))
		}
	},
	Entry("from a sensitive source logs SQLSTATE and outcome only", "secret/q", false),
	Entry("from a plain source keeps the message", "/file/q", true),
)
