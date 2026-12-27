//go:build integration

package executor_test

import (
	"context"
	"errors"
	"net"
	"os"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/gabrosys/pgotlp/events"
	"github.com/gabrosys/pgotlp/executor"
	"github.com/gabrosys/pgotlp/internal/logtest"
	"github.com/gabrosys/pgotlp/planner"
	"github.com/gabrosys/pgotlp/queries"
	"github.com/gabrosys/pgotlp/selfmetrics"
	"github.com/gabrosys/pgotlp/settings"
	"github.com/gabrosys/pgotlp/sources"
	"github.com/gabrosys/pgotlp/test/pgtest"
)

var server *pgtest.Postgres

var _ = BeforeSuite(func(ctx SpecContext) {
	image := os.Getenv("POSTGRES_IMAGE")
	Expect(image).NotTo(BeEmpty(), "POSTGRES_IMAGE must name the PostgreSQL image (make test-integration sets it)")

	var err error
	server, err = pgtest.Start(ctx, image)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(func(ctx SpecContext) {
		Expect(server.Terminate(ctx)).To(Succeed())
	})
}, NodeTimeout(5*time.Minute))

// serverSettings returns the default settings with the server's monitoring role, one connection and short timeouts.
func serverSettings() settings.Settings {
	GinkgoHelper()
	c := server.MonitorConfig(GinkgoT().TempDir())
	s := settings.Defaults()
	s.Postgres.Host, s.Postgres.Port, s.Postgres.User, s.Postgres.PasswordFile = c.Host, c.Port, c.User, c.PasswordFile
	s.Postgres.MaxConnections = 1
	s.Limits.QueryTimeout, s.Limits.LockTimeout = 2*time.Second, time.Second
	return s
}

// jobOn returns a job on database of sql, whose column value is a gauge.
func jobOn(database, sql string) planner.Job {
	def := queries.Define("probe", queries.UserQuery{Query: sql, Metrics: []queries.Mapping{{"value": {Usage: queries.UsageGauge}}}}, queries.Options{})
	return planner.Job{Query: "probe", Database: database, Def: &def}
}

// eventJob returns an event job of one row and the windows that hold it.
func eventJob() (planner.Job, *events.Windows) {
	def := events.Define("ev", sources.EventQuery{
		Query:           "SELECT now() - interval '1 s' AS ts, 'hello' AS message WHERE $1::timestamptz < $2",
		TimestampColumn: "ts", Interval: 10 * time.Second, Tolerance: 30 * time.Second,
	}, queries.Options{})
	job := planner.Job{Query: "ev", Database: "app", Interval: 10 * time.Second, Fingerprint: def.Fingerprint, Def: &def.Definition, Event: &def}
	w := &events.Windows{}
	w.Plan(map[events.Key]string{{Query: "ev", Database: "app"}: def.Fingerprint})
	return job, w
}

// sessions returns how many sessions of the library the server has.
func sessions(ctx context.Context) int {
	GinkgoHelper()
	return sessionsRunning(ctx, "%")
}

// sessionsRunning counts those whose newest statement is like query.
func sessionsRunning(ctx context.Context, query string) int {
	GinkgoHelper()
	conn, err := server.PlainConn(ctx, "postgres")
	Expect(err).NotTo(HaveOccurred())
	defer func() { Expect(conn.Close(ctx)).To(Succeed()) }()
	var n int
	Expect(conn.QueryRow(ctx, "SELECT count(*) FROM pg_stat_activity WHERE application_name = 'pgotlp' AND query LIKE $1", query).Scan(&n)).To(Succeed())
	return n
}

var _ = Describe("Executor", func() {
	var (
		rec *logtest.Recorder
		e   *executor.Executor
	)

	start := func(s settings.Settings, read func(string) ([]byte, error)) {
		r, logger := logtest.New()
		rec, e = r, executor.New(s, read, logger)
		DeferCleanup(e.Close)
	}

	It("built from settings reads the facts and runs a query and an event query", func(ctx SpecContext) {
		start(serverSettings(), os.ReadFile)

		facts, err := e.Facts(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(facts.Version.Major()).To(BeNumerically(">=", 18))
		Expect(facts.Databases).To(Equal([]string{"app", "postgres"}))
		Expect(facts.Checks).To(HaveKeyWithValue("superuser", false))

		res := e.Run(ctx, jobOn("app", "SELECT 42 AS value"))
		Expect(res.Err).NotTo(HaveOccurred())
		Expect(res.Outcome).To(Equal(selfmetrics.OutcomeOK))
		Expect(res.Samples).To(HaveLen(1))
		Expect(res.Samples[0].Value).To(Equal(42.0))

		job, windows := eventJob()
		res = e.RunEvent(ctx, job, windows, settings.DefaultEvents().Limits)
		Expect(res.Err).NotTo(HaveOccurred())
		Expect(res.Outcome).To(Equal(selfmetrics.OutcomeOK))
		Expect(res.Event.Records).To(HaveLen(1))
	})

	It("built from settings refuses a query that writes", func(ctx SpecContext) {
		start(serverSettings(), nil)
		res := e.Run(ctx, jobOn("app", "SELECT nextval('executor_seq') AS value"))
		Expect(res.Outcome).To(Equal(selfmetrics.OutcomeError))

		DeferCleanup(func(ctx SpecContext) {
			Expect(server.ExecIn(ctx, "app", "DROP SEQUENCE executor_seq")).To(Succeed())
		})
		Expect(server.ExecIn(ctx, "app", "CREATE SEQUENCE executor_seq; GRANT USAGE ON SEQUENCE executor_seq TO "+pgtest.MonitorUser)).To(Succeed())
		res = e.Run(ctx, jobOn("app", "SELECT nextval('executor_seq') AS value"))
		Expect(res.Err).To(MatchError(ContainSubstring("SQLSTATE 25006"))) // read_only_sql_transaction
	})

	DescribeTable("tells a failed connect from other errors",
		func(ctx SpecContext, change func(*settings.Settings)) {
			s := serverSettings()
			change(&s)
			start(s, os.ReadFile)

			begin := time.Now()
			_, err := e.Facts(ctx)
			Expect(err).To(MatchError(executor.ErrConnect))
			run := e.Run(ctx, jobOn(s.Postgres.Database, "SELECT 1 AS value"))
			Expect(run.Err).To(MatchError(executor.ErrConnect))
			Expect(run.Outcome).NotTo(Equal(selfmetrics.OutcomeOK))
			// The connect timeout is 5 s, and Run fails at once in the backoff the failure started.
			Expect(time.Since(begin)).To(BeNumerically("<", 6*time.Second))

			for _, text := range append(rec.Lines(), err.Error(), run.Err.Error()) {
				Expect(text).NotTo(ContainSubstring(pgtest.MonitorPassword))
				Expect(text).NotTo(ContainSubstring("not-the-password"))
			}
		},
		Entry("a closed port", func(s *settings.Settings) { s.Postgres.Host, s.Postgres.Port = "127.0.0.1", 1 }),
		Entry("a wrong password", func(s *settings.Settings) {
			Expect(os.WriteFile(s.Postgres.PasswordFile, []byte("not-the-password\n"), 0o600)).To(Succeed())
		}),
		Entry("a missing password file", func(s *settings.Settings) { s.Postgres.PasswordFile += ".missing" }),
		Entry("a database that doesn't exist", func(s *settings.Settings) { s.Postgres.Database = "nowhere" }),
		Entry("a server that doesn't answer", func(s *settings.Settings) {
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(ln.Close)
			addr, ok := ln.Addr().(*net.TCPAddr)
			Expect(ok).To(BeTrue())
			s.Postgres.Host, s.Postgres.Port = "127.0.0.1", uint16(addr.Port)
		}),
	)

	It("tells a failed connect from an error of the query and from a superuser role", func(ctx SpecContext) {
		s := serverSettings()
		start(s, os.ReadFile)
		res := e.Run(ctx, jobOn("app", "SELECT 1/0 AS value"))
		Expect(res.Err).To(HaveOccurred())
		Expect(res.Err).NotTo(MatchError(executor.ErrConnect))

		const role = "pgotlp_executor_super"
		DeferCleanup(func(ctx SpecContext) { Expect(server.Exec(ctx, "DROP ROLE IF EXISTS "+role)).To(Succeed()) })
		Expect(server.Exec(ctx, "CREATE ROLE "+role+" LOGIN SUPERUSER PASSWORD '"+pgtest.MonitorPassword+"'")).To(Succeed())
		s.Postgres.User = role
		start(s, os.ReadFile)
		facts, err := e.Facts(ctx)
		Expect(err).To(MatchError(planner.ErrSuperuser))
		Expect(err).NotTo(MatchError(executor.ErrConnect))
		Expect(facts.Checks).To(Equal(map[string]bool{"superuser": true}))
	})

	DescribeTable("goes on when the read function panics once",
		func(ctx SpecContext, call func(context.Context) error) {
			s := serverSettings()
			calls := 0
			read := func(name string) ([]byte, error) {
				if calls++; calls == 1 {
					panic("read broke")
				}
				return os.ReadFile(name) //nolint:gosec // the test's own password file
			}
			start(s, read)
			Expect(call(ctx)).To(MatchError(ContainSubstring("panic")))
			Expect(strings.Join(rec.Lines(), "\n")).To(ContainSubstring("read broke"))
			begin := time.Now()
			Expect(call(ctx)).To(Succeed())
			Expect(time.Since(begin)).To(BeNumerically("<", time.Second), "the slot was free")

			calls = 0
			e = executor.New(s, read, nil)
			DeferCleanup(e.Close)
			Expect(call(ctx)).To(MatchError(ContainSubstring("panic")))
			Expect(call(ctx)).To(Succeed())
		},
		Entry("in Facts", func(ctx context.Context) error {
			_, err := e.Facts(ctx)
			return err
		}),
		Entry("in Run", func(ctx context.Context) error { return e.Run(ctx, jobOn("app", "SELECT 1 AS value")).Err }),
	)

	It("fails every call after Close and leaves no session, also when a run was in progress", func(ctx SpecContext) {
		start(serverSettings(), os.ReadFile)
		done := make(chan executor.Result, 1)
		go func() {
			defer GinkgoRecover()
			done <- e.Run(ctx, jobOn("app", "SELECT 1 AS value FROM pg_sleep(1)"))
		}()
		Eventually(func() int { return sessionsRunning(ctx, "%pg_sleep%") }).WithTimeout(5 * time.Second).Should(Equal(1))

		e.Close()
		_, err := e.Facts(ctx)
		Expect(err).To(HaveOccurred())
		Expect(errors.Is(err, executor.ErrConnect)).To(BeFalse())
		Expect(e.Run(ctx, jobOn("app", "SELECT 1 AS value")).Err).To(HaveOccurred())
		job, windows := eventJob()
		Expect(e.RunEvent(ctx, job, windows, settings.DefaultEvents().Limits).Err).To(HaveOccurred())

		var res executor.Result
		Eventually(done).WithTimeout(5 * time.Second).Should(Receive(&res))
		Expect(res.Outcome).To(Equal(selfmetrics.OutcomeOK))
		Expect(sessions(ctx)).To(BeZero())
	})
})
