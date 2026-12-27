//go:build integration

package executor_test

import (
	"context"
	"strconv"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/gabrosys/pgotlp/internal/executor"
	"github.com/gabrosys/pgotlp/internal/pg"
	"github.com/gabrosys/pgotlp/planner"
	"github.com/gabrosys/pgotlp/queries"
	"github.com/gabrosys/pgotlp/selfmetrics"
	"github.com/gabrosys/pgotlp/settings"
	"github.com/gabrosys/pgotlp/test/pgtest"
)

var _ = Describe("Executor on a shared connection", func() {
	var (
		l    settings.Limits
		exec *executor.Executor
	)

	BeforeEach(func() {
		l = limits()
		pool := newPoolOf(l, 2)
		pool.SetMaxIdle(time.Minute) // a stall between two runs must not close the connection
		exec = newExecutor(pool, l)
	})

	// pid is the backend of one ok run.
	pid := func(ctx context.Context, e *executor.Executor) float64 {
		GinkgoHelper()
		res := e.Run(ctx, jobFor("SELECT 'a' AS datname, pg_backend_pid() AS value"))
		Expect(res.Outcome).To(Equal(selfmetrics.OutcomeOK), "error: %v", res.Err)
		Expect(res.Samples).To(HaveLen(1))
		return res.Samples[0].Value
	}

	Describe("shared connection between runs", func() {
		It("runs the next query on the backend of an ok run", func(ctx SpecContext) {
			first := pid(ctx, exec)
			Expect(pid(ctx, exec)).To(Equal(first))
			skipped := exec.Run(ctx, jobFor("SELECT 'a' AS datname, 1 AS value", withPredicate("SELECT false")))
			Expect(skipped.Outcome).To(Equal(selfmetrics.OutcomeOK))
			Expect(pid(ctx, exec)).To(Equal(first))
		})

		It("leaves no session behind once the runs are over", func(ctx SpecContext) {
			conn, err := server.PlainConn(ctx, "postgres")
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(func(ctx SpecContext) { Expect(conn.Close(ctx)).To(Succeed()) })
			backend := pid(ctx, newExecutor(newPoolOf(l, 2), l))
			Eventually(func() (n int, err error) {
				err = conn.QueryRow(ctx, "SELECT count(*) FROM pg_stat_activity WHERE pid = $1", int(backend)).Scan(&n)
				return n, err
			}).WithTimeout(2 * time.Second).WithPolling(20 * time.Millisecond).Should(BeZero())
		})

		DescribeTable("runs the next query on another backend after a run that didn't end ok",
			func(ctx SpecContext, job planner.Job, outcome selfmetrics.Outcome) {
				l.MaxRowsPerQuery = 10
				pool := newPoolOf(l, 2)
				pool.SetMaxIdle(time.Minute)
				exec = newExecutor(pool, l)
				first := pid(ctx, exec)
				Expect(exec.Run(ctx, job).Outcome).To(Equal(outcome))
				Expect(pid(ctx, exec)).NotTo(Equal(first))
			},
			Entry("an error", jobFor("SELECT 'a' AS datname, 1/0 AS value"), selfmetrics.OutcomeError),
			Entry("a timeout", jobFor("SELECT 'a' AS datname, 1 AS value FROM pg_sleep(5)"), selfmetrics.OutcomeTimeout),
			Entry("a row cap", jobFor("SELECT g::text AS datname, g AS value FROM generate_series(1, 100) g"), selfmetrics.OutcomeCapped),
		)

		It("runs the next query on another backend after a panic", func(ctx SpecContext) {
			first := pid(ctx, exec)
			Expect(brokenRun(ctx, exec).Err).To(MatchError(ContainSubstring("panic")))
			Expect(pid(ctx, exec)).NotTo(Equal(first))
		})
	})

	Describe("limits of a shared connection", func() {
		It("aren't seen by a query of pg_settings, which leaves the connection to the queries before and after it", func(ctx SpecContext) {
			plain, err := server.PlainConn(ctx, "postgres")
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(func(ctx SpecContext) { Expect(plain.Close(ctx)).To(Succeed()) })
			const sql = "SELECT pg_backend_pid()::text AS datname, setting::float8 AS value FROM pg_settings WHERE name = 'statement_timeout'"
			var self string
			var want float64
			Expect(plain.QueryRow(ctx, sql).Scan(&self, &want)).To(Succeed())
			Expect(want).NotTo(Equal(float64(l.QueryTimeout.Milliseconds())))

			first := pid(ctx, exec)
			res := exec.Run(ctx, definedJob(sql))
			Expect(res.Outcome).To(Equal(selfmetrics.OutcomeOK), "error: %v", res.Err)
			Expect(res.Samples).To(HaveLen(1))
			Expect(res.Samples[0].Value).To(Equal(want))
			Expect(res.Samples[0].Labels[0].Value).NotTo(Equal(strconv.Itoa(int(first))))
			Expect(pid(ctx, exec)).To(Equal(first))
		})

		It("runs the second query read-only", func(ctx SpecContext) {
			DeferCleanup(func(ctx SpecContext) {
				Expect(server.Exec(ctx, "DROP SEQUENCE IF EXISTS public.shared_seq")).To(Succeed())
			})
			Expect(server.Exec(ctx, "CREATE SEQUENCE public.shared_seq")).To(Succeed())
			Expect(server.Exec(ctx, "GRANT USAGE ON SEQUENCE public.shared_seq TO "+pgtest.MonitorUser)).To(Succeed())
			off := exec.Run(ctx, jobFor("SELECT set_config('default_transaction_read_only', 'off', false) AS datname, 1 AS value"))
			Expect(off.Outcome).To(Equal(selfmetrics.OutcomeOK), "error: %v", off.Err)

			res := exec.Run(ctx, jobFor("SELECT 'a' AS datname, nextval('public.shared_seq') AS value"))
			Expect(res.Outcome).To(Equal(selfmetrics.OutcomeError))
			Expect(res.Err).To(MatchError(ContainSubstring("SQLSTATE 25006")))
		})

		It("ends the second query at its statement timeout, also when the first one turned the timeout off", func(ctx SpecContext) {
			off := exec.Run(ctx, jobFor("SELECT set_config('statement_timeout', '0', false) AS datname, 1 AS value"))
			Expect(off.Outcome).To(Equal(selfmetrics.OutcomeOK), "error: %v", off.Err)

			start := time.Now()
			res := exec.Run(ctx, jobFor("SELECT 'a' AS datname, 1 AS value FROM pg_sleep(10)"))
			Expect(res.Outcome).To(Equal(selfmetrics.OutcomeTimeout))
			Expect(res.Err).To(MatchError(ContainSubstring("SQLSTATE 57014")))
			Expect(time.Since(start)).To(BeNumerically("<", l.QueryTimeout+time.Second))
		})

		It("refuses the first query of the next connection when the role became a superuser in between", func(ctx SpecContext) {
			const role = "pgotlp_shared_super"
			DeferCleanup(func(ctx SpecContext) { Expect(server.Exec(ctx, "DROP ROLE IF EXISTS "+role)).To(Succeed()) })
			Expect(server.Exec(ctx, "CREATE ROLE "+role+" LOGIN PASSWORD '"+pgtest.MonitorPassword+"'")).To(Succeed())
			cfg := server.MonitorConfig(GinkgoT().TempDir())
			cfg.User, cfg.QueryTimeout, cfg.LockTimeout = role, l.QueryTimeout, l.LockTimeout
			pool := pg.NewPool(cfg, 1, nil, 0)
			DeferCleanup(pool.Close)
			e := newExecutor(pool, l)
			pid(ctx, e)
			pool.CloseIdle(ctx, pg.Lane{Database: "postgres"})

			Expect(server.Exec(ctx, "ALTER ROLE "+role+" SUPERUSER")).To(Succeed())
			res := e.Run(ctx, jobFor("SELECT 'a' AS datname, 1/0 AS value"))
			Expect(res.Err).To(MatchError(planner.ErrSuperuser))
		})

		It("runs a query again after a column was added to its table", func(ctx SpecContext) {
			DeferCleanup(func(ctx SpecContext) { Expect(server.Exec(ctx, "DROP TABLE IF EXISTS public.shared_t")).To(Succeed()) })
			Expect(server.Exec(ctx, "CREATE TABLE public.shared_t AS SELECT 'a'::text AS datname")).To(Succeed())
			Expect(server.Exec(ctx, "ALTER TABLE public.shared_t OWNER TO "+pgtest.MonitorUser)).To(Succeed())
			// A connection that is open already changes the table before the idle one is closed.
			owner, err := server.PlainConn(ctx, "postgres")
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(func(ctx SpecContext) { Expect(owner.Close(ctx)).To(Succeed()) })
			first := pid(ctx, exec)
			// The column list grows, so a statement prepared before the change fails with SQLSTATE 0A000.
			before := exec.Run(ctx, jobFor("SELECT * FROM public.shared_t", func(d *queries.Definition) { delete(d.Columns, "value") }))
			Expect(before.Outcome).To(Equal(selfmetrics.OutcomeOK), "error: %v", before.Err)

			_, err = owner.Exec(ctx, "ALTER TABLE public.shared_t ADD value int DEFAULT 7")
			Expect(err).NotTo(HaveOccurred())
			res := exec.Run(ctx, jobFor("SELECT * FROM public.shared_t"))
			Expect(res.Outcome).To(Equal(selfmetrics.OutcomeOK), "error: %v", res.Err)
			Expect(res.Samples).To(HaveLen(1))
			Expect(res.Samples[0].Value).To(Equal(7.0))
			Expect(pid(ctx, exec)).To(Equal(first))
		})
	})
})
