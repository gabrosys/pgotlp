//go:build integration

package engine_test

import (
	"fmt"
	"path/filepath"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/gabrosys/pgotlp/test/pgtest"
)

const busyQueries = 40

// busyDatabase creates database and an engine that runs busyQueries queries of queryInterval on it, and returns once
// each of them has run.
func busyDatabase(ctx SpecContext, database string) *fixture {
	GinkgoHelper()
	return runQueriesOn(ctx, database, busyQueries, queryInterval)
}

// runQueriesOn creates database and an engine that runs only n queries of interval on it, and returns once each has run.
func runQueriesOn(ctx SpecContext, database string, n int, interval time.Duration) *fixture {
	GinkgoHelper()
	return runQueriesWith(ctx, database, n, interval, "")
}

// runQueriesWith is runQueriesOn with more lines for the postgres block of the settings.
func runQueriesWith(ctx SpecContext, database string, n int, interval time.Duration, postgres string) *fixture {
	GinkgoHelper()
	Expect(server.Exec(ctx, "CREATE DATABASE "+database)).To(Succeed())
	DeferCleanup(func(ctx SpecContext) {
		Expect(server.Exec(ctx, "DROP DATABASE IF EXISTS "+database+" WITH (FORCE)")).To(Succeed())
	})
	var b strings.Builder
	for i := range n {
		fmt.Fprintf(&b, "busy_%d:\n  target_databases: [%s]\n  cache_seconds: %d\n  query: SELECT %d AS value\n  metrics:\n    - value: {usage: GAUGE}\n", i, database, int(interval.Seconds()), i)
	}
	f := newFixture(time.Hour)
	writeFile(f.config, strings.Replace(f.valid, "postgres:\n", "postgres:\n"+postgres, 1))
	writeFile(f.extra, b.String())
	writeFile(filepath.Join(filepath.Dir(f.config), "default-queries.yaml"), "") // one of them runs on every database
	f.run()
	Eventually(func(g Gomega) {
		for i := range n {
			_, ok := last(f.srv, "pgotlp_query_runs_total", busyRuns(i))
			g.Expect(ok).To(BeTrue(), "busy_%d", i)
		}
	}).WithTimeout(20 * time.Second).WithPolling(100 * time.Millisecond).Should(Succeed())
	return f
}

// busyRuns are the attributes of the ok runs of query i.
func busyRuns(i int) map[string]string {
	return map[string]string{"query": fmt.Sprintf("busy_%d", i), "outcome": "ok"}
}

var _ = Describe("Run with many queries on one database", func() {
	// count returns the ok runs of the n queries on database and the sessions opened there.
	count := func(ctx SpecContext, f *fixture, database string, n int) (runs, opened float64) {
		GinkgoHelper()
		for i := range n {
			v, _ := last(f.srv, "pgotlp_query_runs_total", busyRuns(i))
			runs += v
		}
		conn, err := server.PlainConn(ctx, "postgres")
		Expect(err).NotTo(HaveOccurred())
		defer func() { Expect(conn.Close(ctx)).To(Succeed()) }()
		Expect(conn.QueryRow(ctx, "SELECT sessions FROM pg_stat_database WHERE datname = $1", database).Scan(&opened)).To(Succeed())
		return runs, opened
	}

	It("batch in one session: opens at most 2 sessions a round for 20 queries of 4 s", SpecPriority(1), func(ctx SpecContext) {
		const n, interval = 20, 4 * time.Second
		f := runQueriesOn(ctx, "batch", n, interval)
		runs, opened := count(ctx, f, "batch", n)
		time.Sleep(4 * interval)
		laterRuns, laterOpened := count(ctx, f, "batch", n)
		GinkgoWriter.Printf("%v runs in %v sessions\n", laterRuns-runs, laterOpened-opened)
		Expect(laterRuns - runs).To(BeNumerically(">=", 3*n))
		// 16 s hold at most 4 rounds.
		Expect(laterOpened - opened).To(BeNumerically("<=", 2*4))
	}, SpecTimeout(time.Minute))

	It("shared connection under many queries: makes at least 150 runs in at most 30 sessions in 5 s", func(ctx SpecContext) {
		f := busyDatabase(ctx, "busy")
		runs, opened := count(ctx, f, "busy", busyQueries)
		time.Sleep(5 * time.Second)
		laterRuns, laterOpened := count(ctx, f, "busy", busyQueries)
		GinkgoWriter.Printf("%v runs in %v sessions\n", laterRuns-runs, laterOpened-opened)
		Expect(laterRuns - runs).To(BeNumerically(">=", 150))
		Expect(laterOpened - opened).To(BeNumerically("<=", 30))
		Expect(laterOpened - opened).To(BeNumerically(">=", 1)) // the 3 s limit
	}, SpecTimeout(time.Minute))

	It("shared connection lets the server drop the database without FORCE", func(ctx SpecContext) {
		busyDatabase(ctx, "busy_drop")
		Expect(server.Exec(ctx, "DROP DATABASE busy_drop")).To(Succeed())
	}, SpecTimeout(time.Minute))

	// The next timed facts round is an hour away, so only the check of a run's new connection can reach the refusal.
	It("refuses a superuser under many queries within 10 s and leaves no session open", func(ctx SpecContext) {
		f := busyDatabase(ctx, "busy_super")
		DeferCleanup(func(ctx SpecContext) {
			Expect(server.Exec(ctx, "ALTER ROLE "+pgtest.MonitorUser+" NOSUPERUSER")).To(Succeed())
		})
		Expect(server.Exec(ctx, "ALTER ROLE "+pgtest.MonitorUser+" SUPERUSER")).To(Succeed())
		Eventually(func(g Gomega) {
			got, ok := last(f.srv, "pgotlp_check", map[string]string{"check": "superuser"})
			g.Expect(ok).To(BeTrue())
			g.Expect(got).To(Equal(1.0))
		}).WithTimeout(10 * time.Second).WithPolling(100 * time.Millisecond).Should(Succeed())
		Eventually(engineBackends).WithArguments(ctx).WithTimeout(slack).WithPolling(100 * time.Millisecond).Should(BeZero())
		Consistently(engineBackends).WithArguments(ctx).WithTimeout(3 * queryInterval).WithPolling(100 * time.Millisecond).Should(BeZero())
	}, SpecTimeout(time.Minute))

	It("on an engine that keeps connections use one session for 6 s, and let the server drop the database", func(ctx SpecContext) {
		f := runQueriesWith(ctx, "kept", 1, time.Second, "  keepConnections: true\n")
		runs, opened := count(ctx, f, "kept", 1)
		time.Sleep(6 * time.Second)
		laterRuns, laterOpened := count(ctx, f, "kept", 1)
		Expect(laterRuns - runs).To(BeNumerically(">=", 3))
		Expect(laterOpened - opened).To(BeZero())
		Expect(server.Exec(ctx, "DROP DATABASE kept")).To(Succeed())
	}, SpecTimeout(time.Minute))

	It("shared connection lets the server end a smart shutdown", func(ctx SpecContext) {
		busyDatabase(ctx, "busy_stop")
		DeferCleanup(server.StartServer)
		Expect(server.Exec(ctx, "CHECKPOINT")).To(Succeed())
		Expect(server.StopServerSmart(ctx)).To(Succeed())
		Eventually(func() bool { return server.Running(ctx) }).
			WithTimeout(15 * time.Second).WithPolling(250 * time.Millisecond).Should(BeFalse())
	}, SpecTimeout(2*time.Minute))
})
