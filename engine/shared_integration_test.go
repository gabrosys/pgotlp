//go:build integration

package engine_test

import (
	"fmt"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

const busyQueries = 40

// busyDatabase creates database and an engine that runs busyQueries queries of queryInterval on it, and returns once
// each of them has run.
func busyDatabase(ctx SpecContext, database string) *fixture {
	GinkgoHelper()
	Expect(server.Exec(ctx, "CREATE DATABASE "+database)).To(Succeed())
	DeferCleanup(func(ctx SpecContext) {
		Expect(server.Exec(ctx, "DROP DATABASE IF EXISTS "+database+" WITH (FORCE)")).To(Succeed())
	})
	var b strings.Builder
	for i := range busyQueries {
		fmt.Fprintf(&b, "busy_%d:\n  target_databases: [%s]\n  query: SELECT %d AS value\n  metrics:\n    - value: {usage: GAUGE}\n", i, database, i)
	}
	f := newFixture(time.Hour)
	writeFile(f.config, f.valid)
	writeFile(f.extra, b.String())
	f.run()
	Eventually(func(g Gomega) {
		for i := range busyQueries {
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
	It("shared connection under many queries: makes at least 150 runs in at most 30 sessions in 5 s", func(ctx SpecContext) {
		f := busyDatabase(ctx, "busy")
		count := func() (runs, opened float64) {
			for i := range busyQueries {
				v, _ := last(f.srv, "pgotlp_query_runs_total", busyRuns(i))
				runs += v
			}
			conn, err := server.PlainConn(ctx, "postgres")
			Expect(err).NotTo(HaveOccurred())
			defer func() { Expect(conn.Close(ctx)).To(Succeed()) }()
			Expect(conn.QueryRow(ctx, "SELECT sessions FROM pg_stat_database WHERE datname = 'busy'").Scan(&opened)).To(Succeed())
			return runs, opened
		}
		runs, opened := count()
		time.Sleep(5 * time.Second)
		laterRuns, laterOpened := count()
		GinkgoWriter.Printf("%v runs in %v sessions\n", laterRuns-runs, laterOpened-opened)
		Expect(laterRuns - runs).To(BeNumerically(">=", 150))
		Expect(laterOpened - opened).To(BeNumerically("<=", 30))
		Expect(laterOpened - opened).To(BeNumerically(">=", 1)) // the 3 s limit
	}, SpecTimeout(time.Minute))

	It("shared connection lets the server drop the database without FORCE", func(ctx SpecContext) {
		busyDatabase(ctx, "busy_drop")
		Expect(server.Exec(ctx, "DROP DATABASE busy_drop")).To(Succeed())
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
