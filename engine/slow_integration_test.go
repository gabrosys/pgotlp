//go:build integration

package engine_test

import (
	"path/filepath"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/gabrosys/pgotlp/test/pgtest"
)

const slowQueries = `stuck:
  target_databases: [slowlane]
  cache_seconds: 4
  query: SELECT 1 AS value FROM pg_sleep(60)
  metrics:
    - value: {usage: GAUGE}
quick:
  target_databases: [slowlane]
  cache_seconds: 1
  query: SELECT 1 AS value
  metrics:
    - value: {usage: GAUGE}
`

var _ = Describe("Run with a slow lane", func() {
	const window = 12 * time.Second // of quick runs every 1 to 1.1 s, so 10 or 11 of them

	var f *fixture
	var observer *pgx.Conn // logs in as the engine's role

	// runs returns how many runs of query ended with outcome.
	runs := func(query, outcome string) float64 {
		n, _ := last(f.srv, "pgotlp_query_runs_total", map[string]string{"query": query, "outcome": outcome})
		return n
	}
	// waitForTimeout returns once another run of stuck has timed out.
	waitForTimeout := func() {
		GinkgoHelper()
		before := runs("stuck", "timeout")
		Eventually(func() float64 { return runs("stuck", "timeout") }).
			WithTimeout(30 * time.Second).WithPolling(100 * time.Millisecond).Should(BeNumerically(">", before))
	}
	expectQuickRuns := func() {
		GinkgoHelper()
		before, timeouts := runs("quick", "ok"), runs("stuck", "timeout")
		time.Sleep(window)
		n := runs("quick", "ok") - before
		GinkgoWriter.Printf("%v runs of quick and %v timeouts in %s\n", n, runs("stuck", "timeout")-timeouts, window)
		Expect(n).To(BeNumerically(">=", 9))
		Expect(runs("stuck", "timeout") - timeouts).To(BeNumerically(">=", 2))
	}
	// stuckPID returns the backend of the run of stuck in progress, 0 without one.
	stuckPID := func(ctx SpecContext) (pid int) {
		GinkgoHelper()
		Expect(observer.QueryRow(ctx, "SELECT coalesce(max(pid), 0) FROM pg_stat_activity WHERE usename = $1 AND pid <> pg_backend_pid() AND state = 'active' AND query LIKE '%pg_sleep(60)%'",
			pgtest.MonitorUser).Scan(&pid)).To(Succeed())
		return pid
	}
	// reloadDuringRun sets maxConnections right after a run of stuck has started and returns once that run has ended.
	reloadDuringRun := func(ctx SpecContext, maxConnections string) {
		GinkgoHelper()
		wait := func(running bool) {
			Eventually(func() bool { return stuckPID(ctx) != 0 }).
				WithTimeout(15 * time.Second).WithPolling(20 * time.Millisecond).Should(Equal(running))
		}
		wait(false)
		wait(true)
		pid := stuckPID(ctx)
		writeFile(f.config, strings.Replace(f.valid, "postgres:\n", "postgres:\n  maxConnections: "+maxConnections+"\n", 1))
		Eventually(func() (n int) {
			Expect(observer.QueryRow(ctx, "SELECT count(*) FROM pg_stat_activity WHERE pid = $1", pid).Scan(&n)).To(Succeed())
			return n
		}).WithTimeout(10 * time.Second).WithPolling(20 * time.Millisecond).Should(BeZero())
	}

	BeforeEach(func(ctx SpecContext) {
		var err error
		observer, err = server.PlainConn(ctx, "postgres")
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func(ctx SpecContext) { Expect(observer.Close(ctx)).To(Succeed()) })
		Expect(server.Exec(ctx, "CREATE DATABASE slowlane")).To(Succeed())
		DeferCleanup(func(ctx SpecContext) {
			Expect(server.Exec(ctx, "DROP DATABASE IF EXISTS slowlane WITH (FORCE)")).To(Succeed())
		})
		f = newFixture(time.Hour)
		f.valid += "limits:\n  queryTimeout: 3s\n"
		writeFile(f.config, f.valid)
		writeFile(f.extra, slowQueries)
		writeFile(filepath.Join(filepath.Dir(f.config), "default-queries.yaml"), "")
		f.run()
		waitForTimeout()
	})

	It("slow lane beside a timeout: runs a query of 1 s at its interval", func(SpecContext) {
		expectQuickRuns()
	}, SpecTimeout(time.Minute))

	It("slow lane after a reload: is off with one connection and back with four", func(ctx SpecContext) {
		reloadDuringRun(ctx, "1")
		most, quick, stuck := 0, runs("quick", "ok"), runs("stuck", "timeout")
		for end := time.Now().Add(window); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
			var n int
			Expect(observer.QueryRow(ctx, "SELECT count(*) FROM pg_stat_activity WHERE usename = $1 AND pid <> pg_backend_pid()", pgtest.MonitorUser).Scan(&n)).To(Succeed())
			most = max(most, n)
		}
		Expect(most).To(Equal(1))
		Expect(runs("quick", "ok")).To(BeNumerically(">=", quick+2))
		Expect(runs("stuck", "timeout")).To(BeNumerically(">=", stuck+2))
		GinkgoWriter.Printf("%v runs of quick with one connection\n", runs("quick", "ok")-quick)

		reloadDuringRun(ctx, "4")
		waitForTimeout()
		expectQuickRuns()
	}, SpecTimeout(2*time.Minute))
})
