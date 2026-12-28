//go:build integration

package engine_test

import (
	"context"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/gabrosys/pgotlp/engine"
	"github.com/gabrosys/pgotlp/test/otlptest"
	"github.com/gabrosys/pgotlp/test/pgtest"
)

// eventTable creates database with an empty table of events, and drops it at cleanup.
func eventTable(ctx SpecContext, database string) {
	GinkgoHelper()
	Expect(server.Exec(ctx, "CREATE DATABASE "+database)).To(Succeed())
	DeferCleanup(func(ctx SpecContext) {
		Expect(server.Exec(ctx, "DROP DATABASE "+database+" WITH (FORCE)")).To(Succeed())
	})
	Expect(server.ExecIn(ctx, database, "CREATE TABLE t (id bigint, ts timestamptz DEFAULT clock_timestamp()); GRANT SELECT, INSERT ON t TO PUBLIC")).To(Succeed())
}

// eventConfig writes settings to home that send the rows of database's table to url, at most 200 a run, and the
// metrics every second, and returns their path.
func eventConfig(home, url, database string) string {
	GinkgoHelper()
	writeFile(filepath.Join(home, "events.yaml"), fmt.Sprintf(`ev:
  query: SELECT id, ts FROM t WHERE ts >= $1 AND ts < $2
  timestampColumn: ts
  interval: 1s
  tolerance: 2s
  target_databases: [%s]
`, database))
	path := filepath.Join(home, "settings.yaml")
	writeFile(path, fmt.Sprintf(`postgres: {host: %s, port: %d, user: %s, passwordFile: %s}
exporter: {endpoint: %[5]s/v1/metrics, interval: 1s}
events:
  endpoint: %[5]s/v1/logs
  exportInterval: 1s
  sources: [events.yaml]
  limits: {maxRowsPerRun: 200}
`, server.Host, server.Port, pgtest.MonitorUser, server.MonitorConfig(home).PasswordFile, url))
	return path
}

// eventIDs counts how often the event of each row is in reqs.
func eventIDs(reqs []otlptest.Request) map[int]int {
	ids := map[int]int{}
	for _, r := range otlptest.LogRecordsOf(reqs...) {
		for _, kv := range r.GetBody().GetKvlistValue().GetValues() {
			if kv.GetKey() == "id" {
				ids[int(kv.GetValue().GetIntValue())]++
			}
		}
	}
	return ids
}

// once is what eventIDs returns when the rows first to last arrived once each.
func once(first, last int) map[int]int {
	ids := make(map[int]int, last-first+1)
	for i := first; i <= last; i++ {
		ids[i] = 1
	}
	return ids
}

var _ = Describe("Events after a restart", func() {
	var home string
	BeforeEach(func() { home = GinkgoT().TempDir() })
	start := func(srv *otlptest.Server, database string) (stop func() error) {
		return startEngine(engine.Options{
			Config: engine.FileConfig(eventConfig(home, srv.URL, database)), StateFile: filepath.Join(home, "state.json"),
			Logger: slog.New(slog.NewTextHandler(GinkgoWriter, nil)),
		})
	}
	insert := func(ctx SpecContext, database string, first, last int) {
		GinkgoHelper()
		Expect(server.ExecIn(ctx, database, fmt.Sprintf("INSERT INTO t (id) SELECT generate_series(%d, %d)", first, last))).To(Succeed())
	}
	arrived := func(srv *otlptest.Server, want map[int]int) {
		GinkgoHelper()
		Eventually(func() int { return len(eventIDs(srv.Requests())) }).WithTimeout(40 * time.Second).WithPolling(100 * time.Millisecond).Should(Equal(len(want)))
		Expect(eventIDs(srv.Requests())).To(Equal(want))
	}

	It("sends the rows written in between once, and none of the overlap again", SpecPriority(1), func(ctx SpecContext) {
		srv := otlptest.NewHTTP(nil)
		DeferCleanup(srv.Close)
		eventTable(ctx, "resume_stop")
		stop := start(srv, "resume_stop")
		insert(ctx, "resume_stop", 1, 20)
		arrived(srv, once(1, 20))
		Eventually(exported(srv, 20)).WithTimeout(10 * time.Second).WithPolling(100 * time.Millisecond).Should(BeTrue())
		Expect(stop()).To(Succeed())

		insert(ctx, "resume_stop", 21, 1020) // more than 5 runs send
		time.Sleep(4 * time.Second)          // longer than the window of a first run
		start(srv, "resume_stop")
		arrived(srv, once(1, 1020))
		Consistently(func() map[int]int { return eventIDs(srv.Requests()) }).WithTimeout(4 * time.Second).WithPolling(time.Second).Should(Equal(once(1, 1020)))
	}, SpecTimeout(2*time.Minute))

	It("sends the rows that a refusing collector left in the queue", func(ctx SpecContext) {
		srv := otlptest.NewHTTP(nil)
		DeferCleanup(srv.Close)
		eventTable(ctx, "resume_refused")
		stop := start(srv, "resume_refused")
		insert(ctx, "resume_refused", 1, 5)
		arrived(srv, once(1, 5))
		srv.Respond(otlptest.Response{HTTPStatus: 503})
		insert(ctx, "resume_refused", 6, 10)
		Eventually(func() int { return len(eventIDs(srv.Requests())) }).WithTimeout(20 * time.Second).Should(Equal(10))
		time.Sleep(3 * time.Second) // the window moves past the rows in the queue
		Expect(stop()).To(Succeed())

		next := otlptest.NewHTTP(nil)
		DeferCleanup(next.Close)
		time.Sleep(4 * time.Second)
		start(next, "resume_refused")
		arrived(next, once(6, 10))
	}, SpecTimeout(2*time.Minute))
})

var _ = Describe("A killed engine loses no row", func() {
	It("over 10 kills", SpecPriority(2), func(ctx SpecContext) {
		srv := otlptest.NewHTTP(nil)
		DeferCleanup(srv.Close)
		eventTable(ctx, "resume_kill")
		home := GinkgoT().TempDir()
		settingsFile := eventConfig(home, srv.URL, "resume_kill")
		var output strings.Builder
		start := func() *exec.Cmd {
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestEngineProcess$") //nolint:gosec // this test binary
			cmd.Env = append(os.Environ(), killedEnv+"="+settingsFile)
			cmd.Stderr = &output
			Expect(cmd.Start()).To(Succeed())
			return cmd
		}

		// Every other request is refused on average, so a kill finds rows in the queue.
		rnd := rand.New(rand.NewPCG(uint64(GinkgoRandomSeed()), 1)) //nolint:gosec // the seed the suite prints
		answers := make([]otlptest.Response, 5000)                  // more than the test needs
		for i := range answers {
			if rnd.IntN(2) == 0 {
				answers[i].HTTPStatus = 503
			}
		}
		srv.Respond(answers...)
		accepted := func() map[int]int {
			var reqs []otlptest.Request
			for i, req := range srv.Requests() { // the answers go out in this order
				if answers[i].HTTPStatus == 0 {
					reqs = append(reqs, req)
				}
			}
			return eventIDs(reqs)
		}

		// Rows count from the first saved window on: before it the engine has no window to go on from.
		cmd := start()
		Eventually(func() string {
			data, _ := os.ReadFile(filepath.Join(home, "state.json")) //nolint:gosec // the test's own file
			return string(data)
		}).WithTimeout(40 * time.Second).Should(ContainSubstring(`"windows":[{`))

		stop, written := make(chan struct{}), make(chan int, 1)
		go func() {
			defer GinkgoRecover()
			conn, err := server.PlainConn(ctx, "resume_kill")
			Expect(err).NotTo(HaveOccurred())
			defer func() { _ = conn.Close(context.WithoutCancel(ctx)) }()
			// 200 rows/s, what the engine sends at most, in ticks of 10 rows: inserts of up to 50 ms keep the pace.
			tick := time.NewTicker(50 * time.Millisecond)
			defer tick.Stop()
			for n := 0; ; n += 10 {
				select {
				case <-stop:
					written <- n
					return
				case <-tick.C:
					_, err := conn.Exec(ctx, "INSERT INTO t (id) SELECT generate_series($1::int, $1::int + 9)", n)
					Expect(err).NotTo(HaveOccurred())
				}
			}
		}()

		// Kills this far apart find queued rows in a save: the engine saves on a plan change and at the end.
		for range 10 {
			time.Sleep(500*time.Millisecond + time.Duration(rnd.Int64N(int64(4*time.Second))))
			Expect(cmd.Process.Kill()).To(Succeed())
			_ = cmd.Wait() // it was killed
			time.Sleep(time.Duration(rnd.Int64N(int64(500 * time.Millisecond))))
			cmd = start()
		}
		close(stop)
		var n int
		Eventually(written).WithTimeout(10 * time.Second).Should(Receive(&n))
		Expect(n).To(BeNumerically(">", 2000)) // 200 rows/s over at least 10 × 500 ms

		Eventually(func() int { return accepted()[n-1] }).WithTimeout(60*time.Second).WithPolling(200*time.Millisecond).
			Should(BeNumerically(">", 0), "the last row arrives")
		Expect(cmd.Process.Kill()).To(Succeed())
		_ = cmd.Wait()

		got, records := accepted(), 0
		var lost []int
		for i := range n {
			records += got[i]
			if got[i] == 0 {
				lost = append(lost, i)
			}
		}
		Expect(lost).To(BeEmpty(), output.String())
		GinkgoWriter.Printf("%d rows, %d records\n", n, records)
	}, SpecTimeout(4*time.Minute))
})
