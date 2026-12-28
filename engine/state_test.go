package engine_test

import (
	"context"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/gabrosys/pgotlp/engine"
	"github.com/gabrosys/pgotlp/events"
	"github.com/gabrosys/pgotlp/planner"
	"github.com/gabrosys/pgotlp/queries"
	"github.com/gabrosys/pgotlp/sources"
	"github.com/gabrosys/pgotlp/test/otlptest"
)

var _ = Describe("The server log after a restart", func() {
	var (
		dir, file, stateFile string
		o                    runOptions
	)
	BeforeEach(func() {
		dir = GinkgoT().TempDir()
		file = filepath.Join(dir, "pg-1.json")
		stateFile = filepath.Join(GinkgoT().TempDir(), "state.json")
		o = runOptions{stateFile: stateFile}
	})

	It("goes on where the stopped engine ended", func() {
		appendEntry(file, "LOG", "old")
		h, _ := startLogs(dir, nil, 1, nil, o)
		appendEntry(file, "LOG", "a")
		h.advance(sent(h.srv, "a"))
		h.advance(exported(h.srv, 1))
		h.stopEngine()

		appendEntry(file, "LOG", "b")
		appendEntry(filepath.Join(dir, "pg-2.json"), "LOG", "c")
		h, _ = startLogs(dir, nil, 2, nil, o)
		h.advance(sent(h.srv, "c"))
		appendEntry(file, "LOG", "d")
		h.advance(sent(h.srv, "d"))
		Expect(logBodies(h.srv)).To(Equal([]string{"b", "c", "d"}))
	})

	It("sends the entries a refusing collector left in the queue", func() {
		h, _ := startLogs(dir, nil, 0, nil, o)
		appendEntry(file, "LOG", "a")
		h.advance(sent(h.srv, "a"))
		h.srv.Respond(otlptest.Response{HTTPStatus: 503})
		appendEntry(file, "LOG", "b")
		appendEntry(file, "LOG", "c")
		h.advance(sent(h.srv, "c"))
		h.stopEngine()

		h, _ = startLogs(dir, nil, 1, nil, o)
		h.advance(sent(h.srv, "c"))
		Expect(logBodies(h.srv)).To(Equal([]string{"b", "c"}))
	})

	It("keeps the positions while the engine waits for a configuration", func() {
		h, _ := startLogs(dir, nil, 0, nil, o)
		appendEntry(file, "LOG", "a")
		h.advance(sent(h.srv, "a"))
		h.advance(exported(h.srv, 1))
		h.stopEngine()

		appendEntry(file, "LOG", "b")
		idle := runWith(func(string) *memConfig {
			c := newMemConfig("", nil)
			c.noConfig = "not there yet"
			return c
		}, primary, o)
		Eventually(func() int { return idle.logged("no configuration") }).Should(Equal(1))
		idle.stopEngine()

		h, _ = startLogs(dir, nil, 1, nil, o)
		h.advance(sent(h.srv, "b"))
		Expect(logBodies(h.srv)).To(Equal([]string{"b"}))
	})

	It("forgets the positions when the logs block is removed", func() {
		h, _ := startLogs(dir, nil, 0, nil, o)
		appendEntry(file, "LOG", "a")
		h.advance(sent(h.srv, "a"))
		h.cfg.set(func() { h.cfg.doc = fastSettings(h.srv.URL) })
		h.change()
		Eventually(func() int { return h.logged(`msg="configuration applied"`) }).Should(Equal(2))
		h.stopEngine()

		appendEntry(file, "LOG", "b")
		h, _ = startLogs(dir, nil, 1, nil, o)
		appendEntry(file, "LOG", "c")
		h.advance(sent(h.srv, "c"))
		Expect(logBodies(h.srv)).To(Equal([]string{"c"}))
	})

	It("writes no file without the option and starts at the end", func() {
		dir := filepath.Join(filepath.Dir(stateFile), "log")
		Expect(os.Mkdir(dir, 0o700)).To(Succeed())
		file := filepath.Join(dir, "pg-1.json")
		h, _ := startLogs(dir, nil, 0, nil, runOptions{})
		appendEntry(file, "LOG", "a")
		h.advance(sent(h.srv, "a"))
		h.stopEngine()

		appendEntry(file, "LOG", "b")
		h, _ = startLogs(dir, nil, 1, nil, runOptions{})
		appendEntry(file, "LOG", "c")
		h.advance(sent(h.srv, "c"))
		Expect(logBodies(h.srv)).To(Equal([]string{"c"}))
		Expect(names(dir)).To(Equal([]string{"pg-1.json"}))
		Expect(names(filepath.Dir(stateFile))).To(Equal([]string{"log"}))
	})

	It("starts at the end with a damaged file, and replaces it", func() {
		appendEntry(file, "LOG", "old")
		Expect(os.WriteFile(stateFile, []byte(`{"version":1,"logs"`), 0o600)).To(Succeed())
		h, _ := startLogs(dir, nil, 1, nil, o)
		Expect(h.logged("starting without the saved state")).To(Equal(1))
		appendEntry(file, "LOG", "a")
		h.advance(sent(h.srv, "a"))
		h.advance(exported(h.srv, 1))
		h.stopEngine()

		appendEntry(file, "LOG", "b")
		h2, _ := startLogs(dir, nil, 1, nil, o)
		h2.advance(sent(h2.srv, "b"))
		Expect(h2.logged("starting without the saved state")).To(BeZero())
		Expect(logBodies(h.srv)).To(Equal([]string{"a"}))
		Expect(logBodies(h2.srv)).To(Equal([]string{"b"}))
	})
})

var _ = Describe("Saved windows wait for the first plan", func() {
	ev := sources.EventQuery{Query: "SELECT now() AS ts WHERE $1::timestamptz < $2", TimestampColumn: "ts", Interval: 30 * time.Second, Tolerance: 5 * time.Second}
	fingerprint := events.Define("ev", ev, queries.Options{}).Fingerprint
	saved := func(databases ...string) string {
		windows := make([]string, len(databases))
		for i, db := range databases {
			windows[i] = fmt.Sprintf(`{"query":"ev","database":%q,"fingerprint":%q,"lower":"2026-01-02T01:00:00Z"}`, db, fingerprint)
		}
		return fmt.Sprintf(`{"version":1,"events":{"key":"AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8=","windows":[%s]}}`, strings.Join(windows, ","))
	}
	var stateFile string
	BeforeEach(func() {
		stateFile = filepath.Join(GinkgoT().TempDir(), "state.json")
		Expect(os.WriteFile(stateFile, []byte(saved("gone", "postgres")), 0o600)).To(Succeed())
	})
	content := func() string {
		data, err := os.ReadFile(stateFile) //nolint:gosec // the test's own file
		Expect(err).NotTo(HaveOccurred())
		return string(data)
	}
	run := func(facts factsFunc, change func(*memConfig)) *harness {
		return runWith(func(url string) *memConfig {
			files := httpFiles()
			files["/mem/events.yaml"] = fmt.Sprintf("ev:\n  query: %q\n  timestampColumn: ts\n  interval: 30s\n  tolerance: 5s\n", ev.Query)
			c := newMemConfig(eventsSettings(url), files)
			change(c)
			return c
		}, facts, runOptions{stateFile: stateFile})
	}
	unchanged := func(*memConfig) {}

	It("which keeps those it has and drops the others", func() {
		h := run(primary, unchanged)
		h.advance(func() bool { return h.logged(`msg="plan updated"`) == 1 })
		Eventually(content).Should(Equal(saved("postgres")))
		h.stopEngine()
		Expect(content()).To(Equal(saved("postgres")))
	})

	It("while PostgreSQL can't be reached", func() {
		h := run(unreachable, unchanged)
		h.advance(func() bool { return len(h.roundTimes()) >= 3 })
		h.stopEngine()
		Expect(content()).To(Equal(saved("gone", "postgres")))
	})

	It("while the role is a superuser", func() {
		h := run(func(context.Context, int) (planner.Facts, error) {
			return planner.Facts{Checks: map[string]bool{"superuser": true}}, fmt.Errorf("gather facts: %w", planner.ErrSuperuser)
		}, unchanged)
		h.advance(func() bool { return h.logged("query failed") == 1 && len(h.roundTimes()) >= 2 })
		h.stopEngine()
		Expect(content()).To(Equal(saved("gone", "postgres")))
	})

	It("while there is no configuration", func() {
		h := run(primary, func(c *memConfig) { c.noConfig = "not there yet" })
		Eventually(func() int { return h.logged("no configuration") }).Should(Equal(1))
		h.stopEngine()
		Expect(content()).To(Equal(saved("gone", "postgres")))
	})

	It("and are gone from the file once the events are removed", func() {
		h := run(primary, unchanged)
		h.advance(func() bool { return h.logged(`msg="plan updated"`) == 1 })
		h.cfg.set(func() { h.cfg.doc = fastSettings(h.srv.URL) })
		h.change()
		Eventually(content).Should(Equal(saved()))
	})
})

var _ = Describe("A state file that fails to save", func() {
	It("stops no entry, is logged once and counted", func() {
		dir := GinkgoT().TempDir()
		file := filepath.Join(dir, "pg-1.json")
		missing := filepath.Join(GinkgoT().TempDir(), "missing")
		h, _ := startLogs(dir, nil, 0, nil, runOptions{stateFile: filepath.Join(missing, "state.json")})

		errs := func() float64 {
			v, _ := h.lastValue("pgotlp_state_save_errors_total", nil)
			return v
		}
		for i := range 5 {
			body := strconv.Itoa(i)
			appendEntry(file, "LOG", body)
			h.advance(sent(h.srv, body))
		}
		h.advance(func() bool { return errs() >= 5 })
		Expect(h.logged(`msg="save the state file"`)).To(Equal(1))
		Expect(logBodies(h.srv)).To(Equal([]string{"0", "1", "2", "3", "4"}))

		Expect(os.Mkdir(missing, 0o700)).To(Succeed())
		h.advance(func() bool { return h.logged("saving the state file again") == 1 })
		Expect(h.logged(`msg="save the state file"`)).To(Equal(1))
		Expect(names(missing)).To(Equal([]string{"state.json"}))
	})
})

// names lists dir.
func names(dir string) []string {
	GinkgoHelper()
	entries, err := os.ReadDir(dir)
	Expect(err).NotTo(HaveOccurred())
	var out []string
	for _, e := range entries {
		out = append(out, e.Name())
	}
	return out
}

// killedEnv names the settings file of the engine that TestEngineProcess runs; the state file is beside it.
const killedEnv = "PGOTLP_TEST_ENGINE_SETTINGS"

// killedSettings read the server log of dir and send it to url; no PostgreSQL answers.
func killedSettings(url, dir string) string {
	return fmt.Sprintf(`postgres: {host: 127.0.0.1, port: 1, user: nobody}
exporter: {endpoint: %[1]s/v1/metrics}
logs: {directory: %[2]s, endpoint: %[1]s/v1/logs, pollInterval: 100ms, exportInterval: 1s}
`, url, dir)
}

// TestEngineProcess is the process that the kill test starts and kills; it does nothing on its own.
func TestEngineProcess(t *testing.T) {
	path := os.Getenv(killedEnv)
	if path == "" {
		t.Skip("run by the kill test")
	}
	err := engine.Run(context.Background(), engine.Options{
		Config:    engine.FileConfig(path),
		Logger:    slog.New(slog.NewTextHandler(os.Stderr, nil)),
		StateFile: filepath.Join(filepath.Dir(path), "state.json"),
	})
	if err != nil {
		t.Fatal(err)
	}
}

var _ = Describe("A killed engine loses no log entry", func() {
	It("over 5 kills and a rotation", func(ctx SpecContext) {
		srv := otlptest.NewHTTP(nil)
		DeferCleanup(srv.Close)
		dir, home := GinkgoT().TempDir(), GinkgoT().TempDir()
		settingsFile := filepath.Join(home, "settings.yaml")
		Expect(os.WriteFile(settingsFile, []byte(killedSettings(srv.URL, dir)), 0o600)).To(Succeed())
		var output strings.Builder
		start := func() *exec.Cmd {
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestEngineProcess$") //nolint:gosec // this test binary
			cmd.Env = append(os.Environ(), killedEnv+"="+settingsFile)
			cmd.Stderr = &output
			Expect(cmd.Start()).To(Succeed())
			return cmd
		}

		// Entries count from the first save on: before it the engine has no position to go on from.
		appendEntry(filepath.Join(dir, "pg-1.json"), "LOG", "old")
		cmd := start()
		Eventually(func() []string { return names(home) }).WithTimeout(20 * time.Second).Should(ContainElement("state.json"))
		Eventually(func() (string, error) {
			data, err := os.ReadFile(filepath.Join(home, "state.json")) //nolint:gosec // the test's own file
			return string(data), err
		}).WithTimeout(20 * time.Second).Should(ContainSubstring(`"logs"`))

		var file atomic.Pointer[string]
		rotate := func(name string) { p := filepath.Join(dir, name); file.Store(&p) }
		rotate("pg-1.json")
		stop, written := make(chan struct{}), make(chan int, 1)
		go func() {
			defer GinkgoRecover()
			tick := time.NewTicker(5 * time.Millisecond)
			defer tick.Stop()
			for n := 0; ; n++ {
				select {
				case <-stop:
					written <- n
					return
				case <-tick.C:
					appendEntry(*file.Load(), "LOG", strconv.Itoa(n))
				}
			}
		}()

		rnd := rand.New(rand.NewPCG(uint64(GinkgoRandomSeed()), 1)) //nolint:gosec // the seed the suite prints
		for i := range 5 {
			time.Sleep(200*time.Millisecond + time.Duration(rnd.Int64N(int64(1800*time.Millisecond))))
			Expect(cmd.Process.Kill()).To(Succeed())
			_ = cmd.Wait() // it was killed
			if i == 2 {
				rotate("pg-2.json")
			}
			time.Sleep(time.Duration(rnd.Int64N(int64(500 * time.Millisecond))))
			cmd = start()
		}
		close(stop)
		n := <-written
		Expect(n).To(BeNumerically(">", 200)) // a tick every 5 ms over at least 5 × 200 ms

		last := strconv.Itoa(n - 1)
		Eventually(sent(srv, last)).WithTimeout(30*time.Second).Should(BeTrue(), "the last entry arrives")
		Expect(cmd.Process.Kill()).To(Succeed())
		_ = cmd.Wait()

		got := map[string]int{}
		for _, b := range logBodies(srv) {
			got[b]++
		}
		var lost []string
		for i := range n {
			if got[strconv.Itoa(i)] == 0 {
				lost = append(lost, strconv.Itoa(i))
			}
		}
		Expect(lost).To(BeEmpty(), output.String())
		Expect(slices.Contains(logBodies(srv), "old")).To(BeFalse())
		GinkgoWriter.Printf("%d entries, %d records\n", n, len(logBodies(srv)))
	}, SpecTimeout(2*time.Minute))
})
