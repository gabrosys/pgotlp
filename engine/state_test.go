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
		h.stopEngine()

		appendEntry(file, "LOG", "b")
		h2, _ := startLogs(dir, nil, 1, nil, o)
		h2.advance(sent(h2.srv, "b"))
		Expect(h2.logged("starting without the saved state")).To(BeZero())
		Expect(logBodies(h.srv)).To(Equal([]string{"a"}))
		Expect(logBodies(h2.srv)).To(Equal([]string{"b"}))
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
	It("over 10 kills and a rotation", func(ctx SpecContext) {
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
		for i := range 10 {
			time.Sleep(200*time.Millisecond + time.Duration(rnd.Int64N(int64(2500*time.Millisecond))))
			Expect(cmd.Process.Kill()).To(Succeed())
			_ = cmd.Wait() // it was killed
			if i == 5 {
				rotate("pg-2.json")
			}
			time.Sleep(time.Duration(rnd.Int64N(int64(500 * time.Millisecond))))
			cmd = start()
		}
		close(stop)
		n := <-written
		Expect(n).To(BeNumerically(">", 1000))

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
