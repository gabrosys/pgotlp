package engine_test

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/resource"

	"github.com/gabrosys/pgotlp/engine"
	"github.com/gabrosys/pgotlp/export"
	"github.com/gabrosys/pgotlp/internal/version"
	"github.com/gabrosys/pgotlp/test/otlptest"
)

// logsSettings is fastSettings exporting metrics to endpoint, with the server log of dir polled every 100ms
// and exported to logsEndpoint every second.
func logsSettings(endpoint, logsEndpoint, dir string) string {
	return fastSettings(endpoint) + fmt.Sprintf(`logs:
  directory: %s
  endpoint: %s/v1/logs
  pollInterval: 100ms
  exportInterval: 1s
`, dir, logsEndpoint)
}

// appendEntry appends a jsonlog line with severity and message to the file at path, creating it.
func appendEntry(path, severity, message string) {
	GinkgoHelper()
	f, err := os.OpenFile(filepath.Clean(path), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	Expect(err).NotTo(HaveOccurred())
	_, err = fmt.Fprintf(f, `{"timestamp":"2026-01-02 03:04:05.000 UTC","error_severity":%q,"message":%q}`+"\n", severity, message)
	Expect(errors.Join(err, f.Close())).NotTo(HaveOccurred())
}

// logBodies returns the bodies of the log records srv received, in order.
func logBodies(srv *otlptest.Server) []string {
	var out []string
	for _, lr := range otlptest.LogRecordsOf(logRequests(srv.Requests())...) {
		out = append(out, lr.GetBody().GetStringValue())
	}
	return out
}

// sent reports whether srv received a log record with body.
func sent(srv *otlptest.Server, body string) func() bool {
	return func() bool { return slices.Contains(logBodies(srv), body) }
}

// exported reports whether srv received the engine's count of at least n log records exported, which the engine
// takes only once it has read the collector's answer: a stop or a rebuild before that sends the records again.
func exported(srv *otlptest.Server, n float64) func() bool {
	return func() bool {
		v, ok := last(srv, "otel.sdk.exporter.log.exported", nil)
		return ok && v >= n
	}
}

// startLogs runs the engine on logsSettings for dir, exporting logs to logsSrv or, when nil, to the harness's
// receiver; edit changes the settings first. It waits until the reader has polled with files files tracked and
// returns the harness and the counts of logs exporters, pipelines, loops and readers built.
func startLogs(dir string, logsSrv *otlptest.Server, files int, edit func(string) string, o runOptions) (*harness, func() []int) {
	GinkgoHelper()
	count, restore := engine.CountLogBuilds()
	DeferCleanup(restore)
	h := runWith(func(url string) *memConfig {
		logsURL := url
		if logsSrv != nil {
			logsURL = logsSrv.URL
		}
		doc := logsSettings(url, logsURL, dir)
		if edit != nil {
			doc = edit(doc)
		}
		return newMemConfig(doc, httpFiles())
	}, primary, o)
	h.advance(h.has("pgotlp_log_files", nil, float64(files)))
	return h, count
}

var _ = Describe("The server log", func() {
	It("sends an entry written after the start, with the resource and the scope of the engine", func() {
		dir := GinkgoT().TempDir()
		file := filepath.Join(dir, "pg-1.json")
		appendEntry(file, "LOG", "before")
		h, _ := startLogs(dir, nil, 1, nil, runOptions{})

		appendEntry(file, "LOG", "after")
		h.advance(sent(h.srv, "after"))
		Expect(logBodies(h.srv)).To(Equal([]string{"after"}))
		req := logRequests(h.requests())[0]
		Expect(logsResource(req)).To(Equal(map[string]string{"service.name": "mem"}))
		scope := req.Logs.GetResourceLogs()[0].GetScopeLogs()[0].GetScope()
		Expect(scope.GetName()).To(Equal(export.ScopeName))
		Expect(scope.GetVersion()).To(Equal(version.Version))
	})

	It("applies changed selection rules without building another reader, exporter or loop", func() {
		dir := GinkgoT().TempDir()
		file := filepath.Join(dir, "pg-1.json")
		appendEntry(file, "LOG", "old")
		withInclude := func(level string) func(string) string {
			return func(doc string) string { return doc + "  include:\n    - minSeverity: " + level + "\n" }
		}
		h, builds := startLogs(dir, nil, 1, withInclude("WARNING"), runOptions{})

		appendEntry(file, "NOTICE", "a")
		appendEntry(file, "WARNING", "b")
		h.advance(sent(h.srv, "b"))
		h.cfg.set(func() { h.cfg.doc = withInclude("NOTICE")(logsSettings(h.srv.URL, h.srv.URL, dir)) })
		h.change()
		Eventually(func() int { return h.logged(`msg="configuration applied"`) }).Should(Equal(2))

		appendEntry(file, "NOTICE", "c")
		h.advance(sent(h.srv, "c"))
		Expect(logBodies(h.srv)).To(Equal([]string{"b", "c"}))
		Expect(builds()).To(Equal([]int{1, 1, 1, 1}))
	})

	It("reads a changed directory with a new reader, and sends the queued records to a changed endpoint", func() {
		dir1, dir2 := GinkgoT().TempDir(), GinkgoT().TempDir()
		file1, file2 := filepath.Join(dir1, "pg-1.json"), filepath.Join(dir2, "pg-2.json")
		appendEntry(file1, "LOG", "old1")
		appendEntry(file2, "LOG", "old2")
		appendEntry(filepath.Join(dir2, "pg-3.json"), "LOG", "old3")
		logs := otlptest.NewHTTP(nil)
		DeferCleanup(logs.Close)
		h, builds := startLogs(dir1, logs, 1, nil, runOptions{})

		appendEntry(file1, "LOG", "a")
		h.advance(sent(logs, "a"))
		h.cfg.set(func() { h.cfg.doc = logsSettings(h.srv.URL, logs.URL, dir2) })
		h.change()
		h.advance(h.has("pgotlp_log_files", nil, 2))
		appendEntry(file1, "LOG", "gone")
		appendEntry(file2, "LOG", "b")
		h.advance(sent(logs, "b"))
		Expect(logBodies(logs)).To(Equal([]string{"a", "b"}))
		Expect(builds()).To(Equal([]int{1, 1, 1, 2}))

		// The old collector refuses, so the records stay queued until the new endpoint's loop sends them.
		logs.Respond(otlptest.Response{HTTPStatus: 503})
		appendEntry(file2, "LOG", "c")
		appendEntry(file2, "LOG", "d")
		h.advance(func() bool {
			v, ok := h.lastValue("pgotlp_log_lines_total", map[string]string{"outcome": "queued"})
			return ok && v == 4 && slices.Contains(logBodies(logs)[2:], "c")
		})
		next := otlptest.NewHTTP(nil)
		DeferCleanup(next.Close)
		h.cfg.set(func() { h.cfg.doc = logsSettings(h.srv.URL, next.URL, dir2) })
		h.change()
		h.advance(sent(next, "d"))
		Expect(logBodies(next)).To(Equal([]string{"c", "d"}))
		Expect(builds()).To(Equal([]int{2, 2, 2, 2}))
	})

	It("sends the records already queued and reads no more once the logs block is removed", func() {
		dir := GinkgoT().TempDir()
		file := filepath.Join(dir, "pg-1.json")
		h, builds := startLogs(dir, nil, 0, func(doc string) string {
			return strings.Replace(doc, "exportInterval: 1s\n", "exportInterval: 10m\n", 1)
		}, runOptions{})

		appendEntry(file, "LOG", "a")
		h.advance(h.has("pgotlp_log_lines_total", map[string]string{"outcome": "queued"}, 1))
		Expect(logBodies(h.srv)).To(BeEmpty())
		h.cfg.set(func() { h.cfg.doc = fastSettings(h.srv.URL) })
		h.change()
		h.advance(sent(h.srv, "a"))

		appendEntry(file, "LOG", "b")
		n := len(metricRequests(h.requests()))
		h.advanceBy(time.Second, func() bool { return len(metricRequests(h.requests())) >= n+5 })
		Expect(logBodies(h.srv)).To(Equal([]string{"a"}))
		Expect(h.has("pgotlp_log_lines_total", map[string]string{"outcome": "queued"}, 1)()).To(BeTrue())
		Expect(builds()).To(Equal([]int{1, 1, 1, 1}))
	})

	It("stops the series of the reader and the exporter of the logs once the logs block is removed", func() {
		dir := GinkgoT().TempDir()
		file := filepath.Join(dir, "pg-1.json")
		h, _ := startLogs(dir, nil, 0, func(doc string) string { return doc }, runOptions{})
		gauges := []string{
			"pgotlp_log_files", "pgotlp_log_lag_bytes", "pgotlp_log_queue_bytes",
			"pgotlp_last_log_export_success_timestamp_seconds",
		}
		appendEntry(file, "LOG", "a")
		h.advance(sent(h.srv, "a"))
		h.advance(func() bool {
			reqs := metricRequests(h.requests())
			return len(reqs) > 0 && len(requestPoints(reqs[len(reqs)-1], "pgotlp_last_log_export_success_timestamp_seconds")) == 1
		})

		h.cfg.set(func() { h.cfg.doc = fastSettings(h.srv.URL) })
		h.change()
		// Logged once the reload has stopped the logs, so at most the first request counted below predates that.
		Eventually(func() int { return h.logged(`msg="configuration applied"`) }).Should(Equal(2))
		n := len(metricRequests(h.requests()))
		h.advanceBy(time.Second, func() bool { return len(metricRequests(h.requests())) >= n+3 })
		reqs := metricRequests(h.requests())
		lastReq := reqs[len(reqs)-1]
		for _, name := range gauges {
			Expect(requestPoints(lastReq, name)).To(BeEmpty(), name)
		}
		for _, p := range requestPoints(lastReq, "otel.sdk.exporter.log.exported") {
			Expect(p.attrs["otel.component.name"]).NotTo(HaveSuffix("/1"))
		}
	})

	It("reads and sends the server log while PostgreSQL cannot be reached, and plans nothing", func() {
		dir := GinkgoT().TempDir()
		file := filepath.Join(dir, "pg-1.json")
		count, restore := engine.CountLogBuilds()
		DeferCleanup(restore)
		h := runWith(func(url string) *memConfig {
			return newMemConfig(logsSettings(url, url, dir), httpFiles())
		}, unreachable, runOptions{})
		h.advance(func() bool {
			return h.logged(`msg="gather facts"`) > 0 && count()[3] == 1 && h.has("pgotlp_log_files", nil, 0)()
		})

		appendEntry(file, "LOG", "a")
		h.advance(sent(h.srv, "a"))
		Expect(logBodies(h.srv)).To(Equal([]string{"a"}))
		Expect(h.logged(`msg="plan updated"`)).To(BeZero())
	})

	It("hands the positions to the new reader when the file pattern changes", func() {
		dir := GinkgoT().TempDir()
		file := filepath.Join(dir, "pg-1.json")
		appendEntry(file, "LOG", "old")
		slow := func(doc string) string { return strings.Replace(doc, "pollInterval: 100ms\n", "pollInterval: 1m\n", 1) }
		h, builds := startLogs(dir, nil, 1, slow, runOptions{})

		appendEntry(file, "LOG", "a")
		h.advanceBy(time.Second, sent(h.srv, "a"))
		// Written after the old reader's last poll: only the position it hands over finds it.
		appendEntry(file, "LOG", "b")
		h.cfg.set(func() {
			h.cfg.doc = strings.Replace(slow(logsSettings(h.srv.URL, h.srv.URL, dir)), "  pollInterval:", "  files: pg-*.json\n  pollInterval:", 1)
		})
		h.change()
		h.advance(sent(h.srv, "b"))
		Expect(logBodies(h.srv)).To(Equal([]string{"a", "b"}))
		Expect(builds()).To(Equal([]int{1, 1, 1, 2}))
	})

	It("reads a file created before a change of the poll interval from its start", func() {
		dir := GinkgoT().TempDir()
		slow := func(doc string) string { return strings.Replace(doc, "pollInterval: 100ms\n", "pollInterval: 1m\n", 1) }
		h, builds := startLogs(dir, nil, 0, slow, runOptions{})

		// Created after the old reader's last poll.
		appendEntry(filepath.Join(dir, "pg-2.json"), "LOG", "new")
		h.cfg.set(func() {
			h.cfg.doc = strings.Replace(logsSettings(h.srv.URL, h.srv.URL, dir), "pollInterval: 100ms\n", "pollInterval: 59s\n", 1)
		})
		h.change()
		h.advance(sent(h.srv, "new"))
		Expect(logBodies(h.srv)).To(Equal([]string{"new"}))
		Expect(builds()).To(Equal([]int{1, 1, 1, 2}))
	})

	It("reads a file created after the logs block was removed and added again", func() {
		dir := GinkgoT().TempDir()
		file := filepath.Join(dir, "pg-1.json")
		h, builds := startLogs(dir, nil, 0, nil, runOptions{})

		h.cfg.set(func() { h.cfg.doc = fastSettings(h.srv.URL) })
		h.change()
		Eventually(func() int { return h.logged(`msg="configuration applied"`) }).Should(Equal(2))
		// A request without pgotlp_log_files was collected after the old reader stopped; one loop sends in order.
		h.advance(func() bool {
			reqs := metricRequests(h.requests())
			return len(reqs) > 0 && len(requestPoints(reqs[len(reqs)-1], "pgotlp_log_files")) == 0
		})
		since := len(metricRequests(h.requests()))
		h.cfg.set(func() { h.cfg.doc = logsSettings(h.srv.URL, h.srv.URL, dir) })
		h.change()
		// The new reader reports pgotlp_log_files after its first listing, so a file created later is new to it.
		h.advance(func() bool {
			if builds()[3] != 2 {
				return false
			}
			return slices.ContainsFunc(metricRequests(h.requests())[since:], func(r otlptest.Request) bool {
				return len(requestPoints(r, "pgotlp_log_files")) > 0
			})
		})
		appendEntry(file, "LOG", "a")
		h.advance(sent(h.srv, "a"))
	})

	It("drops an entry larger than maxQueuedBytes as too_large and sends the next", func() {
		dir := GinkgoT().TempDir()
		file := filepath.Join(dir, "pg-1.json")
		h, _ := startLogs(dir, nil, 0, func(doc string) string {
			return doc + "  limits:\n    maxQueuedBytes: 65536\n"
		}, runOptions{})

		appendEntry(file, "LOG", strings.Repeat("x", 65000))
		appendEntry(file, "LOG", "after")
		h.advance(sent(h.srv, "after"))
		Expect(logBodies(h.srv)).To(Equal([]string{"after"}))
		h.advance(h.has("pgotlp_log_lines_total", map[string]string{"outcome": "too_large"}, 1))
	})

	It("rebuilds the log exporter in place when the resource attributes change, and not before", func() {
		named := func(name string) *resource.Resource {
			return resource.NewSchemaless(attribute.String("service.name", name))
		}
		dir := GinkgoT().TempDir()
		file := filepath.Join(dir, "pg-1.json")
		var current atomic.Pointer[resource.Resource]
		current.Store(named("a"))
		var calls atomic.Int32
		h, builds := startLogs(dir, nil, 0, nil, runOptions{resource: func() *resource.Resource {
			calls.Add(1)
			return current.Load()
		}})

		appendEntry(file, "LOG", "x")
		h.advance(sent(h.srv, "x"))
		h.advance(exported(h.srv, 1))
		h.reload()
		Eventually(calls.Load).Should(BeNumerically(">=", 3))
		Expect(builds()).To(Equal([]int{1, 1, 1, 1}))
		Expect(h.logged("rebuilt the exporters")).To(BeZero())

		current.Store(named("b"))
		h.change()
		Eventually(func() int { return h.logged("rebuilt the exporters") }).Should(Equal(1))
		appendEntry(file, "LOG", "y")
		h.advance(sent(h.srv, "y"))
		reqs := logRequests(h.requests())
		Expect(logsResource(reqs[0])).To(Equal(map[string]string{"service.name": "a"}))
		Expect(logsResource(reqs[len(reqs)-1])).To(Equal(map[string]string{"service.name": "b"}))
		Expect(builds()).To(Equal([]int{2, 2, 2, 1}))
		Expect(h.logged(`msg="configuration applied"`)).To(Equal(1))
		Expect(logBodies(h.srv)).To(Equal([]string{"x", "y"}))
	})
})
