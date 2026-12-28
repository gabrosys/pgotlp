package engine_test

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"go.opentelemetry.io/otel/attribute"
	otellog "go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/sdk/resource"

	"github.com/gabrosys/pgotlp/engine"
	"github.com/gabrosys/pgotlp/events"
	"github.com/gabrosys/pgotlp/export"
	"github.com/gabrosys/pgotlp/internal/executor"
	"github.com/gabrosys/pgotlp/internal/logctx"
	"github.com/gabrosys/pgotlp/internal/logtest"
	"github.com/gabrosys/pgotlp/planner"
	"github.com/gabrosys/pgotlp/queries"
	"github.com/gabrosys/pgotlp/selfmetrics"
	"github.com/gabrosys/pgotlp/settings"
	"github.com/gabrosys/pgotlp/sources"
	"github.com/gabrosys/pgotlp/test/otlptest"
)

// nestedNames is a memConfig whose event sources carry names with a directory, eventqueryset/<name>.
type nestedNames struct{ *memConfig }

func (k nestedNames) Settings() (settings.Settings, []byte, error) {
	s, data, err := k.memConfig.Settings()
	if s.Events != nil {
		for i, f := range s.Events.Sources {
			s.Events.Sources[i] = strings.TrimPrefix(f, "/mem/")
		}
	}
	return s, data, err
}

// eventSet is an event queries file holding key, in JSON.
func eventSet(key, sql string) string {
	return fmt.Sprintf(`{%q:{"query":%q,"timestampColumn":"ts","interval":"30s","tolerance":"5s"}}`, key, sql)
}

var _ = Describe("Event query sources", func() {
	It("counts and logs an event query source that overrides an earlier query of the same key", func() {
		h := runWith(func(url string) *memConfig {
			files := httpFiles()
			files["eventqueryset/zz"] = eventSet("alpha", "SELECT 'zz'")
			files["eventqueryset/aa"] = eventSet("alpha", "SELECT 'aa'")
			return newMemConfig(httpSettings(url)+fmt.Sprintf(`events:
  endpoint: %s/v1/logs
  sources: [eventqueryset/zz, eventqueryset/aa]
`, url), files)
		}, primary, runOptions{config: func(c *memConfig) engine.Config { return nestedNames{c} }})

		h.advance(h.has("pgotlp_config_duplicate_queries_total", map[string]string{"source": "eventqueryset/aa"}, 1))
		Expect(h.has("pgotlp_config_duplicate_queries_total", map[string]string{"source": "eventqueryset/zz"}, 0)()).To(BeTrue())
		Expect(h.has("pgotlp_config_duplicate_queries_total", map[string]string{"source": "/mem/queries.yaml"}, 0)()).To(BeTrue())
		Expect(h.logged(`msg="query source overrides earlier queries"`)).To(Equal(1))
		Expect(h.logged(`msg="query source overrides earlier queries"`, `source=eventqueryset/aa`, `queries=[alpha]`)).To(Equal(1))
	})
})

var _ = Describe("Event runs", func() {
	It("counts a run that waited past its interval for a slot as skipped and keeps the window", func(ctx SpecContext) {
		d := events.Define("ev", sources.EventQuery{
			Query: "SELECT $1::timestamptz AS ts WHERE $2::timestamptz IS NOT NULL", TimestampColumn: "ts",
			Interval: time.Second, Tolerance: 2 * time.Second,
		}, queries.Options{})
		// The run waits its interval for a slot.
		job := planner.Job{Query: "ev", Database: "app", Interval: 100 * time.Millisecond, Fingerprint: d.Fingerprint, Def: &d.Definition, Event: &d}
		upper := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

		before, after, skipped, err := engine.SkippedEventRun(ctx, job, upper)
		Expect(err).NotTo(HaveOccurred())
		Expect(before.Lower).To(Equal(upper.Add(-2 * time.Second)))
		Expect(after).To(Equal(before))
		Expect(skipped).To(Equal(int64(1)))
	})
})

// withLines returns ctx with a logger that keeps its lines, and the lines so far.
func withLines(ctx context.Context) (context.Context, func() []string) {
	var (
		mu    sync.Mutex // guards lines
		lines []string
	)
	logger := logtest.Func(func(args string) {
		mu.Lock()
		defer mu.Unlock()
		lines = append(lines, args)
	})
	return logctx.Into(ctx, logger), func() []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), lines...)
	}
}

var _ = Describe("Event run results", func() {
	d := events.Define("ev", sources.EventQuery{
		Query: "SELECT $1::timestamptz AS ts WHERE $2::timestamptz IS NOT NULL", TimestampColumn: "ts",
		Interval: time.Second, Tolerance: 2 * time.Second,
	}, queries.Options{})
	job := planner.Job{Query: "ev", Database: "app", Interval: time.Second, Fingerprint: d.Fingerprint, Def: &d.Definition, Event: &d}
	upper := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	started := upper.Add(time.Second)

	It("counts a run whose predicate is false as ok, keeps the window and logs no panic", func(ctx SpecContext) {
		lctx, lines := withLines(ctx)
		before, after, ok, last, err := engine.RecordEvent(lctx, job, upper, false, selfmetrics.OutcomeOK, func(*events.Run) executor.Result {
			return executor.Result{Job: job, Outcome: selfmetrics.OutcomeOK, Started: started}
		})
		Expect(err).NotTo(HaveOccurred())
		Expect(ok).To(Equal(int64(1)))
		Expect(last).To(Equal(float64(started.UnixNano()) / float64(time.Second)))
		Expect(after).To(Equal(before))
		Expect(lines()).NotTo(ContainElement(ContainSubstring("panic")))
	})

	It("counts a run the queue refuses as capped, not as a success", func(ctx SpecContext) {
		before, after, capped, last, err := engine.RecordEvent(ctx, job, upper, false, selfmetrics.OutcomeCapped, func(run *events.Run) executor.Result {
			run.Records = []events.Record{{Query: "ev", Database: "app", Size: 1 << 30}}
			return executor.Result{Job: job, Outcome: selfmetrics.OutcomeOK, Started: started, Event: run}
		})
		Expect(err).NotTo(HaveOccurred())
		Expect(capped).To(Equal(int64(1)))
		Expect(last).To(BeZero())
		Expect(after).To(Equal(before))
	})

	It("makes the window after a timeout shorter", func(ctx SpecContext) {
		_, after, timeouts, _, err := engine.RecordEvent(ctx, job, upper, false, selfmetrics.OutcomeTimeout, func(*events.Run) executor.Result {
			return executor.Result{Job: job, Outcome: selfmetrics.OutcomeTimeout, Started: started, Err: context.DeadlineExceeded}
		})
		Expect(err).NotTo(HaveOccurred())
		Expect(timeouts).To(Equal(int64(1)))
		Expect(after.Span).To(Equal(5 * time.Second))
	})

	It("records nothing for a run whose window changed while it ran", func(ctx SpecContext) {
		_, after, ok, last, err := engine.RecordEvent(ctx, job, upper, true, selfmetrics.OutcomeOK, func(run *events.Run) executor.Result {
			return executor.Result{Job: job, Outcome: selfmetrics.OutcomeOK, Started: started, Event: run}
		})
		Expect(err).NotTo(HaveOccurred())
		Expect(ok).To(BeZero())
		Expect(last).To(BeZero())
		Expect(after).To(Equal(events.State{}))
	})

	It("counts a failed run as an error, keeps the window and logs its SQLSTATE", func(ctx SpecContext) {
		lctx, lines := withLines(ctx)
		pgErr := &pgconn.PgError{Severity: "ERROR", Code: "42P18", Message: "could not determine data type of parameter $1"}
		before, after, failed, _, err := engine.RecordEvent(lctx, job, upper, false, selfmetrics.OutcomeError, func(*events.Run) executor.Result {
			return executor.Result{Job: job, Outcome: selfmetrics.OutcomeError, Started: started, Err: fmt.Errorf("event query: %w", pgErr)}
		})
		Expect(err).NotTo(HaveOccurred())
		Expect(failed).To(Equal(int64(1)))
		Expect(after).To(Equal(before))
		Expect(lines()).To(ContainElement(SatisfyAll(
			ContainSubstring(`msg="query failed"`), ContainSubstring(`query=ev`), ContainSubstring("SQLSTATE 42P18"),
		)))
	})
})

// logRequests returns the logs requests among reqs.
func logRequests(reqs []otlptest.Request) []otlptest.Request {
	var out []otlptest.Request
	for _, r := range reqs {
		if r.Logs != nil {
			out = append(out, r)
		}
	}
	return out
}

// logsResource returns the resource attributes of the first resource of the logs request req.
func logsResource(req otlptest.Request) map[string]string {
	GinkgoHelper()
	rls := req.Logs.GetResourceLogs()
	Expect(rls).NotTo(BeEmpty())
	return attrMap(rls[0].GetResource().GetAttributes())
}

var _ = Describe("Event export reload", func() {
	It("carries Options.Resource on every metric and event and rebuilds the events export at a new exportInterval", func() {
		config := func(url string, interval time.Duration) string {
			return strings.Replace(eventsSettings(url), "exportInterval: 1s", "exportInterval: "+interval.String(), 1)
		}
		var current atomic.Pointer[func() (any, func([]events.Record) bool)]
		h := runWith(func(url string) *memConfig {
			files := httpFiles()
			files["/mem/events.yaml"] = eventQueries("ev")
			return newMemConfig(config(url, 10*time.Minute), files)
		}, primary, runOptions{queue: func(f func() (any, func([]events.Record) bool)) { current.Store(&f) }})
		record := func(body string) []events.Record {
			var r otellog.Record
			r.SetBody(attribute.StringValue(body))
			return []events.Record{{Record: r, Query: "ev", Database: "app", Size: len(body)}}
		}
		// Steps the clock only while the loop waits, so each tick timer it arms is its exact wait.
		tick := func(timers, requests int) []otlptest.Request {
			GinkgoHelper()
			Eventually(h.eventLoopTimers).Should(HaveLen(timers))
			h.clk.Step(h.eventLoopTimers()[timers-1])
			Eventually(func() []otlptest.Request { return logRequests(h.requests()) }).Should(HaveLen(requests))
			return logRequests(h.requests())
		}

		Eventually(func() bool { return current.Load() != nil }).Should(BeTrue())
		var first any
		Eventually(func() bool {
			sink, enqueue := (*current.Load())()
			first = sink
			return sink != nil && enqueue(record("a"))
		}).Should(BeTrue())
		reqs := tick(1, 1)
		Expect(logsResource(reqs[0])).To(Equal(map[string]string{"service.name": "mem"}))
		Eventually(h.eventLoopTimers).Should(HaveLen(2))
		Expect(h.eventLoopTimers()[1]).To(Equal(10 * time.Minute))

		h.cfg.set(func() { h.cfg.doc = config(h.srv.URL, 3*time.Second) })
		h.change()
		Eventually(func() bool {
			sink, enqueue := (*current.Load())()
			return sink != nil && sink != first && enqueue(record("b"))
		}).Should(BeTrue())
		reqs = tick(3, 2)
		Expect(logsResource(reqs[1])).To(Equal(map[string]string{"service.name": "mem"}))
		Eventually(h.eventLoopTimers).Should(HaveLen(4))
		Expect(h.eventLoopTimers()[3]).To(Equal(3 * time.Second))

		// The metric loop can have armed its timer after the last step.
		h.advance(func() bool { return len(metricRequests(h.requests())) > 0 })
		for _, req := range metricRequests(h.requests()) {
			for _, rm := range req.Metrics.GetResourceMetrics() {
				Expect(attrMap(rm.GetResource().GetAttributes())).To(Equal(map[string]string{"service.name": "mem"}))
			}
		}
	})
})

var _ = Describe("Resource reload", func() {
	ev := sources.EventQuery{Query: "SELECT now() AS ts WHERE $1::timestamptz < $2", TimestampColumn: "ts", Interval: 30 * time.Second, Tolerance: 5 * time.Second}
	evFile := fmt.Sprintf("ev:\n  query: %q\n  timestampColumn: ts\n  interval: 30s\n  tolerance: 5s\n", ev.Query)
	named := func(name string) *resource.Resource {
		return resource.NewSchemaless(attribute.String("service.name", name))
	}

	// start runs the engine with events on the resource res returns; builds counts the metrics exporters,
	// events exporters, event pipelines and event loops built.
	start := func(res func() *resource.Resource) (h *harness, windows *atomic.Pointer[events.Windows],
		queue *atomic.Pointer[func() (any, func([]events.Record) bool)], builds func() []int,
	) {
		var exporters atomic.Int32
		DeferCleanup(engine.SetNewExporter(func(ctx context.Context, s settings.Exporter, read sources.ReadFile) (*export.Exporter, error) {
			exporters.Add(1)
			return export.NewExporter(ctx, s, read)
		}))
		count, restore := engine.CountEventBuilds()
		DeferCleanup(restore)
		builds = func() []int {
			logExps, pipelines, loops := count()
			return []int{int(exporters.Load()), logExps, pipelines, loops}
		}
		windows, queue = &atomic.Pointer[events.Windows]{}, &atomic.Pointer[func() (any, func([]events.Record) bool)]{}
		h = runWith(func(url string) *memConfig {
			files := httpFiles()
			files["/mem/events.yaml"] = evFile
			return newMemConfig(eventsSettings(url), files)
		}, primary, runOptions{
			resource: res,
			windows:  func(w *events.Windows) { windows.Store(w) },
			queue:    func(f func() (any, func([]events.Record) bool)) { queue.Store(&f) },
		})
		h.advance(func() bool { return h.logged(`msg="plan updated"`) == 1 && len(metricRequests(h.requests())) > 0 })
		return h, windows, queue, builds
	}
	lastMetricsResource := func(h *harness) map[string]string {
		reqs := metricRequests(h.requests())
		if len(reqs) == 0 {
			return nil
		}
		return attrMap(reqs[len(reqs)-1].Metrics.GetResourceMetrics()[0].GetResource().GetAttributes())
	}

	It("rebuilds the exports in place when the resource attributes change", func() {
		var current atomic.Pointer[resource.Resource]
		current.Store(named("a"))
		h, windows, queue, builds := start(current.Load)
		Expect(builds()).To(Equal([]int{1, 1, 1, 1}))

		key := events.Key{Query: "ev", Database: "postgres"}
		d := events.Define("ev", ev, queries.Options{})
		lower := time.Date(2026, 1, 2, 3, 0, 0, 0, time.UTC)
		run := windows.Load().Begin(key, &d, lower.Add(ev.Tolerance), lower.Add(ev.Tolerance))
		Expect(run).NotTo(BeNil())
		_, ok := windows.Load().Finish(run, engine.Discard{}, 0, selfmetrics.NewStats())
		Expect(ok).To(BeTrue())

		h.advance(func() bool {
			v, ok := h.lastValue("pgotlp_exports_total", map[string]string{"outcome": "ok"})
			return ok && v >= 2
		})
		before := points(h.srv, "pgotlp_exports_total", time.Time{})
		Expect(lastMetricsResource(h)).To(Equal(map[string]string{"service.name": "a"}))
		first, _ := (*queue.Load())()

		current.Store(named("b"))
		h.change()
		h.advance(func() bool { return lastMetricsResource(h)["service.name"] == "b" })
		var record otellog.Record
		record.SetBody(attribute.StringValue("b"))
		Eventually(func() bool {
			sink, enqueue := (*queue.Load())()
			return sink != nil && sink != first && enqueue([]events.Record{{Record: record, Query: "ev", Database: "postgres", Size: 1}})
		}).Should(BeTrue())
		h.advance(func() bool {
			logs := logRequests(h.requests())
			return len(logs) > 0 && logsResource(logs[len(logs)-1])["service.name"] == "b"
		})

		Expect(builds()).To(Equal([]int{2, 2, 2, 2}))
		Expect(h.logged(`msg="configuration applied"`)).To(Equal(1))
		Expect(h.logged(`msg="plan updated"`)).To(Equal(1))
		s, ok := windows.Load().Get(key, d.Fingerprint)
		Expect(ok).To(BeTrue())
		Expect(s.First()).To(BeFalse())
		Expect(s.Lower).To(Equal(lower))
		after := points(h.srv, "pgotlp_exports_total", time.Time{})
		was, now := lastOK(before), lastOK(after)
		Expect(now.start).To(Equal(was.start))
		Expect(now.value).To(BeNumerically(">", was.value))
	})

	It("rebuilds nothing when the resource attributes stay the same", func() {
		var calls atomic.Int32
		h, _, _, builds := start(func() *resource.Resource {
			calls.Add(1)
			return named("a")
		})
		h.reload()
		Eventually(calls.Load).Should(BeNumerically(">=", 3))
		Expect(builds()).To(Equal([]int{1, 1, 1, 1}))
		Expect(h.logged("rebuilt the exporters")).To(BeZero())
	})
})

// lastOK returns the newest point of the ok series; the series of one request come in no fixed order.
func lastOK(ps []point) point {
	GinkgoHelper()
	for i := len(ps) - 1; i >= 0; i-- {
		if ps[i].attrs["outcome"] == "ok" {
			return ps[i]
		}
	}
	Fail("no ok point")
	return point{}
}
