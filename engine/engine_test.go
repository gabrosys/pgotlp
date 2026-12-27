package engine_test

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Masterminds/semver/v3"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/sdk/resource"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"

	"github.com/gabrosys/pgotlp/engine"
	"github.com/gabrosys/pgotlp/export"
	"github.com/gabrosys/pgotlp/internal/clock"
	"github.com/gabrosys/pgotlp/internal/clock/clocktest"
	"github.com/gabrosys/pgotlp/internal/executor"
	"github.com/gabrosys/pgotlp/internal/logctx"
	"github.com/gabrosys/pgotlp/internal/logtest"
	"github.com/gabrosys/pgotlp/internal/pg"
	"github.com/gabrosys/pgotlp/internal/version"
	"github.com/gabrosys/pgotlp/planner"
	"github.com/gabrosys/pgotlp/queries"
	"github.com/gabrosys/pgotlp/selfmetrics"
	"github.com/gabrosys/pgotlp/settings"
	testfixture "github.com/gabrosys/pgotlp/test/fixture"
	"github.com/gabrosys/pgotlp/test/otlptest"
)

var _ = Describe("The meter provider", func() {
	It("exports 3000 series of one self-metric without the overflow attribute", func(ctx SpecContext) {
		reader := sdkmetric.NewManualReader()
		mp := selfmetrics.NewMeterProvider(reader)
		DeferCleanup(mp.Shutdown)
		stats := selfmetrics.NewStats()
		Expect(selfmetrics.Register(mp.Meter("test"), stats)).To(Succeed())
		for i := range 3000 {
			stats.QueryRun(fmt.Sprintf("q%04d", i), "app", selfmetrics.OutcomeOK, time.Millisecond, time.Now())
		}

		var rm metricdata.ResourceMetrics
		Expect(reader.Collect(ctx, &rm)).To(Succeed())
		queries := map[string]bool{}
		for _, sm := range rm.ScopeMetrics {
			for _, m := range sm.Metrics {
				if m.Name != "pgotlp_query_runs_total" {
					continue
				}
				sum, ok := m.Data.(metricdata.Sum[int64])
				Expect(ok).To(BeTrue())
				for _, dp := range sum.DataPoints {
					_, overflow := dp.Attributes.Value("otel.metric.overflow")
					Expect(overflow).To(BeFalse())
					q, _ := dp.Attributes.Value("query")
					queries[q.AsString()] = true
				}
			}
		}
		Expect(queries).To(HaveLen(3000))
	})
})

var _ = Describe("An export", func() {
	It("exports one instrumentation scope", func() {
		h := run(func(url string) *memConfig { return newMemConfig(httpSettings(url), httpFiles()) }, primary)
		withExtra := func() (otlptest.Request, bool) {
			for _, req := range h.requests() {
				if len(requestPoints(req, "up")) > 0 {
					return req, true
				}
			}
			return otlptest.Request{}, false
		}
		h.advance(func() bool { _, ok := withExtra(); return ok })
		req, _ := withExtra()

		var scopes []string
		var names []string
		for _, rm := range req.Metrics.GetResourceMetrics() {
			for _, sm := range rm.GetScopeMetrics() {
				if sm.GetScope().GetName() != export.ScopeName {
					continue
				}
				scopes = append(scopes, sm.GetScope().GetVersion())
				for _, m := range sm.GetMetrics() {
					names = append(names, m.GetName())
				}
			}
		}
		Expect(scopes).To(Equal([]string{version.Version}))
		Expect(names).To(ContainElements("up", "pgotlp_config_info"))
	})
})

var _ = Describe("Options.Extra", func() {
	It("gets no round before the first facts round, then the outcome of the last one", func() {
		release := make(chan struct{})
		h := run(func(url string) *memConfig { return newMemConfig(httpSettings(url), httpFiles()) },
			func(ctx context.Context, round int) (planner.Facts, error) {
				switch round {
				case 0:
					select {
					case <-release:
					case <-ctx.Done():
						return planner.Facts{}, ctx.Err()
					}
					return memPrimary, nil
				default:
					return unreachable(ctx, round)
				}
			})
		h.advance(func() bool { return len(h.requests()) >= 2 })
		Expect(points(h.srv, "up", time.Time{})).To(BeEmpty())

		close(release)
		h.advance(h.has("up", map[string]string{"instance": "mem"}, 1))
		h.advance(h.has("up", map[string]string{"instance": "mem"}, 0))
	})

	It("gets the facts, the error, the duration and the counts of the facts rounds", func() {
		var mu sync.Mutex // guards seen
		var seen []engine.Round
		files := httpFiles()
		files["/mem/queries.yaml"] = "{}\n" // no job, so no run asks for an early round
		h := runWith(func(url string) *memConfig { return newMemConfig(httpSettings(url), files) },
			func(ctx context.Context, round int) (planner.Facts, error) {
				if round == 0 {
					return memPrimary, nil
				}
				// The failed round takes 250ms of the fake clock.
				if c, ok := clock.Get().(interface{ Step(time.Duration) }); ok {
					c.Step(250 * time.Millisecond)
				}
				return unreachable(ctx, round)
			}, runOptions{extra: func(r engine.Round) []queries.Sample {
				mu.Lock()
				defer mu.Unlock()
				seen = append(seen, r)
				return nil
			}})
		last := func() engine.Round {
			mu.Lock()
			defer mu.Unlock()
			if len(seen) == 0 {
				return engine.Round{}
			}
			return seen[len(seen)-1]
		}
		h.advance(func() bool { return last().Rounds == 1 })
		ok := last()
		Expect(ok.Outcome).To(Equal(engine.RoundOK))
		Expect(ok.Err).NotTo(HaveOccurred())
		Expect(ok.Facts.Version).To(Equal(memPrimary.Version))
		Expect(ok.Facts.Databases).To(Equal(memPrimary.Databases))
		Expect(ok.Failures).To(BeZero())

		// One step starts round 1, and no other step lands until it has ended and logged its failure.
		Expect(h.timersArmed()).To(Equal([]time.Duration{0, 30 * time.Second}))
		h.clk.Step(30 * time.Second)
		Eventually(func() int { return h.logged(`msg="gather facts"`) }).Should(Equal(1))
		h.advance(func() bool { return last().Rounds == 2 })
		failed := last()
		Expect(failed.Outcome).To(Equal(engine.RoundFailed))
		Expect(failed.Err).To(MatchError(fs.ErrNotExist))
		Expect(failed.Facts.Databases).To(BeEmpty())
		Expect(failed.Failures).To(BeEquivalentTo(1))
		Expect(failed.Duration).To(Equal(250 * time.Millisecond))
	})

	It("counts a round that panics after a good gather as failed", func() {
		h := run(func(url string) *memConfig { return newMemConfig(httpSettings(url), httpFiles()) },
			func(ctx context.Context, round int) (planner.Facts, error) {
				if round == 0 {
					// logChecks panics on the error text, after the gather succeeded.
					return planner.Facts{Version: memPrimary.Version, Databases: memPrimary.Databases, ChecksErr: panickyError{}}, nil
				}
				<-ctx.Done()
				return planner.Facts{}, ctx.Err()
			})
		h.advance(func() bool { return h.logged("recovered from a panic") >= 1 })
		h.advance(h.has("up", map[string]string{"instance": "mem"}, 0))
	})

	It("keeps exporting and stops while Extra blocks", func() {
		release := make(chan struct{})
		h := runWith(func(url string) *memConfig { return newMemConfig(httpSettings(url), httpFiles()) }, primary,
			runOptions{extra: func(engine.Round) []queries.Sample { <-release; return nil }})
		DeferCleanup(func() {
			close(release)
			// The released call ends in safe.Call, whose record of the site the next spec must not see change.
			Eventually(func() string {
				buf := make([]byte, 1<<20)
				return string(buf[:runtime.Stack(buf, true)])
			}).ShouldNot(ContainSubstring("producer.(*Snapshot).extraSamples.func"))
		})
		// Tick by tick, so no export fails on a deadline that steps of the clock cut short.
		for len(h.requests()) < 2 {
			h.exportTick()
		}
		Expect(h.logged("extra samples skipped")).To(Equal(1))
		Expect(h.logged("export metrics")).To(Equal(0), "every tick exports the other samples")

		start := time.Now()
		h.stopEngine()
		Expect(time.Since(start)).To(BeNumerically("<", 7*time.Second))
	})

	It("keeps running and logs once when Extra panics", func() {
		h := runWith(func(url string) *memConfig { return newMemConfig(httpSettings(url), httpFiles()) }, primary,
			runOptions{extra: func(engine.Round) []queries.Sample { panic("extra broke") }})
		h.advance(func() bool { return len(h.requests()) >= 3 })
		Expect(h.loggedAll("recovered from a panic", "extra broke")).To(Equal(1))
		Expect(metricNames(h.srv)).To(ContainElement("pgotlp_config_info"))

		n := h.cfg.settingsCalls()
		h.reload()
		Expect(h.cfg.settingsCalls()).To(BeNumerically(">", n))
	})
})

var _ = DescribeTable("Databases whose names are not valid UTF-8",
	func(lists [][]string, warnings, recoveries int) {
		h := run(func(url string) *memConfig { return newMemConfig(httpSettings(url), httpFiles()) },
			func(_ context.Context, round int) (planner.Facts, error) {
				f := memPrimary
				f.SkippedDatabases = lists[min(round, len(lists)-1)]
				return f, nil
			})
		h.advance(func() bool { return len(h.roundTimes()) >= len(lists)+3 })
		Expect(h.logged("databases not monitored, their names are not valid UTF-8")).To(Equal(warnings))
		Expect(h.logged("all databases are monitored again")).To(Equal(recoveries))
	},
	Entry("the same list three times, then none: one warning, one recovery",
		[][]string{{`"a"`}, {`"a"`}, {`"a"`}, nil}, 1, 1),
	Entry("a different list warns again", [][]string{{`"a"`}, {`"b"`}}, 2, 0),
	Entry("a list, none, the list again: two warnings, one recovery", [][]string{{`"a"`}, nil, {`"a"`}}, 2, 1),
	Entry("never a list: nothing logged", [][]string{nil}, 0, 0),
)

var _ = Describe("The databases not monitored warning", func() {
	It("names the databases", func() {
		h := run(func(url string) *memConfig { return newMemConfig(httpSettings(url), httpFiles()) },
			func(context.Context, int) (planner.Facts, error) {
				f := memPrimary
				f.SkippedDatabases = []string{`"bad\xffname"`}
				return f, nil
			})
		h.advance(func() bool { return h.logged("databases not monitored") >= 1 })
		Expect(h.loggedAll("databases not monitored", `databases="[\"bad\\xffname\"]"`)).To(Equal(1))
	})
})

// gaps returns the time between consecutive entries of times.
func gaps(times []time.Time) []time.Duration {
	out := make([]time.Duration, 0, len(times))
	for i := 1; i < len(times); i++ {
		out = append(out, times[i].Sub(times[i-1]))
	}
	return out
}

var _ = Describe("Facts rounds", func() {
	It("back off 1s, 2s, 4s ... capped at the planning cycle whatever the early rounds, and start over on a new pool", func() {
		// The first round plans the queries; after it PostgreSQL is gone, and every run that fails asks for an
		// early round. The planning cycle is 30 s, the queries run every second.
		h := run(func(url string) *memConfig {
			return newMemConfig(strings.Replace(httpSettings(url), "defaultInterval: 30s\n", "defaultInterval: 1s\n", 1), httpFiles())
		}, func(ctx context.Context, round int) (planner.Facts, error) {
			if round == 0 {
				return memPrimary, nil
			}
			return unreachable(ctx, round)
		})
		h.advanceBy(time.Second, func() bool { return len(h.timersArmed()) >= 8 })
		Expect(h.timersArmed()[:8]).To(Equal([]time.Duration{
			0, 30 * time.Second, time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second, 30 * time.Second,
		}))
		Expect(len(h.roundTimes())).To(BeNumerically(">", len(h.timersArmed())), "runs asked for early rounds in between")

		before := len(h.timersArmed())
		h.cfg.set(func() { h.cfg.doc = strings.Replace(h.cfg.doc, "port: 1\n", "port: 2\n", 1) })
		h.change()
		Eventually(func() int { return h.logged(`msg="configuration applied"`) }).Should(Equal(2))
		h.advanceBy(time.Second, func() bool { return len(h.timersArmed()) >= before+3 })
		Expect(h.timersArmed()[before : before+3]).To(Equal([]time.Duration{0, time.Second, 2 * time.Second}))
	})

	It("leave the failure log of a query named facts alone", func() {
		files := httpFiles()
		files["/mem/queries.yaml"] = "facts:\n  query: SELECT 1 AS n\n  metrics:\n    - n: {usage: GAUGE}\n"
		h := run(func(url string) *memConfig { return newMemConfig(fastSettings(url), files) }, primary)
		h.advanceBy(time.Second, func() bool { return len(h.roundTimes()) >= 5 })
		Expect(h.loggedAll(`msg="query failed"`, `query=facts`)).To(Equal(1))
		Expect(h.loggedAll(`msg="query recovered"`, `query=facts`)).To(BeZero())
	})

	It("keep earlyFactsGap after a round when runs that lose their connection ask for one", func() {
		// The planning cycle is 30 s, the queries run every second.
		h := run(func(url string) *memConfig {
			return newMemConfig(strings.Replace(httpSettings(url), "defaultInterval: 30s\n", "defaultInterval: 1s\n", 1), manyFiles())
		}, primary)
		h.advance(func() bool { return len(h.roundTimes()) >= 5 })
		rounds := h.roundTimes()
		Expect(rounds[len(rounds)-1].Sub(rounds[0])).To(BeNumerically("<", 30*time.Second), "rounds came early, not on the timer")
		for _, gap := range gaps(rounds) {
			Expect(gap).To(BeNumerically(">=", time.Second))
		}
	})

	It("keeps earlyFactsGap between the end of one round and the start of the next while each connect hangs for 5s", func() {
		var mu sync.Mutex
		var starts, ends []time.Time
		var h *harness
		h = run(func(url string) *memConfig { return newMemConfig(httpSettings(url), httpFiles()) },
			func(_ context.Context, round int) (planner.Facts, error) {
				if round == 0 {
					return memPrimary, nil
				}
				mu.Lock()
				starts = append(starts, h.clk.Now())
				mu.Unlock()
				h.clk.Step(5 * time.Second)
				mu.Lock()
				ends = append(ends, h.clk.Now())
				mu.Unlock()
				return planner.Facts{}, fmt.Errorf("acquire a connection: %w", context.DeadlineExceeded)
			})
		begin := h.clk.Now()
		h.advanceBy(time.Second, func() bool {
			mu.Lock()
			defer mu.Unlock()
			return h.clk.Now().Sub(begin) >= 60*time.Second && len(ends) >= 3
		})

		mu.Lock()
		defer mu.Unlock()
		for i := 1; i < len(ends) && i < len(starts); i++ {
			Expect(starts[i].Sub(ends[i-1])).To(BeNumerically(">=", time.Second))
		}
	})

	It("leaves the round Extra sees as it is when a round fails because the engine stops", func(ctx SpecContext) {
		Expect(engine.FactsRoundOnStop(ctx)).To(Equal(engine.RoundOK))
	})

	It("keeps the failure count when a round panics while the engine stops", func(ctx SpecContext) {
		Expect(engine.FactsFailuresAfterPanicOnStop(ctx)).To(Equal(3))
	})

	It("stop writing a job's self-metrics once it leaves the plan", func() {
		var dropApp atomic.Bool
		h := run(func(url string) *memConfig { return newMemConfig(fastSettings(url), manyFiles()) },
			func(context.Context, int) (planner.Facts, error) {
				if dropApp.Load() {
					return planner.Facts{Version: memPrimary.Version, Databases: []string{"postgres"}}, nil
				}
				return memPrimary, nil
			})
		onApp := func(req otlptest.Request) bool {
			for _, p := range requestPoints(req, "pgotlp_query_runs_total") {
				if p.attrs["database"] == "app" {
					return true
				}
			}
			return false
		}
		h.advance(func() bool { reqs := h.requests(); return len(reqs) > 0 && onApp(reqs[len(reqs)-1]) })

		dropApp.Store(true)
		h.advance(func() bool { return h.logged(`msg="plan updated"`) >= 2 })
		h.advance(func() bool { reqs := h.requests(); return len(reqs) > 0 && !onApp(reqs[len(reqs)-1]) })
		since := len(h.requests())
		h.advance(func() bool { return len(h.requests()) >= since+5 })
		for _, req := range h.requests()[since:] {
			Expect(onApp(req)).To(BeFalse())
		}
	})
})

var _ = Describe("A run caught in a pool swap", func() {
	It("keeps its job's snapshot entry, counts skipped and logs nothing", func(ctx SpecContext) {
		var lines []string
		logger := logtest.Func(func(args string) { lines = append(lines, args) })
		res := executor.Result{
			Job:     planner.Job{Query: "backends", Database: "app", Fingerprint: "f"},
			Outcome: selfmetrics.OutcomeSkipped,
			Err:     fmt.Errorf("acquire connection to app: %w", pg.ErrPoolClosed),
		}

		kept, runs, err := engine.RecordResult(logctx.Into(ctx, logger), res)
		Expect(err).NotTo(HaveOccurred())
		Expect(kept).To(BeTrue())
		Expect(runs).To(Equal(int64(1)))
		Expect(lines).To(BeEmpty())
	})
})

var _ = Describe("A run that cannot get a connection", func() {
	It("is logged once when it starts and once when it recovers", func(ctx SpecContext) {
		var lines []string
		logger := logtest.Func(func(args string) { lines = append(lines, args) })
		job := planner.Job{Query: "backends", Database: "app", Fingerprint: "f", Interval: 30 * time.Second}
		noSlot := executor.Result{
			Job: job, Outcome: selfmetrics.OutcomeSkipped,
			Err: fmt.Errorf("query backends on database app could not get a connection within its interval 30s: %w", pg.ErrNoSlot),
		}
		ok := executor.Result{Job: job, Outcome: selfmetrics.OutcomeOK}

		Expect(engine.RecordAll(logctx.Into(ctx, logger), noSlot, noSlot, noSlot, ok)).To(Succeed())
		Expect(lines).To(HaveLen(2), "%v", lines)
		Expect(lines[0]).To(And(ContainSubstring("could not get a connection within its interval 30s"), ContainSubstring(`outcome=skipped`)))
		Expect(lines[1]).To(ContainSubstring("query recovered"))
	})
})

var _ = Describe("A run without a slot", func() {
	It("stops exporting the query's series until the next ok run", func(ctx SpecContext) {
		res := executor.Result{
			Job: planner.Job{Query: "backends", Database: "app", Fingerprint: "f"}, Outcome: selfmetrics.OutcomeSkipped,
			Err: fmt.Errorf("query backends on database app could not get a connection within its interval 30s: %w", pg.ErrNoSlot),
		}
		exported, start, t0, err := engine.RecordFailureBetweenSuccesses(ctx, res)
		Expect(err).NotTo(HaveOccurred())
		Expect(exported).To(BeFalse())
		Expect(start).To(Equal(t0))
	})
})

var _ = DescribeTable("A failed run",
	func(ctx SpecContext, outcome selfmetrics.Outcome) {
		res := executor.Result{Job: planner.Job{Query: "backends", Database: "app", Fingerprint: "f"}, Outcome: outcome, WouldBe: 5}
		exported, start, t0, err := engine.RecordFailureBetweenSuccesses(ctx, res)
		Expect(err).NotTo(HaveOccurred())
		Expect(exported).To(BeFalse(), "the series stop exporting")
		Expect(start).To(Equal(t0), "the next run keeps the counter's start time")
	},
	Entry("on a timeout", selfmetrics.OutcomeTimeout),
	Entry("when denied", selfmetrics.OutcomeDenied),
	Entry("over the series cap", selfmetrics.OutcomeCapped),
)

var _ = Describe("A stored result", func() {
	stored := func(ctx context.Context, interval, took time.Duration) (*engine.StoredResult, *clocktest.Fake) {
		GinkgoHelper()
		clk := clocktest.New(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC))
		DeferCleanup(clock.Set(clk))
		job := planner.Job{Query: "backends", Database: "app", Fingerprint: "f", Interval: interval}
		res, err := engine.RecordOK(ctx, job, settings.Limits{QueryTimeout: 10 * time.Second}, took)
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(res.Close)
		return res, clk
	}

	DescribeTable("expires three intervals, one run deadline and 10 s after the end of its run",
		func(ctx SpecContext, interval, took, last, rest time.Duration) {
			res, clk := stored(ctx, interval, took)
			clk.Step(last)
			Expect(res.Exported()).To(BeTrue())
			clk.Step(rest)
			Expect(res.Exported()).To(BeFalse())
		},
		Entry("with the default interval", 30*time.Second, 5*time.Second, 112*time.Second-time.Millisecond, time.Millisecond),
		Entry("with an interval shorter than its run", time.Second, 10*time.Second, 24*time.Second, time.Second),
	)

	It("stays with the longest interval cache_seconds gives", func(ctx SpecContext) {
		res, clk := stored(ctx, math.MaxInt64, time.Second)
		clk.Step(365 * 24 * time.Hour)
		Expect(res.Exported()).To(BeTrue())
	})

	It("leaves pgotlp_series at the next facts round: the series of an expired result", func(ctx SpecContext) {
		series := func(res *engine.StoredResult) int64 {
			GinkgoHelper()
			rm, err := res.Collect(ctx)
			Expect(err).NotTo(HaveOccurred())
			for _, sm := range rm.ScopeMetrics {
				for _, m := range sm.Metrics {
					if g, ok := m.Data.(metricdata.Gauge[float64]); ok && m.Name == "pgotlp_series" {
						return int64(g.DataPoints[0].Value)
					}
				}
			}
			return -1
		}
		res, clk := stored(ctx, time.Second, time.Second)
		Expect(series(res)).To(Equal(int64(1)))
		clk.Step(25 * time.Second)
		res.FactsRound()
		Expect(series(res)).To(BeZero())
	})
})

var _ = Describe("Run bookkeeping", func() {
	It("logs a bookkeeping panic with its stack and keeps running the job", func(ctx SpecContext) {
		var (
			mu    sync.Mutex // guards lines
			lines []string
		)
		logger := logtest.Func(func(args string) {
			mu.Lock()
			defer mu.Unlock()
			lines = append(lines, args)
		})
		job := planner.Job{Query: "backends", Database: "app", Fingerprint: "f", Def: &queries.Definition{}}

		errorRuns, kept, err := engine.RunWithBrokenBookkeeping(logctx.Into(ctx, logger), job, 3)
		Expect(err).NotTo(HaveOccurred())
		Expect(errorRuns).To(BeZero())
		Expect(kept).To(BeTrue())
		mu.Lock()
		defer mu.Unlock()
		var panics []string
		for _, l := range lines {
			if strings.Contains(l, "recovered from a panic") {
				panics = append(panics, l)
			}
		}
		Expect(panics).To(HaveLen(1), "the same panic of a run is logged once")
		Expect(panics[0]).To(And(ContainSubstring("run of backends on app"), ContainSubstring(`stack=`), ContainSubstring("panic:")))
	})
})

var _ = DescribeTable("The wait before the next facts round",
	func(failures int, want time.Duration) {
		Expect(engine.FactsWait(failures, 30*time.Second)).To(Equal(want))
	},
	Entry("after a success, the planning cycle", 0, 30*time.Second),
	Entry("after one failure", 1, time.Second),
	Entry("after two", 2, 2*time.Second),
	Entry("after three", 3, 4*time.Second),
	Entry("after five", 5, 16*time.Second),
	Entry("after six, capped at the planning cycle", 6, 30*time.Second),
	Entry("after very many", 1000, 30*time.Second),
)

// manyFiles is httpFiles with eight jobs on memPrimary: alpha and beta, wide on every database, and four more.
func manyFiles() map[string]string {
	files := httpFiles()
	q := alphaBeta + "wide:\n  query: SELECT 1 AS value\n  target_databases: ['*']\n  metrics:\n    - value: {usage: GAUGE}\n"
	for _, k := range []string{"c", "d", "e", "f"} {
		q += k + ":\n  query: SELECT 1 AS value\n  metrics:\n    - value: {usage: GAUGE}\n"
	}
	files["/mem/queries.yaml"] = q
	return files
}

// pgFacts is a PostgreSQL 18.0.7 primary with 16 MiB WAL segments.
var pgFacts = planner.Facts{Version: *semver.MustParse("18.0.7"), Databases: memPrimary.Databases, WALSegmentSize: 16777216}

// series is one exported series: a metric name and its exact attributes.
type series struct {
	name  string
	attrs map[string]string
}

func (s series) String() string { return fmt.Sprintf("%s%v", s.name, s.attrs) }

// valueIn returns the value of s in req.
func valueIn(req otlptest.Request, s series) (float64, bool) {
	for _, p := range requestPoints(req, s.name) {
		if maps.Equal(p.attrs, s.attrs) {
			return p.value, true
		}
	}
	return 0, false
}

var _ = Describe("A superuser session role", func() {
	// fromSQL are the series the database gives: the superuser refusal exports none of them.
	fromSQL := func(name string) bool {
		return strings.HasPrefix(name, "pgotlp_query_") || strings.HasPrefix(name, "alpha_") || strings.HasPrefix(name, "beta_")
	}
	// refusedIn checks that req has no series from the database and only the superuser check.
	refusedIn := func(req otlptest.Request) {
		GinkgoHelper()
		var names []string
		for _, rm := range req.Metrics.GetResourceMetrics() {
			for _, sm := range rm.GetScopeMetrics() {
				for _, m := range sm.GetMetrics() {
					names = append(names, m.GetName())
				}
			}
		}
		for _, name := range names {
			Expect(fromSQL(name)).To(BeFalse(), "%s exported to a superuser session", name)
		}
		for _, p := range requestPoints(req, "pgotlp_check") {
			Expect(p.attrs["check"]).To(Equal("superuser"))
		}
	}

	var (
		h        *harness
		super    atomic.Bool
		override factsFunc // when set, answers the facts rounds in place of super
	)

	BeforeEach(func() { override = nil })

	// start runs the engine on a role that is a superuser or not.
	start := func(superuser bool) {
		GinkgoHelper()
		super.Store(superuser)
		h = runWith(func(url string) *memConfig {
			return newMemConfig(httpSettings(url), httpFiles())
		}, func(ctx context.Context, round int) (planner.Facts, error) {
			if override != nil {
				return override(ctx, round)
			}
			if super.Load() {
				return planner.Facts{Checks: map[string]bool{"superuser": true}},
					fmt.Errorf("gather facts: %w", planner.ErrSuperuser)
			}
			f := pgFacts
			f.Checks = map[string]bool{"superuser": false}
			return f, nil
		}, runOptions{})
	}

	It("runs no query, exports the check and the Extra samples, waits a planning cycle and logs the start and the end", func() {
		start(true)
		h.advanceBy(time.Second, func() bool { return len(h.roundTimes()) >= 4 })
		// The waits the engine chose, which steps of the clock during a round do not stretch.
		Expect(h.timersArmed()[:4]).To(Equal([]time.Duration{0, 30 * time.Second, 30 * time.Second, 30 * time.Second}))
		h.advance(h.has("pgotlp_check", map[string]string{"check": "superuser"}, 1))
		reqs := h.requests()
		for _, req := range reqs {
			refusedIn(req)
		}
		latest := reqs[len(reqs)-1]
		Expect(requestPoints(latest, "up")).NotTo(BeEmpty())
		Expect(h.logged(`msg="plan updated" jobs=0`)).To(Equal(1))
		Expect(h.loggedAll(`msg="query failed"`, `query=facts`, `outcome=denied`,
			"the session role is a superuser: monitor; no query runs until the role is not a superuser")).To(Equal(1))
		Expect(h.loggedAll(`msg="query recovered"`, `query=facts`)).To(BeZero())

		By("the role losing the attribute")
		super.Store(false)
		h.advanceBy(time.Second, h.has("up", map[string]string{"instance": "mem"}, 1))
		h.advance(h.has("pgotlp_check", map[string]string{"check": "superuser"}, 0))
		Expect(h.loggedAll(`msg="query recovered"`, `query=facts`)).To(Equal(1))
		Expect(h.loggedAll(`msg="plan updated"`, `jobs=2`)).To(Equal(1))
		h.advance(func() bool {
			_, ok := h.lastValue("pgotlp_query_runs_total", map[string]string{"query": "alpha"})
			return ok
		})
	})

	It("empties the plan of a session that turns superuser and plans it again after", func() {
		start(false)
		h.advance(h.has("pgotlp_query_runs_total", map[string]string{"query": "alpha"}, 1))
		Expect(h.loggedAll(`msg="plan updated"`, `jobs=2`)).To(Equal(1))

		super.Store(true)
		h.advanceBy(time.Second, func() bool { return h.loggedAll(`msg="query failed"`, `query=facts`) >= 1 })
		Expect(h.logged(`msg="plan updated" jobs=0`)).To(Equal(1))
		h.advance(func() bool {
			reqs := h.requests()
			return len(reqs) > 0 && len(requestPoints(reqs[len(reqs)-1], "pgotlp_query_runs_total")) == 0
		})
		since := len(h.requests())
		h.advance(func() bool { return len(h.requests()) >= since+3 })
		for _, req := range h.requests()[since:] {
			refusedIn(req)
		}

		super.Store(false)
		h.advanceBy(time.Second, h.has("up", map[string]string{"instance": "mem"}, 1))
		h.advance(func() bool { return h.loggedAll(`msg="plan updated"`, `jobs=2`) == 2 })
	})

	It("reports up 0 and keeps the superuser check when a round fails for another reason, and does not publish again on the next refusal", func() {
		override = func(ctx context.Context, round int) (planner.Facts, error) {
			if round >= 1 && round <= 3 {
				return unreachable(ctx, round)
			}
			return planner.Facts{Checks: map[string]bool{"superuser": true}}, fmt.Errorf("gather facts: %w", planner.ErrSuperuser)
		}
		start(true)
		up := map[string]string{"instance": "mem"}
		h.advanceBy(time.Second, func() bool { return len(h.roundTimes()) >= 2 })
		h.advance(h.has("up", up, 0))
		h.advance(h.has("pgotlp_check", map[string]string{"check": "superuser"}, 1))
		_, ok := h.lastValue("pgotlp_check", map[string]string{"check": "pg_monitor"})
		Expect(ok).To(BeFalse())

		h.advanceBy(time.Second, func() bool { return len(h.roundTimes()) >= 5 })
		h.advance(func() bool {
			reqs := h.requests()
			up, ok := valueIn(reqs[len(reqs)-1], series{"up", map[string]string{"instance": "mem"}})
			return ok && up == 0
		})
		Expect(h.logged(`msg="plan updated" jobs=0`)).To(Equal(1))
		Expect(h.loggedAll(`msg="query failed"`, `query=facts`)).To(Equal(1))
		reqs := h.requests()
		got, ok := valueIn(reqs[len(reqs)-1], series{"pgotlp_check", map[string]string{"check": "superuser"}})
		Expect(ok).To(BeTrue())
		Expect(got).To(Equal(1.0))
	})

	It("drops the early facts request of a second run that found the role when the refusal starts", func(ctx SpecContext) {
		pending, timerArmed, err := engine.EarlyFactsAfterRefusal(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(pending).To(BeZero(), "no second facts round follows the refusal")
		Expect(timerArmed).To(BeTrue(), "the planned facts round still comes, so NOSUPERUSER resumes")
	})

	It("runs no query that was dispatched before the refusal", func(ctx SpecContext) {
		connections, err := engine.RunJobWhileRefused(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(connections).To(BeZero())
	})
})

// eventMetrics are the self-metrics of the event queries and their export.
var eventMetrics = []string{
	"pgotlp_event_runs_total",
	"pgotlp_event_last_success_timestamp_seconds",
	"pgotlp_event_records_total",
	"pgotlp_event_records_dropped_total",
	"pgotlp_event_queue_bytes",
	"pgotlp_event_overlap_unkept_total",
	"otel.sdk.exporter.log.exported",
	"pgotlp_last_event_export_success_timestamp_seconds",
}

// eventQueries is an event queries file holding keys, each run every second.
func eventQueries(keys ...string) string {
	entries := make([]string, 0, len(keys))
	for _, k := range keys {
		entries = append(entries, fmt.Sprintf(
			`%q:{"query":"SELECT $1::timestamptz AS ts WHERE $2::timestamptz IS NOT NULL","timestampColumn":"ts","interval":"1s","tolerance":"1s"}`, k))
	}
	return "{" + strings.Join(entries, ",") + "}"
}

// eventsSettings is fastSettings with the event queries of /mem/events.yaml, exported every second.
func eventsSettings(endpoint string) string {
	return fastSettings(endpoint) + fmt.Sprintf(`events:
  endpoint: %s/v1/logs
  exportInterval: 1s
  sources: [/mem/events.yaml]
`, endpoint)
}

// eventPointsOf returns the points of the pgotlp_event_* metrics in req whose query attribute is query.
func eventPointsOf(req otlptest.Request, query string) []point {
	var out []point
	for _, name := range eventMetrics {
		for _, p := range requestPoints(req, name) {
			if p.attrs["query"] == query {
				out = append(out, p)
			}
		}
	}
	return out
}

// metricRequests returns the metrics requests among reqs.
func metricRequests(reqs []otlptest.Request) []otlptest.Request {
	var out []otlptest.Request
	for _, r := range reqs {
		if r.Metrics != nil {
			out = append(out, r)
		}
	}
	return out
}

var _ = Describe("Event query self-metrics", func() {
	It("event exporter series stop when events are removed", func(ctx SpecContext) {
		exporterMetrics := []string{
			"pgotlp_event_queue_bytes",
			"otel.sdk.exporter.log.exported",
			"pgotlp_last_event_export_success_timestamp_seconds",
		}
		before, after, err := engine.EventExporterMetricsAfterRemoval(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(before).To(ContainElements(exporterMetrics))
		for _, name := range exporterMetrics {
			Expect(after).NotTo(ContainElement(name))
		}
	})

	It("a run that loaded the removed events export queues nothing", func(ctx SpecContext) {
		queued, after, err := engine.EventQueueMetricsAfterRemoval(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(queued).To(BeFalse())
		Expect(after).NotTo(ContainElement("pgotlp_event_queue_bytes"))
	})

	It("event series stop", func() {
		h := run(func(url string) *memConfig {
			files := httpFiles()
			files["/mem/events.yaml"] = eventQueries("kept", "gone")
			return newMemConfig(eventsSettings(url), files)
		}, primary)
		lastHas := func(query string) bool {
			reqs := metricRequests(h.requests())
			return len(reqs) > 0 && len(eventPointsOf(reqs[len(reqs)-1], query)) > 0
		}
		h.advance(func() bool { return lastHas("gone") && lastHas("kept") })

		h.cfg.set(func() { h.cfg.files["/mem/events.yaml"] = eventQueries("kept") })
		h.reload()
		// One loop sends in order, so every request after one without "gone" was collected after the replan.
		h.advance(func() bool {
			reqs := metricRequests(h.requests())
			return len(reqs) > 0 && len(eventPointsOf(reqs[len(reqs)-1], "gone")) == 0
		})
		since := len(metricRequests(h.requests()))
		h.advance(func() bool { return len(metricRequests(h.requests())) > since })

		next := metricRequests(h.requests())[since]
		Expect(eventPointsOf(next, "gone")).To(BeEmpty())
		Expect(eventPointsOf(next, "kept")).NotTo(BeEmpty())
	})

	It("no events", func() {
		count, restore := engine.CountEventBuilds()
		DeferCleanup(restore)
		h := run(func(url string) *memConfig { return newMemConfig(fastSettings(url), httpFiles()) }, primary)
		// Tick by tick, so no export fails on a deadline that steps of the clock cut short.
		for i := 0; len(h.requests()) < 3 || !slices.Contains(metricNames(h.srv), "pgotlp_query_runs_total") ||
			!slices.Contains(metricNames(h.srv), "pgotlp_query_last_duration_seconds"); i++ {
			Expect(i).To(BeNumerically("<", 30), "no job run exported")
			h.exportTick()
		}

		exporters, pipelines, loops := count()
		Expect([]int{exporters, pipelines, loops}).To(Equal([]int{0, 0, 0}))
		Expect(metricNames(h.srv)).To(ContainElements("pgotlp_exports_total", "pgotlp_query_runs_total"))
		for _, name := range eventMetrics {
			Expect(metricNames(h.srv)).NotTo(ContainElement(name))
		}
		for _, req := range h.requests() {
			Expect(req.Logs).To(BeNil())
		}
		got := exportShape(metricRequests(h.requests()))
		Expect(string(got)).To(Equal(string(testfixture.Golden(GinkgoTB(), "testdata", "no-events.golden.txt", got))))
	})
})

// exportShape returns one line per resource attribute key set, scope, and metric with its type and the
// attribute keys of one of its points in reqs, sorted and without duplicates.
func exportShape(reqs []otlptest.Request) []byte {
	keys := func(kvs []*commonpb.KeyValue) string {
		out := make([]string, 0, len(kvs))
		for _, kv := range kvs {
			out = append(out, kv.GetKey())
		}
		slices.Sort(out)
		return "{" + strings.Join(out, ",") + "}"
	}
	seen := map[string]bool{}
	for _, req := range reqs {
		for _, rm := range req.Metrics.GetResourceMetrics() {
			seen["resource "+keys(rm.GetResource().GetAttributes())] = true
			for _, sm := range rm.GetScopeMetrics() {
				seen["scope "+sm.GetScope().GetName()] = true
				for _, m := range sm.GetMetrics() {
					var kind string
					var attrs [][]*commonpb.KeyValue
					switch {
					case m.GetGauge() != nil:
						kind = "gauge"
						for _, dp := range m.GetGauge().GetDataPoints() {
							attrs = append(attrs, dp.GetAttributes())
						}
					case m.GetSum() != nil:
						kind = "sum"
						for _, dp := range m.GetSum().GetDataPoints() {
							attrs = append(attrs, dp.GetAttributes())
						}
					case m.GetHistogram() != nil:
						kind = "histogram"
						for _, dp := range m.GetHistogram().GetDataPoints() {
							attrs = append(attrs, dp.GetAttributes())
						}
					default:
						kind = "other"
					}
					for _, a := range attrs {
						seen[m.GetName()+" "+kind+" "+keys(a)] = true
					}
				}
			}
		}
	}
	return []byte(strings.Join(slices.Sorted(maps.Keys(seen)), "\n") + "\n")
}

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
	for _, req := range logRequests(srv.Requests()) {
		for _, rl := range req.Logs.GetResourceLogs() {
			for _, sl := range rl.GetScopeLogs() {
				for _, lr := range sl.GetLogRecords() {
					out = append(out, lr.GetBody().GetStringValue())
				}
			}
		}
	}
	return out
}

// sent reports whether srv received a log record with body.
func sent(srv *otlptest.Server, body string) func() bool {
	return func() bool { return slices.Contains(logBodies(srv), body) }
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
	It("server log reaches the collector", func() {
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

	It("logs reload rules", func() {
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

	It("logs reload directory", func() {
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

	It("logs removed", func() {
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

	It("log exporter series stop when logs are removed", func() {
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

	It("logs without PostgreSQL", func() {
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

	It("logs reload pattern keeps positions", func() {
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

	It("logs reload poll interval reads new files from 0", func() {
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

	It("logs removed and added again", func() {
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

	It("log record over maxQueuedBytes", func() {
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

	It("logs resource rebuilt", func() {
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
