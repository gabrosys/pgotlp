package scheduler_test

import (
	"cmp"
	"context"
	"maps"
	"math/rand/v2"
	"slices"
	"sync"
	"testing/synctest"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/gabrosys/pgotlp/events"
	"github.com/gabrosys/pgotlp/internal/bubble"
	"github.com/gabrosys/pgotlp/internal/clock"
	"github.com/gabrosys/pgotlp/internal/clock/clocktest"
	"github.com/gabrosys/pgotlp/internal/scheduler"
	"github.com/gabrosys/pgotlp/planner"
)

type runRecord struct {
	job  planner.Job
	at   time.Time
	slow bool // the run took the slow lane
}

type skipRecord struct {
	job    planner.Job
	missed int
}

type idleRecord struct {
	database string
	slow     bool
	at       time.Time
}

// harness wires a Scheduler and records every run, skip and idle call; it runs inside a bubble. A run holds a
// connection for as long as hook takes, unless noConnection reports that it has none.
type harness struct {
	s        *scheduler.Scheduler
	hook     func(ctx context.Context, job planner.Job)
	skipHook func()

	noConnection func(job planner.Job) bool

	mu    sync.Mutex // guards runs, skips and idles
	runs  []runRecord
	skips []skipRecord
	idles []idleRecord

	cancel context.CancelFunc
	done   chan struct{}
}

func newHarness() *harness {
	h := &harness{}
	h.s = scheduler.New(seeded(),
		func(ctx context.Context, job planner.Job, slow bool) (time.Duration, bool) {
			start := time.Now()
			h.mu.Lock()
			h.runs = append(h.runs, runRecord{job: job, at: start, slow: slow})
			h.mu.Unlock()
			if h.hook != nil {
				h.hook(ctx, job)
			}
			return time.Since(start), h.noConnection == nil || !h.noConnection(job)
		},
		func(job planner.Job, missed int) {
			h.mu.Lock()
			defer h.mu.Unlock()
			h.skips = append(h.skips, skipRecord{job: job, missed: missed})
			if h.skipHook != nil {
				h.skipHook()
			}
		},
		func(_ context.Context, database string, slow bool) {
			h.mu.Lock()
			defer h.mu.Unlock()
			h.idles = append(h.idles, idleRecord{database: database, slow: slow, at: time.Now()})
		})
	return h
}

// seeded returns the source every spec's Scheduler draws from.
func seeded() *rand.Rand {
	return rand.New(rand.NewPCG(1, 2)) //nolint:gosec // seeded for reproducible timing
}

func (h *harness) start() {
	var ctx context.Context
	ctx, h.cancel = context.WithCancel(context.Background())
	h.done = make(chan struct{})
	go func() {
		h.s.Run(ctx)
		close(h.done)
	}()
}

func (h *harness) stop() {
	if h.cancel != nil {
		h.cancel()
		Eventually(h.done).Should(BeClosed())
		h.cancel = nil
	}
}

// settle waits until every goroutine of the bubble is blocked.
func (*harness) settle() { synctest.Wait() }

// advance lets total pass and waits until every goroutine of the bubble is blocked.
func (*harness) advance(total time.Duration) {
	time.Sleep(total)
	synctest.Wait()
}

// stepUntilFired lets time pass by q until a run has started, and returns.
func (h *harness) stepUntilFired(q time.Duration, maxSteps int) {
	GinkgoHelper()
	before := h.runCount()
	for range maxSteps {
		h.advance(q)
		if h.runCount() > before {
			return
		}
	}
	Fail("no run started")
}

func (h *harness) runsOf(query string) []time.Time {
	h.mu.Lock()
	defer h.mu.Unlock()
	var out []time.Time
	for _, r := range h.runs {
		if r.job.Query == query {
			out = append(out, r.at)
		}
	}
	return out
}

func (h *harness) runCount() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.runs)
}

func (h *harness) skipList() []skipRecord {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.skips)
}

func (h *harness) idleList() []idleRecord {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.idles)
}

func later(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}

func closeOnce(ch chan struct{}) {
	select {
	case <-ch:
	default:
		close(ch)
	}
}

func job(db, query string, interval time.Duration) planner.Job {
	return planner.Job{Query: query, Database: db, Interval: interval, Fingerprint: "fp-" + query}
}

func plan(jobs ...planner.Job) planner.Plan { return planner.Plan{Jobs: jobs} }

var _ = Describe("Scheduler", func() {
	var h *harness
	var epoch time.Time

	// It runs body in a bubble with a new harness, stopped at the end, and epoch the bubble's start.
	It := func(text string, body func()) {
		bubble.It(text, func() {
			h = newHarness()
			epoch = time.Now()
			defer h.stop()
			body()
		})
	}
	// inBubble is It for the body of a table entry.
	inBubble := func(body func()) {
		bubble.Run(func() {
			h = newHarness()
			epoch = time.Now()
			defer h.stop()
			body()
		})
	}

	It("runs an event job and a metric job of one query key and database apart", func() {
		event := job("a", "q", 10*time.Second)
		event.Event = &events.Definition{}
		h.s.Update(plan(job("a", "q", 10*time.Second), event))
		h.start()
		h.settle()
		h.advance(11 * time.Second)

		h.mu.Lock()
		defer h.mu.Unlock()
		var metric, ev int
		for _, r := range h.runs {
			if r.job.Event != nil {
				ev++
			} else {
				metric++
			}
		}
		Expect(metric).To(Equal(1))
		Expect(ev).To(Equal(1))
	})

	Describe("idle callback", func() {
		// The interval is 200 ms and the jitter below 20 ms, so the next run is due 200 to 220 ms after a run was due.
		DescribeTable("is called right after a run unless the next one is due within 100 ms",
			func(runTime time.Duration, called bool) {
				inBubble(func() {
					h.hook = func(context.Context, planner.Job) { time.Sleep(runTime) }
					h.s.Update(plan(job("a", "q", 200*time.Millisecond)))
					h.start()
					h.advance(5 * time.Second)
					// Let a run in progress end: a run starts at least 80 ms after the one before it ended.
					h.advance(runTime)

					runs, idles := h.runsOf("q"), h.idleList()
					Expect(len(runs)).To(BeNumerically(">", 15))
					if !called {
						Expect(idles).To(BeEmpty())
						return
					}
					for i, idle := range idles {
						Expect(idle).To(Equal(idleRecord{database: "a", at: runs[i].Add(runTime)}), "run %d", i)
					}
					Expect(len(idles)).To(BeNumerically(">=", len(runs)-1))
				})
			},
			Entry("due in 200 to 220 ms", time.Duration(0), true),
			Entry("due in 101 to 121 ms", 99*time.Millisecond, true),
			Entry("due in 80 to 100 ms", 120*time.Millisecond, false),
		)

		It("is called for the database whose next run is far, and not for the other one", func() {
			h.s.Update(plan(job("far", "q", 10*time.Second), job("near", "q", 50*time.Millisecond)))
			h.start()
			h.advance(25 * time.Second)

			Expect(h.idleList()).NotTo(BeEmpty())
			for _, idle := range h.idleList() {
				Expect(idle.database).To(Equal("far"))
			}
		})

		It("is called once when the last job of a database leaves the plan, and when the scheduler stops", func() {
			h.s.Update(plan(job("a", "q", 50*time.Millisecond), job("b", "q", 50*time.Millisecond)))
			h.start()
			h.advance(time.Second)
			Expect(h.idleList()).To(BeEmpty())

			h.s.Update(plan(job("b", "q", 50*time.Millisecond)))
			h.settle()
			Expect(h.idleList()).To(Equal([]idleRecord{{database: "a", at: time.Now()}}))

			h.stop()
			Expect(h.idleList()).To(HaveLen(2))
			Expect(h.idleList()[1].database).To(Equal("b"))
		})

		It("is not called while no run has started", func() {
			h.s.Update(plan(job("a", "q", 10*time.Second)))
			h.start()
			h.s.Update(plan())
			h.settle()
			Expect(h.idleList()).To(BeEmpty())
		})
	})

	It("starts every job within its initial delay", func() {
		h.s.Update(plan(
			job("a", "q10", 10*time.Second),
			job("a", "q60", 60*time.Second),
			job("b", "q3", 3*time.Second),
		))
		h.start()
		h.settle()

		q := 100 * time.Millisecond
		h.advance(11 * time.Second)

		limits := map[string]time.Duration{"q10": 10 * time.Second, "q60": scheduler.MaxInitialDelay, "q3": 3 * time.Second}
		for query, limit := range limits {
			runs := h.runsOf(query)
			Expect(runs).NotTo(BeEmpty(), query)
			Expect(runs[0].Sub(epoch)).To(BeNumerically("<", limit+q), query)
		}
	})

	DescribeTable("runs a job at its due time, then every Interval plus at most min(Interval/10, 1s), never sooner",
		func(interval time.Duration) {
			inBubble(func() {
				h.s.Update(plan(job("a", "q", interval)))
				h.start()
				h.settle()

				q := interval / 100
				for range 10_000 {
					if len(h.runsOf("q")) >= 50 {
						break
					}
					h.advance(q)
				}
				runs := h.runsOf("q")
				Expect(runs).To(HaveLen(50))

				// Replays the scheduler's draws: one initial delay, then one jitter per run.
				rnd := seeded()
				due := epoch.Add(time.Duration(rnd.Int64N(int64(min(interval, scheduler.MaxInitialDelay)))))
				for i, at := range runs {
					Expect(at).To(BeTemporally(">=", due), "run %d", i)
					Expect(at).To(BeTemporally("<", due.Add(q)), "run %d", i)
					next := due.Add(interval + time.Duration(rnd.Int64N(int64(min(interval/10, scheduler.MaxJitter)))))
					due = later(next, at.Add(interval))
				}
			})
		},
		Entry("10s group", 10*time.Second),
		Entry("60s group", 60*time.Second),
		Entry("cache_seconds above the group interval", 90*time.Second),
		Entry("sub-10s interval", 2*time.Second),
	)

	It("draws the first due time from the seeded source in [0, min(interval, MaxInitialDelay))", func() {
		const first = 7693732693 * time.Nanosecond // seeded().Int64N(int64(10 * time.Second))
		h.s.Update(plan(job("a", "q", time.Minute)))
		h.start()
		h.settle()

		h.advance(first - 1)
		h.settle()
		Expect(h.runCount()).To(BeZero())

		h.advance(1)
		Eventually(h.runCount).Should(Equal(1))
		Expect(h.runsOf("q")[0]).To(Equal(epoch.Add(first)))
	})

	It("runs a 10s group and a 60s group each at its own interval", func() {
		h.s.Update(plan(job("a", "q10", 10*time.Second), job("a", "q60", 60*time.Second)))
		h.start()
		h.settle()

		q := 100 * time.Millisecond
		h.advance(600 * time.Second)

		for query, interval := range map[string]time.Duration{"q10": 10 * time.Second, "q60": 60 * time.Second} {
			runs := h.runsOf(query)
			for i := 1; i < len(runs); i++ {
				gap := runs[i].Sub(runs[i-1])
				Expect(gap).To(BeNumerically(">", interval-q), query)
				Expect(gap).To(BeNumerically("<", interval+min(interval/10, scheduler.MaxJitter)+q), query)
			}
		}
		Expect(len(h.runsOf("q10"))).To(BeNumerically("~", 57, 4))
		Expect(len(h.runsOf("q60"))).To(BeNumerically("~", 10, 1))
	})

	It("runs jobs of one database one at a time and jobs of two databases in parallel", func() {
		var mu sync.Mutex // guards inflight and peak
		inflight := map[string]int{}
		peak := map[string]int{}
		entered := make(chan planner.Job, 8)
		release := make(chan struct{})
		h.hook = func(_ context.Context, j planner.Job) {
			mu.Lock()
			inflight[j.Database]++
			peak[j.Database] = max(peak[j.Database], inflight[j.Database])
			mu.Unlock()
			entered <- j
			<-release
			mu.Lock()
			inflight[j.Database]--
			mu.Unlock()
		}
		defer closeOnce(release)

		h.s.Update(plan(
			job("a", "q1", 10*time.Second), job("a", "q2", 10*time.Second), job("b", "q3", 10*time.Second),
		))
		h.start()
		h.settle()
		h.advance(11 * time.Second)

		var first, second planner.Job
		Eventually(entered).Should(Receive(&first))
		Eventually(entered).Should(Receive(&second))
		Expect([]string{first.Database, second.Database}).To(ConsistOf("a", "b"))

		close(release)
		Eventually(entered).Should(Receive())
		Expect(h.runCount()).To(Equal(3))
		mu.Lock()
		defer mu.Unlock()
		Expect(peak).To(Equal(map[string]int{"a": 1, "b": 1}))
	})

	It("skips and reports runs that fall due while the job is still running", func() {
		var calls int
		gate := make(chan struct{})
		h.hook = func(_ context.Context, _ planner.Job) {
			calls++
			if calls == 1 {
				<-gate
			}
		}
		defer closeOnce(gate)

		h.s.Update(plan(job("a", "q", 10*time.Second)))
		h.start()
		h.settle()
		q := 100 * time.Millisecond
		h.stepUntilFired(q, 200)
		Eventually(h.runCount).Should(Equal(1))
		t0 := h.runsOf("q")[0]

		h.advance(35*time.Second - time.Since(t0))
		close(gate)
		Eventually(h.skipList).Should(HaveLen(1))
		Expect(h.skipList()[0].missed).To(Equal(3))
		Expect(h.skipList()[0].job.Query).To(Equal("q"))
		h.settle()
		Expect(h.runCount()).To(Equal(1))

		h.stepUntilFired(q, 200)
		Eventually(h.runCount).Should(Equal(2))
		second := h.runsOf("q")[1]
		Expect(second.Sub(t0)).To(BeNumerically(">=", 40*time.Second-q))
		Expect(second.Sub(t0)).To(BeNumerically("<", 41*time.Second+q))
		h.settle()
		Expect(h.skipList()).To(HaveLen(1))
	})

	It("keeps every worker running after a RunFunc panics", func() {
		h.hook = func(context.Context, planner.Job) { panic("run broke") }
		h.s.Update(plan(job("a", "qa", 10*time.Second), job("b", "qb", 10*time.Second)))
		h.start()
		h.settle()

		h.advance(32 * time.Second)

		Expect(h.runsOf("qa")).To(HaveLen(3))
		Expect(h.runsOf("qb")).To(HaveLen(3))
		Expect(h.s.WorkerCount()).To(Equal(2))
	})

	It("keeps the worker running after a SkipFunc panics", func() {
		var calls int
		h.hook = func(context.Context, planner.Job) {
			calls++
			if calls == 1 {
				time.Sleep(35 * time.Second)
			}
		}
		h.skipHook = func() { panic("skip broke") }
		h.s.Update(plan(job("a", "q", 10*time.Second)))
		h.start()
		h.settle()
		h.stepUntilFired(100*time.Millisecond, 200)
		h.advance(35 * time.Second)
		Expect(h.skipList()).To(HaveLen(1))

		h.advance(15 * time.Second)
		Expect(h.runCount()).To(BeNumerically(">=", 2))
	})

	It("keeps the next due time of an unchanged job across Update, and starts changed and new jobs fresh", func() {
		h.s.Update(plan(job("a", "q1", 60*time.Second), job("a", "q2", 60*time.Second)))
		h.start()
		h.settle()
		h.advance(11 * time.Second)
		Expect(h.runsOf("q1")).To(HaveLen(1))
		Expect(h.runsOf("q2")).To(HaveLen(1))

		h.s.Update(plan(job("a", "q1", 30*time.Second), job("a", "q2", 60*time.Second), job("a", "q3", 60*time.Second)))
		h.settle()
		h.advance(11 * time.Second)

		Expect(h.runsOf("q1")).To(HaveLen(2))
		Expect(h.runsOf("q3")).To(HaveLen(1))
		Expect(h.runsOf("q2")).To(HaveLen(1))
	})

	It("stops the worker of a database that leaves the plan", func() {
		h.s.Update(plan(job("a", "qa", 10*time.Second), job("b", "qb", 10*time.Second)))
		h.start()
		h.settle()
		h.advance(11 * time.Second)
		Expect(h.runsOf("qb")).To(HaveLen(1))
		aBefore := len(h.runsOf("qa"))

		h.s.Update(plan(job("a", "qa", 10*time.Second)))
		h.settle()
		h.advance(100 * time.Second)

		Expect(h.runsOf("qb")).To(HaveLen(1))
		Expect(len(h.runsOf("qa"))).To(BeNumerically(">", aBefore))
		Eventually(h.s.WorkerCount).Should(Equal(1))

		h.s.Update(plan(job("a", "qa", 10*time.Second), job("b", "qb", 10*time.Second)))
		Expect(h.s.WorkerCount()).To(Equal(2))
		h.settle()
		h.advance(scheduler.MaxInitialDelay + time.Second)
		Expect(h.runsOf("qb")).To(HaveLen(2))
	})

	It("runs the overdue jobs of a database in the order in which their following runs are due", func() {
		intervals := map[string]time.Duration{"q1": 60, "q2": 11, "q3": 45, "q4": 25, "q5": 90}
		var jobs []planner.Job
		// Update draws one initial delay per interval, in plan order, from the seeded source.
		rnd := seeded()
		following := map[string]time.Duration{}
		for _, query := range slices.Sorted(maps.Keys(intervals)) {
			interval := intervals[query] * time.Second
			jobs = append(jobs, job("a", query, interval))
			following[query] = time.Duration(rnd.Int64N(int64(scheduler.MaxInitialDelay))) + interval
		}

		gate := make(chan struct{})
		var once sync.Once
		h.hook = func(_ context.Context, _ planner.Job) { once.Do(func() { <-gate }) }
		defer func() { once.Do(func() {}); closeOnce(gate) }()

		h.s.Update(plan(jobs...))
		h.start()
		h.settle()
		h.advance(11 * time.Second)
		Expect(h.runCount()).To(Equal(1))
		close(gate)
		h.settle()

		h.mu.Lock()
		defer h.mu.Unlock()
		Expect(h.runs).To(HaveLen(len(jobs)))
		// The first run was the only one due when it started.
		delete(following, h.runs[0].job.Query)
		want := slices.SortedFunc(maps.Keys(following), func(a, b string) int { return cmp.Compare(following[a], following[b]) })
		var got []string
		for _, r := range h.runs[1:] {
			got = append(got, r.job.Query)
		}
		Expect(got).To(Equal(want))
	})

	It("drops a job removed while it runs, without a skip or another run", func() {
		entered := make(chan struct{})
		gate := make(chan struct{})
		h.hook = func(_ context.Context, _ planner.Job) {
			close(entered)
			<-gate
		}
		defer closeOnce(gate)

		h.s.Update(plan(job("a", "q", 10*time.Second)))
		h.start()
		h.settle()
		h.advance(11 * time.Second)
		Eventually(entered).Should(BeClosed())

		h.s.Update(plan())
		h.advance(35 * time.Second)
		close(gate)
		Eventually(h.s.WorkerCount).Should(Equal(0))
		h.advance(100 * time.Second)

		Expect(h.runsOf("q")).To(HaveLen(1))
		Expect(h.skipList()).To(BeEmpty())
	})

	It("starts a job changed while it runs fresh, without a skip", func() {
		var calls int
		gate := make(chan struct{})
		h.hook = func(_ context.Context, _ planner.Job) {
			calls++
			if calls == 1 {
				<-gate
			}
		}
		defer closeOnce(gate)

		h.s.Update(plan(job("a", "q", 10*time.Second)))
		h.start()
		h.settle()
		h.advance(11 * time.Second)
		Eventually(h.runCount).Should(Equal(1))

		h.s.Update(plan(job("a", "q", 20*time.Second)))
		h.advance(35 * time.Second)
		close(gate)
		Eventually(h.runCount).Should(Equal(2))
		h.settle()

		Expect(h.skipList()).To(BeEmpty())
	})

	It("keeps the interval between the start of a late run and the next one", func() {
		var calls int
		gate := make(chan struct{})
		h.hook = func(_ context.Context, _ planner.Job) {
			calls++
			if calls == 1 {
				<-gate
			}
		}
		defer closeOnce(gate)

		interval := 10 * time.Second
		h.s.Update(plan(job("a", "q1", interval), job("a", "q2", interval)))
		h.start()
		h.settle()
		h.advance(11 * time.Second)
		Eventually(h.runCount).Should(Equal(1))
		h.advance(5 * time.Second)
		close(gate)
		Eventually(h.runCount).Should(Equal(2))
		h.settle()

		h.mu.Lock()
		late := h.runs[1]
		h.mu.Unlock()
		Expect(late.at.Sub(epoch)).To(Equal(16 * time.Second))

		h.advance(30 * time.Second)
		runs := h.runsOf(late.job.Query)
		Expect(len(runs)).To(BeNumerically(">=", 2))
		Expect(runs[1].Sub(runs[0])).To(BeNumerically(">=", interval))
	})

	It("gives a job whose fingerprint alone changed a new due time, as a new job", func() {
		interval := 60 * time.Second
		h.s.Update(plan(job("a", "q", interval)))
		h.start()
		h.settle()
		h.advance(11 * time.Second)
		Expect(h.runsOf("q")).To(HaveLen(1))
		ran := h.runsOf("q")[0]

		changed := job("a", "q", interval)
		changed.Fingerprint = "another"
		h.s.Update(plan(changed))
		h.settle()
		h.advance(11 * time.Second)

		Expect(h.runsOf("q")).To(HaveLen(2))
		Expect(h.runsOf("q")[1].Sub(ran)).To(BeNumerically("<", interval))
	})

	It("counts each interval a 25 s run spans once", func() {
		interval := 10 * time.Second
		var calls int
		h.hook = func(_ context.Context, _ planner.Job) {
			if calls++; calls == 1 {
				time.Sleep(25 * time.Second)
			}
		}
		h.s.Update(plan(job("a", "q", interval)))
		h.start()
		h.settle()
		h.advance(35 * time.Second)

		Expect(h.skipList()).To(HaveLen(1))
		Expect(h.skipList()[0].missed).To(Equal(2))
	})

	It("starts no due job once the context has ended", func() {
		entered := make(chan struct{})
		release := make(chan struct{})
		h.hook = func(_ context.Context, j planner.Job) {
			if j.Query == "qa" {
				close(entered)
				<-release
			}
		}
		defer closeOnce(release)

		h.s.Update(plan(job("a", "qa", 10*time.Second)))
		h.start()
		h.settle()
		h.advance(11 * time.Second)
		Eventually(entered).Should(BeClosed())

		h.cancel()
		// A one-nanosecond interval draws a due time of now.
		h.s.Update(plan(job("a", "qa", 10*time.Second), job("b", "qb", time.Nanosecond)))
		close(release)
		Eventually(h.done).Should(BeClosed())
		h.cancel = nil

		Expect(h.runsOf("qb")).To(BeEmpty())
		Expect(h.s.WorkerCount()).To(BeZero())
	})

	It("returns when the context ends, after the running job returns", func() {
		entered := make(chan struct{})
		sawCancel := make(chan struct{})
		release := make(chan struct{})
		h.hook = func(ctx context.Context, _ planner.Job) {
			close(entered)
			<-ctx.Done()
			close(sawCancel)
			<-release
		}
		defer closeOnce(release)

		h.s.Update(plan(job("a", "q", 10*time.Second)))
		h.start()
		h.settle()
		h.advance(11 * time.Second)
		Eventually(entered).Should(BeClosed())

		h.cancel()
		Eventually(sawCancel).Should(BeClosed())
		Consistently(h.done, 50*time.Millisecond).ShouldNot(BeClosed())

		close(release)
		Eventually(h.done).Should(BeClosed())
		h.cancel = nil
	})
})

// On the fake clock outside a bubble: a run that overruns by 100 years misses about 3*10^15 runs of 1µs, which a
// count that loops per missed run would not finish.
var _ = Describe("Scheduler on a fake clock", func() {
	It("counts missed runs in constant time", func() {
		const overrun = 100 * 365 * 24 * time.Hour
		clk := clocktest.New(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC))
		DeferCleanup(clock.Set(clk))
		h := newHarness()
		h.hook = func(context.Context, planner.Job) { clk.Step(overrun) }
		h.s.Update(plan(job("a", "q", time.Microsecond)))
		h.start()
		DeferCleanup(h.stop)
		Eventually(clk.HasWaiters).Should(BeTrue())
		clk.Step(time.Microsecond)

		Eventually(h.skipList).WithTimeout(10 * time.Second).Should(HaveLen(1))
		Expect(h.skipList()[0].missed).To(Equal(int(overrun / time.Microsecond)))
	})
})
