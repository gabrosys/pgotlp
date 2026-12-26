package scheduler_test

import (
	"context"
	"sync"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/gabrosys/pgotlp/internal/bubble"
	"github.com/gabrosys/pgotlp/internal/scheduler"
	"github.com/gabrosys/pgotlp/planner"
)

var _ = Describe("Scheduler", func() {
	const runTime = 50 * time.Millisecond

	var h *harness

	// sleep takes d, or less when the scheduler stops.
	sleep := func(ctx context.Context, d time.Duration) {
		select {
		case <-time.After(d):
		case <-ctx.Done():
		}
	}
	// inBubble runs body with a new harness whose runs take what took returns, stopped at the end.
	inBubble := func(took func(j planner.Job) time.Duration, body func()) {
		bubble.Run(func() {
			h = newHarness()
			h.hook = func(ctx context.Context, j planner.Job) { sleep(ctx, took(j)) }
			defer h.stop()
			body()
		})
	}
	// lanes returns whether each run of query took the slow lane.
	lanes := func(query string) []bool {
		h.mu.Lock()
		defer h.mu.Unlock()
		var out []bool
		for _, r := range h.runs {
			if r.job.Query == query {
				out = append(out, r.slow)
			}
		}
		return out
	}
	// longestGap returns the longest time between two starts of query from the run numbered from on.
	longestGap := func(query string, from int) time.Duration {
		var longest time.Duration
		runs := h.runsOf(query)
		for i := from + 1; i < len(runs); i++ {
			longest = max(longest, runs[i].Sub(runs[i-1]))
		}
		return longest
	}

	Describe("slow lane", func() {
		It("lets a run of 10 s hold a query of 1 s back once", func() {
			inBubble(func(j planner.Job) time.Duration {
				if j.Query == "slow" {
					return 10 * time.Second
				}
				return runTime
			}, func() {
				h.s.Update(plan(job("a", "slow", time.Minute), job("a", "fast", time.Second)))
				h.start()
				h.advance(5 * time.Minute)

				Expect(lanes("slow")).To(HaveExactElements(false, true, true, true, true))
				Expect(lanes("fast")).NotTo(ContainElement(true))
				firstSlowEnd := h.runsOf("slow")[0].Add(10 * time.Second)
				after := 0
				for h.runsOf("fast")[after].Before(firstSlowEnd) {
					after++
				}
				Expect(len(h.runsOf("fast")) - after).To(BeNumerically(">", 200))
				Expect(longestGap("fast", after)).To(BeNumerically("<=", 1100*time.Millisecond))
			})
		})

		It("takes a query from 1 s on, until a run is shorter, and ignores a run without a connection", func() {
			steps := []struct {
				took      time.Duration
				connected bool
			}{
				{999 * time.Millisecond, true},
				{time.Second, true},
				{5 * time.Second, false},
				{time.Millisecond, false},
				{999 * time.Millisecond, true},
				{5 * time.Second, false},
				{time.Millisecond, true},
			}
			n := 0
			inBubble(func(planner.Job) time.Duration {
				n++
				return steps[(n-1)%len(steps)].took
			}, func() {
				h.noConnection = func(planner.Job) bool { return !steps[(n-1)%len(steps)].connected }
				h.s.Update(plan(job("a", "q", 10*time.Second)))
				h.start()
				h.advance(80 * time.Second)

				Expect(len(lanes("q"))).To(BeNumerically(">=", 7))
				Expect(lanes("q")[:7]).To(Equal([]bool{false, false, true, true, true, false, false}))
			})
		})

		It("runs two slow queries of a database one at a time, and reports the lane that is idle", func() {
			var mu sync.Mutex
			running, most := 0, 0
			inBubble(func(planner.Job) time.Duration { return 0 }, func() {
				h.hook = func(ctx context.Context, j planner.Job) {
					if j.Query == "fast" {
						return
					}
					mu.Lock()
					running++
					most = max(most, running)
					mu.Unlock()
					sleep(ctx, 4*time.Second)
					mu.Lock()
					running--
					mu.Unlock()
				}
				h.s.Update(plan(job("a", "s1", 10*time.Second), job("a", "s2", 10*time.Second), job("a", "fast", 50*time.Millisecond)))
				h.start()
				h.advance(2 * time.Minute)

				Expect(most).To(Equal(1))
				Expect(lanes("s1")[1:]).NotTo(ContainElement(false))
				Expect(lanes("s2")[1:]).NotTo(ContainElement(false))
				Expect(h.idleList()).NotTo(BeEmpty())
				for _, idle := range h.idleList() {
					Expect(idle.slow).To(BeTrue(), "the normal lane runs every 50 ms")
				}
			})
		})
	})

	It("counts the missed runs of a slow member of a batch while the other queries go on", func() {
		const interval = 10 * time.Second
		calls := 0
		inBubble(func(j planner.Job) time.Duration {
			if j.Query != "q1" {
				return runTime
			}
			switch calls++; calls {
			case 1:
				return time.Second
			case 2:
				return 25 * time.Second
			default:
				return runTime
			}
		}, func() {
			batch := jobs("q", 4, interval)
			h.s.Update(plan(batch...))
			h.start()
			h.advance(2 * time.Minute)

			Expect(lanes("q1")[:4]).To(Equal([]bool{false, true, true, false}))
			Expect(h.skipList()).To(Equal([]skipRecord{{job: batch[1], missed: 2}}))
			for _, q := range []string{"q0", "q2", "q3"} {
				Expect(lanes(q)).NotTo(ContainElement(true))
				Expect(len(h.runsOf(q))).To(BeNumerically(">=", 10))
				// The first gap holds the run of 1 s in the normal lane.
				Expect(longestGap(q, 1)).To(BeNumerically("<=", interval+scheduler.MaxJitter+4*runTime), q)
			}
			// The third run of q1 starts with a round of the others.
			Expect(h.runsOf("q0")).To(ContainElement(h.runsOf("q1")[2]))
		})
	})

	DescribeTable("lets a slow query that waited for its lane run one interval after its last start, or counts a skip",
		func(first, second time.Duration) {
			const interval = 10 * time.Second
			took := map[string]time.Duration{"q0": runTime, "q1": first, "q2": second}
			inBubble(func(j planner.Job) time.Duration { return took[j.Query] }, func() {
				h.s.Update(plan(jobs("q", 3, interval)...))
				h.start()
				h.advance(5 * time.Minute)

				Expect(h.skipList()).To(BeEmpty())
				Expect(len(h.runsOf("q2"))).To(BeNumerically(">", 20))
				Expect(longestGap("q2", 1)).To(BeNumerically("<=", interval+scheduler.MaxJitter+first))
			})
		},
		Entry("2 s and 9 s", 2*time.Second, 9*time.Second),
		Entry("3 s and 9 s", 3*time.Second, 9*time.Second),
		Entry("1.5 s and 9.5 s", 1500*time.Millisecond, 9500*time.Millisecond),
	)

	DescribeTable("lets a run during which only the interval changes decide the lane of the next one",
		func(slow bool, took ...time.Duration) {
			n := 0
			inBubble(func(planner.Job) time.Duration {
				n++
				return took[min(n, len(took))-1]
			}, func() {
				j := job("a", "q", 20*time.Second)
				h.s.Update(plan(j))
				h.start()
				for h.runCount() < len(took) {
					h.advance(time.Millisecond)
				}
				j.Interval = 30 * time.Second
				h.s.Update(plan(j))
				h.advance(time.Minute)
				Expect(lanes("q")[len(took)]).To(Equal(slow))
			})
		},
		Entry("a first run of 5 s", true, 5*time.Second),
		Entry("a run of 5 s after a short one", true, runTime, 5*time.Second),
		Entry("a short run after one of 5 s", false, 5*time.Second, runTime),
	)

	It("runs a query that left the plan and came back during its slow run in one lane at a time", func() {
		inBubble(func(planner.Job) time.Duration { return 0 }, func() {
			running, most := 0, 0
			h.hook = func(ctx context.Context, _ planner.Job) {
				if h.runCount() > 2 {
					running++
					most = max(most, running)
					defer func() { running-- }()
				}
				sleep(ctx, 25*time.Second)
			}
			h.s.Update(plan(job("a", "q", 20*time.Second)))
			h.start()
			for h.runCount() < 2 {
				h.advance(100 * time.Millisecond)
			}
			h.s.Update(plan())
			h.s.Update(plan(job("a", "q", 20*time.Second)))
			h.advance(3 * time.Minute)
			Expect(lanes("q")[:4]).To(Equal([]bool{false, true, false, true}))
			Expect(most).To(Equal(1))
		})
	})

	Describe("a query changed during a slow run", func() {
		// The second run of q is slow and goes on for a minute; change is planned 5 s into it.
		run := func(change func(*planner.Job)) (second time.Time) {
			calls := 0
			h.hook = func(ctx context.Context, _ planner.Job) {
				switch calls++; calls {
				case 1:
					sleep(ctx, time.Second)
				case 2:
					sleep(ctx, time.Minute)
				}
			}
			j := job("a", "q", 20*time.Second)
			h.s.Update(plan(j))
			h.start()
			for len(h.runsOf("q")) < 2 {
				h.advance(100 * time.Millisecond)
			}
			h.advance(5 * time.Second)
			change(&j)
			h.s.Update(plan(j))
			h.advance(2 * time.Minute)
			return h.runsOf("q")[1]
		}

		It("starts the new version in the normal lane while the old run goes on", func() {
			inBubble(func(planner.Job) time.Duration { return 0 }, func() {
				second := run(func(j *planner.Job) { j.Fingerprint = "another" })
				Expect(lanes("q")[:3]).To(Equal([]bool{false, true, false}))
				Expect(h.runsOf("q")[2]).To(BeTemporally("<", second.Add(16*time.Second)))
				Expect(h.skipList()).To(BeEmpty())
			})
		})

		It("keeps the lane when only the interval changed, and waits for the old run", func() {
			inBubble(func(planner.Job) time.Duration { return 0 }, func() {
				second := run(func(j *planner.Job) { j.Interval = 30 * time.Second })
				Expect(lanes("q")[:4]).To(Equal([]bool{false, true, true, false}))
				Expect(h.runsOf("q")[2]).To(Equal(second.Add(time.Minute)))
			})
		})
	})
})
