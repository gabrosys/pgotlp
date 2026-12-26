package scheduler_test

import (
	"context"
	"fmt"
	"math/rand/v2"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/gabrosys/pgotlp/events"
	"github.com/gabrosys/pgotlp/internal/bubble"
	"github.com/gabrosys/pgotlp/internal/scheduler"
	"github.com/gabrosys/pgotlp/planner"
)

// jobs returns n jobs prefix0, prefix1, ... of database a and one interval.
func jobs(prefix string, n int, interval time.Duration) []planner.Job {
	out := make([]planner.Job, n)
	for i := range out {
		out[i] = job("a", fmt.Sprintf("%s%d", prefix, i), interval)
	}
	return out
}

// firstDelay and jitter are the scheduler's draws for a batch.
func firstDelay(rnd *rand.Rand, interval time.Duration) time.Duration {
	return time.Duration(rnd.Int64N(int64(min(interval, scheduler.MaxInitialDelay))))
}

func jitter(rnd *rand.Rand, interval time.Duration) time.Duration {
	return time.Duration(rnd.Int64N(int64(min(interval/10, scheduler.MaxJitter))))
}

var _ = Describe("Scheduler", func() {
	const runTime = 100 * time.Millisecond

	var h *harness
	var epoch time.Time

	// inBubble runs body with a new harness whose runs take runTime, stopped at the end, and epoch the bubble's start.
	inBubble := func(body func()) {
		bubble.Run(func() {
			h = newHarness()
			h.hook = func(context.Context, planner.Job) { time.Sleep(runTime) }
			epoch = time.Now()
			defer h.stop()
			body()
		})
	}
	// starts returns the starts of the runs since epoch, in order.
	starts := func() []runRecord {
		h.mu.Lock()
		defer h.mu.Unlock()
		return append([]runRecord(nil), h.runs...)
	}

	DescribeTable("batch first round: the queries one plan adds for a database and interval follow each other from one first delay",
		func(interval, other time.Duration) {
			inBubble(func() {
				batch := jobs("q", 4, interval)
				event := job("a", "q0", interval)
				event.Event = &events.Definition{}
				h.s.Update(plan(batch[0], job("a", "other", other), batch[1], job("b", "q0", interval), batch[2], event, batch[3]))
				h.start()
				h.advance(scheduler.MaxInitialDelay + time.Second)

				rnd := seeded()
				first, otherFirst, bFirst := firstDelay(rnd, interval), firstDelay(rnd, other), firstDelay(rnd, interval)
				at := map[string]time.Duration{}
				for _, r := range starts() {
					key := fmt.Sprintf("%s/%s/%t", r.job.Database, r.job.Query, r.job.Event != nil)
					if _, ok := at[key]; !ok {
						at[key] = r.at.Sub(epoch)
					}
				}
				Expect(at).To(Equal(map[string]time.Duration{
					"a/q0/false":    first,
					"a/q0/true":     first + runTime,
					"a/q1/false":    first + 2*runTime,
					"a/q2/false":    first + 3*runTime,
					"a/q3/false":    first + 4*runTime,
					"a/other/false": otherFirst,
					"b/q0/false":    bFirst,
				}))
			})
		},
		Entry("60 s beside 30 s", time.Minute, 30*time.Second),
		Entry("5 s beside 60 s", 5*time.Second, time.Minute),
	)

	It("batch later rounds: draws one jitter a round and starts no query sooner than one interval after its last start", func() {
		inBubble(func() {
			const n, rounds, interval = 5, 50, 10 * time.Second
			h.s.Update(plan(jobs("q", n, interval)...))
			h.start()
			h.advance((rounds + 1) * (interval + scheduler.MaxJitter))

			runs := starts()
			Expect(len(runs)).To(BeNumerically(">=", n*rounds))
			rnd := seeded()
			due := epoch.Add(firstDelay(rnd, interval))
			for round := range rounds {
				for i := range n {
					r := runs[round*n+i]
					Expect(r.job.Query).To(Equal(fmt.Sprintf("q%d", i)), "round %d", round)
					Expect(r.at).To(Equal(due.Add(time.Duration(i)*runTime)), "round %d, query %d", round, i)
				}
				due = due.Add(interval + jitter(rnd, interval))
			}
			Expect(h.skipList()).To(BeEmpty())
		})
	})

	Describe("batch and a new plan", func() {
		const interval = time.Minute

		It("starts a changed and an added query by a first delay of their own and keeps the batch's due time", func() {
			inBubble(func() {
				batch := jobs("q", 3, interval)
				h.s.Update(plan(batch...))
				h.start()
				h.advance(20 * time.Second)
				Expect(starts()).To(HaveLen(3))

				changed := batch[1]
				changed.Fingerprint = "another"
				h.s.Update(plan(batch[0], changed, batch[2], job("a", "q3", interval)))
				h.advance(55 * time.Second)

				rnd := seeded()
				first := epoch.Add(firstDelay(rnd, interval))
				next := first.Add(interval + jitter(rnd, interval))
				own := epoch.Add(20*time.Second + firstDelay(rnd, interval))
				Expect(starts()[3:]).To(Equal([]runRecord{
					{job: changed, at: own},
					{job: job("a", "q3", interval), at: own.Add(runTime)},
					{job: batch[0], at: next},
					{job: batch[2], at: next.Add(runTime)},
				}))
			})
		})

		DescribeTable("keeps the others together when the first query of a batch leaves the plan",
			func(leave time.Duration) {
				inBubble(func() {
					batch := jobs("q", 3, interval)
					h.s.Update(plan(batch...))
					h.start()
					h.advance(firstDelay(seeded(), interval) + leave)
					h.s.Update(plan(batch[1:]...))
					h.advance(5 * (interval + scheduler.MaxJitter))

					runs := starts()[3:]
					Expect(len(runs)).To(BeNumerically(">=", 8))
					for i := 0; i+1 < len(runs); i += 2 {
						Expect(runs[i].job).To(Equal(batch[1]))
						Expect(runs[i+1]).To(Equal(runRecord{job: batch[2], at: runs[i].at.Add(runTime)}))
					}
				})
			},
			Entry("while it runs", runTime/2),
			Entry("between two rounds", 30*time.Second),
		)
	})

	Describe("batch order of due runs", func() {
		It("holds a query of 1 s back for at most one run of a batch of 60 s", func() {
			inBubble(func() {
				const long = 200 * time.Millisecond
				h.hook = func(_ context.Context, j planner.Job) {
					if j.Interval == time.Minute {
						time.Sleep(long)
					}
				}
				h.s.Update(plan(append(jobs("long", 40, time.Minute), job("a", "short", time.Second))...))
				h.start()
				h.advance(5 * time.Minute)

				short := h.runsOf("short")
				Expect(short[0].Sub(epoch)).To(BeNumerically("<=", time.Second+long))
				for i := 1; i < len(short); i++ {
					// The interval, its jitter below 100 ms and the run in progress.
					Expect(short[i].Sub(short[i-1])).To(BeNumerically("<=", 1100*time.Millisecond+long), "run %d", i)
				}
				Expect(h.runsOf("long39")).To(HaveLen(5))
			})
		})

		DescribeTable("lets a query of 1 s wait for one run while a batch of 60 s fits its interval, and longer once it doesn't",
			func(n int, atLeast, atMost time.Duration) {
				inBubble(func() {
					h.hook = func(ctx context.Context, j planner.Job) {
						if j.Interval == time.Minute {
							select {
							case <-time.After(2 * time.Second):
							case <-ctx.Done():
							}
						}
					}
					h.s.Update(plan(append(jobs("long", n, time.Minute), job("a", "short", time.Second))...))
					h.start()
					h.advance(30 * time.Minute)

					var longest time.Duration
					short := h.runsOf("short")
					for i := 1; i < len(short); i++ {
						longest = max(longest, short[i].Sub(short[i-1]))
					}
					Expect(longest).To(And(BeNumerically(">=", atLeast), BeNumerically("<=", atMost)))
					for i := range n {
						// Each round of the batch takes at most 90 s, the runs of the short query included.
						Expect(len(h.runsOf(fmt.Sprintf("long%d", i)))).To(BeNumerically(">=", 20), "long%d", i)
					}
				})
			},
			Entry("56 s of work", 28, 2*time.Second, 3100*time.Millisecond),
			Entry("80 s of work", 40, 10*time.Second, 33*time.Second),
		)

		It("starts a query of 60 s at most 60 s after it is due while three of 1 s keep the database busy", func() {
			inBubble(func() {
				h.hook = func(context.Context, planner.Job) { time.Sleep(400 * time.Millisecond) }
				h.s.Update(plan(append(jobs("short", 3, time.Second), job("a", "long", time.Minute))...))
				h.start()
				h.advance(20 * time.Minute)

				runs := h.runsOf("long")
				Expect(len(runs)).To(BeNumerically(">=", 9))
				Expect(runs[0].Sub(epoch)).To(BeNumerically("<=", scheduler.MaxInitialDelay+time.Minute))
				for i := 1; i < len(runs); i++ {
					Expect(runs[i].Sub(runs[i-1])).To(BeNumerically("<=", 2*time.Minute+scheduler.MaxJitter), "run %d", i)
				}
			})
		})
	})

	Describe("batch with long runs", func() {
		It("reports only the query that ran for 2.5 intervals, and brings the batch together again", func() {
			inBubble(func() {
				const n, interval = 4, 10 * time.Second
				batch := jobs("q", n, interval)
				calls := 0
				h.hook = func(_ context.Context, j planner.Job) {
					if j.Query == "q1" {
						if calls++; calls == 2 {
							time.Sleep(interval * 5 / 2)
							return
						}
					}
					time.Sleep(runTime)
				}
				h.s.Update(plan(batch...))
				h.start()
				h.advance(45 * (interval + scheduler.MaxJitter))

				Expect(h.skipList()).To(Equal([]skipRecord{{job: batch[1], missed: 2}}))
				last := map[string]time.Time{}
				runs := starts()
				Expect(len(runs)).To(BeNumerically(">=", 40*n))
				for i, r := range runs {
					if at, ok := last[r.job.Query]; ok {
						Expect(r.at.Sub(at)).To(BeNumerically(">=", interval), "run %d", i)
					}
					last[r.job.Query] = r.at
				}
				// n runs in a row after the long one hold the pause between two rounds, and at most one gap inside a round.
				for first := n + 2; first+n < len(runs); first++ {
					gaps := 0
					for i := first; i < first+n; i++ {
						if runs[i+1].at.Sub(runs[i].at) > runTime {
							gaps++
						}
					}
					Expect(gaps).To(BeNumerically("<=", 2), "run %d", first)
					if first >= 30*n {
						Expect(gaps).To(Equal(1), "run %d", first)
					}
				}
			})
		})

		It("runs every query of a batch that takes 4 intervals once before any runs again", func() {
			inBubble(func() {
				const n = 5
				h.hook = func(context.Context, planner.Job) { time.Sleep(800 * time.Millisecond) }
				h.s.Update(plan(jobs("q", n, time.Second)...))
				h.start()
				h.advance(time.Minute)

				runs := starts()
				Expect(len(runs)).To(BeNumerically(">=", 10*n))
				for i, r := range runs {
					Expect(r.job.Query).To(Equal(fmt.Sprintf("q%d", i%n)), "run %d", i)
				}
				Expect(h.skipList()).To(BeEmpty())
			})
		})
	})
})
