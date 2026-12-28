package engine_test

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/gabrosys/pgotlp/engine"
	"github.com/gabrosys/pgotlp/events"
	"github.com/gabrosys/pgotlp/planner"
	"github.com/gabrosys/pgotlp/queries"
	"github.com/gabrosys/pgotlp/selfmetrics"
	"github.com/gabrosys/pgotlp/sources"
)

const alphaBeta = `alpha:
  query: SELECT 1 AS value
  metrics:
    - value:
        usage: GAUGE
        description: Alpha.
beta:
  query: SELECT 2 AS value
  metrics:
    - value:
        usage: GAUGE
        description: Beta.
`

const gamma = `gamma:
  query: SELECT 3 AS value
  metrics:
    - value:
        usage: GAUGE
        description: Gamma.
`

var _ = Describe("Planning", func() {
	plans := func(h *harness) func() int {
		return func() int { return h.logged(`msg="plan updated"`) }
	}

	It("plans nothing before the first facts", func() {
		release := make(chan struct{})
		h := run(func(url string) *memConfig { return newMemConfig(httpSettings(url), httpFiles()) },
			func(ctx context.Context, round int) (planner.Facts, error) {
				if round == 0 {
					select {
					case <-release:
					case <-ctx.Done():
						return planner.Facts{}, ctx.Err()
					}
				}
				return memPrimary, nil
			})
		h.advance(func() bool { return h.logged("configuration applied") == 1 && len(h.requests()) >= 2 })
		Expect(plans(h)()).To(BeZero())

		close(release)
		h.advance(func() bool { return plans(h)() == 1 })
		Expect(h.logged(`msg="plan updated" jobs=2`)).To(Equal(1))
	})

	It("replans when the sources or the settings change, and not when they stay", func() {
		h := run(func(url string) *memConfig { return newMemConfig(httpSettings(url), httpFiles()) }, primary)
		h.advance(func() bool { return plans(h)() == 1 })

		h.reload()
		h.cfg.set(func() { h.cfg.doc += "" })
		h.reload()
		Expect(plans(h)()).To(Equal(1))

		h.cfg.set(func() { h.cfg.files["/mem/queries.yaml"] = alphaBeta + gamma })
		h.reload()
		Expect(plans(h)()).To(Equal(2))
		h.advance(h.has("pgotlp_query_interval_seconds", map[string]string{"query": "gamma"}, 30))

		h.cfg.set(func() { h.cfg.doc = strings.Replace(h.cfg.doc, "defaultInterval: 30s", "defaultInterval: 45s", 1) })
		h.reload()
		Expect(plans(h)()).To(Equal(3))
		h.advance(h.has("pgotlp_query_interval_seconds", map[string]string{"query": "alpha"}, 45))
	})

	It("replans when the facts change and not when they repeat", func() {
		var standby atomic.Bool
		h := run(func(url string) *memConfig { return newMemConfig(fastSettings(url), httpFiles()) },
			func(context.Context, int) (planner.Facts, error) {
				f := memPrimary
				f.InRecovery = standby.Load()
				return f, nil
			})
		h.advance(func() bool { return len(h.roundTimes()) >= 3 })
		Expect(plans(h)()).To(Equal(1))

		standby.Store(true)
		h.advance(func() bool { return plans(h)() == 2 })
		n := len(h.roundTimes())
		h.advance(func() bool { return len(h.roundTimes()) >= n+2 })
		Expect(plans(h)()).To(Equal(2))
	})
})

var _ = Describe("Event planning", func() {
	It("keeps an event window across a rebuild that leaves its definition, and starts it again when its query, tolerance, interval or name changes", func() {
		var (
			standby atomic.Bool
			windows atomic.Pointer[events.Windows]
		)
		ev := sources.EventQuery{Query: "SELECT now() AS ts WHERE $1::timestamptz < $2", TimestampColumn: "ts", Interval: 30 * time.Second, Tolerance: 5 * time.Second}
		file := func(q sources.EventQuery) string {
			f := fmt.Sprintf("ev:\n  query: %q\n  timestampColumn: %s\n  interval: %s\n  tolerance: %s\n", q.Query, q.TimestampColumn, q.Interval, q.Tolerance)
			if q.Name != "" {
				f += fmt.Sprintf("  name: %s\n", q.Name)
			}
			return f
		}
		h := runWith(func(url string) *memConfig {
			files := httpFiles()
			files["/mem/events.yaml"] = file(ev)
			return newMemConfig(fastSettings(url)+fmt.Sprintf("events:\n  endpoint: %s/v1/logs\n  sources: [/mem/events.yaml]\n", url), files)
		}, func(context.Context, int) (planner.Facts, error) {
			f := memPrimary
			f.InRecovery = standby.Load()
			return f, nil
		}, runOptions{windows: func(w *events.Windows) { windows.Store(w) }})
		plans := func() int { return h.logged(`msg="plan updated"`) }
		key := events.Key{Query: "ev", Database: "postgres"}
		state := func(q sources.EventQuery) (events.State, bool) {
			return windows.Load().Get(key, events.Define("ev", q, queries.Options{}).Fingerprint)
		}
		lower := time.Date(2026, 1, 2, 3, 0, 0, 0, time.UTC)
		succeed := func(q sources.EventQuery) {
			GinkgoHelper()
			s, ok := state(q)
			Expect(ok).To(BeTrue())
			Expect(s.First()).To(BeTrue())
			d := events.Define("ev", q, queries.Options{})
			upper := lower.Add(q.Tolerance)
			run := windows.Load().Begin(key, &d, upper, upper)
			Expect(run).NotTo(BeNil())
			_, ok = windows.Load().Finish(run, engine.Discard{}, 0, selfmetrics.NewStats())
			Expect(ok).To(BeTrue())
		}
		h.advance(func() bool { return plans() == 1 })
		succeed(ev)

		By("a rebuild with the definition unchanged")
		h.cfg.set(func() { h.cfg.files["/mem/queries.yaml"] = alphaBeta + gamma })
		h.reload()
		h.advance(func() bool { return plans() == 2 })
		Expect(h.logged("configuration applied")).To(Equal(2))
		s, ok := state(ev)
		Expect(ok).To(BeTrue())
		Expect(s.Lower).To(Equal(lower))
		Expect(s.First()).To(BeFalse())

		n := 2
		for _, change := range []func(*sources.EventQuery){
			func(q *sources.EventQuery) { q.Query += " AND true" },
			func(q *sources.EventQuery) { q.Tolerance = 6 * time.Second },
			func(q *sources.EventQuery) { q.Interval = time.Minute },
			func(q *sources.EventQuery) { q.Name = "renamed" },
		} {
			prev := ev
			change(&ev)
			h.cfg.set(func() { h.cfg.files["/mem/events.yaml"] = file(ev) })
			h.reload()
			n++
			h.advance(func() bool { return plans() == n })
			_, planned := state(prev)
			Expect(planned).To(BeFalse())
			succeed(ev)
		}

		By("a job dropped on a replica and added again on a primary")
		standby.Store(true)
		h.advance(func() bool { return plans() == n+1 })
		_, planned := state(ev)
		Expect(planned).To(BeFalse())
		standby.Store(false)
		h.advance(func() bool { return plans() == n+2 })
		s, ok = state(ev)
		Expect(ok).To(BeTrue())
		Expect(s.First()).To(BeTrue())
	})
})
