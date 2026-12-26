package scheduler

import (
	"context"
	"math/rand/v2"
	"strconv"
	"testing"
	"time"

	"github.com/gabrosys/pgotlp/planner"
)

// BenchmarkNext finds the next job of one database among 200 databases of 50 queries each.
func BenchmarkNext(b *testing.B) {
	var p planner.Plan
	for d := range 200 {
		for q := range 50 {
			p.Jobs = append(p.Jobs, planner.Job{Query: "q" + strconv.Itoa(q), Database: "db" + strconv.Itoa(d), Interval: time.Hour})
		}
	}
	s := New(rand.New(rand.NewPCG(1, 2)), func(context.Context, planner.Job, bool) (time.Duration, bool) { return 0, true }, func(planner.Job, int) {}, func(context.Context, string, bool) {}) //nolint:gosec // seeded jitter for the benchmark
	s.Update(p)
	now := time.Now()
	for b.Loop() {
		s.mu.Lock()
		s.next(lane{database: "db0"}, now)
		s.mu.Unlock()
	}
}
