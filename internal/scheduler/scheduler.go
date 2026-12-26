// Package scheduler runs planned jobs at their intervals, one worker per database and lane.
package scheduler

import (
	"context"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/gabrosys/pgotlp/internal/clock"
	"github.com/gabrosys/pgotlp/internal/logctx"
	"github.com/gabrosys/pgotlp/planner"
	"github.com/gabrosys/pgotlp/safe"
)

const (
	// MaxInitialDelay caps the random delay before a job's first run.
	MaxInitialDelay = 10 * time.Second
	// MaxJitter caps the random delay added to each interval.
	MaxJitter = time.Second
	// maxIdle is how soon the next run of a lane is due for its worker not to report it idle.
	maxIdle = 100 * time.Millisecond
	// slowRun is how long a run holds its connection for its job to take the slow lane.
	slowRun = time.Second
)

// RunFunc runs one job in the slow or the normal lane of its database and returns how long the run held its
// connection; connected is false when it had none. ctx is derived from the context passed to Run.
type RunFunc func(ctx context.Context, job planner.Job, slow bool) (held time.Duration, connected bool)

// SkipFunc reports that missed runs of job fell due while a run was in progress.
type SkipFunc func(job planner.Job, missed int)

// IdleFunc reports that no run of a lane of database is due soon after its last one.
type IdleFunc func(ctx context.Context, database string, slow bool)

// lane is the normal or the slow lane of a database; each runs one job at a time.
type lane struct {
	database string
	slow     bool
}

// jobKey names a job of one database; an event query and a metric query may share a key.
type jobKey struct {
	query string
	event bool
}

func keyOf(j planner.Job) jobKey { return jobKey{j.Query, j.Event != nil} }

// batch is the jobs of one database and interval that entered the plan together; they are due together.
type batch struct {
	due time.Time // of the newest round
}

type entry struct {
	job   planner.Job
	batch *batch
	round time.Time // the due time of the batch's round the next run belongs to
	due   time.Time // round, or one interval after the last start when that is later
	slow  bool      // the last run with a connection held it for slowRun or longer
}

// before reports whether e runs before o: a due entry first, of two due ones the one whose following run is due
// first, of two others the one due first; ties by query name, then the metric query.
func (e *entry) before(o *entry, now time.Time) bool {
	a, b := e.due, o.due
	if due := !a.After(now); due != !b.After(now) {
		return due
	} else if due {
		a, b = a.Add(e.job.Interval), b.Add(o.job.Interval)
	}
	if !a.Equal(b) {
		return a.Before(b)
	}
	if e.job.Query != o.job.Query {
		return e.job.Query < o.job.Query
	}
	return e.job.Event == nil && o.job.Event != nil
}

type worker struct {
	wake  chan struct{}
	timer clock.Timer // the timer the worker is waiting on, nil while it is not waiting
}

// Scheduler runs jobs per database. Update and Run may be called from different goroutines.
type Scheduler struct {
	run  RunFunc
	skip SkipFunc
	idle IdleFunc

	wg sync.WaitGroup // counts the workers

	mu      sync.Mutex // guards every field below, including rnd
	rnd     *rand.Rand
	jobs    map[string]map[jobKey]*entry // by database
	workers map[lane]*worker
	ctx     context.Context // set by Run and used to start workers from Update
	started bool
	stopped bool
}

// New returns a Scheduler that owns rnd: nothing else may use it, as the Scheduler draws from it under its lock.
func New(rnd *rand.Rand, run RunFunc, skip SkipFunc, idle IdleFunc) *Scheduler {
	return &Scheduler{
		rnd:     rnd,
		run:     run,
		skip:    skip,
		idle:    idle,
		jobs:    map[string]map[jobKey]*entry{},
		workers: map[lane]*worker{},
	}
}

// Update swaps the plan. A job with the same Query, Database, Interval and Fingerprint keeps its batch and next due
// time; the other jobs of one Database and Interval form a new batch. A job that keeps its Fingerprint keeps its lane.
// Jobs with a non-positive Interval are ignored.
func (s *Scheduler) Update(p planner.Plan) {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := clock.Now()
	next := map[string]map[jobKey]*entry{}
	touched := map[string]struct{}{}
	type batchKey struct {
		database string
		interval time.Duration
	}
	batches := map[batchKey]*batch{}
	for _, j := range p.Jobs {
		if j.Interval <= 0 {
			continue
		}
		k := keyOf(j)
		if next[j.Database] == nil {
			next[j.Database] = map[jobKey]*entry{}
		}
		old := s.jobs[j.Database][k]
		same := old != nil && old.job.Fingerprint == j.Fingerprint
		if same && old.job.Interval == j.Interval {
			old.job = j
			next[j.Database][k] = old
			continue
		}
		bk := batchKey{j.Database, j.Interval}
		b := batches[bk]
		if b == nil {
			b = &batch{due: now.Add(s.randDuration(min(j.Interval, MaxInitialDelay)))}
			batches[bk] = b
		}
		next[j.Database][k] = &entry{job: j, batch: b, round: b.due, due: b.due, slow: same && old.slow}
		touched[j.Database] = struct{}{}
	}
	for db, jobs := range s.jobs {
		for k, old := range jobs {
			if next[db][k] != old {
				touched[db] = struct{}{}
			}
		}
	}
	s.jobs = next

	if !s.started || s.stopped || s.ctx.Err() != nil {
		return
	}
	for db := range touched {
		s.ensure(lane{db, false})
		s.ensure(lane{db, true})
	}
}

// Run starts one worker per lane with a job in the plan and blocks until ctx is done.
// It returns after every running job has returned. Call it once: a second call starts a second worker per lane.
func (s *Scheduler) Run(ctx context.Context) {
	s.mu.Lock()
	s.started = true
	s.ctx = ctx
	for db := range s.jobs {
		s.ensure(lane{db, false})
		s.ensure(lane{db, true})
	}
	s.mu.Unlock()

	<-ctx.Done()

	s.mu.Lock()
	s.stopped = true
	s.mu.Unlock()
	s.wg.Wait()
}

// poke interrupts the worker's wait so that it re-reads the plan. Call with Scheduler.mu held.
func (w *worker) poke() {
	if w.timer != nil {
		w.timer.Stop()
	}
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

// ensure makes the worker of l re-read the plan, and starts one when l has a job and no worker. Call with mu held and
// s.ctx set.
func (s *Scheduler) ensure(l lane) {
	if w, ok := s.workers[l]; ok {
		w.poke()
		return
	}
	if s.next(l, clock.Now()) == nil {
		return
	}
	w := &worker{wake: make(chan struct{}, 1)}
	s.workers[l] = w
	s.wg.Add(1)
	// Not safe.Go: work wraps each run and skip, and a dead worker would stall its lane.
	go s.work(s.ctx, l, w)
}

// next returns the entry of l to run now, or the one to wait for when none is due. Call with mu held.
func (s *Scheduler) next(l lane, now time.Time) *entry {
	var best *entry
	for _, e := range s.jobs[l.database] {
		if e.slow == l.slow && (best == nil || e.before(best, now)) {
			best = e
		}
	}
	return best
}

func (s *Scheduler) work(ctx context.Context, l lane, w *worker) {
	defer s.wg.Done()
	logger := logctx.From(ctx)
	ran := false // since the last idle call
	idle := func() {
		if ran {
			ran = false
			safe.Call(logger, "idle of "+l.database, func() { s.idle(ctx, l.database, l.slow) })
		}
	}
	defer idle()
	for {
		if ctx.Err() != nil {
			s.exit(l)
			return
		}
		s.mu.Lock()
		select {
		case <-w.wake:
		default:
		}
		now := clock.Now()
		e := s.next(l, now)
		if ran && (e == nil || e.due.Sub(now) > maxIdle) {
			s.mu.Unlock()
			idle()
			continue
		}
		if e == nil {
			delete(s.workers, l)
			s.mu.Unlock()
			return
		}
		if e.due.After(now) {
			t := clock.NewTimer(e.due.Sub(now))
			w.timer = t
			s.mu.Unlock()

			select {
			case <-t.C():
			case <-w.wake:
			case <-ctx.Done():
			}
			t.Stop()

			s.mu.Lock()
			w.timer = nil
			s.mu.Unlock()
			continue
		}
		s.begin(e, now)
		j := e.job
		s.mu.Unlock()

		ran = true
		slow := l.slow
		safe.Call(logger, "run of "+j.Query+" on "+j.Database, func() {
			if held, connected := s.run(ctx, j, l.slow); connected {
				slow = held >= slowRun
			}
		})
		end := clock.Now()
		if ctx.Err() != nil {
			s.exit(l)
			return
		}
		if missed := s.reschedule(e, end, slow); missed > 0 {
			safe.Call(logger, "skip of "+j.Query+" on "+j.Database, func() { s.skip(j, missed) })
		}
	}
}

func (s *Scheduler) exit(l lane) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.workers, l)
}

// begin moves e to the run after the one that starts at start: in the next round of its batch or one interval after
// start, whichever is later. The first entry of a batch to get there sets the due time of that round. Call with mu held.
func (s *Scheduler) begin(e *entry, start time.Time) {
	b, interval := e.batch, e.job.Interval
	floor := start.Add(interval)
	if !b.due.After(e.round) {
		b.due = later(e.round.Add(interval+s.randDuration(min(interval/10, MaxJitter))), floor)
	}
	e.round, e.due = b.due, later(b.due, floor)
}

// reschedule ends a run of e at end: it moves e to the lane slow names and past the runs that were due by end, to the
// newest round of its batch, and returns their number. When e left the plan during the run, it only moves the entry of
// the same query that took its place, unless that one has another lane, where it may be running.
func (s *Scheduler) reschedule(e *entry, end time.Time, slow bool) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	cur := s.jobs[e.job.Database][keyOf(e.job)]
	if cur != nil && cur.job.Fingerprint == e.job.Fingerprint && cur.slow == e.slow && cur.slow != slow {
		cur.slow = slow
		s.ensure(lane{cur.job.Database, slow})
	}
	if cur != e || e.due.After(end) {
		return 0
	}
	b, interval := e.batch, e.job.Interval
	missed := int(end.Sub(e.due)/interval) + 1
	if !b.due.After(end) {
		b.due = e.due.Add(time.Duration(missed) * interval)
	}
	e.round, e.due = b.due, b.due
	return missed
}

func later(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}

// randDuration returns a uniform duration in [0, n). Call with mu held.
func (s *Scheduler) randDuration(n time.Duration) time.Duration {
	if n <= 0 {
		return 0
	}
	return time.Duration(s.rnd.Int64N(int64(n)))
}
