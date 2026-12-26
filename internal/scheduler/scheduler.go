// Package scheduler runs planned jobs at their intervals, one worker per database.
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
	// maxIdle is how soon the next run of a database is due for its worker not to report it idle.
	maxIdle = 100 * time.Millisecond
)

// RunFunc runs one job. ctx is derived from the context passed to Run.
type RunFunc func(ctx context.Context, job planner.Job)

// SkipFunc reports that missed runs of job fell due while a run was in progress.
type SkipFunc func(job planner.Job, missed int)

// IdleFunc reports that no run of database is due soon after its last one.
type IdleFunc func(ctx context.Context, database string)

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
	workers map[string]*worker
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
		workers: map[string]*worker{},
	}
}

// Update swaps the plan. A job with the same Query, Database, Interval and Fingerprint keeps its batch and next due
// time; the other jobs of one Database and Interval form a new batch.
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
		if old, ok := s.jobs[j.Database][k]; ok && old.job.Interval == j.Interval && old.job.Fingerprint == j.Fingerprint {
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
		next[j.Database][k] = &entry{job: j, batch: b, round: b.due, due: b.due}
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
		if w, ok := s.workers[db]; ok {
			w.poke()
		} else if len(s.jobs[db]) > 0 {
			s.spawn(db)
		}
	}
}

// Run starts one worker per database in the plan and blocks until ctx is done.
// It returns after every running job has returned. Call it once: a second call starts a second worker per database.
func (s *Scheduler) Run(ctx context.Context) {
	s.mu.Lock()
	s.started = true
	s.ctx = ctx
	for db := range s.jobs {
		s.spawn(db)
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

// spawn starts the worker of db. Call with mu held and s.ctx set.
func (s *Scheduler) spawn(db string) {
	w := &worker{wake: make(chan struct{}, 1)}
	s.workers[db] = w
	s.wg.Add(1)
	// Not safe.Go: work wraps each run and skip, and a dead worker would stall its database.
	go s.work(s.ctx, db, w)
}

// next returns the entry of db to run now, or the one to wait for when none is due. Call with mu held.
func (s *Scheduler) next(db string, now time.Time) *entry {
	var best *entry
	for _, e := range s.jobs[db] {
		if best == nil || e.before(best, now) {
			best = e
		}
	}
	return best
}

func (s *Scheduler) work(ctx context.Context, db string, w *worker) {
	defer s.wg.Done()
	logger := logctx.From(ctx)
	ran := false // since the last idle call
	idle := func() {
		if ran {
			ran = false
			safe.Call(logger, "idle of "+db, func() { s.idle(ctx, db) })
		}
	}
	defer idle()
	for {
		if ctx.Err() != nil {
			s.exit(db)
			return
		}
		s.mu.Lock()
		select {
		case <-w.wake:
		default:
		}
		now := clock.Now()
		e := s.next(db, now)
		if e == nil {
			delete(s.workers, db)
			s.mu.Unlock()
			return
		}
		if e.due.After(now) {
			if ran && e.due.Sub(now) > maxIdle {
				s.mu.Unlock()
				idle()
				continue
			}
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
		j := e.job
		s.mu.Unlock()

		start := clock.Now()
		ran = true
		safe.Call(logger, "run of "+j.Query+" on "+j.Database, func() { s.run(ctx, j) })
		end := clock.Now()
		if ctx.Err() != nil {
			s.exit(db)
			return
		}
		if missed := s.reschedule(e, start, end); missed > 0 {
			safe.Call(logger, "skip of "+j.Query+" on "+j.Database, func() { s.skip(j, missed) })
		}
	}
}

func (s *Scheduler) exit(db string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.workers, db)
}

// reschedule sets the next due time of e after a run that started at start and ended at end: the next round of its
// batch or one interval after start, whichever is later, moved past end. The first entry of a batch to get there sets
// the due time of that round. It returns the number of runs that were missed, and does nothing if e left the plan.
func (s *Scheduler) reschedule(e *entry, start, end time.Time) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.jobs[e.job.Database][keyOf(e.job)] != e {
		return 0
	}
	b, interval := e.batch, e.job.Interval
	floor := start.Add(interval)
	if !b.due.After(e.round) {
		b.due = later(e.round.Add(interval+s.randDuration(min(interval/10, MaxJitter))), floor)
	}
	next := later(b.due, floor)
	missed := 0
	if !next.After(end) {
		missed = int(end.Sub(next)/interval) + 1
		next = next.Add(time.Duration(missed) * interval)
		b.due = next
	}
	e.round, e.due = b.due, next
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
