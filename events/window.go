package events

import (
	"errors"
	"sync"
	"time"

	"github.com/gabrosys/pgotlp/selfmetrics"
)

// ErrNotPlanned is the error of a run whose job left the plan before the run read its window.
var ErrNotPlanned = errors.New("the event job is not planned")

// Key names the runs of one event query on one database.
type Key struct{ Query, Database string }

// State is the window state of one event query on one database.
type State struct {
	Lower   time.Time           // zero until a run succeeds: the next run is a first run
	Upper   time.Time           // the upper bound of the last successful run
	Overlap map[uint64]struct{} // hashes of that run's rows whose event time is in [Upper − tolerance, Upper); never written once set
}

// First reports whether the next run is a first run.
func (s State) First() bool { return s.Lower.IsZero() }

// Windows holds the State of each planned event job. The zero value holds none. Its methods may be
// called from any goroutine.
type Windows struct {
	mu     sync.Mutex // guards states and hashes
	states map[Key]*window
	hashes int // the hashes every overlap set holds together
}

type window struct {
	fingerprint string
	state       State
}

// Plan keeps the state of each job of planned, keyed to its fingerprint, whose fingerprint is unchanged,
// starts the other jobs as first runs and drops the states of jobs missing from planned.
func (w *Windows) Plan(planned map[Key]string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	next := make(map[Key]*window, len(planned))
	for k, fp := range planned {
		if prev, ok := w.states[k]; ok && prev.fingerprint == fp {
			next[k] = prev
			continue
		}
		next[k] = &window{fingerprint: fp}
	}
	for k, prev := range w.states {
		if next[k] != prev {
			w.hashes -= len(prev.state.Overlap)
		}
	}
	w.states = next
}

// Get returns the state of k planned with fingerprint, and false when the plan has no such job.
func (w *Windows) Get(k Key, fingerprint string) (State, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if s, ok := w.states[k]; ok && s.fingerprint == fingerprint {
		return s.state, true
	}
	return State{}, false
}

// Begin starts a run of d on k's database that reads up to upper, the server's time, and started at
// started; nil when the plan has no job k with d's fingerprint. A first run reads from upper − interval −
// tolerance, any other from the state's Lower.
func (w *Windows) Begin(k Key, d *Definition, upper, started time.Time) *Run {
	w.mu.Lock()
	defer w.mu.Unlock()
	cur, ok := w.states[k]
	if !ok || cur.fingerprint != d.Fingerprint {
		return nil
	}
	upper = upper.UTC()
	lower := cur.state.Lower
	if cur.state.First() {
		lower = upper.Add(-d.Interval - d.Tolerance)
	}
	return &Run{
		Key: k, Lower: lower, Upper: upper, Dropped: map[DropReason]int{},
		def: d, started: started, prev: cur.state.Overlap, overlap: map[uint64]struct{}{}, window: cur,
	}
}

// Finish ends r, a run that read its window to the end or to a cap, and counts it in stats. When r's job is
// still the one r began on, lower moves to r's upper − tolerance; r's overlap set is kept unless every set
// together would pass maxHashes, and then none is kept and its rows count as unkept; q takes r's records,
// all or none, and a refusal counts them as queue_full. It reports whether r's job was still the same.
func (w *Windows) Finish(r *Run, q Queue, maxHashes int, stats *selfmetrics.Stats) bool {
	unkept, ok := w.advance(r, maxHashes)
	if !ok {
		return false
	}
	query, db := r.Key.Query, r.Key.Database
	for reason, n := range r.Dropped {
		if n > 0 {
			stats.EventDropped(query, db, string(reason), n)
		}
	}
	if unkept > 0 {
		stats.EventOverlapUnkept(query, db, unkept)
	}
	if len(r.Records) == 0 {
		return true
	}
	if q.Enqueue(r.Records) {
		stats.EventRecords(query, db, len(r.Records))
	} else {
		stats.EventDropped(query, db, string(DropQueueFull), len(r.Records))
	}
	return true
}

// advance moves the window of r's job past r and returns the overlap hashes it didn't keep.
func (w *Windows) advance(r *Run, maxHashes int) (unkept int, ok bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	cur, ok := w.states[r.Key]
	if !ok || cur != r.window {
		return 0, false
	}
	kept := r.overlap
	if w.hashes-len(cur.state.Overlap)+len(kept) > maxHashes {
		unkept, kept = len(kept), nil
	}
	w.hashes += len(kept) - len(cur.state.Overlap)
	cur.state = State{Lower: r.Upper.Add(-r.def.Tolerance), Upper: r.Upper, Overlap: kept}
	return unkept, true
}
