package events

import (
	"crypto/rand"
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
	Lower   time.Time        // zero until a run read its window: the next run is a first run
	Upper   time.Time        // every window before it is finished; zero until one is
	Span    time.Duration    // how far past Upper the next run reads at most; zero means up to the server's now()
	Overlap map[uint64]int64 // the event time, in Unix microseconds, of each row by its hash that later runs skip; never written once set
}

// First reports whether the next run is a first run.
func (s State) First() bool { return s.Lower.IsZero() }

// Windows holds the State of each planned event job. The zero value holds none. Its methods may be
// called from any goroutine.
type Windows struct {
	mu     sync.Mutex // guards every field
	states map[Key]*window
	hashes int             // the hashes every overlap set of states holds together
	saved  map[job]*window // from a saved state, until the first plan takes them
	key    [keySize]byte   // of the row hashes; zero until the first run begins
	unsent func() int      // the records in the queue; nil when nothing saves w
	queued []queuedRow     // the rows of the records in the queue, the oldest first, and of some that left it
}

// keySize is the bytes of the key of the row hashes.
const keySize = 32

type window struct {
	fingerprint string
	state       State
	unread      time.Duration // what the last run begun had to read past the last finished window; zero once it is finished
}

// Plan keeps the state of each job of planned, keyed to its fingerprint, whose fingerprint is unchanged,
// starts the other jobs as first runs and drops the states of jobs missing from planned. The first Plan treats a saved
// state like one it had planned; a nil planned, for a plan made without facts, leaves the saved states waiting.
func (w *Windows) Plan(planned map[Key]string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	next := make(map[Key]*window, len(planned))
	for k, fp := range planned {
		if prev, ok := w.states[k]; ok && prev.fingerprint == fp {
			next[k] = prev
			continue
		}
		if prev, ok := w.saved[job{k, fp}]; ok {
			next[k] = prev
			w.hashes += len(prev.state.Overlap)
			continue
		}
		next[k] = &window{fingerprint: fp}
	}
	if planned != nil {
		w.saved = nil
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

// Begin starts a run of d on k's database that reads up to now, the server's time, or to the state's Span if that ends
// earlier, and started at started; nil when the plan has no job k with d's fingerprint. A first run reads from
// now − interval − tolerance, any other from the state's Lower.
func (w *Windows) Begin(k Key, d *Definition, now, started time.Time) *Run {
	w.mu.Lock()
	defer w.mu.Unlock()
	cur, ok := w.states[k]
	if !ok || cur.fingerprint != d.Fingerprint {
		return nil
	}
	if w.key == ([keySize]byte{}) {
		_, _ = rand.Read(w.key[:]) // it never fails
	}
	r := &Run{
		hashKey: w.key, Key: k, Lower: cur.state.Lower, Upper: now.UTC(), Dropped: map[DropReason]int{},
		def: d, started: started, prev: cur.state.Overlap, window: cur,
	}
	if cur.state.First() {
		r.Lower = r.Upper.Add(-d.Interval - d.Tolerance)
	}
	r.from = cur.state.Upper
	if r.from.IsZero() {
		r.from = r.Lower
	}
	if end := r.from.Add(cur.state.Span); cur.state.Span > 0 && end.Before(r.Upper) {
		r.Upper, r.cut = end, true
	}
	cur.unread = r.Upper.Sub(r.from)
	return r
}

// Finish ends r, a run that read its window, and counts it in stats. q takes r's records, all or none. left reports that
// r left rows behind; ok is false, and nothing happens, when r's job is no longer the one r began on. The sets of every
// job hold at most maxHashes hashes together.
//
//   - lower moves to r's upper − tolerance, or to the oldest row left behind − tolerance, and never back.
//   - When rows stay behind and the hashes don't fit, lower moves up until those of the rows before them do. An instant
//     with more rows than that is given up.
//   - Records q refuses change nothing: the next run reads them again.
func (w *Windows) Finish(r *Run, q Queue, maxHashes int, stats *selfmetrics.Stats) (left, ok bool) {
	r.End()
	w.mu.Lock()
	defer w.mu.Unlock()
	cur, ok := w.states[r.Key]
	if !ok || cur != r.window {
		return false, false
	}
	cur.unread = 0
	cur.state.Lower = r.Lower
	end := r.Upper // every row before it is sent once q takes r's records
	if r.left {
		end = time.UnixMicro(r.bound).UTC()
	}
	next := State{Lower: later(r.Lower, end.Add(-r.def.Tolerance)), Upper: later(r.from, end)}
	if r.left || r.cut {
		next.Span = max(2*next.Upper.Sub(r.from), r.def.Interval)
	}
	if r.left {
		cur.state.Span = next.Span
	}

	query, db := r.Key.Query, r.Key.Database
	if len(r.Records) > 0 {
		if !q.Enqueue(r.Records) {
			return true, true
		}
		stats.EventRecords(query, db, len(r.Records))
		if w.unsent != nil {
			w.queued = append(w.queued, r.queued...)
		}
	}
	for reason, n := range r.Dropped {
		if n > 0 {
			stats.EventDropped(query, db, string(reason), n)
		}
	}
	room := maxHashes - w.hashes + len(r.prev)
	set := r.hashes(next.Lower)
	if r.left {
		var fits bool
		if next.Lower, fits = r.fit(set, next.Lower, room); !fits {
			next.Span = 0
		}
	}
	var unkept int
	next.Overlap, unkept = r.trim(set, next.Lower, room)
	w.hashes += len(next.Overlap) - len(r.prev)
	if unkept > 0 {
		stats.EventOverlapUnkept(query, db, unkept)
	}
	cur.state = next
	w.trim()
	return r.left || r.cut || r.stopped, true
}

func later(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

// Shorten makes the next run of d on k's database read half of what the last one, which timed out, had to read, but at
// least one interval.
func (w *Windows) Shorten(k Key, d *Definition) {
	w.mu.Lock()
	defer w.mu.Unlock()
	cur, ok := w.states[k]
	if !ok || cur.fingerprint != d.Fingerprint || cur.state.First() || cur.unread == 0 {
		return
	}
	cur.state.Span = max((cur.unread / 2).Truncate(time.Microsecond), d.Interval)
	cur.unread = 0
}
