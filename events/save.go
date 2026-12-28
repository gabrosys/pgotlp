package events

import (
	"cmp"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"
)

// hashSize is the bytes of one row in savedWindow.Overlap: its hash and its event time in Unix microseconds.
const hashSize = 16

// savedWindows is the JSON form of a Windows.
type savedWindows struct {
	Key     []byte        `json:"key,omitempty"` // of the row hashes
	Windows []savedWindow `json:"windows"`
}

// savedWindow is the window state of one event query on one database.
type savedWindow struct {
	Query       string        `json:"query"`
	Database    string        `json:"database"`
	Fingerprint string        `json:"fingerprint"`
	Lower       time.Time     `json:"lower"`
	Upper       time.Time     `json:"upper,omitzero"`
	Span        time.Duration `json:"span,omitempty"`
	Overlap     []byte        `json:"overlap,omitempty"` // hashSize bytes for each row, in the order of the hashes
}

// job names the runs of one definition of an event query on one database.
type job struct {
	Key
	fingerprint string
}

// queuedRow is a row whose record is in the queue. It names its job, since the job's window can leave the plan first.
type queuedRow struct {
	job  *job
	hash uint64
	at   int64 // the event time in Unix microseconds
}

// SetUnsent makes w remember the rows whose records are in a new, empty queue, so that a save leaves them out. unsent
// returns how many records the queue holds; it must not block. With a nil unsent w forgets the rows, as when the queue is
// given up.
func (w *Windows) SetUnsent(unsent func() int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.unsent, w.queued = unsent, nil
}

// trim forgets the rows whose records left the queue. Call it with w.mu held.
func (w *Windows) trim() {
	if w.unsent == nil {
		w.queued = nil
	} else if n := len(w.queued) - w.unsent(); n >= len(w.queued) {
		w.queued = nil
	} else if n > 0 {
		w.queued = w.queued[n:]
	}
}

// MarshalJSON returns the state that a later process goes on from: the rows still in the queue count as not read, also
// those of a job that left the plan since. The same state gives the same bytes.
func (w *Windows) MarshalJSON() ([]byte, error) {
	w.mu.Lock()
	w.trim()
	queued := slices.Clone(w.queued)
	key := w.key
	states := make(map[job]State, len(w.states)+len(w.saved))
	for k, win := range w.states {
		states[job{k, win.fingerprint}] = win.state
	}
	for j, win := range w.saved {
		states[j] = win.state
	}
	w.mu.Unlock()

	// The sets of a State are never written, so the rest needs no lock.
	unsent := make(map[job]map[uint64]bool)
	oldest := make(map[job]time.Time)
	for _, q := range queued {
		j, at := *q.job, time.UnixMicro(q.at).UTC()
		if _, ok := states[j]; !ok {
			states[j] = State{} // it left the plan
		}
		if unsent[j] == nil {
			unsent[j], oldest[j] = make(map[uint64]bool), at
		}
		unsent[j][q.hash] = true
		oldest[j] = earlier(oldest[j], at)
	}
	out := savedWindows{Windows: make([]savedWindow, 0, len(states))}
	if key != ([keySize]byte{}) {
		out.Key = key[:]
	}
	for _, j := range slices.SortedFunc(maps.Keys(states), func(a, b job) int {
		return cmp.Or(cmp.Compare(a.Query, b.Query), cmp.Compare(a.Database, b.Database), cmp.Compare(a.fingerprint, b.fingerprint))
	}) {
		state := states[j]
		s := savedWindow{
			Query: j.Query, Database: j.Database, Fingerprint: j.fingerprint,
			Lower: state.Lower, Upper: state.Upper, Span: state.Span,
		}
		if at, ok := oldest[j]; ok {
			s.Lower, s.Upper = earlier(s.Lower, at), earlier(s.Upper, at)
			if state.First() {
				s.Lower = at
			}
		} else if state.First() {
			continue
		}
		s.Overlap = make([]byte, 0, len(state.Overlap)*hashSize)
		for _, hash := range slices.Sorted(maps.Keys(state.Overlap)) {
			if !unsent[j][hash] {
				s.Overlap = binary.BigEndian.AppendUint64(s.Overlap, hash)
				s.Overlap = binary.BigEndian.AppendUint64(s.Overlap, uint64(state.Overlap[hash])) //nolint:gosec // the bits come back as they are
			}
		}
		out.Windows = append(out.Windows, s)
	}
	data, err := json.Marshal(out)
	if err != nil {
		return nil, fmt.Errorf("encode the event windows: %w", err)
	}
	return data, nil
}

// UnmarshalJSON sets an unused w to a saved state. Its windows wait for the first Plan that isn't nil.
func (w *Windows) UnmarshalJSON(data []byte) error {
	var in savedWindows
	if err := json.Unmarshal(data, &in); err != nil {
		return fmt.Errorf("decode the event windows: %w", err)
	}
	if len(in.Key) != keySize && (len(in.Key) > 0 || len(in.Windows) > 0) {
		return errors.New("the key of the event windows is damaged")
	}
	saved := make(map[job]*window, len(in.Windows))
	for _, s := range in.Windows {
		if s.Lower.IsZero() || s.Span < 0 || len(s.Overlap)%hashSize != 0 {
			return fmt.Errorf("the window of event query %q on database %q is damaged", s.Query, s.Database)
		}
		set := make(map[uint64]int64, len(s.Overlap)/hashSize)
		for row := range slices.Chunk(s.Overlap, hashSize) {
			set[binary.BigEndian.Uint64(row)] = int64(binary.BigEndian.Uint64(row[8:])) //nolint:gosec // the bits of an int64
		}
		saved[job{Key{Query: s.Query, Database: s.Database}, s.Fingerprint}] = &window{
			fingerprint: s.Fingerprint, state: State{Lower: s.Lower, Upper: s.Upper, Span: s.Span, Overlap: set},
		}
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	copy(w.key[:], in.Key)
	w.saved = saved
	return nil
}

func earlier(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}
