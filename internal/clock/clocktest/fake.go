// Package clocktest is a fake clock that moves only when a test steps it.
package clocktest

import (
	"sync"
	"time"

	"github.com/gabrosys/pgotlp/internal/clock"
)

// Fake is a clock.Clock whose time moves only with Step and SetTime, which fire the timers that are due.
type Fake struct {
	mu      sync.RWMutex // guards now and waiters
	now     time.Time
	waiters []*timer
}

// New returns a Fake at t.
func New(t time.Time) *Fake { return &Fake{now: t} }

// Now returns the fake time.
func (f *Fake) Now() time.Time {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.now
}

// Since returns the fake time minus t.
func (f *Fake) Since(t time.Time) time.Duration { return f.Now().Sub(t) }

// NewTimer returns a timer that fires at the first Step or SetTime that reaches now + d.
func (f *Fake) NewTimer(d time.Duration) clock.Timer {
	f.mu.Lock()
	defer f.mu.Unlock()
	t := &timer{f: f, at: f.now.Add(d), c: make(chan time.Time, 1)}
	f.waiters = append(f.waiters, t)
	return t
}

// Step moves the time by d.
func (f *Fake) Step(d time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.setLocked(f.now.Add(d))
}

// SetTime moves the time to t.
func (f *Fake) SetTime(t time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.setLocked(t)
}

// HasWaiters reports whether a timer is armed.
func (f *Fake) HasWaiters() bool { return f.Waiters() > 0 }

// Waiters returns the number of armed timers.
func (f *Fake) Waiters() int {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return len(f.waiters)
}

func (f *Fake) setLocked(t time.Time) {
	f.now = t
	kept := f.waiters[:0]
	for _, w := range f.waiters {
		if w.at.After(t) {
			kept = append(kept, w)
			continue
		}
		select {
		case w.c <- t:
		default:
		}
	}
	f.waiters = kept
}

type timer struct {
	f  *Fake
	at time.Time
	c  chan time.Time
}

func (t *timer) C() <-chan time.Time { return t.c }

// Stop disarms the timer and reports whether it was armed.
func (t *timer) Stop() bool {
	t.f.mu.Lock()
	defer t.f.mu.Unlock()
	return t.remove()
}

// Reset arms the timer for now + d and reports whether it was armed.
func (t *timer) Reset(d time.Duration) bool {
	t.f.mu.Lock()
	defer t.f.mu.Unlock()
	active := t.remove()
	t.at = t.f.now.Add(d)
	t.f.waiters = append(t.f.waiters, t)
	return active
}

// remove drops t from the waiters; call with the lock held.
func (t *timer) remove() bool {
	for i, w := range t.f.waiters {
		if w == t {
			t.f.waiters = append(t.f.waiters[:i], t.f.waiters[i+1:]...)
			return true
		}
	}
	return false
}
