// Package clock is the time source of the engine and its export loops: the real clock, which tests may
// replace with a fake one.
package clock

import (
	"sync/atomic"
	"time"
)

// Timer is a timer of a Clock.
type Timer interface {
	C() <-chan time.Time
	Stop() bool
	Reset(d time.Duration) bool
}

// Clock tells the time and makes timers.
type Clock interface {
	Now() time.Time
	Since(t time.Time) time.Duration
	NewTimer(d time.Duration) Timer
}

type holder struct{ Clock }

var current atomic.Pointer[holder]

func init() { current.Store(&holder{Real{}}) }

// Get returns the clock in use.
func Get() Clock { return current.Load().Clock }

// Set makes c the clock in use and returns a function that restores the previous one. It is for tests.
func Set(c Clock) (restore func()) {
	prev := current.Swap(&holder{c})
	return func() { current.Store(prev) }
}

// Now is Get().Now().
func Now() time.Time { return Get().Now() }

// Since is Get().Since(t).
func Since(t time.Time) time.Duration { return Get().Since(t) }

// NewTimer is Get().NewTimer(d).
func NewTimer(d time.Duration) Timer { return Get().NewTimer(d) }

// Real is the time package.
type Real struct{}

// Now returns time.Now().
func (Real) Now() time.Time { return time.Now() }

// Since returns time.Since(t).
func (Real) Since(t time.Time) time.Duration { return time.Since(t) }

// NewTimer returns a time.Timer.
func (Real) NewTimer(d time.Duration) Timer { return realTimer{time.NewTimer(d)} }

type realTimer struct{ t *time.Timer }

func (r realTimer) C() <-chan time.Time        { return r.t.C }
func (r realTimer) Stop() bool                 { return r.t.Stop() }
func (r realTimer) Reset(d time.Duration) bool { return r.t.Reset(d) }
