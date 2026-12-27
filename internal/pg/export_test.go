package pg

import "time"

// SetKept replaces the 10 min and the 60 s of a watched connection. Call it before the first acquire.
func (p *Pool) SetKept(age, idle time.Duration) { p.keptAge, p.keptIdle = age, idle }

// Kept returns how old and how long idle a watched connection can get.
func (p *Pool) Kept() [2]time.Duration { return [2]time.Duration{p.keptAge, p.keptIdle} }

// Unwatched reports whether the watch fails.
func (p *Pool) Unwatched() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.unwatched
}

// FreeSlots returns how many more connections the pool may open now.
func (p *Pool) FreeSlots() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.maxConns - p.total
}

// TakeSlot counts one more open connection without dialling.
func (p *Pool) TakeSlot() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.total++
}

// SlowWaiting returns how many callers wait because slow lanes use as many connections as they may.
func (p *Pool) SlowWaiting() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.slowWaiting
}
