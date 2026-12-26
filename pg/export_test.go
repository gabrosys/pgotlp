package pg

import "time"

// SetMaxIdle replaces the time a kept connection stays idle. Call it before the first acquire.
func (p *Pool) SetMaxIdle(d time.Duration) { p.maxIdle = d }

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
