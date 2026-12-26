package pg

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
