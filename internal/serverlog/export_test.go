package serverlog

import (
	"context"
	"time"
)

// Poll runs one poll.
func (r *Reader) Poll(ctx context.Context) { r.poll(ctx) }

// StopWait returns the bound of the wait at shutdown for a poll stuck in a file call.
func StopWait() time.Duration { return stopWait }

// SetStopWait sets that bound until restore is called; call it before a reader runs.
func SetStopWait(d time.Duration) (restore func()) {
	old := stopWait
	stopWait = d
	return func() { stopWait = old }
}

// OpenFile is the way a reader opens a file unless SetOpen replaces it.
var OpenFile = openFile

// Queued is the number of entries whose offset the reader holds.
func (r *Reader) Queued() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.queued)
}
