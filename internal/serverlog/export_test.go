package serverlog

import (
	"context"
)

// Poll runs one poll.
func (r *Reader) Poll(ctx context.Context) { r.poll(ctx) }

// StopWait bounds the wait at shutdown for a poll stuck in a file call.
const StopWait = stopWait

// OpenFile is the way a reader opens a file unless SetOpen replaces it.
var OpenFile = openFile
