package serverlog

import (
	"context"
)

// Poll runs one poll.
func (r *Reader) Poll(ctx context.Context) { r.poll(ctx) }

// OpenFile is the way a reader opens a file unless SetOpen replaces it.
var OpenFile = openFile
