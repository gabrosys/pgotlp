package serverlog

import (
	"context"
	"os"
)

// File is a file the reader reads.
type File = file

// Poll runs one poll.
func (r *Reader) Poll(ctx context.Context) { r.poll(ctx) }

// SetOpen replaces the way r opens a file in the directory.
func (r *Reader) SetOpen(fn func(root *os.Root, name string) (File, error)) { r.open = fn }
