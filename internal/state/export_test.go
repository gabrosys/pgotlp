package state

import (
	"context"
	"os"
)

// NewSaverWithSync is NewSaver with sync in place of the sync to disk.
func NewSaverWithSync(
	ctx context.Context, path string, snapshot func() State, failed func(), sync func(*os.File) error,
) *Saver {
	s := newSaver(ctx, path, snapshot, failed)
	s.sync = sync
	go s.run()
	return s
}
