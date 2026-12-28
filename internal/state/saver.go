package state

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"sync/atomic"

	"github.com/gabrosys/pgotlp/internal/clock"
	"github.com/gabrosys/pgotlp/internal/logctx"
	"github.com/gabrosys/pgotlp/safe"
)

// errAbandoned ends a save that hung past Close, so it can't replace the file of a later engine.
var errAbandoned = errors.New("the engine has stopped")

// Saver writes the state file on a goroutine of its own, one save at a time.
type Saver struct {
	path     string
	snapshot func() State
	failed   func() // counts a failed save
	logger   *slog.Logger
	sync     func(*os.File) error

	wake      chan struct{} // holds one request
	stop      chan struct{}
	done      chan struct{}
	abandoned atomic.Bool // Close gave up waiting: the save left behind changes and reports nothing

	// The fields below belong to the goroutine.
	last    [sha256.Size]byte // the hash of the state saved last
	failing bool              // a failed save was logged and none has succeeded since
}

// NewSaver returns a Saver that writes what snapshot returns to path and calls failed for each save that fails.
// Close it to end its goroutine.
func NewSaver(ctx context.Context, path string, snapshot func() State, failed func()) *Saver {
	s := newSaver(ctx, path, snapshot, failed)
	go s.run()
	return s
}

func newSaver(ctx context.Context, path string, snapshot func() State, failed func()) *Saver {
	return &Saver{
		path: path, snapshot: snapshot, failed: failed, logger: logctx.From(ctx), sync: (*os.File).Sync,
		wake: make(chan struct{}, 1), stop: make(chan struct{}), done: make(chan struct{}),
	}
}

// Wake asks for a save and returns at once. Requests that come during a save are one.
func (s *Saver) Wake() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// Close saves once more and ends the goroutine. It waits at most fileWait for a save that hangs.
func (s *Saver) Close() {
	close(s.stop)
	wait := clock.NewTimer(fileWait)
	defer wait.Stop()
	select {
	case <-s.done:
	case <-wait.C():
		s.abandoned.Store(true)
		safe.Call(s.logger, "report a save that hangs", func() {
			s.logger.Warn("the last save of the state file hangs, stopping without it", "file", s.path)
		})
	}
}

func (s *Saver) run() {
	defer close(s.done)
	for {
		select {
		case <-s.stop:
			s.save()
			return
		case <-s.wake:
			s.save()
		}
		if s.abandoned.Load() {
			return
		}
	}
}

// save writes the state unless it is the one written last, and logs the first failure of a row and its end.
func (s *Saver) save() {
	err := errors.New("the save panicked")
	safe.Call(s.logger, "save the state file", func() { err = s.write() })
	if s.abandoned.Load() {
		return
	}
	first := err != nil && !s.failing
	again := err == nil && s.failing
	s.failing = err != nil
	safe.Call(s.logger, "report a save of the state file", func() {
		if err != nil {
			s.failed()
		}
		if first {
			s.logger.Warn("save the state file", "file", s.path, "error", err)
		}
		if again {
			s.logger.Info("saving the state file again", "file", s.path)
		}
	})
}

// write replaces the file in one step: a reader finds the old state or the new one.
func (s *Saver) write() error {
	data, err := json.Marshal(file{Version: version, State: s.snapshot()})
	if err != nil {
		return fmt.Errorf("encode: %w", err)
	}
	sum := sha256.Sum256(data)
	if sum == s.last {
		return nil
	}
	tmp := s.path + ".tmp"
	// Removed first, so the new file has its own mode and no link is followed.
	if err := os.Remove(tmp); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("remove the old temporary file: %w", err)
	}
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600) //nolint:gosec // the host's own path
	if err != nil {
		return fmt.Errorf("create: %w", err)
	}
	_, err = f.Write(data)
	if err == nil {
		err = s.sync(f)
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return fmt.Errorf("write: %w", err)
	}
	if s.abandoned.Load() {
		return errAbandoned
	}
	if err := os.Rename(tmp, s.path); err != nil {
		return fmt.Errorf("replace: %w", err)
	}
	s.last = sum
	return nil
}
