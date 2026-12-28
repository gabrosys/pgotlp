// Package state keeps the engine's state file: how far the events and the server log were sent, so a later process goes
// on from there.
package state

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"time"

	"github.com/gabrosys/pgotlp/events"
	"github.com/gabrosys/pgotlp/internal/clock"
	"github.com/gabrosys/pgotlp/internal/logctx"
	"github.com/gabrosys/pgotlp/internal/serverlog"
	"github.com/gabrosys/pgotlp/safe"
)

const (
	// version is the format of the file; another one is not read.
	version = 1
	// maxBytes is the largest file that is read.
	maxBytes = 64 << 20
	// fileWait bounds the wait for a file call that hangs, at start and at shutdown.
	fileWait = 2 * time.Second
)

// State is the content of the state file. The zero value is a first start.
type State struct {
	Events *events.Windows      `json:"events,omitempty"` // nil when no window is known
	Logs   *serverlog.Positions `json:"logs,omitempty"`   // nil when no position is known
}

// file is a State as it is stored.
type file struct {
	Version int `json:"version"`
	State
}

// errTimeout is the error of a read that hangs.
var errTimeout = fmt.Errorf("no answer within %s", fileWait)

// Load reads the state file at path and waits at most fileWait for it. A missing file is a zero State; one that
// can't be used is too, and is logged as a warning.
func Load(ctx context.Context, path string) State {
	logger := logctx.From(ctx)
	type result struct {
		s   State
		err error
	}
	read := make(chan result, 1)
	go safe.Call(logger, "read the state file", func() {
		r := result{err: errors.New("the read panicked")}
		defer func() { read <- r }()
		r.s, r.err = load(path)
	})
	wait := clock.NewTimer(fileWait)
	defer wait.Stop()
	var r result
	select {
	case r = <-read:
	case <-wait.C():
		r.err = errTimeout
	}
	if r.err != nil && !errors.Is(r.err, fs.ErrNotExist) {
		safe.Call(logger, "report the state file", func() {
			logger.Warn("starting without the saved state", "file", path, "error", r.err)
		})
	}
	return r.s
}

func load(path string) (State, error) {
	f, err := os.Open(path) //nolint:gosec // the host's own path
	if err != nil {
		return State{}, fmt.Errorf("open: %w", err)
	}
	defer func() { _ = f.Close() }() // only read
	data, err := io.ReadAll(io.LimitReader(f, maxBytes+1))
	if err != nil {
		return State{}, fmt.Errorf("read: %w", err)
	}
	if len(data) > maxBytes {
		return State{}, fmt.Errorf("larger than %d bytes", maxBytes)
	}
	var in file
	if err := json.Unmarshal(data, &in); err != nil {
		return State{}, fmt.Errorf("parse: %w", err)
	}
	if in.Version != version {
		return State{}, fmt.Errorf("format version %d, not %d", in.Version, version)
	}
	if in.Logs != nil {
		for _, p := range in.Logs.Files {
			if !p.Valid() {
				return State{}, fmt.Errorf("the position of %q is damaged", p.Name)
			}
		}
	}
	return in.State, nil
}
