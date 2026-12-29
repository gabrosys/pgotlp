package pg

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/gabrosys/pgotlp/internal/clock"
	"github.com/gabrosys/pgotlp/planner"
	"github.com/gabrosys/pgotlp/safe"
)

const (
	maxKeptAge  = 10 * time.Minute
	maxKeptIdle = time.Minute
	watchEvery  = time.Second
	// watchAge is the age at which the watch connects anew: PostgreSQL shows a smart shutdown only by refusing it.
	watchAge = 10 * time.Second
	// watchTimeout bounds a round, connect included, so that a failed one still leaves time in the 5 s a DROP waits.
	watchTimeout = 2 * time.Second
	// watchSQL also returns the databases locked by DROP, RENAME and SET TABLESPACE (AccessExclusiveLock) or copied by
	// CREATE DATABASE (ShareLock). Every operator compares equal types: without an exact match in pg_catalog, one of
	// another role in public would run.
	watchSQL = `SELECT (SELECT rolsuper FROM pg_catalog.pg_roles WHERE rolname = session_user),
	ARRAY(SELECT d.datname::text FROM pg_catalog.pg_locks l JOIN pg_catalog.pg_database d ON d.oid = l.objid
		WHERE l.locktype = 'object' AND l.classid = 'pg_catalog.pg_database'::pg_catalog.regclass::oid
			AND l.mode IN ('AccessExclusiveLock', 'ShareLock'))`
)

// errWatchLocked fails a round when a statement waits for the database the watch itself is connected to.
var errWatchLocked = errors.New("another session needs the watch's database")

// watcher is the connection that looks for statements the kept connections hold up.
type watcher struct {
	pool   *Pool
	conn   *pgx.Conn // nil while closed
	opened time.Time
}

// watchedLocked reports whether idle connections may stay open because the watch looks after them.
func (p *Pool) watchedLocked() bool { return p.cfg.WatchDatabase != "" && !p.unwatched }

// watch runs a round every second until ctx ends, and after a failed one waits like a connect does.
func (p *Pool) watch(ctx context.Context) {
	w := &watcher{pool: p}
	defer safe.Call(p.log, "close the watch", func() { w.close(ctx) })
	failures := 0
	for {
		err := errors.New("panic in the watch")
		safe.Call(p.log, "watch the kept connections", func() { err = w.round(ctx) })
		if ctx.Err() != nil {
			return
		}
		pause, before := watchEvery, failures
		if err != nil {
			pause = BackoffDelay(failures, p.maxBackoff)
			failures++
		} else {
			failures = 0
		}
		safe.Call(p.log, "end a round of the watch", func() {
			switch {
			case err != nil:
				w.fail(ctx)
				if before == 0 {
					p.log.Warn("the watch of the kept connections failed, connections close after their runs", "error", err.Error())
				}
			case before > 0:
				p.log.Info("the watch of the kept connections recovered")
			}
		})
		select {
		case <-ctx.Done():
			return
		case <-time.After(pause):
		}
	}
}

// round reads which databases another session needs and starts to close the idle connections there. While the pool has
// no connection it closes its own.
func (w *watcher) round(ctx context.Context) error {
	p := w.pool
	p.mu.Lock()
	unused, age := p.total == 0 && !p.unwatched, p.watchAge
	if unused {
		p.locked = nil // no read would clear it
	}
	p.mu.Unlock()
	if unused || clock.Since(w.opened) >= age {
		w.close(ctx)
	}
	if unused {
		return nil
	}

	ctx, cancel := context.WithTimeout(ctx, watchTimeout)
	defer cancel()
	var superuser bool
	if w.conn == nil {
		conn, super, err := p.connect(ctx, p.cfg.WatchDatabase, false)
		if err != nil {
			return p.connectError(p.cfg.WatchDatabase, err)
		}
		w.conn, w.opened, superuser = conn, clock.Now(), super
	}
	var locked []string
	if !superuser {
		if err := ReadOnly(ctx, w.conn, func(tx pgx.Tx) error {
			return tx.QueryRow(ctx, watchSQL).Scan(&superuser, &locked)
		}); err != nil {
			return fmt.Errorf("read pg_locks: %w", err)
		}
	}
	if superuser {
		return planner.ErrSuperuser
	}
	if slices.Contains(locked, p.cfg.WatchDatabase) {
		return errWatchLocked
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	p.unwatched, p.locked = false, locked
	p.closeIdleLocked(func(l Lane) bool { return slices.Contains(locked, l.Database) })
	return nil
}

// fail closes every idle connection and the watch's own. Those in use close after their run.
func (w *watcher) fail(ctx context.Context) {
	p := w.pool
	p.mu.Lock()
	if !p.unwatched {
		p.failedAt = clock.Now()
	}
	p.unwatched, p.locked = true, nil
	p.closeIdleLocked(func(Lane) bool { return true })
	p.mu.Unlock()
	w.close(ctx)
}

func (w *watcher) close(ctx context.Context) {
	if conn := w.conn; conn != nil {
		w.conn = nil
		w.pool.closeConn(ctx, conn, w.pool.cfg.WatchDatabase)
	}
}
