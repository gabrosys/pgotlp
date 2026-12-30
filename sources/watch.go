package sources

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/fsnotify/fsnotify"

	"github.com/gabrosys/pgotlp/internal/latch"
	"github.com/gabrosys/pgotlp/internal/logctx"
)

const (
	// watchRetry is how often Watch re-reads its files and retries what failed.
	watchRetry = 5 * time.Second
)

var errEventsClosed = errors.New("the watcher's event channel closed")

// Watch watches the directories of files(), not the files, because editors and atomic writers replace
// files by rename or symlink swap. It calls notify once it is watching, then after each change in
// those directories. It re-reads files() after each change and at a fixed interval, adds and removes
// directories itself and notifies once after its set grows or a name leads to another directory. A
// failure to create the watcher or add a directory, and an fsnotify error, is retried at that interval;
// each kind (the watcher, fsnotify errors, each directory) is logged once when it starts and once when
// it recovers. An fsnotify error is followed by a notify. It returns nil when ctx ends.
func Watch(ctx context.Context, files func() []string, notify func()) error {
	retry := time.NewTicker(watchRetry)
	defer retry.Stop()
	return watch(ctx, retry.C, nil, fsnotify.NewWatcher, files, notify)
}

// dirWatch is the state of one Watch call.
type dirWatch struct {
	logger     *slog.Logger
	newWatcher func() (*fsnotify.Watcher, error)
	files      func() []string
	notify     func()

	w        *fsnotify.Watcher      // nil until it is created, and after it is lost
	watched  map[string]os.FileInfo // the directory each name led to when it was added, nil after a failure
	failing  latch.Latch[string]    // the failures logged and not yet recovered, by kind: kindWatcher, kindEvent or a directory
	eventErr bool                   // an fsnotify error arrived since the last retry
}

// The kinds of failure besides a directory that cannot be watched or unwatched.
const (
	kindWatcher = "the watcher"
	kindEvent   = "fsnotify events"
)

// watch is Watch that retries on each value of retry and then calls retried, unless it is nil.
func watch(
	ctx context.Context, retry <-chan time.Time, retried func(), newWatcher func() (*fsnotify.Watcher, error),
	files func() []string, notify func(),
) error {
	d := &dirWatch{
		logger: logctx.From(ctx), newWatcher: newWatcher, files: files, notify: notify,
		watched: map[string]os.FileInfo{},
	}
	defer d.close()

	d.sync()
	if d.w != nil {
		d.notifyAndSync()
	}
	for {
		var events <-chan fsnotify.Event
		var errs <-chan error
		if d.w != nil {
			events, errs = d.w.Events, d.w.Errors
		}
		select {
		case <-ctx.Done():
			return nil
		case _, ok := <-events:
			if !ok {
				d.lost()
				continue
			}
			d.notifyAndSync()
		case err, ok := <-errs:
			if !ok {
				d.lost()
				continue
			}
			// An fsnotify error, such as an overflow, can mean lost events.
			d.eventErr = true
			d.fail(kindEvent, fmt.Errorf("watch event: %w", err))
			d.notify()
		case <-retry:
			if d.sync() {
				d.notifyAndSync()
			}
			if !d.eventErr {
				d.recovered(kindEvent)
			}
			d.eventErr = false
			if retried != nil {
				retried()
			}
		}
	}
}

// notifyAndSync notifies, then re-reads files() and notifies once more if the set grew. It never repeats:
// a set that still grows waits for the next change or retry.
func (d *dirWatch) notifyAndSync() {
	d.notify()
	if d.sync() {
		d.notify()
	}
}

// sync makes the watcher cover the directories of files(), creating it first if needed, and reports
// whether it added a directory or a name leads to another one.
func (d *dirWatch) sync() (grew bool) {
	if d.w == nil {
		w, err := d.newWatcher()
		if err != nil {
			d.fail(kindWatcher, fmt.Errorf("create the watcher: %w", err))
			return false
		}
		d.w = w
	}
	d.recovered(kindWatcher)

	want := map[string]bool{}
	var dirs []string
	for _, f := range d.files() {
		dir := filepath.Dir(f)
		if !want[dir] {
			want[dir] = true
			dirs = append(dirs, dir)
		}
	}
	// fsnotify drops the watch of a directory that is deleted or renamed, so the list is the truth.
	have := map[string]bool{}
	for _, dir := range d.w.WatchList() {
		have[dir] = true
	}

	for dir := range have {
		if want[dir] {
			continue
		}
		if err := d.w.Remove(dir); err != nil && !errors.Is(err, fsnotify.ErrNonExistentWatch) {
			d.fail(dir, fmt.Errorf("unwatch %s: %w", dir, err))
			continue
		}
		d.recovered(dir)
	}
	for _, dir := range dirs {
		added, err := d.add(dir, have[dir])
		if err != nil {
			d.watched[dir] = nil // so that its return counts as growth
			d.fail(dir, fmt.Errorf("watch %s: %w", dir, err))
			continue
		}
		grew = grew || added
		d.recovered(dir)
	}
	maps.DeleteFunc(d.watched, func(dir string, _ os.FileInfo) bool { return !want[dir] })
	// A directory that failed and is no longer listed has nothing left to recover.
	d.failing.Retain(func(kind string) bool { return kind == kindWatcher || kind == kindEvent || want[kind] || have[kind] })
	return grew
}

// add makes the watcher cover the directory dir leads to. It reports whether that directory was not watched
// before, or a known name leads to another one. listed says that fsnotify lists dir already.
func (d *dirWatch) add(dir string, listed bool) (bool, error) {
	info, err := os.Stat(dir)
	if err != nil {
		return false, err //nolint:wrapcheck // sync wraps it with the directory
	}
	before, known := d.watched[dir]
	same := os.SameFile(before, info)
	if listed {
		if same {
			return false, nil
		}
		// A symlink in dir was swapped: fsnotify still watches the old directory under this name.
		if err := d.w.Remove(dir); err != nil && !errors.Is(err, fsnotify.ErrNonExistentWatch) {
			return false, err //nolint:wrapcheck // sync wraps it with the directory
		}
	}
	if err := d.w.Add(dir); err != nil {
		return false, err //nolint:wrapcheck // sync wraps it with the directory
	}
	d.watched[dir] = info
	// fsnotify lists a directory under the first name it got, so a second name is added at each call without growth.
	return known && !same || slices.Contains(d.w.WatchList(), dir), nil
}

// lost drops a watcher whose channels closed; the next retry creates another.
func (d *dirWatch) lost() {
	d.close()
	d.fail(kindWatcher, errEventsClosed)
}

func (d *dirWatch) close() {
	if d.w == nil {
		return
	}
	if err := d.w.Close(); err != nil {
		d.logger.Debug("close the watcher", "error", err.Error())
	}
	d.w = nil
}

// fail logs err when a failure of kind starts.
func (d *dirWatch) fail(kind string, err error) {
	if d.failing.Set(kind) {
		d.logger.Error("watch the configuration files", "error", err, "retryEvery", watchRetry)
	}
}

// recovered logs the end of a failure of kind once.
func (d *dirWatch) recovered(kind string) {
	if d.failing.Clear(kind) {
		d.logger.Info("watching the configuration files again", "failed", kind)
	}
}
