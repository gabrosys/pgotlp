package sources

import (
	"context"
	"fmt"
	"time"

	"github.com/fsnotify/fsnotify"
)

// WatchWith is Watch that retries on each value of retry and then calls retried.
func WatchWith(ctx context.Context, retry <-chan time.Time, retried func(), files func() []string, notify func()) error {
	return watch(ctx, retry, retried, fsnotify.NewWatcher, files, notify)
}

// WatchWithErrors is WatchWith whose watchers report the errors sent on errs instead of their own.
func WatchWithErrors(
	ctx context.Context, retry <-chan time.Time, retried func(), files func() []string, notify func(), errs chan error,
) error {
	return watch(ctx, retry, retried, func() (*fsnotify.Watcher, error) {
		w, err := fsnotify.NewWatcher()
		if err != nil {
			return nil, fmt.Errorf("create the watcher: %w", err)
		}
		w.Errors = errs
		return w, nil
	}, files, notify)
}

// ParseEventQueries is parseEventQueries.
var ParseEventQueries = parseEventQueries
