// Package safe runs functions that handle outside data so that a panic in one is logged, not fatal.
package safe

import (
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync"
)

// maxSites bounds last; past it the record starts over, so a repeat may log once more.
const maxSites = 1024

// last holds, per site, the panic text logged last; the site's next normal return forgets it.
var (
	mu   sync.Mutex // guards last
	last = map[string]string{}
)

// Call runs fn; a panic in fn is logged with its value and the stack, and Call returns true. The value
// is printed with %v, so never panic with secret content. A site (what) that panics again with the same
// text logs nothing until a Call of it returns normally. A nil logger discards, and a panic of the logger is dropped.
func Call(logger *slog.Logger, what string, fn func()) (panicked bool) {
	defer func() {
		p := recover()
		if p == nil {
			forget(what)
			return
		}
		panicked = true
		text := fmt.Sprintf("panic: %v", p)
		if repeated(what, text) {
			return
		}
		if logger != nil {
			defer func() { _ = recover() }() // the logger's own panic has nowhere to go
			logger.Error("recovered from a panic", "error", text, "in", what, "stack", string(debug.Stack()))
		}
	}()
	fn()
	return false
}

// repeated records text as the panic of what and reports whether it was the one logged last.
func repeated(what, text string) bool {
	mu.Lock()
	defer mu.Unlock()
	if last[what] == text {
		return true
	}
	if len(last) >= maxSites {
		clear(last)
	}
	last[what] = text
	return false
}

// Reset forgets every panic logged. It is for tests, so they don't depend on each other's order.
func Reset() {
	mu.Lock()
	defer mu.Unlock()
	clear(last)
}

func forget(what string) {
	mu.Lock()
	defer mu.Unlock()
	delete(last, what)
}

// Go runs fn through Call on a new goroutine.
func Go(logger *slog.Logger, what string, fn func()) {
	go Call(logger, what, fn)
}
