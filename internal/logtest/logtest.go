// Package logtest records log lines for tests.
package logtest

import (
	"bytes"
	"context"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
)

// Recorder keeps each record as one text line without the time.
type Recorder struct {
	mu    sync.Mutex // guards lines
	lines []string
}

// New returns a Recorder and a logger at debug level that writes to it.
func New() (*Recorder, *slog.Logger) {
	r := &Recorder{}
	return r, slog.New(&handler{r: r, level: slog.LevelDebug})
}

// NewAt is New with the lowest level that is recorded.
func NewAt(level slog.Level) (*Recorder, *slog.Logger) {
	r := &Recorder{}
	return r, slog.New(&handler{r: r, level: level})
}

// Lines returns a copy of the lines recorded.
func (r *Recorder) Lines() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.lines...)
}

// Count returns how many recorded lines contain every one of texts.
func (r *Recorder) Count(texts ...string) int {
	n := 0
	for _, l := range r.Lines() {
		if !slices.ContainsFunc(texts, func(t string) bool { return !strings.Contains(l, t) }) {
			n++
		}
	}
	return n
}

// Reset forgets the lines recorded.
func (r *Recorder) Reset() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.lines = nil
}

// handler formats each record with slog's text handler into its own line.
type handler struct {
	r     *Recorder
	sink  func(string) // when set, gets each line in place of r
	level slog.Level
	steps []func(slog.Handler) slog.Handler // the WithAttrs and WithGroup calls, in order
}

func (h *handler) Enabled(_ context.Context, l slog.Level) bool { return l >= h.level }

func (h *handler) Handle(ctx context.Context, rec slog.Record) error {
	var buf bytes.Buffer
	var th slog.Handler = slog.NewTextHandler(&buf, &slog.HandlerOptions{
		Level: h.level,
		ReplaceAttr: func(groups []string, a slog.Attr) slog.Attr {
			if len(groups) == 0 && a.Key == slog.TimeKey {
				return slog.Attr{}
			}
			return a
		},
	})
	for _, step := range h.steps {
		th = step(th)
	}
	if err := th.Handle(ctx, rec); err != nil {
		return err //nolint:wrapcheck // the text handler's own error
	}
	line := strings.TrimSuffix(buf.String(), "\n")
	if h.sink != nil {
		h.sink(line)
		return nil
	}
	h.r.mu.Lock()
	defer h.r.mu.Unlock()
	h.r.lines = append(h.r.lines, line)
	return nil
}

func (h *handler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return h.with(func(th slog.Handler) slog.Handler { return th.WithAttrs(attrs) })
}

func (h *handler) WithGroup(name string) slog.Handler {
	return h.with(func(th slog.Handler) slog.Handler { return th.WithGroup(name) })
}

// with returns a copy of h that applies step after h's own.
func (h *handler) with(step func(slog.Handler) slog.Handler) *handler {
	c := *h
	c.steps = append(slices.Clone(h.steps), step)
	return &c
}

// Func returns a logger at info level that passes each record, as one text line without the time, to f.
func Func(f func(line string)) *slog.Logger {
	r := &Recorder{}
	return slog.New(&handler{r: r, level: slog.LevelInfo, sink: f})
}

// Panicking is a log handler that panics with "the log handler broke" at the records it is set to, and passes the
// others to the handler it wraps.
type Panicking struct {
	msg   string
	once  bool
	next  slog.Handler
	count *atomic.Int32 // shared with the handlers WithAttrs and WithGroup return
}

// PanicAt returns a handler that panics at each record whose message is msg, or at every record when msg is "",
// and passes the other records to next, or drops them when next is nil.
func PanicAt(msg string, next slog.Handler) *Panicking {
	return &Panicking{msg: msg, next: next, count: &atomic.Int32{}}
}

// Once returns a copy of p that panics only at the first record it is set to, also across its derived handlers.
func (p *Panicking) Once() *Panicking {
	c := *p
	c.once = true
	return &c
}

// Panics returns how many times p and the handlers derived from it panicked.
func (p *Panicking) Panics() int { return int(p.count.Load()) }

// Enabled reports true, so the handler sees every record.
func (p *Panicking) Enabled(context.Context, slog.Level) bool { return true }

// Handle panics at a record p is set to and passes the others on.
func (p *Panicking) Handle(ctx context.Context, rec slog.Record) error {
	if p.msg == "" || rec.Message == p.msg {
		if !p.once {
			p.count.Add(1)
			panic("the log handler broke")
		}
		if p.count.CompareAndSwap(0, 1) {
			panic("the log handler broke")
		}
	}
	if p.next == nil {
		return nil
	}
	return p.next.Handle(ctx, rec) //nolint:wrapcheck // the wrapped handler's own error
}

// WithAttrs returns a copy of p whose wrapped handler has attrs.
func (p *Panicking) WithAttrs(attrs []slog.Attr) slog.Handler {
	return p.derive(func(h slog.Handler) slog.Handler { return h.WithAttrs(attrs) })
}

// WithGroup returns a copy of p whose wrapped handler opens the group name.
func (p *Panicking) WithGroup(name string) slog.Handler {
	return p.derive(func(h slog.Handler) slog.Handler { return h.WithGroup(name) })
}

func (p *Panicking) derive(step func(slog.Handler) slog.Handler) *Panicking {
	c := *p
	if c.next != nil {
		c.next = step(c.next)
	}
	return &c
}
