// Package logtest records log lines for tests.
package logtest

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"sync"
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
	attrs []slog.Attr
	group string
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
	th = th.WithAttrs(h.attrs)
	if h.group != "" {
		th = th.WithGroup(h.group)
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
	c := *h
	c.attrs = append(append([]slog.Attr(nil), h.attrs...), attrs...)
	return &c
}

func (h *handler) WithGroup(name string) slog.Handler {
	c := *h
	c.group = name
	return &c
}

// Func returns a logger at info level that passes each record, as one text line without the time, to f.
func Func(f func(line string)) *slog.Logger {
	r := &Recorder{}
	return slog.New(&handler{r: r, level: slog.LevelInfo, sink: f})
}
