package engine_test

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/gabrosys/pgotlp/engine"
	"github.com/gabrosys/pgotlp/settings"
)

// brokenWatch has nothing to run, and its Watch fails.
type brokenWatch struct{ calls *atomic.Int32 }

func (brokenWatch) Name() string { return "broken watch" }
func (brokenWatch) Settings() (settings.Settings, []byte, error) {
	return settings.Settings{}, nil, engine.ErrNoConfiguration
}
func (brokenWatch) ReadFile(string) ([]byte, error) { return nil, errors.New("no file") }
func (brokenWatch) Sensitive(string) bool           { return false }
func (c brokenWatch) Watch(context.Context, func() []string, func()) error {
	c.calls.Add(1)
	return errors.New("the watch broke")
}

// panicAt is a log handler that panics at the message msg.
type panicAt struct {
	slog.Handler
	msg string
}

func (panicAt) Enabled(context.Context, slog.Level) bool { return true }

func (p panicAt) Handle(_ context.Context, r slog.Record) error {
	if r.Message == p.msg {
		panic("the log handler broke")
	}
	return nil
}
func (p panicAt) WithAttrs([]slog.Attr) slog.Handler { return p }
func (p panicAt) WithGroup(string) slog.Handler      { return p }

var _ = It("Run survives a log handler that panics when the watch of the configuration fails", func(ctx SpecContext) {
	calls := new(atomic.Int32)
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		done <- engine.Run(runCtx, engine.Options{
			Config: brokenWatch{calls: calls},
			Logger: slog.New(panicAt{Handler: slog.DiscardHandler, msg: "watch the configuration"}),
		})
	}()
	Eventually(calls.Load).WithTimeout(20 * time.Second).Should(BeNumerically(">=", 2))
	cancel()
	Eventually(done).WithTimeout(10 * time.Second).Should(Receive(BeNil()))
}, SpecTimeout(time.Minute))
