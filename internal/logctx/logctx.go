// Package logctx carries a *slog.Logger in a context.
package logctx

import (
	"context"
	"log/slog"
)

type key struct{}

// discard is the logger of a context that carries none.
var discard = slog.New(slog.DiscardHandler)

// Into returns a copy of ctx that carries l; a nil l carries a logger that discards.
func Into(ctx context.Context, l *slog.Logger) context.Context {
	return context.WithValue(ctx, key{}, OrDiscard(l))
}

// From returns the logger ctx carries, or one that discards.
func From(ctx context.Context) *slog.Logger {
	if l, ok := ctx.Value(key{}).(*slog.Logger); ok {
		return l
	}
	return discard
}

// OrDiscard returns l, or a logger that discards when l is nil.
func OrDiscard(l *slog.Logger) *slog.Logger {
	if l == nil {
		return discard
	}
	return l
}
