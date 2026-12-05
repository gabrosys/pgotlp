package engine

import (
	"context"

	"go.opentelemetry.io/otel/sdk/resource"

	"github.com/gabrosys/pgotlp/events"
	"github.com/gabrosys/pgotlp/export"
	"github.com/gabrosys/pgotlp/selfmetrics"
)

// NewRunQueue returns the events.Queue a run gets, over a new queue of at most maxBytes.
func NewRunQueue(ctx context.Context, maxBytes int) (events.Queue, *export.EventQueue) {
	q := export.NewEventQueue(maxBytes, selfmetrics.NewStats())
	return runQueue{ctx: ctx, sink: &eventSink{pipeline: export.NewEventPipeline(resource.Empty()), queue: q}}, q
}
