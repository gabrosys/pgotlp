package export

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"time"

	sdklog "go.opentelemetry.io/otel/sdk/log"

	"github.com/gabrosys/pgotlp/internal/clock"
	"github.com/gabrosys/pgotlp/internal/logctx"
	"github.com/gabrosys/pgotlp/safe"
	"github.com/gabrosys/pgotlp/selfmetrics"
)

// dropExport is the drop reason of records an export dropped.
const dropExport = "export"

// signalStats are the self-metrics of the queue and loop of one signal: events or server logs.
type signalStats struct {
	name           string // "event" or "log", in log messages
	queueBytes     func(n int)
	export         func(r selfmetrics.ExportRecord)
	dropped        func(k selfmetrics.QueryDatabase, n int) // records an export dropped
	retainEndpoint func(componentType, address string, port int)
}

func eventStats(s *selfmetrics.Stats) signalStats {
	return signalStats{
		name:       "event",
		queueBytes: s.EventQueueBytes,
		export:     s.EventExport,
		dropped: func(k selfmetrics.QueryDatabase, n int) {
			s.EventDropped(k.Query, k.Database, dropExport, n)
		},
		retainEndpoint: s.RetainEventEndpoint,
	}
}

func logStats(s *selfmetrics.Stats) signalStats {
	return signalStats{
		name:           "log",
		queueBytes:     s.LogQueueBytes,
		export:         s.LogExport,
		dropped:        func(_ selfmetrics.QueryDatabase, n int) { s.LogDropped(dropExport, n) },
		retainEndpoint: s.RetainLogEndpoint,
	}
}

// EventLoop sends an event or server log queue through one exporter on its own tick, one export at a time.
// A new exporter, export interval or request size takes a new EventLoop on the same queue.
type EventLoop struct {
	queue      *EventQueue
	exp        *LogExporter
	rnd        *rand.Rand // used by Run only
	stats      signalStats
	interval   time.Duration
	maxRecords int
	afterTick  func() // nil means none

	lastFailure string // the error.type of the last failed request, "" while requests succeed; Run only
}

// NewEventLoop returns an EventLoop that sends q through exp once per interval, at most maxRecords records per request.
func NewEventLoop(
	q *EventQueue, exp *LogExporter, rnd *rand.Rand, stats *selfmetrics.Stats, interval time.Duration, maxRecords int,
) *EventLoop {
	return &EventLoop{queue: q, exp: exp, rnd: rnd, stats: eventStats(stats), interval: interval, maxRecords: max(maxRecords, 1)}
}

// NewLogLoop returns an EventLoop that sends q, a queue of NewLogQueue, through exp, an exporter of
// NewLogsExporter, once per interval, at most maxRecords records per request, and reports to stats the
// logs export self-metrics.
func NewLogLoop(
	q *EventQueue, exp *LogExporter, rnd *rand.Rand, stats *selfmetrics.Stats, interval time.Duration, maxRecords int,
) *EventLoop {
	return &EventLoop{queue: q, exp: exp, rnd: rnd, stats: logStats(stats), interval: interval, maxRecords: max(maxRecords, 1)}
}

// AfterTick makes the loop call fn at the end of each tick and after the last export, once the records that were
// sent have left the queue. fn must not block. Call it before Run.
func (l *EventLoop) AfterTick(fn func()) { l.afterTick = fn }

// Run exports after a random offset below one interval and then once per interval, until ctx ends.
// It then makes one last export within the per-attempt timeout and shuts the exporter down. An interval
// that is not positive returns an error at once.
func (l *EventLoop) Run(ctx context.Context) error {
	defer l.finish(ctx)
	if l.interval <= 0 {
		return fmt.Errorf("%s export interval %s: must be positive", l.stats.name, l.interval)
	}
	logger := logctx.From(ctx)
	l.stats.retainEndpoint(l.exp.ComponentType(), l.exp.address, l.exp.port)

	next := clock.Now().Add(time.Duration(l.rnd.Int64N(int64(l.interval))))
	for sleepUntil(ctx, next) {
		at := next
		safe.Call(logger, l.stats.name+" export tick", func() {
			tctx, cancel := context.WithTimeout(ctx, at.Add(l.interval*9/10).Sub(clock.Now()))
			defer cancel()
			l.drain(tctx)
		})
		// Ticks that passed during the export are skipped: the next one sends what they would have.
		next = at.Add(l.interval)
		if now := clock.Now(); !next.After(now) {
			next = next.Add((now.Sub(next)/l.interval + 1) * l.interval)
		}
	}
	return nil
}

// finish makes one last export within the per-attempt timeout and shuts the exporter down.
func (l *EventLoop) finish(ctx context.Context) {
	logger := logctx.From(ctx)
	fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), l.exp.s.Timeout)
	defer cancel()
	safe.Call(logger, "last "+l.stats.name+" export", func() { l.drain(fctx) })
	sctx, scancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownTimeout)
	defer scancel()
	if err := l.exp.Shutdown(sctx); err != nil {
		logger.Error("shut down "+l.stats.name+"s exporter", "error", err, "otel.component.type", l.exp.ComponentType())
	}
}

// drain sends the queued records in requests until the queue is empty or a request fails transiently.
func (l *EventLoop) drain(ctx context.Context) {
	if l.afterTick != nil {
		defer l.afterTick()
	}
	l.queue.sending.Lock()
	defer l.queue.sending.Unlock()
	// The records queued now; later ones wait for the next drain.
	left := l.queue.Len()
	for left > 0 {
		batch, keys := l.queue.next(left, l.maxRecords, l.exp.maxRequest())
		done, stop := l.send(ctx, batch, keys)
		l.queue.remove(done)
		left -= done
		if stop {
			return
		}
	}
}

// send exports batch, whose records came from the queries and databases keys, and returns how many leave the
// queue: all of them once accepted, rejected or refused for good, and none of a request that fails transiently,
// which stops the export. A request the SDK refuses as too large is sent in two halves.
func (l *EventLoop) send(ctx context.Context, batch []sdklog.Record, keys []selfmetrics.QueryDatabase) (done int, stop bool) {
	logger := logctx.From(ctx)
	err := l.exp.export(ctx, batch)
	if err != nil && errors.Is(ctx.Err(), context.Canceled) {
		return 0, true // a stop cut the request short; the last export sends the records
	}
	rec := selfmetrics.ExportRecord{
		Outcome: selfmetrics.OutcomeOK, At: clock.Now(), Points: len(batch),
		ComponentType: l.exp.ComponentType(), ServerAddress: l.exp.address, ServerPort: l.exp.port,
	}
	errorType, rejected := classify(err)
	switch {
	case err == nil:
		l.recovered(logger)
	case errorType == errorTypeRejected:
		rec.Rejected = min(rejected, len(batch))
		l.failed(errorType, func() {
			logger.Info(l.stats.name+" export partially rejected", "rejected", rejected, "error", err.Error())
		})
	case errors.Is(err, errAnswerUnread):
		l.failed(answerUnread, func() { logger.Warn("export "+l.stats.name+"s", "error", err.Error()) })
	case errorType == errorTypeTooLarge && len(batch) > 1:
		half := (len(batch) + 1) / 2
		if done, stop = l.send(ctx, batch[:half], keys[:half]); stop {
			return done, true
		}
		rest, stop := l.send(ctx, batch[half:], keys[half:])
		return done + rest, stop
	default:
		rec.Outcome, rec.ErrorType = selfmetrics.OutcomeError, errorType
		gone := errorType == errorTypeTooLarge || permanent(err)
		l.failed(errorType, func() {
			logger.Error("export "+l.stats.name+"s", "error", err, "error.type", errorType, "dropped", gone)
		})
		l.stats.export(rec)
		if !gone {
			return 0, true
		}
		dropped := map[selfmetrics.QueryDatabase]int{}
		for _, k := range keys {
			dropped[k]++
		}
		for k, n := range dropped {
			l.stats.dropped(k, n)
		}
		return len(batch), false
	}
	l.stats.export(rec)
	return len(batch), false
}

// failed logs with logFn unless the last failed request had the same error type.
func (l *EventLoop) failed(errorType string, logFn func()) {
	if errorType == l.lastFailure {
		return
	}
	l.lastFailure = errorType
	logFn()
}

// recovered logs the first accepted request after a failed one.
func (l *EventLoop) recovered(logger *slog.Logger) {
	if l.lastFailure != "" {
		l.lastFailure = ""
		logger.Info(l.stats.name + " export recovered")
	}
}
