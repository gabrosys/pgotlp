package export

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"time"

	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/sdk/resource"

	"github.com/gabrosys/pgotlp/internal/clock"
	"github.com/gabrosys/pgotlp/internal/logctx"
	"github.com/gabrosys/pgotlp/safe"
	"github.com/gabrosys/pgotlp/selfmetrics"
)

// Loop collects from a ManualReader and exports through one exporter on its own tick, one export at a time.
// A new exporter, interval or request size takes a new Loop.
type Loop struct {
	reader    *sdkmetric.ManualReader
	res       *resource.Resource
	rnd       *rand.Rand // used by Run only
	stats     *selfmetrics.Stats
	exp       *Exporter
	interval  time.Duration
	maxPoints int

	lastFailure string // the kind of the last failed export, "" while exports succeed; Run only
	tickFailed  bool   // an export of the running tick failed; Run only
}

// failureCollect is the lastFailure of a collection that failed.
const failureCollect = "collect"

// NewLoop returns a Loop that exports what reader collects through exp with res as the resource,
// once per interval and at most maxPoints points per request.
func NewLoop(reader *sdkmetric.ManualReader, res *resource.Resource, rnd *rand.Rand, stats *selfmetrics.Stats, exp *Exporter, interval time.Duration, maxPoints int) *Loop {
	return &Loop{reader: reader, res: res, rnd: rnd, stats: stats, exp: exp, interval: interval, maxPoints: maxPoints}
}

// Run exports after a random offset below one interval and then once per interval, until ctx ends.
// It then shuts the exporter down. An interval that is not positive returns an error at once.
func (l *Loop) Run(ctx context.Context) error {
	defer l.shutdown(ctx)
	if l.interval <= 0 {
		return fmt.Errorf("metrics export interval %s: must be positive", l.interval)
	}
	l.stats.RetainEndpoint(l.exp.ComponentType(), l.exp.address, l.exp.port)

	next := clock.Now().Add(time.Duration(l.rnd.Int64N(int64(l.interval))))
	for {
		if !sleepUntil(ctx, next) {
			return nil
		}
		at := next
		started := clock.Now()
		if safe.Call(logctx.From(ctx), "export tick", func() { l.tick(ctx, at) }) {
			rec := l.record(selfmetrics.OutcomeError)
			rec.Duration = clock.Since(started)
			rec.ErrorType = errorTypeOther
			l.stats.Export(ctx, rec)
		}

		next = at.Add(l.interval)
		for end := clock.Now(); !next.After(end); next = next.Add(l.interval) {
			l.stats.Export(ctx, l.record(selfmetrics.OutcomeSkipped))
		}
	}
}

// sleepUntil waits for t and reports false when ctx ends first.
func sleepUntil(ctx context.Context, t time.Time) bool {
	d := t.Sub(clock.Now())
	if d <= 0 {
		return ctx.Err() == nil
	}
	timer := clock.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C():
		return true
	case <-ctx.Done():
		return false
	}
}

// record returns the ExportRecord of an export with outcome o, stamped with the time and the endpoint.
func (l *Loop) record(o selfmetrics.Outcome) selfmetrics.ExportRecord {
	return selfmetrics.ExportRecord{
		Outcome:       o,
		At:            clock.Now(),
		ComponentType: l.exp.ComponentType(),
		ServerAddress: l.exp.address,
		ServerPort:    l.exp.port,
	}
}

// tick collects and exports the batches in order under one deadline of at + 0.9 × interval.
func (l *Loop) tick(ctx context.Context, at time.Time) {
	ctx, cancel := context.WithTimeout(ctx, at.Add(l.interval*9/10).Sub(clock.Now()))
	defer cancel()
	logger := logctx.From(ctx)

	l.tickFailed = false // tick's state is touched only by Run's goroutine
	start := clock.Now()
	rm := &metricdata.ResourceMetrics{}
	if err := l.reader.Collect(ctx, rm); err != nil {
		l.failed(failureCollect, func() { logger.Error("collect metrics", "error", err) })
		rec := l.record(selfmetrics.OutcomeError)
		rec.Duration = clock.Since(start)
		rec.ErrorType = errorTypeOther
		l.stats.Export(ctx, rec)
		return
	}
	rm.Resource = l.res
	l.dropOtherEndpoints(rm)

	for _, b := range split(rm, l.maxPoints) {
		l.send(ctx, b)
	}
	if !l.tickFailed && l.lastFailure != "" {
		l.lastFailure = ""
		logger.Info("export recovered")
	}
}

// send exports b and records the outcome. A request the SDK refuses as too large, with more than
// one point, is sent in two halves under the same tick deadline, so the parts never outlast 0.9 × interval.
func (l *Loop) send(ctx context.Context, b *metricdata.ResourceMetrics) {
	logger := logctx.From(ctx)
	start := clock.Now()
	// Past the tick deadline, or after a stop, the request is not built.
	status, err := 0, ctx.Err()
	if err == nil {
		status, err = l.exp.export(ctx, b)
	}
	if err != nil && errors.Is(ctx.Err(), context.Canceled) {
		l.tickFailed = true // a stop cut the request short: neither a failure nor a recovery
		return
	}
	rec := l.record(selfmetrics.OutcomeOK)
	rec.Duration = clock.Since(start)
	rec.Points = points(b)
	rec.HTTPStatusCode = status
	if err != nil {
		errorType, rejected := classify(err)
		switch {
		case errorType == errorTypeTooLarge && rec.Points > 1 && ctx.Err() == nil:
			for _, part := range split(b, (rec.Points+1)/2) {
				l.send(ctx, part)
			}
			return
		case errorType == errorTypeRejected:
			rec.Rejected = min(rejected, rec.Points)
			l.failed(errorTypeRejected, func() {
				logger.Info("export partially rejected", "rejected", rejected, "error", err.Error())
			})
		case errors.Is(err, errAnswerUnread):
			l.failed(answerUnread, func() { logger.Warn("export metrics", "error", err.Error()) })
		default:
			rec.Outcome = selfmetrics.OutcomeError
			rec.ErrorType = errorType
			l.failed(errorType, func() { logger.Error("export metrics", "error", err, "error.type", errorType) })
		}
	}
	l.stats.Export(ctx, rec)
}

// failed marks the tick failed and calls logFn unless the last failed export was of the same kind.
func (l *Loop) failed(kind string, logFn func()) {
	l.tickFailed = true
	if kind == l.lastFailure {
		return
	}
	l.lastFailure = kind
	logFn()
}

// dropOtherEndpoints removes the duration points of earlier exporters, which the SDK histogram keeps.
func (l *Loop) dropOtherEndpoints(rm *metricdata.ResourceMetrics) {
	want := map[attribute.Key]attribute.Value{
		"otel.component.type": attribute.StringValue(l.exp.ComponentType()),
		"server.address":      attribute.StringValue(l.exp.address),
		"server.port":         attribute.IntValue(l.exp.port),
	}
	other := func(set attribute.Set) bool {
		for k, v := range want {
			if got, ok := set.Value(k); !ok || got != v {
				return true
			}
		}
		return false
	}
	for i := range rm.ScopeMetrics {
		ms := rm.ScopeMetrics[i].Metrics
		for j := range ms {
			if h, ok := ms[j].Data.(metricdata.Histogram[float64]); ok && ms[j].Name == selfmetrics.OperationDuration {
				h.DataPoints = slices.DeleteFunc(h.DataPoints, func(dp metricdata.HistogramDataPoint[float64]) bool {
					return other(dp.Attributes)
				})
				ms[j].Data = h
			}
		}
		rm.ScopeMetrics[i].Metrics = slices.DeleteFunc(ms, func(m metricdata.Metrics) bool {
			return m.Name == selfmetrics.OperationDuration && pointCount(m.Data) == 0
		})
	}
}

// points counts the data points in rm.
func points(rm *metricdata.ResourceMetrics) int {
	n := 0
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			n += pointCount(m.Data)
		}
	}
	return n
}

// shutdown stops the exporter within shutdownTimeout and logs a failure.
func (l *Loop) shutdown(ctx context.Context) {
	sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownTimeout)
	defer cancel()
	if err := l.exp.Shutdown(sctx); err != nil {
		logctx.From(ctx).Error("shut down exporter", "error", err, "otel.component.type", l.exp.ComponentType())
	}
}
