// Package producer turns the snapshot into OTel metric data.
package producer

import (
	"context"
	"log/slog"
	"math"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/instrumentation"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/gabrosys/pgotlp/export"
	"github.com/gabrosys/pgotlp/internal/clock"
	"github.com/gabrosys/pgotlp/internal/logctx"
	"github.com/gabrosys/pgotlp/internal/snapshot"
	"github.com/gabrosys/pgotlp/internal/version"
	"github.com/gabrosys/pgotlp/queries"
	"github.com/gabrosys/pgotlp/safe"
)

// ExtraKey is the key the samples of a producer's extra are counted under when dropped.
var ExtraKey = snapshot.Key{Query: "extra"}

// Snapshot is an sdkmetric.Producer over the snapshot. It never returns an error: ManualReader.Collect
// joins a Producer error into its own, and Loop.tick exports nothing from a failed Collect.
type Snapshot struct {
	store   *snapshot.Store
	onDrops func(map[snapshot.Key]map[queries.DropReason]int)
	extra   func() []queries.Sample
	running atomic.Bool // an extra call has not returned
	late    atomic.Bool // a skip was logged and no call has returned in time since
}

// New returns a Snapshot reading store. onDrops may be nil; it receives the series dropped
// per Key and reason once per Produce when there are any: duplicate for a repeated series or a kind
// that conflicts with the metric's first, conversion for a histogram without data or an unknown kind.
// extra, when not nil, is called once per Produce on a goroutine of its own; its samples join the snapshot's
// points of the same name. An extra counter or histogram keeps its Start as its start time.
// Produce waits for extra until half the time left before ctx's deadline, or until ctx ends; a call still running
// then, or one that panics (safe.Call), drops only its samples, and no other call starts until it returns.
// Produce itself never fails.
// An extra sample wins over a snapshot series of its name and labels, or of its name and another kind;
// the snapshot's series counts as a duplicate. Of repeated extra samples the first is kept. Extra samples
// beyond the room the store's cap leaves are dropped as DropSeriesTotal under ExtraKey.
func New(
	store *snapshot.Store, onDrops func(map[snapshot.Key]map[queries.DropReason]int),
	extra func() []queries.Sample,
) *Snapshot {
	return &Snapshot{store: store, onDrops: onDrops, extra: extra}
}

// extraSamples returns the samples of extra, or none when it panics or has not returned halfway to ctx's
// deadline: the export keeps the other half.
func (p *Snapshot) extraSamples(ctx context.Context) []queries.Sample {
	logger := logctx.From(ctx)
	if deadline, ok := ctx.Deadline(); ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, time.Until(deadline)/2)
		defer cancel()
	}
	if !p.running.CompareAndSwap(false, true) {
		p.skipped(logger)
		return nil
	}
	done := make(chan []queries.Sample, 1)
	go func() {
		var samples []queries.Sample
		safe.Call(logger, "extra samples", func() { samples = p.extra() })
		p.running.Store(false)
		done <- samples
	}()
	select {
	case samples := <-done:
		if p.late.CompareAndSwap(true, false) {
			logger.Info("extra samples in time again")
		}
		return samples
	case <-ctx.Done():
		p.skipped(logger)
		return nil
	}
}

// skipped logs the first collection that exports no extra samples because a call is still running.
func (p *Snapshot) skipped(logger *slog.Logger) {
	if p.late.CompareAndSwap(false, true) {
		logger.Warn("extra samples skipped", "reason", "Extra did not return in time")
	}
}

// metricBuilder collects the data points of one metric name.
type metricBuilder struct {
	name, description string
	kind              queries.Kind
	scalars           []metricdata.DataPoint[float64]
	histograms        []metricdata.HistogramDataPoint[float64]
}

// Produce converts the snapshot into one ScopeMetrics.
func (p *Snapshot) Produce(ctx context.Context) ([]metricdata.ScopeMetrics, error) {
	var extra []queries.Sample
	if p.extra != nil {
		extra = p.extraSamples(ctx)
	}
	points, duplicates := p.store.Points()
	drops := make(map[snapshot.Key]map[queries.DropReason]int)
	drop := func(k snapshot.Key, reason queries.DropReason, n int) {
		if drops[k] == nil {
			drops[k] = make(map[queries.DropReason]int)
		}
		drops[k][reason] += n
	}
	for k, n := range duplicates {
		drop(k, queries.DropDuplicate, n)
	}
	now := clock.Now()

	all := make([]snapshot.Point, 0, len(extra)+len(points))
	extraIDs := make(map[string]struct{}, len(extra))
	room, capped := p.store.Room()
	for _, s := range extra {
		id := queries.SeriesID(s.Metric, s.Labels)
		if _, dup := extraIDs[id]; dup {
			continue
		}
		if capped && len(extraIDs) >= room {
			drop(ExtraKey, queries.DropSeriesTotal, 1)
			continue
		}
		extraIDs[id] = struct{}{}
		pt := snapshot.Point{
			Metric: s.Metric, Description: s.Description, Kind: s.Kind, Labels: s.Labels, Value: s.Value, Histogram: s.Histogram,
		}
		// A gauge has no start time.
		if s.Kind != queries.KindGauge {
			pt.Start = s.Start
		}
		all = append(all, pt)
	}
	for _, pt := range points {
		if _, dup := extraIDs[pt.ID]; dup {
			drop(pt.Key, queries.DropDuplicate, 1)

			continue
		}
		all = append(all, pt)
	}

	var order []*metricBuilder
	byName := make(map[string]*metricBuilder)
	for _, pt := range all {
		if pt.Kind != queries.KindCounter && pt.Kind != queries.KindGauge && pt.Kind != queries.KindHistogram {
			drop(pt.Key, queries.DropConversion, 1)

			continue
		}
		b, ok := byName[pt.Metric]
		switch {
		case !ok:
			b = &metricBuilder{name: pt.Metric, description: pt.Description, kind: pt.Kind}
			byName[pt.Metric] = b
			order = append(order, b)
		case b.kind != pt.Kind:
			drop(pt.Key, queries.DropDuplicate, 1)

			continue
		}

		attrs := labelSet(pt.Labels)
		if pt.Kind == queries.KindHistogram {
			if pt.Histogram == nil {
				drop(pt.Key, queries.DropConversion, 1)

				continue
			}
			b.histograms = append(b.histograms, histogramPoint(pt, attrs, now))

			continue
		}
		b.scalars = append(b.scalars, metricdata.DataPoint[float64]{
			Attributes: attrs,
			StartTime:  pt.Start,
			Time:       now,
			Value:      pt.Value,
		})
	}

	if len(drops) > 0 && p.onDrops != nil {
		p.onDrops(drops)
	}

	metrics := make([]metricdata.Metrics, 0, len(order))
	for _, b := range order {
		if m, ok := b.build(); ok {
			metrics = append(metrics, m)
		}
	}
	if len(metrics) == 0 {
		return nil, nil
	}

	return []metricdata.ScopeMetrics{{
		Scope:   instrumentation.Scope{Name: export.ScopeName, Version: version.Version},
		Metrics: metrics,
	}}, nil
}

// build returns the metric and false when it holds no data point or has an unknown kind.
func (b *metricBuilder) build() (metricdata.Metrics, bool) {
	m := metricdata.Metrics{Name: b.name, Description: b.description}
	switch b.kind {
	case queries.KindCounter:
		m.Data = metricdata.Sum[float64]{
			DataPoints:  b.scalars,
			Temporality: metricdata.CumulativeTemporality,
			IsMonotonic: true,
		}
	case queries.KindGauge:
		m.Data = metricdata.Gauge[float64]{DataPoints: b.scalars}
	case queries.KindHistogram:
		m.Data = metricdata.Histogram[float64]{
			DataPoints:  b.histograms,
			Temporality: metricdata.CumulativeTemporality,
		}
	default:
		return m, false
	}

	return m, len(b.scalars)+len(b.histograms) > 0
}

func labelSet(labels []queries.Label) attribute.Set {
	kvs := make([]attribute.KeyValue, len(labels))
	for i, l := range labels {
		kvs[i] = attribute.String(l.Key, l.Value)
	}

	return attribute.NewSet(kvs...)
}

// histogramPoint converts cumulative bucket counts to OTLP per-bucket counts. OTLP needs
// len(BucketCounts) == len(Bounds)+1, so an explicit +Inf bound is dropped and the overflow
// bucket is what remains of Count.
func histogramPoint(pt snapshot.Point, attrs attribute.Set, now time.Time) metricdata.HistogramDataPoint[float64] {
	h := pt.Histogram
	bounds, cumulative := h.Bounds, h.Cumulative
	if n := len(bounds); n > 0 && math.IsInf(bounds[n-1], 1) {
		bounds = bounds[:n-1]
		if len(cumulative) >= n {
			cumulative = cumulative[:n-1]
		}
	}

	counts := make([]uint64, len(bounds)+1)
	var prev uint64
	for i := range bounds {
		if i >= len(cumulative) {
			break
		}
		counts[i] = satSub(cumulative[i], prev)
		prev = cumulative[i]
	}
	counts[len(bounds)] = satSub(h.Count, prev)

	return metricdata.HistogramDataPoint[float64]{
		Attributes:   attrs,
		StartTime:    pt.Start,
		Time:         now,
		Count:        h.Count,
		Bounds:       bounds,
		BucketCounts: counts,
		Sum:          h.Sum,
	}
}

// satSub returns a-b, or 0 when b is larger.
func satSub(a, b uint64) uint64 {
	if a < b {
		return 0
	}

	return a - b
}
