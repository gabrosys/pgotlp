package selfmetrics

import (
	"context"
	"fmt"

	"go.opentelemetry.io/otel/sdk/metric/exemplar"

	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
)

const (
	// OperationDuration is the export duration histogram, recorded through the SDK.
	OperationDuration = "otel.sdk.exporter.operation.duration"
)

// cardinalityLimit is the most series one instrument reports per collection (the SDK default is 2000).
const cardinalityLimit = 10000

// NewMeterProvider returns a MeterProvider over reader with the catalogue's views followed by views,
// exemplars off and a cardinality limit of 10000. A caller's views shape the instruments it adds.
func NewMeterProvider(reader sdkmetric.Reader, views ...sdkmetric.View) *sdkmetric.MeterProvider {
	return sdkmetric.NewMeterProvider(
		sdkmetric.WithReader(reader),
		sdkmetric.WithView(append(catalogueViews(), views...)...),
		sdkmetric.WithExemplarFilter(exemplar.AlwaysOffFilter),
		sdkmetric.WithCardinalityLimit(cardinalityLimit),
	)
}

// catalogueViews returns the views a MeterProvider needs for the catalogue: the duration
// histogram has no bucket boundaries, which an instrument option cannot express.
func catalogueViews() []sdkmetric.View {
	single := sdkmetric.Stream{Aggregation: sdkmetric.AggregationExplicitBucketHistogram{Boundaries: []float64{}}}
	return []sdkmetric.View{
		sdkmetric.NewView(sdkmetric.Instrument{Name: OperationDuration}, single),
	}
}

// hasReader reports whether points knows the metric called name.
func (s *Stats) hasReader(name string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	_, ok := s.points(name)

	return ok
}

type observed struct {
	name    string
	counter metric.Int64Observable
	gauge   metric.Float64Observable
}

// Register creates one observable instrument per engine catalogue entry that reads s,
// and the synchronous operation duration histogram that Export records into.
func Register(m metric.Meter, s *Stats) error {
	return register(m, s, byComponent(ComponentEngine))
}

// RegisterExport is Register over the export metrics only.
func RegisterExport(m metric.Meter, s *Stats) error {
	return register(m, s, byComponent(ComponentExport))
}

// register is Register over the given metrics. It fails for a counter or gauge that s
// has no reader for, so the callback never returns an error.
func register(m metric.Meter, s *Stats, ms []Metric) error {
	var obs []observed
	var instruments []metric.Observable
	for _, def := range ms {
		switch def.Instrument {
		case InstrumentCounter:
			if !s.hasReader(def.Name) {
				return fmt.Errorf("metric %s: no reader", def.Name)
			}
			c, err := m.Int64ObservableCounter(def.Name, metric.WithUnit(def.Unit), metric.WithDescription(def.Description))
			if err != nil {
				return fmt.Errorf("create counter %s: %w", def.Name, err)
			}
			obs = append(obs, observed{name: def.Name, counter: c})
			instruments = append(instruments, c)
		case InstrumentGauge:
			if !s.hasReader(def.Name) {
				return fmt.Errorf("metric %s: no reader", def.Name)
			}
			g, err := m.Float64ObservableGauge(def.Name, metric.WithUnit(def.Unit), metric.WithDescription(def.Description))
			if err != nil {
				return fmt.Errorf("create gauge %s: %w", def.Name, err)
			}
			obs = append(obs, observed{name: def.Name, gauge: g})
			instruments = append(instruments, g)
		case InstrumentHistogram:
			if def.Name != OperationDuration {
				return fmt.Errorf("histogram %s: no recorder", def.Name)
			}
			h, err := m.Float64Histogram(def.Name,
				metric.WithUnit(def.Unit), metric.WithDescription(def.Description))
			if err != nil {
				return fmt.Errorf("create histogram %s: %w", def.Name, err)
			}
			s.mu.Lock()
			s.duration = h
			s.mu.Unlock()
		default:
			return fmt.Errorf("metric %s: unknown instrument %q", def.Name, def.Instrument)
		}
	}

	// The callback lives as long as the MeterProvider.
	_, err := m.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		s.mu.RLock()
		defer s.mu.RUnlock()
		for _, ob := range obs {
			pts, _ := s.points(ob.name) // register guarantees ok
			for _, p := range pts {
				opt := metric.WithAttributes(p.attrs...)
				if ob.counter != nil {
					o.ObserveInt64(ob.counter, int64(p.value), opt)
				} else {
					o.ObserveFloat64(ob.gauge, p.value, opt)
				}
			}
		}
		return nil
	}, instruments...)
	if err != nil {
		return fmt.Errorf("register callback: %w", err)
	}
	return nil
}
