// Package metrictest reads the metrics an OpenTelemetry SDK reader collected, for tests.
package metrictest

import (
	"slices"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// Point is one data point of a metric: its attributes and its value, or its count for a histogram.
type Point struct {
	Attributes attribute.Set
	Value      float64
}

// Metrics returns the metrics of rm in the scopes named scopes, or in every scope without one, in order.
func Metrics(rm metricdata.ResourceMetrics, scopes ...string) []metricdata.Metrics {
	var out []metricdata.Metrics
	for _, sm := range rm.ScopeMetrics {
		if len(scopes) == 0 || slices.Contains(scopes, sm.Scope.Name) {
			out = append(out, sm.Metrics...)
		}
	}
	return out
}

// Points returns the data points of a Sum or Gauge of int64 or float64, or of a float64 Histogram, in order.
func Points(m metricdata.Metrics) []Point {
	var out []Point
	switch d := m.Data.(type) {
	case metricdata.Sum[int64]:
		for _, p := range d.DataPoints {
			out = append(out, Point{p.Attributes, float64(p.Value)})
		}
	case metricdata.Sum[float64]:
		for _, p := range d.DataPoints {
			out = append(out, Point{p.Attributes, p.Value})
		}
	case metricdata.Gauge[int64]:
		for _, p := range d.DataPoints {
			out = append(out, Point{p.Attributes, float64(p.Value)})
		}
	case metricdata.Gauge[float64]:
		for _, p := range d.DataPoints {
			out = append(out, Point{p.Attributes, p.Value})
		}
	case metricdata.Histogram[float64]:
		for _, p := range d.DataPoints {
			out = append(out, Point{p.Attributes, float64(p.Count)})
		}
	}
	return out
}

// Values returns the values of the points of every metric called name in rm, in order.
func Values(rm metricdata.ResourceMetrics, name string) []float64 {
	var out []float64
	for _, m := range Metrics(rm) {
		if m.Name != name {
			continue
		}
		for _, p := range Points(m) {
			out = append(out, p.Value)
		}
	}
	return out
}

// Value returns the value of the point of the metric called name whose attribute set is exactly attrs.
func Value(rm metricdata.ResourceMetrics, name string, attrs ...attribute.KeyValue) (float64, bool) {
	want := attribute.NewSet(attrs...)
	for _, m := range Metrics(rm) {
		if m.Name != name {
			continue
		}
		for _, p := range Points(m) {
			if p.Attributes.Equals(&want) {
				return p.Value, true
			}
		}
	}
	return 0, false
}
