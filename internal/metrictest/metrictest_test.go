package metrictest_test

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/instrumentation"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/gabrosys/pgotlp/internal/metrictest"
)

var (
	db   = attribute.String("database", "app")
	both = attribute.NewSet(db, attribute.String("query", "q"))
	only = attribute.NewSet(db)
)

// collection holds one metric of each kind in scope "a" and a gauge of the same name as the int64 sum in scope "b".
func collection() metricdata.ResourceMetrics {
	return metricdata.ResourceMetrics{ScopeMetrics: []metricdata.ScopeMetrics{
		{Scope: instrumentation.Scope{Name: "a"}, Metrics: []metricdata.Metrics{
			{Name: "sum_int", Data: metricdata.Sum[int64]{DataPoints: []metricdata.DataPoint[int64]{
				{Attributes: both, Value: 3}, {Attributes: only, Value: 4},
			}}},
			{Name: "sum_float", Data: metricdata.Sum[float64]{DataPoints: []metricdata.DataPoint[float64]{{Attributes: only, Value: 1.5}}}},
			{Name: "gauge_int", Data: metricdata.Gauge[int64]{DataPoints: []metricdata.DataPoint[int64]{{Attributes: only, Value: 7}}}},
			{Name: "gauge_float", Data: metricdata.Gauge[float64]{DataPoints: []metricdata.DataPoint[float64]{{Attributes: only, Value: 2.5}}}},
			{Name: "histogram", Data: metricdata.Histogram[float64]{DataPoints: []metricdata.HistogramDataPoint[float64]{{Attributes: only, Count: 9}}}},
		}},
		{Scope: instrumentation.Scope{Name: "b"}, Metrics: []metricdata.Metrics{
			{Name: "sum_int", Data: metricdata.Gauge[float64]{DataPoints: []metricdata.DataPoint[float64]{{Attributes: both, Value: 8}}}},
		}},
	}}
}

var _ = Describe("Metrics", func() {
	names := func(ms []metricdata.Metrics) []string {
		var out []string
		for _, m := range ms {
			out = append(out, m.Name)
		}
		return out
	}

	It("returns the metrics of every scope in order", func() {
		Expect(names(metrictest.Metrics(collection()))).To(Equal([]string{"sum_int", "sum_float", "gauge_int", "gauge_float", "histogram", "sum_int"}))
	})

	It("returns only the metrics of the scopes named", func() {
		Expect(names(metrictest.Metrics(collection(), "b"))).To(Equal([]string{"sum_int"}))
		Expect(metrictest.Metrics(collection(), "c")).To(BeEmpty())
	})
})

var _ = Describe("Value", func() {
	DescribeTable("returns the value of the point with exactly the attributes",
		func(name string, attrs []attribute.KeyValue, want float64) {
			got, ok := metrictest.Value(collection(), name, attrs...)
			Expect(ok).To(BeTrue())
			Expect(got).To(Equal(want))
		},
		Entry("of an int64 sum", "sum_int", []attribute.KeyValue{db}, 4.0),
		Entry("of an int64 sum, attributes in another order", "sum_int", []attribute.KeyValue{attribute.String("query", "q"), db}, 3.0),
		Entry("of a float64 sum", "sum_float", []attribute.KeyValue{db}, 1.5),
		Entry("of an int64 gauge", "gauge_int", []attribute.KeyValue{db}, 7.0),
		Entry("of a float64 gauge", "gauge_float", []attribute.KeyValue{db}, 2.5),
		Entry("of a histogram, its count", "histogram", []attribute.KeyValue{db}, 9.0),
	)

	It("finds no point of another attribute set or another name", func() {
		_, ok := metrictest.Value(collection(), "gauge_int", db, attribute.String("query", "q"))
		Expect(ok).To(BeFalse())
		_, ok = metrictest.Value(collection(), "gauge_int")
		Expect(ok).To(BeFalse())
		_, ok = metrictest.Value(collection(), "missing", db)
		Expect(ok).To(BeFalse())
	})
})

var _ = Describe("Values", func() {
	It("returns the values of every metric of the name, in order", func() {
		Expect(metrictest.Values(collection(), "sum_int")).To(Equal([]float64{3, 4, 8}))
		Expect(metrictest.Values(collection(), "missing")).To(BeEmpty())
	})
})

var _ = Describe("Points", func() {
	It("returns no point of a kind it doesn't read", func() {
		m := metricdata.Metrics{Name: "s", Data: metricdata.Summary{DataPoints: []metricdata.SummaryDataPoint{{Count: 1}}}}
		Expect(metrictest.Points(m)).To(BeEmpty())
	})
})
