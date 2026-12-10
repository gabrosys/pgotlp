package queries_test

import (
	"math"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/gabrosys/pgotlp/queries"
)

func rowDef(metrics string) queries.Definition {
	GinkgoHelper()

	return defineOne("stats", "stats:\n  query: SELECT 1\n  metrics:\n"+metrics, opts)
}

var _ = Describe("RowSamples", func() {
	It("gives NaN for a NULL COUNTER or GAUGE", func() {
		def := rowDef("    - c: {usage: COUNTER}\n    - g: {usage: GAUGE}\n")
		samples, dropped := def.RowSamples([]string{"c", "g"}, []any{nil, nil}, 0)
		Expect(dropped).To(BeEmpty())
		Expect(samples).To(HaveLen(2))
		for _, s := range samples {
			Expect(math.IsNaN(s.Value)).To(BeTrue())
		}
	})

	It("fills metric, description, kind and value", func() {
		def := rowDef("    - c: {usage: COUNTER, description: total}\n    - g: {usage: GAUGE, name: gg}\n")
		samples, dropped := def.RowSamples([]string{"c", "g"}, []any{int64(3), 2.5}, 0)
		Expect(dropped).To(BeEmpty())
		Expect(samples).To(ConsistOf(
			queries.Sample{Metric: "stats_c", Description: "total", Kind: queries.KindCounter, Value: 3},
			queries.Sample{Metric: "stats_gg", Kind: queries.KindGauge, Value: 2.5},
		))
	})

	It("drops a value that can't be converted and keeps the other samples", func() {
		def := rowDef("    - c: {usage: COUNTER}\n    - g: {usage: GAUGE}\n")
		samples, dropped := def.RowSamples([]string{"c", "g"}, []any{"abc", 1.0}, 0)
		Expect(samples).To(HaveLen(1))
		Expect(samples[0].Metric).To(Equal("stats_g"))
		Expect(dropped).To(Equal(map[queries.DropReason]int{queries.DropConversion: 1}))
	})

	It("maps MAPPEDMETRIC text through the mapping and drops unmapped text or a non-string", func() {
		def := rowDef("    - m: {usage: MAPPEDMETRIC, metric_mapping: {up: 1, down: 0}}\n")
		columns := []string{"m"}

		samples, dropped := def.RowSamples(columns, []any{"up"}, 0)
		Expect(dropped).To(BeEmpty())
		Expect(samples).To(HaveLen(1))
		Expect(samples[0].Value).To(Equal(1.0))
		Expect(samples[0].Kind).To(Equal(queries.KindGauge))

		for _, value := range []any{"sideways", int64(1), nil, []byte("up")} {
			samples, dropped = def.RowSamples(columns, []any{value}, 0)
			Expect(samples).To(BeEmpty())
			Expect(dropped).To(Equal(map[queries.DropReason]int{queries.DropConversion: 1}))
		}
	})

	It("converts DURATION Go duration text to whole milliseconds", func() {
		def := rowDef("    - t: {usage: DURATION}\n")
		for value, want := range map[any]float64{"2s": 2000, "1.5ms": 1, "0s": 0} {
			samples, dropped := def.RowSamples([]string{"t"}, []any{value}, 0)
			Expect(dropped).To(BeEmpty())
			Expect(samples).To(HaveLen(1))
			Expect(samples[0].Metric).To(Equal("stats_t_milliseconds"))
			Expect(samples[0].Value).To(Equal(want))
		}

		samples, dropped := def.RowSamples([]string{"t"}, []any{[]byte("2s")}, 0)
		Expect(dropped).To(BeEmpty())
		Expect(samples).To(HaveLen(1))
		Expect(samples[0].Value).To(Equal(2000.0))
	})

	It("drops DURATION NULL, -1, and interval text such as 00:00:01", func() {
		def := rowDef("    - t: {usage: DURATION}\n")
		for _, value := range []any{nil, "-1", "00:00:01", int64(5)} {
			samples, dropped := def.RowSamples([]string{"t"}, []any{value}, 0)
			Expect(samples).To(BeEmpty())
			Expect(dropped).To(Equal(map[queries.DropReason]int{queries.DropConversion: 1}))
		}
	})

	It("matches labels to columns by name in any column order", func() {
		def := rowDef("    - b: {usage: LABEL}\n    - v: {usage: GAUGE}\n    - a: {usage: LABEL}\n")
		samples, dropped := def.RowSamples([]string{"a", "v", "b"}, []any{"x", 1.0, int64(7)}, 0)
		Expect(dropped).To(BeEmpty())
		Expect(samples).To(HaveLen(1))
		Expect(samples[0].Labels).To(Equal([]queries.Label{{Key: "a", Value: "x"}, {Key: "b", Value: "7"}}))
	})

	It("drops the row when a label can't become text", func() {
		def := rowDef("    - l: {usage: LABEL}\n    - v: {usage: GAUGE}\n")
		samples, dropped := def.RowSamples([]string{"l", "v"}, []any{struct{}{}, 1.0}, 0)
		Expect(samples).To(BeEmpty())
		Expect(dropped).To(Equal(map[queries.DropReason]int{queries.DropLabel: 1}))
	})

	It("drops the row when a label value is not valid UTF-8, as text or as bytes", func() {
		def := rowDef("    - l: {usage: LABEL}\n    - v: {usage: GAUGE}\n")
		for _, value := range []any{"caf\xe9", []byte("caf\xe9")} {
			samples, dropped := def.RowSamples([]string{"l", "v"}, []any{value, 1.0}, 0)
			Expect(samples).To(BeEmpty(), "%q", value)
			Expect(dropped).To(Equal(map[queries.DropReason]int{queries.DropLabel: 1}), "%q", value)
		}

		samples, dropped := def.RowSamples([]string{"l", "v"}, []any{"café", 1.0}, 0)
		Expect(dropped).To(BeEmpty())
		Expect(samples).To(HaveLen(1))
		Expect(samples[0].Labels).To(Equal([]queries.Label{{Key: "l", Value: "café"}}))
	})

	It("counts the drop of a row by its first bad label in the queries file's order", func() {
		def := rowDef("    - z: {usage: LABEL}\n    - a: {usage: LABEL}\n    - v: {usage: GAUGE}\n")

		_, dropped := def.RowSamples([]string{"z", "v"}, []any{strings.Repeat("x", 5), 1.0}, 4)
		Expect(dropped).To(Equal(map[queries.DropReason]int{queries.DropLabelTooLong: 1}))
	})

	It("drops the row when a label exceeds maxLabelValueLength", func() {
		def := rowDef("    - l: {usage: LABEL}\n    - v: {usage: GAUGE}\n")
		long := strings.Repeat("x", 5)

		samples, dropped := def.RowSamples([]string{"l", "v"}, []any{long, 1.0}, 4)
		Expect(samples).To(BeEmpty())
		Expect(dropped).To(Equal(map[queries.DropReason]int{queries.DropLabelTooLong: 1}))

		samples, dropped = def.RowSamples([]string{"l", "v"}, []any{long, 1.0}, 5)
		Expect(samples).To(HaveLen(1))
		Expect(dropped).To(BeEmpty())

		samples, dropped = def.RowSamples([]string{"l", "v"}, []any{"café", 1.0}, 4)
		Expect(samples).To(BeEmpty())
		Expect(dropped).To(Equal(map[queries.DropReason]int{queries.DropLabelTooLong: 1}))
	})

	It("limits a label to DefaultMaxLabelValueLength when the limit is zero or less", func() {
		def := rowDef("    - l: {usage: LABEL}\n    - v: {usage: GAUGE}\n")
		fits := strings.Repeat("x", queries.DefaultMaxLabelValueLength)

		for _, limit := range []int{0, -1} {
			samples, dropped := def.RowSamples([]string{"l", "v"}, []any{fits, 1.0}, limit)
			Expect(dropped).To(BeEmpty())
			Expect(samples).To(HaveLen(1))

			samples, dropped = def.RowSamples([]string{"l", "v"}, []any{fits + "x", 1.0}, limit)
			Expect(samples).To(BeEmpty())
			Expect(dropped).To(Equal(map[queries.DropReason]int{queries.DropLabelTooLong: 1}))
		}
	})

	It("gives each sample labels an append can't share", func() {
		def := rowDef("    - a: {usage: LABEL}\n    - b: {usage: LABEL}\n    - c: {usage: LABEL}\n" +
			"    - v: {usage: GAUGE}\n    - w: {usage: GAUGE}\n")
		samples, dropped := def.RowSamples([]string{"a", "b", "c", "v", "w"}, []any{"1", "2", "3", 1.0, 2.0}, 0)
		Expect(dropped).To(BeEmpty())
		Expect(samples).To(HaveLen(2))

		first := append(samples[0].Labels, queries.Label{Key: "x"})
		second := append(samples[1].Labels, queries.Label{Key: "y"})

		Expect(first[3].Key).To(Equal("x"))
		Expect(second[3].Key).To(Equal("y"))
	})

	It("drops a sample whose value column is not in the result", func() {
		def := rowDef("    - l: {usage: LABEL}\n    - v: {usage: GAUGE}\n    - w: {usage: GAUGE}\n")
		samples, dropped := def.RowSamples([]string{"l", "v"}, []any{"a", 1.0}, 0)
		Expect(samples).To(HaveLen(1))
		Expect(samples[0].Metric).To(Equal("stats_v"))
		Expect(dropped).To(Equal(map[queries.DropReason]int{queries.DropConversion: 1}))
	})

	It("emits nothing for LABEL and DISCARD columns", func() {
		def := rowDef("    - l: {usage: LABEL}\n    - d: {usage: DISCARD}\n")
		samples, dropped := def.RowSamples([]string{"l", "d"}, []any{"x", int64(1)}, 0)
		Expect(samples).To(BeEmpty())
		Expect(dropped).To(BeEmpty())
	})

	It("ignores pg_version", func() {
		def := rowDef("    - old: {usage: GAUGE, pg_version: \"<17.0.0\"}\n")
		samples, dropped := def.RowSamples([]string{"old"}, []any{1.0}, 0)
		Expect(dropped).To(BeEmpty())
		Expect(samples).To(HaveLen(1))
		Expect(samples[0].Metric).To(Equal("stats_old"))
		Expect(samples[0].Value).To(Equal(1.0))
	})

	// Only metric_mapping is read; a MAPPEDMETRIC value missing from it is
	// not exported.
	DescribeTable("ignores metrics_mapping",
		func(column string, value any, want []float64) {
			def := rowDef("    - s: " + column + "\n")
			Expect(def.Warnings).To(BeEmpty())
			Expect(def.Disabled).To(BeEmpty())

			samples, _ := def.RowSamples([]string{"s"}, []any{value}, 0)
			got := make([]float64, 0, len(samples))
			for _, s := range samples {
				got = append(got, s.Value)
			}
			Expect(got).To(Equal(want))
		},
		Entry("MAPPEDMETRIC with metrics_mapping alone", "{usage: MAPPEDMETRIC, metrics_mapping: {up: 1}}", "up", []float64{}),
		Entry("MAPPEDMETRIC with both spellings", "{usage: MAPPEDMETRIC, metric_mapping: {up: 1}, metrics_mapping: {up: 5}}", "up", []float64{1}),
		Entry("MAPPEDMETRIC with an empty metric_mapping", "{usage: MAPPEDMETRIC, metric_mapping: {}, metrics_mapping: {up: 1}}", "up", []float64{}),
		Entry("GAUGE with a number", "{usage: GAUGE, metrics_mapping: {up: 1}}", 2.0, []float64{2}),
		Entry("GAUGE with mapped text", "{usage: GAUGE, metrics_mapping: {up: 1}}", "up", []float64{}),
		Entry("GAUGE with a malformed metrics_mapping", "{usage: GAUGE, metrics_mapping: [1, 2]}", 2.0, []float64{2}),
		Entry("MAPPEDMETRIC with a malformed metrics_mapping", "{usage: MAPPEDMETRIC, metric_mapping: {up: 1}, metrics_mapping: up}", "up", []float64{1}),
	)

	It("reports ErrColumnMismatch when the result has a different number of columns", func() {
		def := rowDef("    - l: {usage: LABEL}\n    - v: {usage: GAUGE}\n")
		Expect(def.CheckColumns([]string{"l", "v"})).To(Succeed())
		Expect(def.CheckColumns([]string{"l"})).To(MatchError(queries.ErrColumnMismatch))
		Expect(def.CheckColumns([]string{"l", "v", "extra"})).To(MatchError(queries.ErrColumnMismatch))
	})

	Describe("HISTOGRAM", func() {
		def := func() queries.Definition {
			return rowDef("    - x: {usage: HISTOGRAM, description: latency}\n    - l: {usage: LABEL}\n")
		}
		columns := []string{"l", "x", "x_bucket", "x_sum", "x_count"}

		It("builds a histogram from text arrays", func() {
			d := def()
			samples, dropped := d.RowSamples(columns, []any{"a", "{1,2,5}", "{3,5,6}", 10.5, int64(7)}, 0)
			Expect(dropped).To(BeEmpty())
			Expect(samples).To(HaveLen(1))
			Expect(samples[0].Metric).To(Equal("stats_x"))
			Expect(samples[0].Description).To(Equal("latency"))
			Expect(samples[0].Kind).To(Equal(queries.KindHistogram))
			Expect(samples[0].Labels).To(Equal([]queries.Label{{Key: "l", Value: "a"}}))
			Expect(samples[0].Histogram).To(Equal(&queries.Histogram{
				Bounds: []float64{1, 2, 5}, Cumulative: []uint64{3, 5, 6}, Count: 7, Sum: 10.5,
			}))
		})

		It("accepts []byte arrays and sorts bounds ascending with their counts", func() {
			d := def()
			samples, _ := d.RowSamples(columns, []any{"a", []byte("{5,1,2}"), []byte("{6,3,5}"), 10.5, int64(7)}, 0)
			Expect(samples).To(HaveLen(1))
			Expect(samples[0].Histogram.Bounds).To(Equal([]float64{1, 2, 5}))
			Expect(samples[0].Histogram.Cumulative).To(Equal([]uint64{3, 5, 6}))
		})

		It("ignores bounds without a count and turns a negative count into 0", func() {
			d := def()
			samples, dropped := d.RowSamples(columns, []any{"a", "{1,2,5}", "{3,-4}", 1.0, int64(7)}, 0)
			Expect(dropped).To(BeEmpty())
			Expect(samples[0].Histogram.Bounds).To(Equal([]float64{1, 2}))
			Expect(samples[0].Histogram.Cumulative).To(Equal([]uint64{3, 0}))
		})

		It("ignores counts without a bound", func() {
			d := def()
			samples, _ := d.RowSamples(columns, []any{"a", "{1}", "{3,4}", 1.0, int64(7)}, 0)
			Expect(samples[0].Histogram.Bounds).To(Equal([]float64{1}))
			Expect(samples[0].Histogram.Cumulative).To(Equal([]uint64{3}))
		})

		It("checks the five histogram columns as the mapping's", func() {
			d := def()
			Expect(d.CheckColumns(columns)).To(Succeed())
		})

		It("keeps an infinite bound as +Inf", func() {
			d := def()
			samples, dropped := d.RowSamples(columns, []any{"a", "{1,Infinity}", "{3,5}", 1.0, int64(5)}, 0)
			Expect(dropped).To(BeEmpty())
			Expect(samples).To(HaveLen(1))
			Expect(samples[0].Histogram.Bounds).To(Equal([]float64{1, math.Inf(1)}))
			Expect(samples[0].Histogram.Cumulative).To(Equal([]uint64{3, 5}))
		})

		It("keeps the last count of a repeated bound", func() {
			d := def()
			samples, dropped := d.RowSamples(columns, []any{"a", "{1,1,2}", "{3,4,5}", 1.0, int64(5)}, 0)
			Expect(dropped).To(BeEmpty())
			Expect(samples).To(HaveLen(1))
			Expect(samples[0].Histogram.Bounds).To(Equal([]float64{1, 2}))
			Expect(samples[0].Histogram.Cumulative).To(Equal([]uint64{4, 5}))
		})

		It("converts Sum and Count like the other values", func() {
			d := def()
			samples, dropped := d.RowSamples(columns, []any{"a", "{1}", "{3}", nil, nil}, 0)
			Expect(dropped).To(BeEmpty())
			Expect(math.IsNaN(samples[0].Histogram.Sum)).To(BeTrue())
			Expect(samples[0].Histogram.Count).To(BeZero())
		})

		// '{}' gives no buckets and only NULL fails, so the point keeps its count and sum.
		DescribeTable("exports count and sum with no buckets when an array is empty",
			func(bounds, counts string) {
				d := def()
				samples, dropped := d.RowSamples(columns, []any{"a", bounds, counts, 2.5, int64(4)}, 0)
				Expect(dropped).To(BeEmpty())
				Expect(samples).To(HaveLen(1))
				h := samples[0].Histogram
				Expect(h.Bounds).To(BeEmpty())
				Expect(h.Cumulative).To(BeEmpty())
				Expect(h.Sum).To(Equal(2.5))
				Expect(h.Count).To(Equal(uint64(4)))
			},
			Entry("empty bounds", "{}", "{3}"),
			Entry("empty counts", "{1}", "{}"),
			Entry("both empty", "{}", "{}"),
		)

		DescribeTable("drops the sample as a conversion failure",
			func(values []any) {
				d := def()
				samples, dropped := d.RowSamples(columns, values, 0)
				Expect(samples).To(BeEmpty())
				Expect(dropped).To(Equal(map[queries.DropReason]int{queries.DropConversion: 1}))
			},
			Entry("NULL bounds", []any{"a", nil, "{3}", 1.0, int64(1)}),
			Entry("NULL counts", []any{"a", "{1}", nil, 1.0, int64(1)}),
			Entry("malformed bounds", []any{"a", "{1,", "{3}", 1.0, int64(1)}),
			Entry("malformed counts", []any{"a", "{1}", "{x}", 1.0, int64(1)}),
			Entry("bad sum", []any{"a", "{1}", "{3}", "abc", int64(1)}),
			Entry("bad count", []any{"a", "{1}", "{3}", 1.0, "abc"}),
			Entry("NaN bound", []any{"a", "{1,NaN}", "{3,4}", 1.0, int64(1)}),
			Entry("repeated NaN bounds", []any{"a", "{NaN,NaN}", "{3,4}", 1.0, int64(1)}),
			Entry("two-dimensional bounds", []any{"a", "{{1,2},{3,4}}", "{1,2,3,4}", 1.0, int64(1)}),
			Entry("two-dimensional counts", []any{"a", "{1,2,3,4}", "{{1,2},{3,4}}", 1.0, int64(1)}),
		)

		It("drops the sample when x or x_bucket is not in the result", func() {
			d := def()
			samples, dropped := d.RowSamples([]string{"l", "x", "x_sum", "x_count"}, []any{"a", "{1}", 1.0, int64(1)}, 0)
			Expect(samples).To(BeEmpty())
			Expect(dropped).To(Equal(map[queries.DropReason]int{queries.DropConversion: 1}))

			samples, dropped = d.RowSamples([]string{"l", "x_bucket", "x_sum", "x_count"}, []any{"a", "{1}", 1.0, int64(1)}, 0)
			Expect(samples).To(BeEmpty())
			Expect(dropped).To(Equal(map[queries.DropReason]int{queries.DropConversion: 1}))
		})
	})

	It("accepts time values as labels and values", func() {
		def := rowDef("    - l: {usage: LABEL}\n    - v: {usage: GAUGE}\n")
		at := time.Unix(1700000000, 0)
		samples, _ := def.RowSamples([]string{"l", "v"}, []any{at, at}, 0)
		Expect(samples[0].Labels[0].Value).To(Equal("1700000000"))
		Expect(samples[0].Value).To(Equal(1700000000.0))
	})
})
