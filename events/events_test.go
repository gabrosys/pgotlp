package events_test

import (
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"go.opentelemetry.io/otel/attribute"

	"github.com/gabrosys/pgotlp/events"
	"github.com/gabrosys/pgotlp/queries"
	"github.com/gabrosys/pgotlp/sources"
)

var _ = Describe("Define", func() {
	q := sources.EventQuery{Query: "SELECT now() AS ts", TimestampColumn: "ts", Interval: time.Minute, Tolerance: time.Second}

	It("event name", func() {
		Expect(events.Define("audit", q, queries.Options{}).EventName).To(Equal("audit"))
		named := q
		named.Name = "audit.row"
		Expect(events.Define("audit", named, queries.Options{}).EventName).To(Equal("audit.row"))
	})
})

var _ = Describe("Size", func() {
	It("counts each map entry and list element, nested included", func() {
		// {"a":1,"b":[1,{"c":2}]}: 23 bytes of JSON, 5 values, and the nested key "c" rounded up to 8 bytes.
		body := attribute.MapValue(
			attribute.Int("a", 1),
			attribute.KeyValue{Key: "b", Value: attribute.SliceValue(attribute.IntValue(1), attribute.MapValue(attribute.Int("c", 2)))},
		)
		Expect(events.Size(body)).To(Equal(23 + events.RecordCost + 5*events.ValueCost + 7))
	})

	DescribeTable("rounds text and bytes up like the allocator", func(n, allocated int) {
		body := attribute.MapValue(attribute.String("s", strings.Repeat("x", n)))
		// {"s":"…"} is 8 bytes besides the text.
		Expect(events.Size(body)).To(Equal(n + 8 + events.RecordCost + events.ValueCost + allocated - n))
	},
		Entry("empty", 0, 0),
		Entry("a size class", 4096, 4096),
		Entry("past a size class", 4097, 4864),
		Entry("past the largest size class", 32769, 40960),
		Entry("a page", 40960, 40960),
	)

	It("rounds nested map keys up like the allocator", func() {
		key := strings.Repeat("k", 4097)
		body := attribute.MapValue(attribute.KeyValue{Key: "m", Value: attribute.MapValue(attribute.Int(key, 1))})
		// {"m":{"…":1}} is 12 bytes besides the key, which the allocator rounds up to 4864.
		Expect(events.Size(body)).To(Equal(4097 + 12 + events.RecordCost + 2*events.ValueCost + 4864 - 4097))
	})
})
