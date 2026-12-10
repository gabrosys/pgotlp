package sources_test

import (
	"fmt"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/gabrosys/pgotlp/sources"
)

var _ = Describe("ParseEventQueries", func() {
	It("reads event queries encoded as JSON", func() {
		got, err := sources.ParseEventQueries([]byte(`{"audit":{"query":"SELECT ts FROM a WHERE ts >= $1 AND ts < $2",` +
			`"timestampColumn":"ts","interval":"30s","tolerance":"0s","instances":"all","predicate_query":"SELECT true",` +
			`"runonserver":">=18.0.0","target_databases":["app"],"name":"audit.row","unknown":1}}`))
		Expect(err).NotTo(HaveOccurred())
		Expect(got).To(Equal(map[string]sources.EventQuery{"audit": {
			Query: "SELECT ts FROM a WHERE ts >= $1 AND ts < $2", TimestampColumn: "ts", Interval: 30 * time.Second,
			Instances: "all", PredicateQuery: "SELECT true", RunOnServer: ">=18.0.0", TargetDatabases: []string{"app"}, Name: "audit.row",
		}}))
	})

	DescribeTable("rejects a key or field out of bounds, naming the key and the field",
		func(query, want string) {
			_, err := sources.ParseEventQueries([]byte(query))
			Expect(err).To(MatchError(ContainSubstring(want)))
		},
		Entry("no query", `{"k":{"timestampColumn":"ts","interval":"1s","tolerance":"0s"}}`, "k.query: must not be empty"),
		Entry("no timestampColumn", `{"k":{"query":"q","interval":"1s","tolerance":"0s"}}`, "k.timestampColumn: must not be empty"),
		Entry("no tolerance", `{"k":{"query":"q","timestampColumn":"ts","interval":"1s"}}`, "k.tolerance: required"),
		Entry("interval 999ms", `{"k":{"query":"q","timestampColumn":"ts","interval":"999ms","tolerance":"0s"}}`,
			"k.interval: must be at least 1s, got 999ms"),
		Entry("tolerance -1s", `{"k":{"query":"q","timestampColumn":"ts","interval":"1s","tolerance":"-1s"}}`,
			"k.tolerance: must be from 0s to 1h0m0s, got -1s"),
		Entry("tolerance 1h0m1s", `{"k":{"query":"q","timestampColumn":"ts","interval":"1s","tolerance":"1h0m1s"}}`,
			"k.tolerance: must be from 0s to 1h0m0s, got 1h0m1s"),
		Entry("instances replica", `{"k":{"query":"q","timestampColumn":"ts","interval":"1s","tolerance":"0s","instances":"replica"}}`,
			`k.instances: must be "primary" or "all", got "replica"`),
		Entry("key 1bad", `{"1bad":{"query":"q","timestampColumn":"ts","interval":"1s","tolerance":"0s"}}`, `"1bad": a key must match`),
		Entry("129 queries", func() string {
			var b strings.Builder
			b.WriteString("{")
			for i := range 129 {
				if i > 0 {
					b.WriteString(",")
				}
				fmt.Fprintf(&b, `"q%d":{"query":"q","timestampColumn":"ts","interval":"1s","tolerance":"0s"}`, i)
			}
			b.WriteString("}")
			return b.String()
		}(), "must hold at most 128 queries, got 129"),
		Entry("a malformed duration", `{"k":{"query":"q","timestampColumn":"ts","interval":"soon","tolerance":"0s"}}`, "parse event queries"),
	)
})
