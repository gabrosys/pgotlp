package queries_test

import (
	"fmt"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/gabrosys/pgotlp/queries"
	"github.com/gabrosys/pgotlp/test/fixture"
)

var _ = Describe("Parse", func() {
	It("parses the postgres_exporter example", func() {
		result, err := queries.Parse(fixture.Read(GinkgoTB(), "testdata", "pg-exporter.yaml"))
		Expect(err).ToNot(HaveOccurred())

		Expect(result).ToNot(BeNil())
		Expect(result).To(HaveLen(7))

		Expect(result["pg_replication"].Query).To(Equal("SELECT CASE WHEN NOT pg_is_in_recovery() [...]"))
		Expect(result["pg_replication"].Primary).To(BeTrue())
		Expect(result["pg_replication"].Master).To(BeFalse())
		Expect(result["pg_replication"].Metrics).To(HaveLen(2))
		Expect(result["pg_replication"].Metrics[0]).To(HaveLen(1))
		Expect(result["pg_replication"].Metrics[0]["lag"].Usage).To(Equal(queries.Usage("GAUGE")))
		Expect(result["pg_replication"].Metrics[0]["lag"].Description).To(Equal(
			"Replication lag behind primary in seconds"))

		Expect(result["pg_postmaster"].Primary).To(BeFalse())
		Expect(result["pg_postmaster"].Master).To(BeTrue())
	})

	It("parses a query on several databases", func() {
		result, err := queries.Parse([]byte(`
some_query:
  query: |
    SELECT current_database() as datname, count(*) as rows FROM some_table
  predicate_query: |
    SELECT 1 as row FROM some_table WHERE some filters
  cache_seconds: 100
  metrics:
  - datname:
      usage: "LABEL"
      description: "Name of current database"
      pg_version: ">9.4 <11"
  - rows:
      usage: "GAUGE"
      description: "number of rows"
  target_databases:
  - test
  - app
`))
		Expect(err).ToNot(HaveOccurred())

		Expect(result).ToNot(BeNil())
		Expect(result).To(HaveLen(1))

		Expect(result["some_query"].Query).To(Equal("SELECT current_database() as datname, count(*)" +
			" as rows FROM some_table\n"))
		Expect(result["some_query"].PredicateQuery).To(Equal("SELECT 1 as row" +
			" FROM some_table WHERE some filters\n"))
		Expect(result["some_query"].Primary).To(BeFalse())
		Expect(result["some_query"].TargetDatabases).To(ContainElements("test", "app"))
		Expect(result["some_query"].CacheSeconds).To(BeEquivalentTo(100))
		Expect(result["some_query"].Master).To(BeFalse())
		Expect(result["some_query"].Metrics).To(HaveLen(2))
		Expect(result["some_query"].Metrics[0]["datname"].Usage).To(Equal(queries.Usage("LABEL")))
		Expect(result["some_query"].Metrics[0]["datname"].Description).To(Equal(
			"Name of current database"))
		Expect(result["some_query"].Metrics[0]["datname"].PGVersion).To(Equal(">9.4 <11"))
	})

	It("rejects YAML that doesn't parse", func() {
		result, err := queries.Parse([]byte(`
test:
  toast
    bread`))
		Expect(err).To(HaveOccurred())
		Expect(result).To(BeNil())
	})

	It("ignores unknown keys", func() {
		result, err := queries.Parse([]byte(`
q:
  query: SELECT 1 AS v
  unknown_field: 3
  metrics:
    - v:
        usage: GAUGE
        unknown_column_field: [a, b]
`))
		Expect(err).ToNot(HaveOccurred())
		Expect(result["q"].Query).To(Equal("SELECT 1 AS v"))
		Expect(result["q"].Metrics[0]["v"].Usage).To(Equal(queries.Usage("GAUGE")))
	})

	DescribeTable("decodes the reference corpus",
		func(file string, queryCount int) {
			content := fixture.Read(GinkgoTB(), "testdata", file)

			got, err := queries.Parse(content)
			Expect(err).ToNot(HaveOccurred())
			Expect(got).To(HaveLen(queryCount))
		},
		Entry("reference queries a", "reference-queries-a.yaml", 14),
		Entry("reference queries b", "reference-queries-b.yaml", 14),
		Entry("the postgres_exporter example", "pg-exporter.yaml", 7),
	)

	DescribeTable("decodes edge cases",
		func(content string, want queries.UserQueries) {
			got, err := queries.Parse([]byte(content))
			Expect(err).ToNot(HaveOccurred())
			Expect(got).To(Equal(want))
		},
		Entry("primary: yes", "q:\n  query: SELECT 1\n  primary: yes\n",
			queries.UserQueries{"q": {Query: "SELECT 1", Primary: true}}),
		Entry("master: on", "q:\n  query: SELECT 1\n  master: on\n",
			queries.UserQueries{"q": {Query: "SELECT 1", Master: true}}),
		Entry("an anchor with a << merge",
			"base: &base\n  query: SELECT 1 AS v\n  metrics:\n    - v: {usage: GAUGE, description: V.}\n"+
				"derived:\n  <<: *base\n  primary: true\n",
			queries.UserQueries{
				"base": {Query: "SELECT 1 AS v", Metrics: []queries.Mapping{
					{"v": {Usage: queries.UsageGauge, Description: "V."}},
				}},
				"derived": {Query: "SELECT 1 AS v", Primary: true, Metrics: []queries.Mapping{
					{"v": {Usage: queries.UsageGauge, Description: "V."}},
				}},
			}),
		Entry("a byte order mark", "\ufeffq:\n  query: SELECT 1\n",
			queries.UserQueries{"q": {Query: "SELECT 1"}}),
		Entry("a second document, ignored", "q:\n  query: SELECT 1\n---\nr:\n  query: SELECT 2\n",
			queries.UserQueries{"q": {Query: "SELECT 1"}}),
		Entry("a !!binary query", "q:\n  query: !!binary U0VMRUNUIDE=\n",
			queries.UserQueries{"q": {Query: "SELECT 1"}}),
		Entry("a tab inside a value", "q:\n  query: SELECT\t1\n",
			queries.UserQueries{"q": {Query: "SELECT\t1"}}),
		Entry("a lowercase usage, kept as written",
			"q:\n  query: SELECT 1 AS v\n  metrics:\n    - v:\n        usage: gauge\n",
			queries.UserQueries{"q": {Query: "SELECT 1 AS v", Metrics: []queries.Mapping{
				{"v": {Usage: "gauge"}},
			}}}),
	)

	DescribeTable("rejects edge cases",
		func(content, reason string) {
			got, err := queries.Parse([]byte(content))
			Expect(err).To(MatchError(ContainSubstring(reason)))
			Expect(got).To(BeNil())
		},
		Entry("a duplicate outer key", "q:\n  query: SELECT 1\nq:\n  query: SELECT 2\n",
			`mapping key "q" already defined`),
		Entry("a duplicate inner key", "q:\n  query: SELECT 1\n  query: SELECT 2\n",
			`mapping key "query" already defined`),
		Entry("a quoted cache_seconds", "q:\n  query: SELECT 1\n  cache_seconds: \"30\"\n",
			"cannot construct !!str `30` into uint64"),
		Entry("a scalar target_databases", "q:\n  query: SELECT 1\n  target_databases: app\n",
			"cannot construct !!str `app` into []string"),
		Entry("a tab as indentation", "q:\n\tquery: SELECT 1\n",
			"found character that cannot start any token"),
	)

	It("fails to decode what is not a mapping of queries", func() {
		_, err := queries.Parse([]byte("- a\n- b\n"))
		Expect(err).To(HaveOccurred())
		Expect(fmt.Sprint(err)).To(ContainSubstring("parse"))
	})
})
