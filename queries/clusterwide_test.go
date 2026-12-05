package queries_test

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("cluster-wide relations", func() {
	DescribeTable("warns on a PostgreSQL 19 cluster-wide view read in every database",
		func(view string) {
			doc := "q:\n  query: SELECT 1 AS v FROM " + view + "\n  target_databases: ['*']\n  metrics:\n    - v: {usage: GAUGE}\n"
			def := defineOne("q", doc, opts)
			Expect(def.Warnings).To(ConsistOf(ContainSubstring("cluster-wide relations (" + view + ")")))
		},
		Entry("pg_stat_lock", "pg_stat_lock"),
		Entry("pg_stat_recovery", "pg_stat_recovery"),
	)
})
