package engine_test

import (
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/gabrosys/pgotlp/engine"
	"github.com/gabrosys/pgotlp/queries"
	"github.com/gabrosys/pgotlp/settings"
	"github.com/gabrosys/pgotlp/sources"
)

// secretConfig marks the sources under secret/ as sensitive.
type secretConfig struct{ engine.Config }

func (secretConfig) Sensitive(name string) bool { return strings.HasPrefix(name, "secret/") }

var _ = Describe("Definitions", func() {
	It("quotes no value of a source the Config marks sensitive", func() {
		q := queries.UserQuery{Query: "SELECT 1", RunOnServer: "nope!"}
		res := sources.Result{Entries: []sources.Entry{
			{Key: "a", Source: "secret/a", Query: q},
			{Key: "b", Source: "/file/b", Query: q},
		}}

		defs := engine.Definitions(secretConfig{Config: engine.FileConfig("/x")}, settings.Defaults(), res, nil)

		Expect(defs).To(HaveLen(2))
		Expect(defs[0].Disabled).ToNot(ContainSubstring("nope!"))
		Expect(defs[1].Disabled).To(ContainSubstring("nope!"))
	})

	// metricOf defines query pg_x with gauge column n under settings that set metricPrefix to prefix, if any.
	metricOf := func(prefix string) string {
		GinkgoHelper()
		doc := ""
		if prefix != "" {
			doc = "metricPrefix: " + prefix + "\n"
		}
		s, err := settings.Parse([]byte(doc+"postgres: {host: db, user: monitor}\n"+
			"exporter: {endpoint: http://collector:4318/v1/metrics}\n"), "/")
		Expect(err).NotTo(HaveOccurred())
		parsed, err := queries.Parse([]byte("pg_x:\n  query: SELECT 1 AS n\n  metrics:\n    - n: {usage: GAUGE}\n"))
		Expect(err).NotTo(HaveOccurred())
		res := sources.Result{Entries: []sources.Entry{{Key: "pg_x", Source: "/q.yaml", Query: parsed["pg_x"]}}}

		defs := engine.Definitions(engine.FileConfig("/x"), s, res, nil)
		Expect(defs).To(HaveLen(1))
		return defs[0].Columns["n"].Metric
	}

	It("disables a query whose metric names start with a reserved prefix", func() {
		parsed, err := queries.Parse([]byte(gaugeQuery("otel_x")))
		Expect(err).NotTo(HaveOccurred())
		res := sources.Result{Entries: []sources.Entry{{Key: "otel_x", Source: "/q.yaml", Query: parsed["otel_x"]}}}

		defs := engine.Definitions(engine.FileConfig("/x"), settings.Defaults(), res, []string{"otel_"})

		Expect(defs).To(HaveLen(1))
		Expect(defs[0].Disabled).To(Equal("metric names start with otel_"))
	})

	It("names query pg_x, column n, pg_x_n without metricPrefix", func() {
		Expect(metricOf("")).To(Equal("pg_x_n"))
	})

	It("starts the metric name with metricPrefix", func() {
		Expect(metricOf("myapp_")).To(Equal("myapp_pg_x_n"))
	})
})
