package selfmetrics_test

import (
	"bytes"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/gabrosys/pgotlp/selfmetrics"
	"github.com/gabrosys/pgotlp/test/fixture"
)

const (
	goldenDir  = "../docs"
	goldenName = "self-metrics.md"
)

var _ = Describe("Catalogue", func() {
	It("lists every self-metric with its instrument, unit and attributes", func() {
		type row struct {
			name, instrument, unit string
			attributes             []string
		}
		want := []row{
			{"pgotlp_query_runs_total", "counter", "{run}", []string{"query", "database", "outcome"}},
			{"pgotlp_query_last_duration_seconds", "gauge", "s", []string{"query", "database"}},
			{"pgotlp_query_last_success_timestamp_seconds", "gauge", "s", []string{"query", "database"}},
			{"pgotlp_query_interval_seconds", "gauge", "s", []string{"query"}},
			{"pgotlp_query_capped_series", "gauge", "{series}", []string{"query", "database"}},
			{"pgotlp_query_dropped_series_total", "counter", "{series}", []string{"query", "database", "reason"}},
			{"pgotlp_series", "gauge", "{series}", nil},
			{"pgotlp_config_loads_total", "counter", "{load}", []string{"source", "outcome"}},
			{"pgotlp_config_duplicate_queries_total", "counter", "{query}", []string{"source"}},
			{"pgotlp_config_info", "gauge", "", []string{"generation", "hash"}},
			{"pgotlp_check", "gauge", "", []string{"check"}},
			{"pgotlp_event_runs_total", "counter", "{run}", []string{"query", "database", "outcome"}},
			{"pgotlp_event_last_success_timestamp_seconds", "gauge", "s", []string{"query", "database"}},
			{"pgotlp_event_records_total", "counter", "{record}", []string{"query", "database"}},
			{"pgotlp_event_records_dropped_total", "counter", "{record}", []string{"query", "database", "reason"}},
			{"pgotlp_event_queue_bytes", "gauge", "By", nil},
			{"pgotlp_event_overlap_unkept_total", "counter", "{row}", []string{"query", "database"}},
			{
				"otel.sdk.exporter.log.exported", "counter", "{log_record}",
				[]string{"error.type", "otel.component.type", "otel.component.name", "server.address", "server.port"},
			},
			{"pgotlp_last_event_export_success_timestamp_seconds", "gauge", "s", nil},
			{"pgotlp_log_lines_total", "counter", "{line}", []string{"outcome"}},
			{"pgotlp_log_records_dropped_total", "counter", "{record}", []string{"reason"}},
			{"pgotlp_log_queue_bytes", "gauge", "By", nil},
			{"pgotlp_log_files", "gauge", "{file}", nil},
			{"pgotlp_log_lag_bytes", "gauge", "By", nil},
			{"pgotlp_log_read_errors_total", "counter", "{error}", nil},
			{"pgotlp_last_log_export_success_timestamp_seconds", "gauge", "s", nil},
			{"pgotlp_state_save_errors_total", "counter", "{error}", nil},
			{"pgotlp_exports_total", "counter", "{export}", []string{"outcome"}},
			{"pgotlp_last_export_success_timestamp_seconds", "gauge", "s", nil},
			{
				"otel.sdk.exporter.metric_data_point.exported", "counter", "{data_point}",
				[]string{"error.type", "otel.component.type", "otel.component.name", "server.address", "server.port"},
			},
			{
				"otel.sdk.exporter.operation.duration", "histogram", "s",
				[]string{
					"error.type", "http.response.status_code", "otel.component.type",
					"otel.component.name", "server.address", "server.port",
				},
			},
		}

		got := make([]row, 0, len(want))
		seen := map[string]bool{}
		for _, m := range selfmetrics.ByComponent(selfmetrics.ComponentEngine) {
			got = append(got, row{m.Name, string(m.Instrument), m.Unit, m.Attributes})
			Expect(seen).NotTo(HaveKey(m.Name))
			seen[m.Name] = true
			Expect(m.Description).NotTo(BeEmpty(), m.Name)
		}
		Expect(got).To(Equal(want))
	})

	It("gives every metric a known instrument", func() {
		for _, m := range selfmetrics.Catalogue() {
			Expect(m.Instrument).To(BeElementOf(
				selfmetrics.InstrumentCounter, selfmetrics.InstrumentGauge, selfmetrics.InstrumentHistogram), m.Name)
		}
	})

	It("gives every metric a known component", func() {
		for _, m := range selfmetrics.Catalogue() {
			Expect(m.Component).To(BeElementOf(selfmetrics.ComponentEngine, selfmetrics.ComponentExport), m.Name)
		}
	})

	It("names every metric of docs/self-metrics.md pgotlp_ or otel.sdk.", func() {
		text := string(fixture.Read(GinkgoTB(), goldenDir, goldenName))
		for _, line := range strings.Split(text, "\n") {
			if strings.HasPrefix(line, "| `") {
				Expect(line).To(Or(HavePrefix("| `pgotlp_"), HavePrefix("| `otel.sdk.")), line)
			}
		}
	})

	It("lists the export metrics once, in an export section after the engine section", func() {
		text := string(fixture.Read(GinkgoTB(), goldenDir, goldenName))
		// strings.Index gives -1 for a missing heading, which would pass the order checks.
		Expect(text).To(And(ContainSubstring("## Engine"), ContainSubstring("## Export")))
		Expect(strings.Index(text, "## Engine")).To(BeNumerically("<", strings.Index(text, "pgotlp_query_runs_total")))
		Expect(strings.Count(text, "| `pgotlp_exports_total` |")).To(Equal(1))
		Expect(strings.Index(text, "## Engine")).To(BeNumerically("<", strings.Index(text, "## Export")))
		Expect(strings.Index(text, "## Export")).To(BeNumerically("<", strings.Index(text, "| `pgotlp_exports_total` |")))
	})

	It("leaves the unit cell empty for a metric without a unit", func() {
		var buf bytes.Buffer
		Expect(selfmetrics.Render(&buf, []selfmetrics.Metric{{Name: "m", Component: selfmetrics.ComponentEngine, Instrument: selfmetrics.InstrumentGauge, Description: "d"}})).To(Succeed())
		Expect(buf.String()).To(HaveSuffix("| `m` | gauge |  |  | d |\n"))
	})

	It("documents denied and pgotlp_check in docs/self-metrics.md", func() {
		text := string(fixture.Read(GinkgoTB(), goldenDir, goldenName))
		Expect(text).To(ContainSubstring("Query runs by outcome (ok, error, timeout, skipped, capped, denied)."))
		Expect(text).To(ContainSubstring("Configuration loads by source and outcome (ok, error, denied)."))
		Expect(text).To(ContainSubstring("| `pgotlp_check` | gauge |  | `check` |"))
		Expect(text).To(ContainSubstring("pg_monitor, read_only, track_io_timing, track_wal_io_timing, track_functions"))
		Expect(text).To(ContainSubstring("read_only checks the engine's transactions"))
		Expect(text).To(ContainSubstring("superuser is 1 while the session role is a superuser; the engine then runs no query"))
	})

	It("renders the committed markdown", func() {
		var buf bytes.Buffer
		Expect(selfmetrics.Render(&buf, selfmetrics.Catalogue())).To(Succeed())

		Expect(buf.String()).To(Equal(string(fixture.Golden(GinkgoTB(), goldenDir, goldenName, buf.Bytes()))))
	})
})

var _ = Describe("Render", func() {
	It("fails for a component without a section and writes nothing", func() {
		var out bytes.Buffer
		err := selfmetrics.Render(&out, append(selfmetrics.Catalogue(), selfmetrics.Metric{Name: "m", Component: "other"}))

		Expect(err).To(MatchError(And(ContainSubstring(`"m"`), ContainSubstring(`"other"`))))
		Expect(out.Len()).To(BeZero())
	})
})
