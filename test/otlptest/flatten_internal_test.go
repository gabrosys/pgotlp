package otlptest

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	collogpb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	colmetricpb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	logpb "go.opentelemetry.io/proto/otlp/logs/v1"
	metricpb "go.opentelemetry.io/proto/otlp/metrics/v1"
)

func metricsRequest(names ...string) Request {
	sm := &metricpb.ScopeMetrics{}
	for _, n := range names {
		sm.Metrics = append(sm.Metrics, &metricpb.Metric{Name: n})
	}
	return Request{Metrics: &colmetricpb.ExportMetricsServiceRequest{ResourceMetrics: []*metricpb.ResourceMetrics{
		{ScopeMetrics: []*metricpb.ScopeMetrics{sm}},
		{ScopeMetrics: []*metricpb.ScopeMetrics{{Metrics: []*metricpb.Metric{{Name: names[0] + "-second-resource"}}}}},
	}}}
}

func logsRequest(names ...string) Request {
	sl := &logpb.ScopeLogs{}
	for _, n := range names {
		sl.LogRecords = append(sl.LogRecords, &logpb.LogRecord{EventName: n})
	}
	return Request{Logs: &collogpb.ExportLogsServiceRequest{ResourceLogs: []*logpb.ResourceLogs{{ScopeLogs: []*logpb.ScopeLogs{sl, sl}}}}}
}

var _ = Describe("MetricsOf", func() {
	It("returns the metrics of every resource and scope of the requests in order", func() {
		var names []string
		for _, m := range MetricsOf(metricsRequest("a", "b"), logsRequest("x"), metricsRequest("c")) {
			names = append(names, m.GetName())
		}
		Expect(names).To(Equal([]string{"a", "b", "a-second-resource", "c", "c-second-resource"}))
	})

	It("returns none for a logs request or no request", func() {
		Expect(MetricsOf(logsRequest("x"))).To(BeEmpty())
		Expect(MetricsOf()).To(BeEmpty())
	})
})

var _ = Describe("LogRecordsOf", func() {
	It("returns the log records of every resource and scope of the requests in order", func() {
		var names []string
		for _, r := range LogRecordsOf(logsRequest("a", "b"), metricsRequest("m"), logsRequest("c")) {
			names = append(names, r.GetEventName())
		}
		Expect(names).To(Equal([]string{"a", "b", "a", "b", "c", "c"}))
	})

	It("returns none for a metrics request or no request", func() {
		Expect(LogRecordsOf(metricsRequest("m"))).To(BeEmpty())
		Expect(LogRecordsOf()).To(BeEmpty())
	})
})
