package settings_test

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/gabrosys/pgotlp/settings"
)

var _ = Describe("Parse", func() {
	It("applies the defaults and resolves paths against dir", func() {
		s, err := settings.Parse([]byte("postgres: {host: db, user: monitor}\nexporter:\n  endpoint: http://c:4318\n  headersFile: h\n"), "/etc/x")
		Expect(err).NotTo(HaveOccurred())
		Expect(s.Exporter.HeadersFile).To(Equal("/etc/x/h"))
		Expect(s.Exporter.Timeout).To(Equal(10 * time.Second))
		Expect(s.Postgres.Port).To(BeEquivalentTo(5432))
	})

	It("rejects unknown keys and invalid settings", func() {
		_, err := settings.Parse([]byte("postgres: {host: db, user: monitor}\nretries: 1\n"), "/")
		Expect(err).To(MatchError(ContainSubstring("retries")))
		_, err = settings.Parse([]byte("postgres: {host: db, user: monitor}\n"), "/")
		Expect(err).To(MatchError(ContainSubstring("exporter.endpoint")))
	})

	It("requires postgres.user", func() {
		_, err := settings.Parse([]byte("postgres: {host: db}\nexporter:\n  endpoint: http://c:4318\n"), "/")
		Expect(err).To(MatchError(ContainSubstring("postgres.user")))
	})

	It("requires postgres.host", func() {
		_, err := settings.Parse([]byte("postgres: {user: monitor}\nexporter:\n  endpoint: http://c:4318\n"), "/")
		Expect(err).To(MatchError(ContainSubstring("postgres.host")))
	})

	It("defaults postgres.sslMode to disable", func() {
		s, err := settings.Parse([]byte("postgres: {host: db, user: monitor}\nexporter:\n  endpoint: http://c:4318\n"), "/")
		Expect(err).NotTo(HaveOccurred())
		Expect(s.Postgres.SSLMode).To(Equal("disable"))
	})

	It("rejects an unknown postgres.sslMode, naming the key", func() {
		_, err := settings.Parse([]byte("postgres: {host: db, user: monitor, sslMode: maybe}\nexporter:\n  endpoint: http://c:4318\n"), "/")
		Expect(err).To(MatchError(ContainSubstring("postgres.sslMode")))
	})
})

var _ = DescribeTable("Parse rejects",
	func(doc, want string) {
		_, err := settings.Parse([]byte(doc), "/")
		Expect(err).To(MatchError(ContainSubstring(want)))
	},
	Entry("a second document", "postgres: {host: db, user: monitor}\nexporter:\n  endpoint: http://x\n---\nplanInterval: 1s\n", "more than one YAML document"),
	Entry("a list", "- planInterval: 1s\n", "cannot"),
	Entry("a negative interval", "postgres: {host: db, user: monitor}\nplanInterval: -1s\nexporter:\n  endpoint: http://x\n", "planInterval"),
)

var _ = Describe("Parse of an empty file", func() {
	It("still reports the missing postgres.host", func() {
		_, err := settings.Parse(nil, "/")
		Expect(err).To(MatchError(ContainSubstring("postgres.host")))
	})
})

var _ = Describe("Defaults", func() {
	It("is what Parse starts from", func() {
		d := settings.Defaults()
		Expect(d.Exporter.Interval).To(Equal(30 * time.Second))
		Expect(d.Postgres.Host).To(BeEmpty())
		Expect(d.Postgres.User).To(BeEmpty())
		Expect(d.PlanInterval).To(Equal(30 * time.Second))
	})
})

var _ = DescribeTable("DefaultExporterTimeout",
	func(interval, want time.Duration) {
		Expect(settings.DefaultExporterTimeout(interval)).To(Equal(want))
	},
	Entry("30s", 30*time.Second, 10*time.Second),
	Entry("20s", 20*time.Second, 10*time.Second),
	Entry("10s", 10*time.Second, 5*time.Second),
	Entry("1s", time.Second, 500*time.Millisecond),
)

var _ = Describe("Parse of a logs block", func() {
	It("logs defaults", func() {
		s, err := settings.Parse([]byte("postgres: {host: db, user: monitor}\nexporter:\n  endpoint: https://c/v1/metrics\n"+
			"logs: {directory: d, endpoint: https://c/v1/logs}\n"), "/etc/x")
		Expect(err).NotTo(HaveOccurred())

		Expect(s.Logs).To(Equal(&settings.Logs{
			Directory:            "/etc/x/d",
			Files:                "*.json",
			PollInterval:         time.Second,
			Endpoint:             "https://c/v1/logs",
			ExportInterval:       10 * time.Second,
			MaxRecordsPerRequest: 1000,
			Limits: settings.LogLimits{
				MaxFiles:        8,
				MaxLineBytes:    65536,
				MaxBytesPerPoll: 1048576,
				MaxQueuedBytes:  4194304,
			},
		}))
		Expect(s.Logs.Include).To(BeEmpty())
		Expect(s.Logs.Exclude).To(BeEmpty())
		Expect(s.Logs.DropFields).To(BeEmpty())
	})

	It("has no logs without a logs block", func() {
		s, err := settings.Parse([]byte("postgres: {host: db, user: monitor}\nexporter:\n  endpoint: https://c/v1/metrics\n"), "/etc/x")
		Expect(err).NotTo(HaveOccurred())
		Expect(s.Logs).To(BeNil())
	})
})
