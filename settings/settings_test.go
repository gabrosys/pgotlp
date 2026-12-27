package settings_test

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/gabrosys/pgotlp/internal/serverlog"
	"github.com/gabrosys/pgotlp/settings"
	"github.com/gabrosys/pgotlp/test/fixture"
)

// loadFile reads the file at path and parses it relative to its directory, as the engine does.
func loadFile(path string) (settings.Settings, error) {
	data, err := os.ReadFile(path) //nolint:gosec // test fixture path
	if err != nil {
		return settings.Settings{}, fmt.Errorf("read settings: %w", err)
	}

	return parseIn(data, filepath.Dir(path))
}

// load reads testdata/name and parses it relative to testdata.
func load(name string) (settings.Settings, error) {
	data, err := fixture.Open(GinkgoTB(), "testdata").ReadFile(name)
	if err != nil {
		return settings.Settings{}, fmt.Errorf("read settings: %w", err)
	}

	return parseIn(data, "testdata")
}

// parseIn parses data with relative paths resolved against dir.
func parseIn(data []byte, dir string) (settings.Settings, error) {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return settings.Settings{}, fmt.Errorf("resolve settings directory: %w", err)
	}

	return settings.Parse(data, abs)
}

func mustLoad(name string) settings.Settings {
	GinkgoHelper()
	s, err := load(name)
	Expect(err).ToNot(HaveOccurred())
	return s
}

func writeConfig(content string) string {
	GinkgoHelper()
	p := filepath.Join(GinkgoT().TempDir(), "engine.yaml")
	Expect(os.WriteFile(p, []byte(content), 0o600)).To(Succeed())
	return p
}

var _ = Describe("Parse of a settings file", func() {
	It("applies defaults to a minimal file", func() {
		s := mustLoad("minimal.yaml")

		Expect(s.Postgres).To(Equal(settings.Postgres{
			Host:           "db",
			Port:           5432,
			User:           "monitor",
			SSLMode:        "disable",
			Database:       "postgres",
			MaxConnections: 4,
		}))
		Expect(s.PlanInterval).To(Equal(30 * time.Second))
		Expect(s.DefaultInterval).To(Equal(30 * time.Second))
		Expect(s.Groups).To(BeEmpty())
		Expect(s.Limits).To(Equal(settings.Limits{
			QueryTimeout:        10 * time.Second,
			LockTimeout:         time.Second,
			MaxRowsPerQuery:     10000,
			MaxSeriesPerQuery:   10000,
			MaxSeriesTotal:      50000,
			MaxDatabases:        50,
			MaxLabelValueLength: 1024,
			MaxLabelsPerSeries:  32,
		}))
		Expect(s.Sources).To(BeEmpty())
		Expect(s.Exporter).To(Equal(settings.Exporter{
			Protocol:            "http/protobuf",
			Endpoint:            "http://collector:4318",
			TLS:                 settings.TLS{MinVersion: "1.2"},
			Compression:         "gzip",
			Interval:            30 * time.Second,
			Timeout:             10 * time.Second,
			MaxPointsPerRequest: 2000,
		}))
	})

	It("defaults the exporter timeout to half the interval when that is below 10s", func() {
		p := writeConfig("postgres: {host: db, user: monitor}\nexporter:\n  endpoint: http://x\n  interval: 6s\n")

		s, err := loadFile(p)

		Expect(err).ToNot(HaveOccurred())
		Expect(s.Exporter.Timeout).To(Equal(3 * time.Second))
	})

	It("reads every field of a full file and resolves relative paths against the file directory", func() {
		s := mustLoad("full.yaml")
		dir, err := filepath.Abs("testdata")
		Expect(err).ToNot(HaveOccurred())

		Expect(s).To(Equal(settings.Settings{
			Postgres: settings.Postgres{
				Host:            "db.internal",
				Port:            6432,
				User:            "metrics",
				SSLMode:         "require",
				PasswordFile:    filepath.Join(dir, "secrets/pg-password"),
				Database:        "app",
				MaxConnections:  8,
				KeepConnections: true,
			},
			PlanInterval:    time.Minute,
			DefaultInterval: 45 * time.Second,
			Groups: []settings.Group{
				{Name: "fast", Interval: 5 * time.Second, Queries: []string{"pg_stat_*", "pg_locks"}},
				{Name: "slow", Interval: 5 * time.Minute, Queries: []string{"pg_database_size"}},
			},
			Limits: settings.Limits{
				QueryTimeout:        20 * time.Second,
				LockTimeout:         2 * time.Second,
				MaxRowsPerQuery:     100,
				MaxSeriesPerQuery:   200,
				MaxSeriesTotal:      300,
				MaxDatabases:        10,
				MaxLabelValueLength: 64,
				MaxLabelsPerSeries:  8,
			},
			Exclude: settings.Exclude{
				Queries:   []string{"pg_slow_*"},
				Metrics:   []string{"pg_wal_lsn"},
				Databases: []string{"template*", "postgres"},
			},
			Sources: []string{filepath.Join(dir, "queries/default.yaml"), "/etc/pgotlp/extra.yaml"},
			Exporter: settings.Exporter{
				Protocol: "grpc",
				Endpoint: "https://collector:4317",
				TLS: settings.TLS{
					CAFile:     filepath.Join(dir, "certs/ca.pem"),
					CertFile:   filepath.Join(dir, "certs/tls.crt"),
					KeyFile:    filepath.Join(dir, "certs/tls.key"),
					ServerName: "collector.internal",
					MinVersion: "1.3",
				},
				HeadersFile:         filepath.Join(dir, "secrets/headers"),
				Compression:         "none",
				Interval:            20 * time.Second,
				Timeout:             7 * time.Second,
				MaxPointsPerRequest: 500,
			},
		}))
	})

	It("fails on an unknown key", func() {
		_, err := load("unknown-key.yaml")
		Expect(err).To(MatchError(ContainSubstring("retries")))
	})

	It("fails on a malformed duration", func() {
		p := writeConfig("postgres: {host: db, user: monitor}\nplanInterval: soon\nexporter:\n  endpoint: http://x\n")
		_, err := loadFile(p)
		Expect(err).To(HaveOccurred())
	})

	It("reports an empty file as a missing postgres.host", func() {
		_, err := loadFile(writeConfig(""))
		Expect(err).To(MatchError(ContainSubstring("postgres.host")))
	})

	It("gives a group without interval the default interval", func() {
		p := writeConfig("postgres: {host: db, user: monitor}\ndefaultInterval: 45s\nexporter:\n  endpoint: http://x\ngroups:\n  - name: g\n    queries: [q]\n")

		s, err := loadFile(p)

		Expect(err).ToNot(HaveOccurred())
		Expect(s.Groups[0].Interval).To(Equal(45 * time.Second))
	})

	It("rejects an explicit zero group interval", func() {
		p := writeConfig("postgres: {host: db, user: monitor}\nexporter:\n  endpoint: http://x\ngroups:\n  - name: g\n    interval: 0s\n    queries: [q]\n")

		_, err := loadFile(p)

		Expect(err).To(MatchError(ContainSubstring("groups[0].interval")))
	})

	DescribeTable("rejects an unknown key at every level",
		func(doc, key string) {
			_, err := loadFile(writeConfig(doc))
			Expect(err).To(MatchError(ContainSubstring(key)))
		},
		Entry("top level", "postgres: {host: db, user: monitor}\nbogusTop: 1\nexporter:\n  endpoint: http://x\n", "bogusTop"),
		Entry("postgres", "postgres:\n  host: db\n  user: monitor\n  bogusPg: 1\nexporter:\n  endpoint: http://x\n", "bogusPg"),
		Entry("group item", "postgres: {host: db, user: monitor}\nexporter:\n  endpoint: http://x\ngroups:\n  - name: g\n    queries: [q]\n    bogusGroup: 1\n", "bogusGroup"),
		Entry("limits", "postgres: {host: db, user: monitor}\nlimits:\n  bogusLimit: 1\nexporter:\n  endpoint: http://x\n", "bogusLimit"),
		Entry("exclude", "postgres: {host: db, user: monitor}\nexclude:\n  bogusExclude: [a]\nexporter:\n  endpoint: http://x\n", "bogusExclude"),
		Entry("exporter.tls", "postgres: {host: db, user: monitor}\nexporter:\n  endpoint: https://x\n  tls:\n    bogusTLS: 1\n", "bogusTLS"),
	)

	It("rejects resourceAttributes as an unknown key", func() {
		_, err := settings.Parse([]byte("postgres: {host: db, user: monitor}\nexporter:\n  endpoint: http://x\nresourceAttributes: {a: b}\n"), "/")
		Expect(err).To(MatchError(ContainSubstring("field resourceAttributes not found in type settings.Settings")))
	})

	It("rejects a zero exporter timeout instead of defaulting it", func() {
		p := writeConfig("postgres: {host: db, user: monitor}\nexporter:\n  endpoint: http://x\n  timeout: 0s\n")
		_, err := loadFile(p)
		Expect(err).To(MatchError(ContainSubstring("exporter.timeout")))
	})
})

var _ = Describe("Validate", func() {
	DescribeTable("rejects",
		func(mutate func(*settings.Settings), field string) {
			s := mustLoad("minimal.yaml")
			s.Groups = []settings.Group{{Name: "g", Interval: 10 * time.Second, Queries: []string{"q"}}}
			Expect(s.Validate()).To(Succeed())

			mutate(&s)

			Expect(s.Validate()).To(MatchError(ContainSubstring(field)))
		},
		Entry("planInterval below 1s", func(s *settings.Settings) { s.PlanInterval = 999 * time.Millisecond }, "planInterval"),
		Entry("defaultInterval below 1s", func(s *settings.Settings) { s.DefaultInterval = 0 }, "defaultInterval"),
		Entry("group interval below 1s", func(s *settings.Settings) { s.Groups[0].Interval = time.Millisecond }, "groups[0].interval"),
		Entry("exporter interval below 1s", func(s *settings.Settings) { s.Exporter.Interval = 500 * time.Millisecond }, "exporter.interval"),
		Entry("exporter timeout above half the interval", func(s *settings.Settings) {
			s.Exporter.Interval = 20 * time.Second
			s.Exporter.Timeout = 11 * time.Second
		}, "exporter.timeout"),
		Entry("exporter timeout zero", func(s *settings.Settings) { s.Exporter.Timeout = 0 }, "exporter.timeout"),
		Entry("empty endpoint", func(s *settings.Settings) { s.Exporter.Endpoint = "" }, "exporter.endpoint"),
		Entry("non-http endpoint", func(s *settings.Settings) { s.Exporter.Endpoint = "ftp://x" }, "exporter.endpoint"),
		Entry("endpoint without host", func(s *settings.Settings) { s.Exporter.Endpoint = "http://" }, "exporter.endpoint"),
		Entry("endpoint with a port and no host", func(s *settings.Settings) { s.Exporter.Endpoint = "https://:4317" }, "exporter.endpoint"),
		Entry("endpoint without scheme", func(s *settings.Settings) { s.Exporter.Endpoint = "collector:4318" }, "exporter.endpoint"),
		Entry("endpoint with a user and password", func(s *settings.Settings) {
			s.Exporter.Endpoint = "http://user:pw@x/v1/metrics"
		}, "exporter.endpoint"),
		Entry("endpoint with a user", func(s *settings.Settings) { s.Exporter.Endpoint = "http://token@x/v1/metrics" }, "exporter.endpoint"),
		Entry("endpoint with a query", func(s *settings.Settings) { s.Exporter.Endpoint = "http://x/v1/metrics?key=k" }, "exporter.endpoint"),
		Entry("endpoint with a fragment", func(s *settings.Settings) { s.Exporter.Endpoint = "http://x/v1/metrics#f" }, "exporter.endpoint"),
		Entry("tls with an http endpoint", func(s *settings.Settings) { s.Exporter.TLS.CAFile = "/ca.pem" }, "exporter.tls"),
		Entry("certFile without keyFile", func(s *settings.Settings) {
			s.Exporter.Endpoint = "https://x"
			s.Exporter.TLS.CertFile = "/c.pem"
		}, "exporter.tls.keyFile"),
		Entry("keyFile without certFile", func(s *settings.Settings) {
			s.Exporter.Endpoint = "https://x"
			s.Exporter.TLS.KeyFile = "/k.pem"
		}, "exporter.tls.certFile"),
		Entry("tls minVersion 1.3 with an http endpoint", func(s *settings.Settings) { s.Exporter.TLS.MinVersion = "1.3" }, "exporter.tls"),
		Entry("tls minVersion", func(s *settings.Settings) { s.Exporter.TLS.MinVersion = "1.1" }, "exporter.tls.minVersion"),
		Entry("protocol", func(s *settings.Settings) { s.Exporter.Protocol = "http/json" }, "exporter.protocol"),
		Entry("compression", func(s *settings.Settings) { s.Exporter.Compression = "zstd" }, "exporter.compression"),
		Entry("maxPointsPerRequest", func(s *settings.Settings) { s.Exporter.MaxPointsPerRequest = 0 }, "exporter.maxPointsPerRequest"),
		Entry("group without queries", func(s *settings.Settings) { s.Groups[0].Queries = nil }, "groups[0].queries"),
		Entry("group without name", func(s *settings.Settings) { s.Groups[0].Name = "" }, "groups[0].name"),
		Entry("duplicate group names", func(s *settings.Settings) {
			s.Groups = append(s.Groups, s.Groups[0])
		}, `duplicate group name "g"`),
		Entry("group pattern", func(s *settings.Settings) { s.Groups[0].Queries = []string{"pg_[a"} }, "groups[0].queries[0]"),
		Entry("exclude query pattern", func(s *settings.Settings) { s.Exclude.Queries = []string{"[x"} }, "exclude.queries[0]"),
		Entry("exclude metric pattern", func(s *settings.Settings) { s.Exclude.Metrics = []string{"[x"} }, "exclude.metrics[0]"),
		Entry("exclude database pattern", func(s *settings.Settings) { s.Exclude.Databases = []string{"[x"} }, "exclude.databases[0]"),
		Entry("maxConnections", func(s *settings.Settings) { s.Postgres.MaxConnections = 0 }, "postgres.maxConnections"),
		Entry("keepConnections with 2 connections", func(s *settings.Settings) {
			s.Postgres.KeepConnections, s.Postgres.MaxConnections = true, 2
		}, "postgres.keepConnections: needs postgres.maxConnections of at least 3, got 2"),
		Entry("port", func(s *settings.Settings) { s.Postgres.Port = 0 }, "postgres.port"),
		Entry("host", func(s *settings.Settings) { s.Postgres.Host = "" }, "postgres.host"),
		Entry("user", func(s *settings.Settings) { s.Postgres.User = "" }, "postgres.user"),
		Entry("database", func(s *settings.Settings) { s.Postgres.Database = "" }, "postgres.database"),
		Entry("queryTimeout below 100ms", func(s *settings.Settings) { s.Limits.QueryTimeout = 99 * time.Millisecond }, "limits.queryTimeout"),
		Entry("lockTimeout", func(s *settings.Settings) { s.Limits.LockTimeout = 0 }, "limits.lockTimeout"),
		Entry("maxRowsPerQuery", func(s *settings.Settings) { s.Limits.MaxRowsPerQuery = 0 }, "limits.maxRowsPerQuery"),
		Entry("maxSeriesPerQuery", func(s *settings.Settings) { s.Limits.MaxSeriesPerQuery = 0 }, "limits.maxSeriesPerQuery"),
		Entry("maxSeriesTotal", func(s *settings.Settings) { s.Limits.MaxSeriesTotal = 0 }, "limits.maxSeriesTotal"),
		Entry("maxDatabases", func(s *settings.Settings) { s.Limits.MaxDatabases = 0 }, "limits.maxDatabases"),
		Entry("maxLabelValueLength", func(s *settings.Settings) { s.Limits.MaxLabelValueLength = 0 }, "limits.maxLabelValueLength"),
		Entry("maxLabelsPerSeries", func(s *settings.Settings) { s.Limits.MaxLabelsPerSeries = 0 }, "limits.maxLabelsPerSeries"),
	)

	DescribeTable("bounds the timeouts by PostgreSQL's integer milliseconds",
		func(mutate func(*settings.Settings), message string) {
			s := mustLoad("minimal.yaml")
			mutate(&s)
			if message == "" {
				Expect(s.Validate()).To(Succeed())
				return
			}
			Expect(s.Validate()).To(MatchError(ContainSubstring(message)))
		},
		Entry("queryTimeout at INT_MAX/2 ms", func(s *settings.Settings) { s.Limits.QueryTimeout = 1073741823 * time.Millisecond }, ""),
		Entry("queryTimeout one past", func(s *settings.Settings) { s.Limits.QueryTimeout = 1073741824 * time.Millisecond },
			"limits.queryTimeout: must be at most 1073741823ms"),
		Entry("lockTimeout at 1ms", func(s *settings.Settings) { s.Limits.LockTimeout = time.Millisecond }, ""),
		Entry("lockTimeout below 1ms", func(s *settings.Settings) { s.Limits.LockTimeout = 999 * time.Microsecond },
			"limits.lockTimeout: must be at least 1ms, got 999µs"),
		Entry("lockTimeout at INT_MAX ms", func(s *settings.Settings) { s.Limits.LockTimeout = 2147483647 * time.Millisecond }, ""),
		Entry("lockTimeout one past", func(s *settings.Settings) { s.Limits.LockTimeout = 2147483648 * time.Millisecond },
			"limits.lockTimeout: must be at most 2147483647ms"),
	)

	DescribeTable("never echoes the user info, the query or the fragment of a rejected endpoint",
		func(endpoint string) {
			s := mustLoad("minimal.yaml")
			s.Exporter.Endpoint = endpoint
			err := s.Validate()
			Expect(err).To(MatchError(ContainSubstring("exporter.endpoint")))
			Expect(err.Error()).NotTo(ContainSubstring("secret"))
		},
		Entry("a password", "https://user:secret@x/v1/metrics"),
		Entry("a user", "https://secret@x/v1/metrics"),
		Entry("a query", "https://x/v1/metrics?token=secret"),
		Entry("a fragment", "https://x/v1/metrics#secret"),
		Entry("a password with another scheme", "ftp://user:secret@x"),
		Entry("a password without a host", "http://user:secret@"),
		Entry("a password in a URL that does not parse", "http://user:secret@[::1"),
		Entry("a password without a scheme", "user:secret@collector:4318"),
		Entry("a password after a scheme without slashes", "http:user:secret@collector:4318"),
		Entry("a password after a single slash", "https:/user:secret@collector:4318"),
		Entry("a password after three slashes", "http:///user:secret@collector:4318"),
	)

	It("leaves keepConnections off by default, and accepts it with 3 connections", func() {
		s := mustLoad("minimal.yaml")
		Expect(s.Postgres.KeepConnections).To(BeFalse())
		s.Postgres.KeepConnections, s.Postgres.MaxConnections = true, 3
		Expect(s.Validate()).To(Succeed())
	})

	It("reports every problem at once", func() {
		s := mustLoad("minimal.yaml")
		s.Postgres.User = ""
		s.Postgres.MaxConnections = 0

		err := s.Validate()

		Expect(err).To(MatchError(ContainSubstring("postgres.user")))
		Expect(err).To(MatchError(ContainSubstring("postgres.maxConnections")))
	})

	It("accepts tls settings with an https endpoint and an equal timeout and half interval", func() {
		s := mustLoad("full.yaml")
		s.Exporter.Interval = 14 * time.Second
		s.Exporter.Timeout = 7 * time.Second
		Expect(s.Validate()).To(Succeed())
	})
})

var _ = Describe("groups", func() {
	var s settings.Settings

	BeforeEach(func() {
		s = mustLoad("full.yaml")
	})

	It("GroupFor takes the first matching group", func() {
		s.Groups = append(s.Groups, settings.Group{Name: "all", Interval: time.Minute, Queries: []string{"pg_*"}})

		g, d := s.GroupFor("pg_stat_activity")
		Expect(g).To(Equal("fast"))
		Expect(d).To(Equal(5 * time.Second))

		g, d = s.GroupFor("pg_database_size")
		Expect(g).To(Equal("slow"))
		Expect(d).To(Equal(5 * time.Minute))
	})

	It("GroupFor falls back to the default interval", func() {
		g, d := s.GroupFor("other")
		Expect(g).To(BeEmpty())
		Expect(d).To(Equal(45 * time.Second))
	})

	It("Warnings names a query matched by two groups", func() {
		s.Groups = append(s.Groups, settings.Group{Name: "all", Interval: time.Minute, Queries: []string{"pg_locks"}})

		w := s.Warnings([]string{"pg_locks", "pg_stat_activity", "pg_database_size"})

		Expect(w).To(HaveLen(1))
		Expect(w[0]).To(And(ContainSubstring("pg_locks"), ContainSubstring("fast"), ContainSubstring("all")))
	})

	It("Warnings names a group pattern that matches no query", func() {
		w := s.Warnings([]string{"pg_locks", "pg_database_size", "pg_stat_x"})

		Expect(w).To(BeEmpty())

		w = s.Warnings([]string{"pg_locks", "pg_stat_x"})
		Expect(w).To(ConsistOf(And(ContainSubstring("slow"), ContainSubstring("pg_database_size"))))
	})
})

var _ = Describe("exclusions", func() {
	It("match names and globs", func() {
		s := mustLoad("full.yaml")

		Expect(s.ExcludedQuery("pg_slow_scan")).To(BeTrue())
		Expect(s.ExcludedQuery("pg_locks")).To(BeFalse())
		Expect(s.ExcludedMetric("pg_wal_lsn")).To(BeTrue())
		Expect(s.ExcludedMetric("pg_wal_lsn_diff")).To(BeFalse())
		Expect(s.ExcludedDatabase("template1")).To(BeTrue())
		Expect(s.ExcludedDatabase("postgres")).To(BeTrue())
		Expect(s.ExcludedDatabase("app")).To(BeFalse())
	})
})

var _ = Describe("events defaults", func() {
	It("loads the defaults for an events block with only sources and endpoint", func() {
		s := mustLoad("events.yaml")
		dir, err := filepath.Abs("testdata")
		Expect(err).NotTo(HaveOccurred())

		Expect(s.Events).To(Equal(&settings.Events{
			Sources:              []string{filepath.Join(dir, "events/audit.yaml")},
			Endpoint:             "http://collector:4318/v1/logs",
			ExportInterval:       10 * time.Second,
			MaxRecordsPerRequest: 1000,
			Limits: settings.EventLimits{
				MaxRowsPerRun:    10000,
				MaxBytesPerRun:   4194304,
				MaxRecordBytes:   65536,
				MaxQueuedBytes:   16777216,
				MaxOverlapHashes: 50000,
			},
		}))
		Expect(s.EventsExporter().Timeout).To(Equal(5 * time.Second))
	})

	It("has no events without an events block", func() {
		Expect(mustLoad("minimal.yaml").Events).To(BeNil())
	})

	It("keeps an explicit maxOverlapHashes of 0 and takes the exporter's connection settings", func() {
		s, err := settings.Parse([]byte(`postgres: {host: db, user: monitor}
exporter:
  endpoint: https://x/v1/metrics
  protocol: grpc
  compression: none
  headersFile: h
  timeout: 4s
events:
  endpoint: https://x
  exportInterval: 8s
  limits:
    maxOverlapHashes: 0
`), "/etc/x")
		Expect(err).NotTo(HaveOccurred())
		Expect(s.Events.Limits.MaxOverlapHashes).To(BeZero())
		x := s.EventsExporter()
		Expect(x.Protocol).To(Equal("grpc"))
		Expect(x.Compression).To(Equal("none"))
		Expect(x.HeadersFile).To(Equal("/etc/x/h"))
		Expect(x.Timeout).To(Equal(4 * time.Second))
	})
})

var _ = Describe("Settings.EventsExporter", func() {
	It("takes the metrics exporter's connection settings for Settings built without Parse", func() {
		s := settings.Defaults()
		s.Postgres.Host, s.Postgres.User = "db", "monitor"
		s.Exporter.Endpoint, s.Exporter.Timeout = "https://x/v1/metrics", 4*time.Second
		s.Exporter.HeadersFile = "/etc/x/h"
		s.Exporter.TLS.CAFile = "/etc/x/ca"
		ev := settings.DefaultEvents()
		ev.Endpoint = "https://x/v1/logs"
		s.Events = &ev
		Expect(s.Validate()).To(Succeed())

		Expect(s.EventsExporter()).To(Equal(settings.Exporter{
			Protocol:    "http/protobuf",
			Endpoint:    "https://x/v1/logs",
			TLS:         settings.TLS{CAFile: "/etc/x/ca", MinVersion: "1.2"},
			HeadersFile: "/etc/x/h",
			Compression: "gzip",
			Interval:    10 * time.Second,
			Timeout:     5 * time.Second,
		}))
	})
})

var _ = Describe("events validation", func() {
	DescribeTable("rejects one past each bound, naming the path",
		func(mutate func(*settings.Events), path string) {
			s := mustLoad("events.yaml")
			Expect(s.Validate()).To(Succeed())

			mutate(s.Events)

			Expect(s.Validate()).To(MatchError(ContainSubstring(path + ": ")))
		},
		Entry("17 sources", func(e *settings.Events) {
			e.Sources = nil
			for i := range 17 {
				e.Sources = append(e.Sources, fmt.Sprintf("/s%d", i))
			}
		}, "events.sources"),
		Entry("exportInterval 999ms", func(e *settings.Events) { e.ExportInterval = 999 * time.Millisecond }, "events.exportInterval"),
		Entry("maxRecordsPerRequest 0", func(e *settings.Events) { e.MaxRecordsPerRequest = 0 }, "events.maxRecordsPerRequest"),
		Entry("maxRecordsPerRequest 10001", func(e *settings.Events) { e.MaxRecordsPerRequest = 10001 }, "events.maxRecordsPerRequest"),
		Entry("maxRowsPerRun 0", func(e *settings.Events) { e.Limits.MaxRowsPerRun = 0 }, "events.limits.maxRowsPerRun"),
		Entry("maxRowsPerRun 100001", func(e *settings.Events) { e.Limits.MaxRowsPerRun = 100001 }, "events.limits.maxRowsPerRun"),
		Entry("maxBytesPerRun 65535", func(e *settings.Events) { e.Limits.MaxBytesPerRun = 65535 }, "events.limits.maxBytesPerRun"),
		Entry("maxBytesPerRun 16777217", func(e *settings.Events) {
			e.Limits.MaxBytesPerRun = 16777217
		}, "events.limits.maxBytesPerRun"),
		Entry("maxRecordBytes 1023", func(e *settings.Events) { e.Limits.MaxRecordBytes = 1023 }, "events.limits.maxRecordBytes"),
		Entry("maxRecordBytes above maxBytesPerRun", func(e *settings.Events) {
			e.Limits.MaxRecordBytes = e.Limits.MaxBytesPerRun + 1
		}, "events.limits.maxRecordBytes"),
		Entry("maxQueuedBytes 65535", func(e *settings.Events) { e.Limits.MaxQueuedBytes = 65535 }, "events.limits.maxQueuedBytes"),
		Entry("maxQueuedBytes 67108865", func(e *settings.Events) {
			e.Limits.MaxQueuedBytes = 67108865
		}, "events.limits.maxQueuedBytes"),
		Entry("maxOverlapHashes -1", func(e *settings.Events) { e.Limits.MaxOverlapHashes = -1 }, "events.limits.maxOverlapHashes"),
		Entry("maxOverlapHashes 1000001", func(e *settings.Events) {
			e.Limits.MaxOverlapHashes = 1000001
		}, "events.limits.maxOverlapHashes"),
		Entry("an endpoint with user info", func(e *settings.Events) { e.Endpoint = "http://user:pw@x/v1/logs" }, "events.endpoint"),
		Entry("a timeout above half exportInterval", func(e *settings.Events) { e.Timeout = 5*time.Second + 1 }, "exporter.timeout"),
	)

	It("accepts each bound", func() {
		s := mustLoad("events.yaml")
		e := s.Events
		e.Sources = nil
		for i := range 16 {
			e.Sources = append(e.Sources, fmt.Sprintf("/s%d", i))
		}
		e.ExportInterval, e.Timeout = time.Second, 500*time.Millisecond
		e.MaxRecordsPerRequest = 10000
		e.Limits = settings.EventLimits{
			MaxRowsPerRun: 100000, MaxBytesPerRun: 16777216, MaxRecordBytes: 16777216, MaxQueuedBytes: 67108864, MaxOverlapHashes: 1000000,
		}
		Expect(s.Validate()).To(Succeed())

		e.MaxRecordsPerRequest = 1
		e.Limits = settings.EventLimits{MaxRowsPerRun: 1, MaxBytesPerRun: 65536, MaxRecordBytes: 1024, MaxQueuedBytes: 65536}
		Expect(s.Validate()).To(Succeed())
	})

	It("never echoes the user info of a rejected events endpoint", func() {
		s := mustLoad("events.yaml")
		s.Events.Endpoint = "https://user:secret@x/v1/logs"
		Expect(s.Validate()).To(MatchError(ContainSubstring("events.endpoint")))
		Expect(s.Validate().Error()).NotTo(ContainSubstring("secret"))
	})

	It("rejects a sources list without endpoint", func() {
		_, err := settings.Parse([]byte("postgres: {host: db, user: monitor}\nexporter:\n  endpoint: http://x\nevents:\n  sources: [a.yaml]\n"), "/")
		Expect(err).To(MatchError(ContainSubstring("events.endpoint: must not be empty")))
	})

	It("rejects an exporter timeout above half exportInterval", func() {
		_, err := settings.Parse([]byte(
			"postgres: {host: db, user: monitor}\nexporter:\n  endpoint: http://x\n  timeout: 6s\nevents:\n  endpoint: http://x/v1/logs\n"), "/")
		Expect(err).To(MatchError(ContainSubstring("exporter.timeout: for events, must be above 0 and at most half of the export interval (5s), got 6s")))
	})

	It("reports every violation in one error, each naming its path", func() {
		s := mustLoad("events.yaml")
		s.Events.Endpoint = ""
		s.Events.ExportInterval = 0
		s.Events.MaxRecordsPerRequest = 0
		s.Events.Limits.MaxQueuedBytes = 0
		s.Events.Limits.MaxOverlapHashes = -1

		err := s.Validate()

		for _, path := range []string{
			"events.endpoint: ", "events.exportInterval: ", "exporter.timeout: ", "events.maxRecordsPerRequest: ",
			"events.limits.maxQueuedBytes: ", "events.limits.maxOverlapHashes: ",
		} {
			Expect(err).To(MatchError(ContainSubstring(path)))
		}
	})
})

// withLogs returns minimal.yaml with a valid logs block.
func withLogs() settings.Settings {
	GinkgoHelper()
	s := mustLoad("minimal.yaml")
	l := settings.DefaultLogs()
	l.Directory, l.Endpoint = "/var/log/pg", "http://collector:4318/v1/logs"
	s.Logs = &l
	Expect(s.Validate()).To(Succeed())
	return s
}

// excludeRule returns logs.exclude[i], growing the list with valid rules.
func excludeRule(l *settings.Logs, i int) *settings.LogRule {
	for len(l.Exclude) <= i {
		l.Exclude = append(l.Exclude, settings.LogRule{MinSeverity: "ERROR"})
	}
	return &l.Exclude[i]
}

// dropField returns logs.dropFields[i], growing the list with valid keys.
func dropField(l *settings.Logs, i int) *string {
	for len(l.DropFields) <= i {
		l.DropFields = append(l.DropFields, "pid")
	}
	return &l.DropFields[i]
}

// entries returns n distinct path.Match patterns.
func entries(n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("v%d", i)
	}
	return out
}

type logsCase struct {
	name   string
	mutate func(*settings.Logs)
	key    string
}

var logsCases = []logsCase{
	{"missing directory", func(l *settings.Logs) { l.Directory = "" }, "logs.directory"},
	{"missing endpoint", func(l *settings.Logs) { l.Endpoint = "" }, "logs.endpoint"},
	{"files [", func(l *settings.Logs) { l.Files = "[" }, "logs.files"},
	{"pollInterval 99ms", func(l *settings.Logs) { l.PollInterval = 99 * time.Millisecond }, "logs.pollInterval"},
	{"pollInterval 61s", func(l *settings.Logs) { l.PollInterval = 61 * time.Second }, "logs.pollInterval"},
	{"maxFiles 0", func(l *settings.Logs) { l.Limits.MaxFiles = 0 }, "logs.limits.maxFiles"},
	{"maxFiles 65", func(l *settings.Logs) { l.Limits.MaxFiles = 65 }, "logs.limits.maxFiles"},
	{"maxLineBytes 1023", func(l *settings.Logs) { l.Limits.MaxLineBytes = 1023 }, "logs.limits.maxLineBytes"},
	{"maxLineBytes 1048577", func(l *settings.Logs) { l.Limits.MaxLineBytes = 1048577 }, "logs.limits.maxLineBytes"},
	{"maxBytesPerPoll below maxLineBytes", func(l *settings.Logs) {
		l.Limits.MaxBytesPerPoll = l.Limits.MaxLineBytes - 1
	}, "logs.limits.maxBytesPerPoll"},
	{"maxBytesPerPoll 16777217", func(l *settings.Logs) { l.Limits.MaxBytesPerPoll = 16777217 }, "logs.limits.maxBytesPerPoll"},
	{"maxQueuedBytes 65535", func(l *settings.Logs) { l.Limits.MaxQueuedBytes = 65535 }, "logs.limits.maxQueuedBytes"},
	{"maxQueuedBytes 67108865", func(l *settings.Logs) { l.Limits.MaxQueuedBytes = 67108865 }, "logs.limits.maxQueuedBytes"},
	{"maxRecordsPerRequest 0", func(l *settings.Logs) { l.MaxRecordsPerRequest = 0 }, "logs.maxRecordsPerRequest"},
	{"maxRecordsPerRequest 10001", func(l *settings.Logs) { l.MaxRecordsPerRequest = 10001 }, "logs.maxRecordsPerRequest"},
	{"exportInterval 999ms", func(l *settings.Logs) { l.ExportInterval = 999 * time.Millisecond }, "logs.exportInterval"},
	{"33 include rules", func(l *settings.Logs) {
		l.Include = make([]settings.LogRule, 33)
		for i := range l.Include {
			l.Include[i].MinSeverity = "LOG"
		}
	}, "logs.include"},
	{"an empty rule", func(l *settings.Logs) { *excludeRule(l, 0) = settings.LogRule{} }, "logs.exclude[0]"},
	{"a rule list of 0 entries", func(l *settings.Logs) {
		*excludeRule(l, 1) = settings.LogRule{Databases: []string{}}
	}, "logs.exclude[1].databases"},
	{"a rule list of 65 entries", func(l *settings.Logs) {
		*excludeRule(l, 2) = settings.LogRule{Users: entries(65)}
	}, "logs.exclude[2].users"},
	{"pattern [", func(l *settings.Logs) {
		*excludeRule(l, 3) = settings.LogRule{BackendTypes: []string{"["}}
	}, "logs.exclude[3].backendTypes[0]"},
	{"minSeverity DEBUG1", func(l *settings.Logs) {
		*excludeRule(l, 4) = settings.LogRule{MinSeverity: "DEBUG1"}
	}, "logs.exclude[4].minSeverity"},
	{"sqlstate 2", func(l *settings.Logs) {
		*excludeRule(l, 5) = settings.LogRule{Sqlstates: []string{"2"}}
	}, "logs.exclude[5].sqlstates[0]"},
	{"sqlstate 280", func(l *settings.Logs) {
		*excludeRule(l, 6) = settings.LogRule{Sqlstates: []string{"280"}}
	}, "logs.exclude[6].sqlstates[0]"},
	{"sqlstate 28p01", func(l *settings.Logs) {
		*excludeRule(l, 7) = settings.LogRule{Sqlstates: []string{"28p01"}}
	}, "logs.exclude[7].sqlstates[0]"},
	{"message (", func(l *settings.Logs) {
		*excludeRule(l, 8) = settings.LogRule{Message: "("}
	}, "logs.exclude[8].message"},
	{"a 1025-byte message", func(l *settings.Logs) {
		*excludeRule(l, 9) = settings.LogRule{Message: strings.Repeat("a", 1025)}
	}, "logs.exclude[9].message"},
	{"dropFields message", func(l *settings.Logs) { *dropField(l, 0) = "message" }, "logs.dropFields[0]"},
	{"dropFields Bad-Key", func(l *settings.Logs) { *dropField(l, 1) = "Bad-Key" }, "logs.dropFields[1]"},
}

var _ = Describe("logs validation", func() {
	tableEntries := make([]TableEntry, 0, len(logsCases))
	for _, c := range logsCases {
		tableEntries = append(tableEntries, Entry(c.name, c.mutate, c.key))
	}

	DescribeTable("gives one error naming the key",
		func(mutate func(*settings.Logs), key string) {
			s := withLogs()

			mutate(s.Logs)

			err := s.Validate()
			Expect(err).To(HaveOccurred())
			joined, ok := err.(interface{ Unwrap() []error })
			Expect(ok).To(BeTrue())
			Expect(joined.Unwrap()).To(HaveLen(1))
			Expect(err).To(MatchError(HavePrefix(key + ": ")))
		},
		tableEntries,
	)

	It("gives all errors in one Validate", func() {
		s := withLogs()
		for _, c := range logsCases {
			c.mutate(s.Logs)
		}

		err := s.Validate()

		for _, c := range logsCases {
			Expect(err).To(MatchError(ContainSubstring(c.key+": ")), c.name)
		}
	})

	It("reports the rules of a list that is too long", func() {
		s := withLogs()
		s.Logs.Include = make([]settings.LogRule, 33)
		for i := range s.Logs.Include {
			s.Logs.Include[i] = settings.LogRule{MinSeverity: "WARNING"}
		}
		s.Logs.Include[0] = settings.LogRule{Message: "("}

		err := s.Validate()
		Expect(err).To(MatchError(ContainSubstring("logs.include: must list at most 32 rules")))
		Expect(err).To(MatchError(ContainSubstring("logs.include[0].message")))
	})

	It("accepts as minSeverity the levels the selection ranks, in its order", func() {
		s := withLogs()
		for _, sev := range serverlog.Severities {
			s.Logs.Include = []settings.LogRule{{MinSeverity: sev}}
			Expect(s.Validate()).To(Succeed(), sev)
		}
		s.Logs.Include = []settings.LogRule{{MinSeverity: "DEBUG1"}}
		Expect(s.Validate()).To(MatchError(ContainSubstring("must be one of " + strings.Join(serverlog.Severities, ", ") + `, got "DEBUG1"`)))
	})

	It("never echoes the user info of a rejected logs endpoint", func() {
		s := withLogs()
		s.Logs.Endpoint = "https://user:secret@x/v1/logs"
		Expect(s.Validate()).To(MatchError(ContainSubstring("logs.endpoint")))
		Expect(s.Validate().Error()).NotTo(ContainSubstring("secret"))
	})
})

var _ = Describe("logs valid bounds", func() {
	It("validates each bound at its limit", func() {
		s := withLogs()
		l := s.Logs
		rules := make([]settings.LogRule, 32)
		for i := range rules {
			rules[i].MinSeverity = "PANIC"
		}
		rules[0] = settings.LogRule{
			MinSeverity:      "DEBUG",
			BackendTypes:     entries(64),
			Databases:        entries(64),
			Users:            entries(64),
			ApplicationNames: entries(64),
			Sqlstates:        []string{"28", "28P01"},
			Message:          strings.Repeat("a", 1024),
		}
		rules[1] = settings.LogRule{Databases: []string{"a"}}
		l.Include, l.Exclude = rules, rules
		l.DropFields = []string{"statement", strings.Repeat("a", 63)}

		l.PollInterval, l.MaxRecordsPerRequest = 100*time.Millisecond, 1
		l.Limits = settings.LogLimits{MaxFiles: 1, MaxLineBytes: 1024, MaxBytesPerPoll: 1024, MaxQueuedBytes: 65536}
		Expect(s.Validate()).To(Succeed())

		l.PollInterval, l.MaxRecordsPerRequest = time.Minute, 10000
		l.Limits = settings.LogLimits{MaxFiles: 64, MaxLineBytes: 1048576, MaxBytesPerPoll: 1048576, MaxQueuedBytes: 67108864}
		Expect(s.Validate()).To(Succeed())

		l.Limits.MaxBytesPerPoll = 16777216
		Expect(s.Validate()).To(Succeed())

		for _, sev := range []string{"DEBUG", "INFO", "NOTICE", "WARNING", "ERROR", "LOG", "FATAL", "PANIC"} {
			l.Include[0].MinSeverity = sev
			Expect(s.Validate()).To(Succeed(), sev)
		}
	})
})

var _ = Describe("LogsExporter", func() {
	It("takes the exporter's values where Logs leaves them empty and its own where set", func() {
		s := withLogs()
		s.Exporter.Endpoint = "https://x/v1/metrics"
		s.Exporter.Protocol, s.Exporter.Compression = "grpc", "none"
		s.Exporter.HeadersFile, s.Exporter.Timeout = "/etc/x/h", 2*time.Second
		s.Exporter.TLS.CAFile = "/etc/x/ca"
		s.Logs.Endpoint, s.Logs.ExportInterval = "https://x/v1/logs", 8*time.Second

		Expect(s.LogsExporter()).To(Equal(settings.Exporter{
			Protocol:    "grpc",
			Endpoint:    "https://x/v1/logs",
			TLS:         settings.TLS{CAFile: "/etc/x/ca", MinVersion: "1.2"},
			HeadersFile: "/etc/x/h",
			Compression: "none",
			Interval:    8 * time.Second,
			Timeout:     4 * time.Second, // DefaultExporterTimeout(8s), not exporter.timeout
		}))

		s.Logs.Protocol, s.Logs.Compression = "http/protobuf", "gzip"
		s.Logs.HeadersFile, s.Logs.Timeout = "/etc/y/h", 3*time.Second

		Expect(s.LogsExporter()).To(Equal(settings.Exporter{
			Protocol:    "http/protobuf",
			Endpoint:    "https://x/v1/logs",
			TLS:         settings.TLS{CAFile: "/etc/x/ca", MinVersion: "1.2"},
			HeadersFile: "/etc/y/h",
			Compression: "gzip",
			Interval:    8 * time.Second,
			Timeout:     3 * time.Second,
		}))
	})

	It("takes exporter.timeout when the file sets it and validates it against logs.exportInterval", func() {
		data := "postgres: {host: db, user: monitor}\nexporter:\n  endpoint: http://x\n  timeout: %s\n" +
			"logs: {directory: /d, endpoint: http://x/v1/logs, exportInterval: 8s}\n"
		s, err := settings.Parse(fmt.Appendf(nil, data, "4s"), "/")
		Expect(err).NotTo(HaveOccurred())
		Expect(s.LogsExporter().Timeout).To(Equal(4 * time.Second))

		_, err = settings.Parse(fmt.Appendf(nil, data, "5s"), "/")
		Expect(err).To(MatchError(ContainSubstring("exporter.timeout: for logs, must be above 0 and at most half of the export interval (4s), got 5s")))
	})
})

var _ = Describe("CheckExporterTimeout", func() {
	It("accepts a timeout above 0 and up to half the interval", func() {
		Expect(settings.CheckExporterTimeout(time.Nanosecond, 10*time.Second)).To(Succeed())
		Expect(settings.CheckExporterTimeout(5*time.Second, 10*time.Second)).To(Succeed())
	})

	It("rejects a timeout of 0, below 0 or above half the interval", func() {
		for _, timeout := range []time.Duration{0, -time.Second, 5*time.Second + 1} {
			Expect(settings.CheckExporterTimeout(timeout, 10*time.Second)).
				To(MatchError("must be above 0 and at most half of the export interval (5s)"))
		}
	})
})
