// Package settings is the schema, defaults and validation of the engine configuration.
package settings

import (
	"cmp"
	"errors"
	"fmt"
	"net/url"
	"path"
	"regexp"
	"slices"
	"strings"
	"time"
)

const (
	minInterval     = time.Second
	minQueryTimeout = 100 * time.Millisecond
	// minLockTimeout keeps lock_timeout off 0, which PostgreSQL reads as no timeout.
	minLockTimeout = time.Millisecond
	// maxTimeoutMillis is the maximum of statement_timeout, lock_timeout and
	// idle_in_transaction_session_timeout in PostgreSQL 18 (postgres --describe-config).
	maxTimeoutMillis = 2147483647
	// maxQueryTimeout keeps idle_in_transaction_session_timeout, twice the query timeout, in range.
	maxQueryTimeout = maxTimeoutMillis / 2 * time.Millisecond
	maxLockTimeout  = maxTimeoutMillis * time.Millisecond

	// ProtocolHTTP is the OTLP/HTTP transport.
	ProtocolHTTP = "http/protobuf"
	// ProtocolGRPC is the OTLP/gRPC transport.
	ProtocolGRPC = "grpc"
)

// sslModes are the libpq sslmode values.
var sslModes = []string{"disable", "allow", "prefer", "require", "verify-ca", "verify-full"}

// Settings is the engine configuration.
type Settings struct {
	Postgres        Postgres      `yaml:"postgres"`
	MetricPrefix    string        `yaml:"metricPrefix"` // starts every query metric name
	PlanInterval    time.Duration `yaml:"planInterval"`
	DefaultInterval time.Duration `yaml:"defaultInterval"`
	Groups          []Group       `yaml:"groups"`
	Limits          Limits        `yaml:"limits"`
	Exclude         Exclude       `yaml:"exclude"`
	Sources         []string      `yaml:"sources"`
	Exporter        Exporter      `yaml:"exporter"`
	Events          *Events       `yaml:"events"` // nil: no event queries and no events exporter
	Logs            *Logs         `yaml:"logs"`   // nil: no server log
}

// Postgres describes how to reach the instance.
type Postgres struct {
	Host            string `yaml:"host"` // a leading "/" means a socket directory
	Port            uint16 `yaml:"port"`
	User            string `yaml:"user"`
	SSLMode         string `yaml:"sslMode"`      // libpq sslmode
	PasswordFile    string `yaml:"passwordFile"` // read at every connect
	Database        string `yaml:"database"`     // default target database
	MaxConnections  int    `yaml:"maxConnections"`
	KeepConnections bool   `yaml:"keepConnections"` // keep the connections of the queries open between runs
}

// Group sets the collection interval of the queries it matches.
type Group struct {
	Name     string        `yaml:"name"`
	Interval time.Duration `yaml:"interval"`
	Queries  []string      `yaml:"queries"` // query keys or path.Match patterns
}

// Limits bounds the work and the cardinality of a collection.
type Limits struct {
	QueryTimeout        time.Duration `yaml:"queryTimeout"`
	LockTimeout         time.Duration `yaml:"lockTimeout"`
	MaxRowsPerQuery     int           `yaml:"maxRowsPerQuery"`
	MaxSeriesPerQuery   int           `yaml:"maxSeriesPerQuery"`
	MaxSeriesTotal      int           `yaml:"maxSeriesTotal"`
	MaxDatabases        int           `yaml:"maxDatabases"`
	MaxLabelValueLength int           `yaml:"maxLabelValueLength"` // bytes
	MaxLabelsPerSeries  int           `yaml:"maxLabelsPerSeries"`
}

// Exclude lists names or path.Match patterns to skip.
type Exclude struct {
	Queries   []string `yaml:"queries"`
	Metrics   []string `yaml:"metrics"`
	Databases []string `yaml:"databases"`
}

// Exporter configures the metrics exporter: its endpoint, protocol, TLS, headers file, compression, export
// interval, per-attempt timeout and the most data points one request carries.
type Exporter struct {
	Protocol            string        `yaml:"protocol"` // "http/protobuf" or "grpc"
	Endpoint            string        `yaml:"endpoint"` // full URL; http:// is plaintext, https:// is TLS
	TLS                 TLS           `yaml:"tls"`
	HeadersFile         string        `yaml:"headersFile"` // OTEL_EXPORTER_OTLP_HEADERS format
	Compression         string        `yaml:"compression"` // "gzip" or "none"
	Interval            time.Duration `yaml:"interval"`
	Timeout             time.Duration `yaml:"timeout"` // per attempt, at most Interval/2
	MaxPointsPerRequest int           `yaml:"maxPointsPerRequest"`
}

// Events configures the event queries and their export.
type Events struct {
	Sources              []string      `yaml:"sources"`  // event queries files
	Endpoint             string        `yaml:"endpoint"` // full logs URL
	ExportInterval       time.Duration `yaml:"exportInterval"`
	MaxRecordsPerRequest int           `yaml:"maxRecordsPerRequest"`
	Limits               EventLimits   `yaml:"limits"`

	// The events exporter's own connection settings, which a settings file can't set. Empty means the
	// exporter's; a zero Timeout means DefaultExporterTimeout(ExportInterval), or exporter.timeout when the
	// file Parse reads sets it.
	Protocol    string        `yaml:"-"`
	Compression string        `yaml:"-"`
	Timeout     time.Duration `yaml:"-"` // per attempt, at most ExportInterval/2
	HeadersFile string        `yaml:"-"`
}

// EventsExporter returns the events exporter's settings: events.endpoint, events.exportInterval and the
// exporter's TLS; the protocol, compression and headers file of s.Events, or the exporter's where empty; and the
// timeout of s.Events, or DefaultExporterTimeout of the export interval when zero. s.Events must not be nil.
func (s Settings) EventsExporter() Exporter {
	ev := s.Events
	return s.signalExporter(Exporter{
		Protocol:    ev.Protocol,
		Endpoint:    ev.Endpoint,
		HeadersFile: ev.HeadersFile,
		Compression: ev.Compression,
		Interval:    ev.ExportInterval,
		Timeout:     ev.Timeout,
	})
}

// LogsExporter returns the logs exporter's settings, built as EventsExporter builds the events exporter's
// from s.Logs. s.Logs must not be nil.
func (s Settings) LogsExporter() Exporter {
	l := s.Logs
	return s.signalExporter(Exporter{
		Protocol:    l.Protocol,
		Endpoint:    l.Endpoint,
		HeadersFile: l.HeadersFile,
		Compression: l.Compression,
		Interval:    l.ExportInterval,
		Timeout:     l.Timeout,
	})
}

// signalExporter fills the empty connection settings of own from the metrics exporter, its TLS from it
// and a zero timeout by DefaultExporterTimeout.
func (s Settings) signalExporter(own Exporter) Exporter {
	return Exporter{
		Protocol:    cmp.Or(own.Protocol, s.Exporter.Protocol),
		Endpoint:    own.Endpoint,
		TLS:         s.Exporter.TLS,
		HeadersFile: cmp.Or(own.HeadersFile, s.Exporter.HeadersFile),
		Compression: cmp.Or(own.Compression, s.Exporter.Compression),
		Interval:    own.Interval,
		Timeout:     cmp.Or(own.Timeout, DefaultExporterTimeout(own.Interval)),
	}
}

// EventLimits bounds the rows and bytes the event queries hold.
type EventLimits struct {
	MaxRowsPerRun    int `yaml:"maxRowsPerRun"`
	MaxBytesPerRun   int `yaml:"maxBytesPerRun"`
	MaxRecordBytes   int `yaml:"maxRecordBytes"`
	MaxQueuedBytes   int `yaml:"maxQueuedBytes"`
	MaxOverlapHashes int `yaml:"maxOverlapHashes"`
}

// Logs configures the reading of the server's jsonlog files and their export.
type Logs struct {
	Directory            string        `yaml:"directory"` // Parse resolves a relative path against the settings file's directory
	Files                string        `yaml:"files"`     // path.Match pattern of the file names
	PollInterval         time.Duration `yaml:"pollInterval"`
	Include              []LogRule     `yaml:"include"` // empty: every entry
	Exclude              []LogRule     `yaml:"exclude"`
	DropFields           []string      `yaml:"dropFields"` // jsonlog keys left out of the records
	Endpoint             string        `yaml:"endpoint"`   // full logs URL
	ExportInterval       time.Duration `yaml:"exportInterval"`
	MaxRecordsPerRequest int           `yaml:"maxRecordsPerRequest"`
	Limits               LogLimits     `yaml:"limits"`

	// The logs exporter's own connection settings, which a settings file can't set, with the meaning
	// of the same fields of Events.
	Protocol    string        `yaml:"-"`
	Compression string        `yaml:"-"`
	Timeout     time.Duration `yaml:"-"` // per attempt, at most ExportInterval/2
	HeadersFile string        `yaml:"-"`
}

// LogRule selects server log entries: an entry matches when it matches every key the rule sets.
type LogRule struct {
	MinSeverity      string   `yaml:"minSeverity"`      // DEBUG, INFO, NOTICE, WARNING, ERROR, LOG, FATAL or PANIC
	BackendTypes     []string `yaml:"backendTypes"`     // path.Match patterns
	Databases        []string `yaml:"databases"`        // path.Match patterns
	Users            []string `yaml:"users"`            // path.Match patterns
	ApplicationNames []string `yaml:"applicationNames"` // path.Match patterns
	Sqlstates        []string `yaml:"sqlstates"`        // 5-character codes or 2-character classes
	Message          string   `yaml:"message"`          // RE2
}

// LogLimits bounds the files, lines and bytes the server log reader holds.
type LogLimits struct {
	MaxFiles        int `yaml:"maxFiles"`
	MaxLineBytes    int `yaml:"maxLineBytes"`
	MaxBytesPerPoll int `yaml:"maxBytesPerPoll"`
	MaxQueuedBytes  int `yaml:"maxQueuedBytes"`
}

// TLS configures the exporter connection.
type TLS struct {
	CAFile     string `yaml:"caFile"` // added to the system roots
	CertFile   string `yaml:"certFile"`
	KeyFile    string `yaml:"keyFile"`
	ServerName string `yaml:"serverName"`
	MinVersion string `yaml:"minVersion"` // "1.2" or "1.3"
}

func (t TLS) isZero() bool {
	return t == TLS{}
}

// Validate checks every rule and returns all violations joined.
func (s Settings) Validate() error {
	var errs []error
	add := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }

	if s.PlanInterval < minInterval {
		add("planInterval: must be at least %s, got %s", minInterval, s.PlanInterval)
	}
	if s.DefaultInterval < minInterval {
		add("defaultInterval: must be at least %s, got %s", minInterval, s.DefaultInterval)
	}

	errs = append(errs, s.validatePostgres()...)
	errs = append(errs, s.validateGroups()...)
	errs = append(errs, s.validateLimits()...)
	errs = append(errs, s.validateExclude()...)
	errs = append(errs, s.validateExporter()...)
	errs = append(errs, s.validateEvents()...)
	errs = append(errs, s.validateLogs()...)

	return errors.Join(errs...)
}

func (s Settings) validatePostgres() []error {
	var errs []error
	p := s.Postgres
	if p.Host == "" {
		errs = append(errs, errors.New("postgres.host: must not be empty"))
	}
	if p.Port == 0 {
		errs = append(errs, errors.New("postgres.port: must not be 0"))
	}
	if p.User == "" {
		errs = append(errs, errors.New("postgres.user: must not be empty"))
	}
	if p.Database == "" {
		errs = append(errs, errors.New("postgres.database: must not be empty"))
	}
	if !slices.Contains(sslModes, p.SSLMode) {
		errs = append(errs, fmt.Errorf("postgres.sslMode: must be one of %s, got %q", strings.Join(sslModes, ", "), p.SSLMode))
	}
	if p.MaxConnections < 1 {
		errs = append(errs, fmt.Errorf("postgres.maxConnections: must be at least 1, got %d", p.MaxConnections))
	}
	if p.KeepConnections && p.MaxConnections < 3 {
		errs = append(errs, fmt.Errorf("postgres.keepConnections: needs postgres.maxConnections of at least 3, got %d", p.MaxConnections))
	}
	return errs
}

func (s Settings) validateGroups() []error {
	var errs []error
	seen := map[string]bool{}
	for i, g := range s.Groups {
		switch {
		case g.Name == "":
			errs = append(errs, fmt.Errorf("groups[%d].name: must not be empty", i))
		case seen[g.Name]:
			errs = append(errs, fmt.Errorf("groups[%d].name: duplicate group name %q", i, g.Name))
		}
		seen[g.Name] = true
		if g.Interval < minInterval {
			errs = append(errs, fmt.Errorf("groups[%d].interval: must be at least %s, got %s", i, minInterval, g.Interval))
		}
		if len(g.Queries) == 0 {
			errs = append(errs, fmt.Errorf("groups[%d].queries: must not be empty", i))
		}
		errs = append(errs, checkPatterns(fmt.Sprintf("groups[%d].queries", i), g.Queries)...)
	}
	return errs
}

func (s Settings) validateLimits() []error {
	var errs []error
	l := s.Limits
	if l.QueryTimeout < minQueryTimeout {
		errs = append(errs, fmt.Errorf("limits.queryTimeout: must be at least %s, got %s", minQueryTimeout, l.QueryTimeout))
	}
	if l.QueryTimeout > maxQueryTimeout {
		errs = append(errs, fmt.Errorf("limits.queryTimeout: must be at most %dms, got %s", maxQueryTimeout.Milliseconds(), l.QueryTimeout))
	}
	if l.LockTimeout < minLockTimeout {
		errs = append(errs, fmt.Errorf("limits.lockTimeout: must be at least %s, got %s", minLockTimeout, l.LockTimeout))
	}
	if l.LockTimeout > maxLockTimeout {
		errs = append(errs, fmt.Errorf("limits.lockTimeout: must be at most %dms, got %s", maxLockTimeout.Milliseconds(), l.LockTimeout))
	}
	for _, c := range []struct {
		name string
		v    int
	}{
		{"maxRowsPerQuery", l.MaxRowsPerQuery},
		{"maxSeriesPerQuery", l.MaxSeriesPerQuery},
		{"maxSeriesTotal", l.MaxSeriesTotal},
		{"maxDatabases", l.MaxDatabases},
		{"maxLabelValueLength", l.MaxLabelValueLength},
		{"maxLabelsPerSeries", l.MaxLabelsPerSeries},
	} {
		if c.v < 1 {
			errs = append(errs, fmt.Errorf("limits.%s: must be at least 1, got %d", c.name, c.v))
		}
	}
	return errs
}

func (s Settings) validateExclude() []error {
	var errs []error
	errs = append(errs, checkPatterns("exclude.queries", s.Exclude.Queries)...)
	errs = append(errs, checkPatterns("exclude.metrics", s.Exclude.Metrics)...)
	errs = append(errs, checkPatterns("exclude.databases", s.Exclude.Databases)...)
	return errs
}

func (s Settings) validateExporter() []error {
	var errs []error
	e := s.Exporter

	if !slices.Contains([]string{ProtocolHTTP, ProtocolGRPC}, e.Protocol) {
		errs = append(errs, fmt.Errorf("exporter.protocol: must be %q or %q, got %q", ProtocolHTTP, ProtocolGRPC, e.Protocol))
	}
	if !slices.Contains([]string{"gzip", "none"}, e.Compression) {
		errs = append(errs, fmt.Errorf(`exporter.compression: must be "gzip" or "none", got %q`, e.Compression))
	}
	if e.Interval < minInterval {
		errs = append(errs, fmt.Errorf("exporter.interval: must be at least %s, got %s", minInterval, e.Interval))
	}
	if err := CheckExporterTimeout(e.Timeout, e.Interval); err != nil {
		errs = append(errs, fmt.Errorf("exporter.timeout: %w, got %s", err, e.Timeout))
	}
	if e.MaxPointsPerRequest < 1 {
		errs = append(errs, fmt.Errorf("exporter.maxPointsPerRequest: must be at least 1, got %d", e.MaxPointsPerRequest))
	}

	if !slices.Contains([]string{"1.2", "1.3"}, e.TLS.MinVersion) {
		errs = append(errs, fmt.Errorf(`exporter.tls.minVersion: must be "1.2" or "1.3", got %q`, e.TLS.MinVersion))
	}
	if (e.TLS.CertFile == "") != (e.TLS.KeyFile == "") {
		missing := "keyFile"
		if e.TLS.CertFile == "" {
			missing = "certFile"
		}
		errs = append(errs, fmt.Errorf("exporter.tls.%s: required when the other of certFile and keyFile is set", missing))
	}

	switch err := CheckEndpoint(e.Endpoint); {
	case e.Endpoint == "":
		errs = append(errs, errors.New("exporter.endpoint: must not be empty"))
	case err != nil:
		errs = append(errs, fmt.Errorf("exporter.endpoint: %w, got %q", err, RedactEndpoint(e.Endpoint)))
	case e.tlsConfigured() && plaintext(e.Endpoint):
		errs = append(errs, errors.New("exporter.tls: cannot be set with an http:// endpoint"))
	}
	return errs
}

// maxEventSources is the most event queries files the settings list.
const maxEventSources = 16

func (s Settings) validateEvents() []error {
	e := s.Events
	if e == nil {
		return nil
	}
	var errs []error
	if len(e.Sources) > maxEventSources {
		errs = append(errs, fmt.Errorf("events.sources: must list at most %d, got %d", maxEventSources, len(e.Sources)))
	}
	if e.ExportInterval < minInterval {
		errs = append(errs, fmt.Errorf("events.exportInterval: must be at least %s, got %s", minInterval, e.ExportInterval))
	}
	timeout := s.EventsExporter().Timeout
	if err := CheckExporterTimeout(timeout, e.ExportInterval); err != nil {
		errs = append(errs, fmt.Errorf("exporter.timeout: for events, %w, got %s", err, timeout))
	}
	l := e.Limits
	errs = append(errs, checkRanges("events.", []intRange{
		{"maxRecordsPerRequest", e.MaxRecordsPerRequest, 1, 10000},
		{"limits.maxRowsPerRun", l.MaxRowsPerRun, 1, 100000},
		{"limits.maxBytesPerRun", l.MaxBytesPerRun, 64 << 10, 16 << 20},
		{"limits.maxRecordBytes", l.MaxRecordBytes, 1 << 10, max(1<<10, l.MaxBytesPerRun)},
		{"limits.maxQueuedBytes", l.MaxQueuedBytes, 64 << 10, 64 << 20},
		{"limits.maxOverlapHashes", l.MaxOverlapHashes, 0, 1000000},
	})...)
	errs = append(errs, s.checkSignalEndpoint("events.endpoint", e.Endpoint)...)
	return errs
}

// intRange is a setting that must lie from lo to hi.
type intRange struct {
	name      string
	v, lo, hi int
}

func checkRanges(prefix string, ranges []intRange) []error {
	var errs []error
	for _, c := range ranges {
		if c.v < c.lo || c.v > c.hi {
			errs = append(errs, fmt.Errorf("%s%s: must be from %d to %d, got %d", prefix, c.name, c.lo, c.hi, c.v))
		}
	}
	return errs
}

// checkSignalEndpoint checks the endpoint of the events or logs exporter, which shares the metrics exporter's TLS.
func (s Settings) checkSignalEndpoint(key, endpoint string) []error {
	switch err := CheckEndpoint(endpoint); {
	case endpoint == "":
		return []error{fmt.Errorf("%s: must not be empty", key)}
	case err != nil:
		return []error{fmt.Errorf("%s: %w, got %q", key, err, RedactEndpoint(endpoint))}
	case s.Exporter.tlsConfigured() && plaintext(endpoint):
		return []error{fmt.Errorf("%s: must be https:// when TLS is set", key)}
	}
	return nil
}

const (
	minPollInterval = 100 * time.Millisecond
	maxPollInterval = time.Minute
	maxLogRules     = 32
	maxRuleEntries  = 64
	maxMessageBytes = 1024
	minLineBytes    = 1 << 10
	maxLineBytes    = 1 << 20
)

// logSeverities are the error_severity values minSeverity accepts, in the order of log_min_messages.
var logSeverities = []string{"DEBUG", "INFO", "NOTICE", "WARNING", "ERROR", "LOG", "FATAL", "PANIC"}

var (
	sqlstatePattern  = regexp.MustCompile(`^[0-9A-Z]{2}([0-9A-Z]{3})?$`)
	dropFieldPattern = regexp.MustCompile(`^[a-z_]{1,63}$`)
)

func (s Settings) validateLogs() []error {
	l := s.Logs
	if l == nil {
		return nil
	}
	var errs []error
	if l.Directory == "" {
		errs = append(errs, errors.New("logs.directory: must not be empty"))
	}
	if _, err := path.Match(l.Files, ""); err != nil {
		errs = append(errs, fmt.Errorf("logs.files: invalid pattern %q: %w", l.Files, err))
	}
	if l.PollInterval < minPollInterval || l.PollInterval > maxPollInterval {
		errs = append(errs, fmt.Errorf("logs.pollInterval: must be from %s to %s, got %s", minPollInterval, maxPollInterval, l.PollInterval))
	}
	if l.ExportInterval < minInterval {
		errs = append(errs, fmt.Errorf("logs.exportInterval: must be at least %s, got %s", minInterval, l.ExportInterval))
	}
	timeout := s.LogsExporter().Timeout
	if err := CheckExporterTimeout(timeout, l.ExportInterval); err != nil {
		errs = append(errs, fmt.Errorf("exporter.timeout: for logs, %w, got %s", err, timeout))
	}
	lim := l.Limits
	errs = append(errs, checkRanges("logs.", []intRange{
		{"maxRecordsPerRequest", l.MaxRecordsPerRequest, 1, 10000},
		{"limits.maxFiles", lim.MaxFiles, 1, 64},
		{"limits.maxLineBytes", lim.MaxLineBytes, minLineBytes, maxLineBytes},
		// An out-of-range maxLineBytes is reported once, not again here.
		{"limits.maxBytesPerPoll", lim.MaxBytesPerPoll, min(max(lim.MaxLineBytes, minLineBytes), maxLineBytes), 16 << 20},
		{"limits.maxQueuedBytes", lim.MaxQueuedBytes, 64 << 10, 64 << 20},
	})...)
	errs = append(errs, checkLogRules("logs.include", l.Include)...)
	errs = append(errs, checkLogRules("logs.exclude", l.Exclude)...)
	for i, f := range l.DropFields {
		if !dropFieldPattern.MatchString(f) || f == "message" {
			errs = append(errs, fmt.Errorf("logs.dropFields[%d]: must match %s and not be message, got %q", i, dropFieldPattern, f))
		}
	}
	errs = append(errs, s.checkSignalEndpoint("logs.endpoint", l.Endpoint)...)
	return errs
}

func checkLogRules(field string, rules []LogRule) []error {
	var errs []error
	if len(rules) > maxLogRules {
		errs = append(errs, fmt.Errorf("%s: must list at most %d rules, got %d", field, maxLogRules, len(rules)))
	}
	for i, r := range rules {
		key := fmt.Sprintf("%s[%d]", field, i)
		lists := []struct {
			name     string
			v        []string
			patterns bool
		}{
			{"backendTypes", r.BackendTypes, true},
			{"databases", r.Databases, true},
			{"users", r.Users, true},
			{"applicationNames", r.ApplicationNames, true},
			{"sqlstates", r.Sqlstates, false},
		}
		set := r.MinSeverity != "" || r.Message != ""
		for _, list := range lists {
			if list.v == nil {
				continue
			}
			set = true
			name := key + "." + list.name
			if len(list.v) < 1 || len(list.v) > maxRuleEntries {
				errs = append(errs, fmt.Errorf("%s: must list from 1 to %d entries, got %d", name, maxRuleEntries, len(list.v)))
			}
			if list.patterns {
				errs = append(errs, checkPatterns(name, list.v)...)
				continue
			}
			for j, code := range list.v {
				if !sqlstatePattern.MatchString(code) {
					errs = append(errs, fmt.Errorf("%s[%d]: must be 2 or 5 characters of 0-9A-Z, got %q", name, j, code))
				}
			}
		}
		if !set {
			errs = append(errs, fmt.Errorf("%s: must set at least one key", key))
		}
		if r.MinSeverity != "" && !slices.Contains(logSeverities, r.MinSeverity) {
			errs = append(errs, fmt.Errorf("%s.minSeverity: must be one of %s, got %q", key, strings.Join(logSeverities, ", "), r.MinSeverity))
		}
		if len(r.Message) > maxMessageBytes {
			errs = append(errs, fmt.Errorf("%s.message: must be at most %d bytes, got %d", key, maxMessageBytes, len(r.Message)))
		} else if _, err := regexp.Compile(r.Message); err != nil {
			errs = append(errs, fmt.Errorf("%s.message: %w", key, err))
		}
	}
	return errs
}

// plaintext reports whether a valid endpoint has the http scheme.
func plaintext(endpoint string) bool {
	u, err := url.Parse(endpoint)
	return err == nil && u.Scheme == "http"
}

// CheckExporterTimeout returns an error unless the per-attempt timeout is above 0 and at most half the export
// interval. The message gives half the interval.
func CheckExporterTimeout(timeout, interval time.Duration) error {
	if timeout <= 0 || timeout > interval/2 {
		return fmt.Errorf("must be above 0 and at most half of the export interval (%s)", interval/2)
	}
	return nil
}

var (
	errEndpointURL   = errors.New("must be an http or https URL with a host")
	errEndpointParts = errors.New("must not have user info, a query or a fragment (headers go in exporter.headersFile)")
)

// CheckEndpoint checks the shape of an exporter endpoint. The error holds no value.
func CheckEndpoint(endpoint string) error {
	u, err := url.Parse(endpoint)
	switch {
	case err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "":
		return errEndpointURL
	case u.User != nil || u.RawQuery != "" || u.Fragment != "":
		return errEndpointParts
	}
	return nil
}

// RedactEndpoint returns endpoint for messages: the URL's Redacted form with the user, the query and
// the fragment also replaced by xxxxx, "(not a URL)" when it does not parse, or "(no host)" when it
// has no host, because user info then parses as a scheme, an opaque part or a path.
func RedactEndpoint(endpoint string) string {
	u, err := url.Parse(endpoint)
	if err != nil {
		return "(not a URL)"
	}
	if u.Host == "" {
		return "(no host)"
	}
	if u.User != nil {
		u.User = url.UserPassword("xxxxx", "xxxxx")
	}
	if u.RawQuery != "" {
		u.RawQuery = "xxxxx"
	}
	if u.Fragment != "" {
		u.Fragment, u.RawFragment = "xxxxx", ""
	}
	return u.Redacted()
}

// defaultMinVersion is the TLS minimum version when the file sets none.
const defaultMinVersion = "1.2"

// tlsConfigured reports whether any TLS option is set; a minVersion equal to the default is not one.
func (e Exporter) tlsConfigured() bool {
	t := e.TLS
	if t.MinVersion == defaultMinVersion {
		t.MinVersion = ""
	}
	return !t.isZero()
}

func checkPatterns(field string, patterns []string) []error {
	var errs []error
	for i, p := range patterns {
		if _, err := path.Match(p, ""); err != nil {
			errs = append(errs, fmt.Errorf("%s[%d]: invalid pattern %q: %w", field, i, p, err))
		}
	}
	return errs
}

func matchAny(patterns []string, name string) bool {
	for _, p := range patterns {
		if ok, err := path.Match(p, name); err == nil && ok {
			return true
		}
	}
	return false
}

// GroupFor returns the first group whose pattern matches key, else ("", DefaultInterval).
func (s Settings) GroupFor(key string) (group string, interval time.Duration) {
	for _, g := range s.Groups {
		if matchAny(g.Queries, key) {
			return g.Name, g.Interval
		}
	}
	return "", s.DefaultInterval
}

// ExcludedQuery reports whether the query key is excluded.
func (s Settings) ExcludedQuery(key string) bool { return matchAny(s.Exclude.Queries, key) }

// ExcludedMetric reports whether the metric name is excluded.
func (s Settings) ExcludedMetric(name string) bool { return matchAny(s.Exclude.Metrics, name) }

// ExcludedDatabase reports whether the database is excluded.
func (s Settings) ExcludedDatabase(name string) bool { return matchAny(s.Exclude.Databases, name) }

// Warnings lists settings that load but look wrong, such as a query matched by two groups.
func (s Settings) Warnings(queryKeys []string) []string {
	var out []string
	for _, key := range queryKeys {
		var names []string
		for _, g := range s.Groups {
			if matchAny(g.Queries, key) {
				names = append(names, g.Name)
			}
		}
		if len(names) > 1 {
			out = append(out, fmt.Sprintf("query %q is matched by groups %s; the first one wins", key, strings.Join(names, ", ")))
		}
	}
	for _, g := range s.Groups {
		for _, p := range g.Queries {
			if !slices.ContainsFunc(queryKeys, func(k string) bool { return matchAny([]string{p}, k) }) {
				out = append(out, fmt.Sprintf("group %q: pattern %q matches no query", g.Name, p))
			}
		}
	}
	return out
}
