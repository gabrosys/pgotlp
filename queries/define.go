package queries

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/Masterminds/semver/v3"
)

// Kind is the instrument type of a value column.
type Kind int

// The kinds of value columns. The zero Kind means the column has no value.
const (
	KindCounter Kind = iota + 1
	KindGauge
	KindHistogram
)

// String returns counter, gauge or histogram, and an empty string for another value.
func (k Kind) String() string {
	switch k {
	case KindCounter:
		return "counter"
	case KindGauge:
		return "gauge"
	case KindHistogram:
		return "histogram"
	default:
		return ""
	}
}

// Role is what a result column does for the query.
type Role int

// The roles of result columns.
const (
	RoleValue Role = iota
	RoleLabel
	RoleDiscard
	RoleHistogramPart
)

// String returns value, label, discard or histogram-part, and an empty string for another value.
func (r Role) String() string {
	switch r {
	case RoleValue:
		return "value"
	case RoleLabel:
		return "label"
	case RoleDiscard:
		return "discard"
	case RoleHistogramPart:
		return "histogram-part"
	default:
		return ""
	}
}

// selfPrefix is the prefix of the engine's own metrics.
const selfPrefix = "pgotlp_"

// Column is one expected result column.
type Column struct {
	Name        string // result column
	Role        Role
	Usage       Usage
	Metric      string // Namespace + "_" + (the mapping's name, else the column), "_milliseconds" appended for DURATION; empty unless RoleValue
	Kind        Kind
	Description string
	Mapping     map[string]float64 // MAPPEDMETRIC
}

// Definition is a query ready to plan: the columns its result must have and the names of its metrics.
type Definition struct {
	Key             string
	Namespace       string // Options.MetricPrefix + (Name or Key)
	SQL, Predicate  string
	PrimaryOnly     bool                // primary || master
	RunOnServer     *semver.Constraints // nil: every version
	TargetDatabases []string            // as written; empty means the default database
	CacheSeconds    uint64
	Columns         map[string]Column // one entry per expected result column
	Labels          []string          // label columns in YAML order
	Fingerprint     string            // hex sha256 over Namespace, SQL, Predicate, PrimaryOnly and Columns
	Warnings        []string
	Disabled        string // non-empty: never planned, with this reason
	// ReadsSettings: the SQL or the predicate names pg_settings or pg_show_all_settings, so the run gets a
	// connection without the limits and pg_settings shows the server's values.
	ReadsSettings bool

	columnOrder []string // the keys of Columns sorted, computed once by Define for RowSamples
	labelOrder  []int    // the indexes of Labels in key order, computed once by Define for RowSamples
}

// Options tune Define.
type Options struct {
	// MaxLabelsPerSeries disables a query with more label columns. Zero turns the check off.
	MaxLabelsPerSeries int
	// Sensitive marks a query from a sensitive source: no warning or Disabled reason quotes a value, a parse
	// error or a relation.
	Sensitive bool
	// MetricPrefix starts every metric name.
	MetricPrefix string
	// ReservedPrefixes disables a query with a metric name that starts with one of them, as for pgotlp_.
	ReservedPrefixes []string
}

// message returns quiet for a sensitive source and verbose otherwise.
func message(sensitive bool, quiet, verbose string) string {
	if sensitive {
		return quiet
	}

	return verbose
}

// Define turns a query into its Definition. Problems that leave the query usable become Warnings;
// the others set Disabled.
func Define(key string, q UserQuery, opts Options) Definition {
	name := key
	if q.Name != "" {
		name = q.Name
	}

	def := Definition{
		Key:             key,
		Namespace:       opts.MetricPrefix + name,
		SQL:             q.Query,
		Predicate:       q.PredicateQuery,
		PrimaryOnly:     q.Primary || q.Master,
		TargetDatabases: append([]string(nil), q.TargetDatabases...),
		CacheSeconds:    q.CacheSeconds,
		Columns:         make(map[string]Column),
		ReadsSettings:   readsSettings(q.Query) || readsSettings(q.PredicateQuery),
	}

	var disabled []string
	if strings.TrimSpace(q.Query) == "" {
		disabled = append(disabled, "query is empty")
	}
	if q.RunOnServer != "" {
		constraint, err := semver.NewConstraint(q.RunOnServer)
		if err != nil {
			disabled = append(disabled, message(opts.Sensitive,
				fmt.Sprintf("query %q: invalid runonserver", key),
				fmt.Sprintf("invalid runonserver %q: %v", q.RunOnServer, err)))
		} else {
			def.RunOnServer = constraint
		}
	}

	def.addColumns(key, q, opts.Sensitive)
	def.Labels = def.labelColumns(q)

	if prefix := def.reservedPrefix(opts.ReservedPrefixes); prefix != "" {
		disabled = append(disabled, fmt.Sprintf("metric names start with %s", prefix))
	}
	if opts.MaxLabelsPerSeries > 0 && len(def.Labels) > opts.MaxLabelsPerSeries {
		disabled = append(disabled, fmt.Sprintf("%d labels, more than the limit of %d", len(def.Labels), opts.MaxLabelsPerSeries))
	}
	if len(disabled) > 0 {
		def.Disabled = disabled[0]
	}

	if selectsSeveralDatabases(q.TargetDatabases) {
		if relations := clusterWideRelations(q.Query); len(relations) > 0 {
			def.Warnings = append(def.Warnings, message(opts.Sensitive,
				fmt.Sprintf("query %q: cluster-wide relations are read in every selected database, so each reports the same rows", key),
				fmt.Sprintf("cluster-wide relations (%s) are read in every selected database, so each reports the same rows",
					strings.Join(relations, ", "))))
		}
	}

	def.Fingerprint = def.fingerprint()
	def.columnOrder = slices.Sorted(maps.Keys(def.Columns))
	def.labelOrder = labelOrder(def.Labels)

	return def
}

// addColumns fills Columns from the column mappings of q.
func (d *Definition) addColumns(key string, q UserQuery, sensitive bool) {
	for _, item := range q.Metrics {
		for _, columnName := range slices.Sorted(maps.Keys(item)) {
			cm := item[columnName]

			// pg_version is parsed and never used.
			if cm.PGVersion != "" {
				if _, err := semver.NewConstraint(cm.PGVersion); err != nil {
					d.Warnings = append(d.Warnings, message(sensitive,
						fmt.Sprintf("query %q column %q: ignoring invalid pg_version", key, columnName),
						fmt.Sprintf("column %q: ignoring invalid pg_version %q: %v", columnName, cm.PGVersion, err)))
				}
			}

			metricName := d.Namespace + "_" + columnName
			if cm.Name != "" {
				metricName = d.Namespace + "_" + cm.Name
			}

			base := Column{Name: columnName, Usage: cm.Usage}
			switch cm.Usage {
			case UsageDiscard:
				base.Role = RoleDiscard
				d.Columns[base.Name] = base
			case UsageLabel:
				base.Role = RoleLabel
				d.Columns[base.Name] = base
			case UsageCounter:
				d.setValue(base, metricName, cm.Description, KindCounter)
			case UsageGauge:
				d.setValue(base, metricName, cm.Description, KindGauge)
			case UsageHistogram:
				d.setValue(base, metricName, cm.Description, KindHistogram)
				for _, suffix := range []string{"_bucket", "_sum", "_count"} {
					part := base
					part.Name = columnName + suffix
					part.Role = RoleHistogramPart
					d.Columns[part.Name] = part
				}
			case UsageMappedMetric:
				base.Mapping = maps.Clone(cm.MetricMapping)
				d.setValue(base, metricName, cm.Description, KindGauge)
			case UsageDuration:
				d.setValue(base, metricName+"_milliseconds", cm.Description, KindGauge)
			default:
				d.Warnings = append(d.Warnings, message(sensitive,
					fmt.Sprintf("query %q column %q: unknown usage, the column is not mapped", key, columnName),
					fmt.Sprintf("column %q: unknown usage %q, the column is not mapped", columnName, cm.Usage)))
			}
		}
	}
}

// reservedPrefix returns the first of selfPrefix and reserved that starts a value metric name, or "".
func (d *Definition) reservedPrefix(reserved []string) string {
	for _, prefix := range append([]string{selfPrefix}, reserved...) {
		for _, column := range d.Columns {
			if prefix != "" && column.Role == RoleValue && strings.HasPrefix(column.Metric, prefix) {
				return prefix
			}
		}
	}

	return ""
}

func (d *Definition) setValue(c Column, metric, description string, kind Kind) {
	c.Role = RoleValue
	c.Metric = metric
	c.Description = description
	c.Kind = kind
	d.Columns[c.Name] = c
}

// labelColumns lists the label columns in YAML order, once each, as they stand after overwrites.
func (d *Definition) labelColumns(q UserQuery) []string {
	var labels []string
	seen := make(map[string]struct{})
	for _, item := range q.Metrics {
		for _, columnName := range slices.Sorted(maps.Keys(item)) {
			if _, done := seen[columnName]; done {
				continue
			}
			if column, ok := d.Columns[columnName]; ok && column.Role == RoleLabel {
				labels = append(labels, columnName)
				seen[columnName] = struct{}{}
			}
		}
	}

	return labels
}

type canonicalColumn struct {
	Name        string
	Role        string
	Usage       string
	Metric      string
	Kind        string
	Description string
	Mapping     map[string]string
}

type canonicalDefinition struct {
	Namespace   string
	SQL         string
	Predicate   string
	PrimaryOnly bool
	Columns     []canonicalColumn
}

// fingerprint hashes what shapes samples: namespace, SQL, predicate, primary-only and the columns. Written from plain values
// (sorted columns, mapping values as text) so it is stable across runs.
func (d *Definition) fingerprint() string {
	canonical := canonicalDefinition{
		Namespace:   d.Namespace,
		SQL:         d.SQL,
		Predicate:   d.Predicate,
		PrimaryOnly: d.PrimaryOnly,
		Columns:     []canonicalColumn{},
	}
	for _, name := range slices.Sorted(maps.Keys(d.Columns)) {
		column := d.Columns[name]
		mapping := make(map[string]string, len(column.Mapping))
		for k, v := range column.Mapping {
			mapping[k] = strconv.FormatFloat(v, 'g', -1, 64)
		}
		canonical.Columns = append(canonical.Columns, canonicalColumn{
			Name:        column.Name,
			Role:        column.Role.String(),
			Usage:       string(column.Usage),
			Metric:      column.Metric,
			Kind:        column.Kind.String(),
			Description: column.Description,
			Mapping:     mapping,
		})
	}

	encoded := fmt.Appendf(nil, "%#v", canonical)
	sum := sha256.Sum256(encoded)

	return hex.EncodeToString(sum[:])
}
