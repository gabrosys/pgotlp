package planner

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"math"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/gabrosys/pgotlp/events"
	"github.com/gabrosys/pgotlp/queries"
	"github.com/gabrosys/pgotlp/settings"
)

// Reasons a query or one of its databases is not planned.
const (
	ReasonExcludedQuery    = "excluded query"
	ReasonDisabled         = "disabled: "
	ReasonAllMetrics       = "all metrics excluded"
	ReasonPrimaryOnly      = "primary only"
	ReasonRunOnServer      = "runonserver"
	ReasonExcludedDatabase = "excluded database"
	ReasonMaxDatabases     = "maxDatabases"
	ReasonNoDatabase       = "no matching database"
)

// Job is one query to run on one database.
type Job struct {
	Query       string // Definition.Key
	Database    string
	Group       string
	Interval    time.Duration
	Fingerprint string
	Def         *queries.Definition
	Event       *events.Definition // set on the jobs of BuildEvents only
}

// Skip is a query, or one database of it, that is not planned.
type Skip struct{ Query, Database, Reason string }

// Plan is the result of Build.
type Plan struct {
	Jobs  []Job  // sorted by Database, then Query
	Skips []Skip // sorted the same way; Database empty when the whole query is skipped
}

// Build plans the jobs and skips for defs.
func Build(defs []queries.Definition, s settings.Settings, f Facts) Plan {
	var p Plan
	for i := range defs {
		planQuery(&p, &defs[i], s, f)
	}
	p.sort()
	return p
}

// BuildEvents plans the jobs and skips for the event queries defs as Build plans a metric query, each
// job at its query's own interval.
func BuildEvents(defs []events.Definition, s settings.Settings, f Facts) Plan {
	var p Plan
	for i := range defs {
		d := &defs[i]
		if plannable(&p, &d.Definition, f) {
			planDatabases(&p, s, f, Job{Query: d.Key, Interval: d.Interval, Fingerprint: d.Fingerprint, Def: &d.Definition, Event: d})
		}
	}
	p.sort()
	return p
}

func (p *Plan) sort() {
	slices.SortFunc(p.Jobs, func(a, b Job) int {
		return cmp.Or(strings.Compare(a.Database, b.Database), strings.Compare(a.Query, b.Query))
	})
	slices.SortFunc(p.Skips, func(a, b Skip) int {
		return cmp.Or(strings.Compare(a.Database, b.Database), strings.Compare(a.Query, b.Query))
	})
}

func planQuery(p *Plan, d *queries.Definition, s settings.Settings, f Facts) {
	if s.ExcludedQuery(d.Key) {
		p.Skips = append(p.Skips, Skip{Query: d.Key, Reason: ReasonExcludedQuery})
		return
	}
	if !plannable(p, d, f) {
		return
	}

	def, excluded, values := applyMetricExclusions(d, s)
	if values > 0 && len(excluded) == values {
		p.Skips = append(p.Skips, Skip{Query: d.Key, Reason: ReasonAllMetrics})
		return
	}

	group, interval := effectiveInterval(d, s)
	planDatabases(p, s, f, Job{
		Query: d.Key, Group: group, Interval: interval,
		Fingerprint: fingerprintOf(d.Fingerprint, excluded), Def: def,
	})
}

// plannable reports whether d may run under f, and records the skip when it may not.
func plannable(p *Plan, d *queries.Definition, f Facts) bool {
	reason := ""
	switch {
	case d.Disabled != "":
		reason = ReasonDisabled + d.Disabled
	case d.PrimaryOnly && f.InRecovery:
		reason = ReasonPrimaryOnly
	case d.RunOnServer != nil && !d.RunOnServer.Check(&f.Version):
		reason = ReasonRunOnServer
	default:
		return true
	}
	p.Skips = append(p.Skips, Skip{Query: d.Key, Reason: reason})
	return false
}

// planDatabases adds a copy of job for each target database of job.Def, up to maxDatabases, and the skips of the others.
func planDatabases(p *Plan, s settings.Settings, f Facts, job Job) {
	skip := func(db, reason string) {
		p.Skips = append(p.Skips, Skip{Query: job.Query, Database: db, Reason: reason})
	}
	targets := expandTargets(job.Def.TargetDatabases, s.Postgres.Database, f.Databases)
	if len(targets) == 0 {
		skip("", ReasonNoDatabase)
		return
	}

	planned := 0
	for _, db := range targets {
		switch {
		case s.ExcludedDatabase(db):
			skip(db, ReasonExcludedDatabase)
		case planned >= s.Limits.MaxDatabases:
			skip(db, ReasonMaxDatabases)
		default:
			planned++
			job.Database = db
			p.Jobs = append(p.Jobs, job)
		}
	}
}

// effectiveInterval returns the group of d and its interval: the group's or the default interval,
// raised to cache_seconds.
func effectiveInterval(d *queries.Definition, s settings.Settings) (group string, interval time.Duration) {
	group, interval = s.GroupFor(d.Key)
	return group, max(interval, cacheInterval(d.CacheSeconds))
}

// applyMetricExclusions returns a copy of d whose excluded value columns are discarded, the sorted
// names of those metrics, and the number of d's value columns.
func applyMetricExclusions(d *queries.Definition, s settings.Settings) (def *queries.Definition, excluded []string, values int) {
	cp := *d
	cp.Columns = make(map[string]queries.Column, len(d.Columns))
	for name, c := range d.Columns {
		if c.Role == queries.RoleValue && c.Metric != "" {
			values++
			if s.ExcludedMetric(c.Metric) {
				c.Role = queries.RoleDiscard
				excluded = append(excluded, c.Metric)
			}
		}
		cp.Columns[name] = c
	}
	slices.Sort(excluded)
	return &cp, excluded, values
}

func fingerprintOf(base string, excluded []string) string {
	h := sha256.New()
	h.Write([]byte(base))
	for _, m := range excluded {
		h.Write([]byte{0})
		h.Write([]byte(m))
	}
	return hex.EncodeToString(h.Sum(nil))
}

func cacheInterval(seconds uint64) time.Duration {
	if seconds > math.MaxInt64/uint64(time.Second) {
		return time.Duration(math.MaxInt64)
	}
	return time.Duration(seconds) * time.Second
}

// expandTargets resolves target_databases: no targets means the default database, literal names are kept
// as given, globs match against the connectable databases.
func expandTargets(targets []string, defaultDB string, databases []string) []string {
	if len(targets) == 0 {
		return []string{defaultDB}
	}
	set := map[string]struct{}{}
	for _, t := range targets {
		if !queries.IsGlob(t) {
			set[t] = struct{}{}
			continue
		}
		for _, db := range databases {
			if ok, err := path.Match(t, db); err == nil && ok {
				set[db] = struct{}{}
			}
		}
	}
	out := make([]string, 0, len(set))
	for db := range set {
		out = append(out, db)
	}
	slices.Sort(out)
	return out
}
