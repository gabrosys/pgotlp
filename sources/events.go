package sources

import (
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"time"

	"go.yaml.in/yaml/v4"
)

// EventQuery is one definition of an event queries file.
type EventQuery struct {
	Query           string        `yaml:"query"`
	TimestampColumn string        `yaml:"timestampColumn"`
	Interval        time.Duration `yaml:"interval"`
	Tolerance       time.Duration `yaml:"tolerance"`
	Instances       string        `yaml:"instances"` // "primary" when empty, or "all"
	PredicateQuery  string        `yaml:"predicate_query"`
	RunOnServer     string        `yaml:"runonserver"`
	TargetDatabases []string      `yaml:"target_databases"`
	Name            string        `yaml:"name"`
}

// The bounds of an event queries file.
const (
	maxEventQueries   = 128
	minEventInterval  = time.Second
	maxEventTolerance = time.Hour
)

var eventKey = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]{0,62}$`)

// errEventBounds wraps the violations of an event queries file that parses.
var errEventBounds = errors.New("invalid event queries")

// parseEventQueries decodes an event queries file, ignoring unknown keys, and rejects keys, counts,
// intervals and tolerances out of bounds; all violations come joined.
func parseEventQueries(content []byte) (map[string]EventQuery, error) {
	var result map[string]EventQuery
	if err := yaml.Unmarshal(content, &result); err != nil {
		return nil, fmt.Errorf("parse event queries: %w", err)
	}
	// A zero Duration can't tell an absent tolerance from 0s.
	var given map[string]struct {
		Tolerance *time.Duration `yaml:"tolerance"`
	}
	if err := yaml.Unmarshal(content, &given); err != nil {
		return nil, fmt.Errorf("parse event queries: %w", err)
	}

	var errs []error
	if len(result) > maxEventQueries {
		errs = append(errs, fmt.Errorf("must hold at most %d queries, got %d", maxEventQueries, len(result)))
	}
	for _, key := range slices.Sorted(maps.Keys(result)) {
		q := result[key]
		add := func(format string, args ...any) {
			errs = append(errs, fmt.Errorf("%s.%s", key, fmt.Sprintf(format, args...)))
		}
		if !eventKey.MatchString(key) {
			errs = append(errs, fmt.Errorf("%q: a key must match %s", key, eventKey))
		}
		if q.Query == "" {
			add("query: must not be empty")
		}
		if q.TimestampColumn == "" {
			add("timestampColumn: must not be empty")
		}
		if q.Interval < minEventInterval {
			add("interval: must be at least %s, got %s", minEventInterval, q.Interval)
		}
		if given[key].Tolerance == nil {
			add("tolerance: required")
		} else if q.Tolerance < 0 || q.Tolerance > maxEventTolerance {
			add("tolerance: must be from 0s to %s, got %s", maxEventTolerance, q.Tolerance)
		}
		if q.Instances != "" && q.Instances != "primary" && q.Instances != "all" {
			add(`instances: must be "primary" or "all", got %q`, q.Instances)
		}
	}
	if err := errors.Join(errs...); err != nil {
		return nil, fmt.Errorf("%w: %w", errEventBounds, err)
	}

	return result, nil
}
