// Package planner turns query definitions, settings and live PostgreSQL facts into jobs.
package planner

import (
	"errors"
	"fmt"
	"strconv"

	"github.com/Masterminds/semver/v3"
)

// Facts are what the planner needs to know about the server.
type Facts struct {
	Version    semver.Version
	InRecovery bool
	Databases  []string // allow connections, not templates, CONNECT granted, valid UTF-8 names; sorted
	// SkippedDatabases are the connectable databases whose names are not valid UTF-8, quoted with
	// strconv.QuoteToASCII and sorted; they are never planned.
	SkippedDatabases []string
	// Checks are pg_monitor, read_only, track_io_timing, track_wal_io_timing, track_functions and superuser: the
	// keys are the values of the check attribute and true means the check holds.
	Checks map[string]bool
	// WALSegmentSize is wal_segment_size from pg_settings, in bytes; always positive.
	WALSegmentSize float64
	// ChecksErr joins the errors of the checks that could not be read; they are missing from Checks.
	ChecksErr error
}

// ParseVersionNum converts server_version_num to a version: 180007 is 18.0.7.
func ParseVersionNum(s string) (semver.Version, error) {
	n, err := strconv.ParseUint(s, 10, 64)
	if err != nil {
		return semver.Version{}, fmt.Errorf("parse server_version_num %q: %w", s, err)
	}
	return *semver.New(n/10000, (n/100)%100, n%100, "", ""), nil
}

// ErrSuperuser comes with Facts{Checks: {"superuser": true}} when the session role is a superuser.
var ErrSuperuser = errors.New("the session role is a superuser")
