// Package planner turns query definitions, settings and live PostgreSQL facts into jobs.
package planner

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"unicode/utf8"

	"github.com/Masterminds/semver/v3"
	"github.com/jackc/pgx/v5"

	"github.com/gabrosys/pgotlp/pg"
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

// walSegmentSizeQuery reads wal_segment_size in bytes.
const walSegmentSizeQuery = "SELECT setting FROM pg_catalog.pg_settings WHERE name = 'wal_segment_size'"

// errWALSegmentSize is what a wal_segment_size that is not a positive number of bytes wraps.
var errWALSegmentSize = errors.New("wal_segment_size is not a positive number of bytes")

// parseWALSegmentSize parses the pg_settings value of wal_segment_size, which PostgreSQL gives in bytes.
func parseWALSegmentSize(setting string) (float64, error) {
	v, err := strconv.ParseFloat(setting, 64)
	if err != nil || v <= 0 || math.IsInf(v, 0) || math.IsNaN(v) {
		return 0, fmt.Errorf("%w: %q", errWALSegmentSize, setting)
	}
	return v, nil
}

// ErrSuperuser comes with Facts{Checks: {"superuser": true}} when the session role is a superuser.
var ErrSuperuser = errors.New("the session role is a superuser")

// databasesQuery lists the databases that allow connections and are not templates, with the role's CONNECT right.
const databasesQuery = `SELECT datname, pg_catalog.has_database_privilege(datname, 'CONNECT')
		 FROM pg_catalog.pg_database
		 WHERE datallowconn AND NOT datistemplate`

// checkSettings maps a check to the setting it reads; a setting the server does not have omits the check.
// The settings are documented in PostgreSQL 18, "Run-time Statistics", track_io_timing, track_wal_io_timing and
// track_functions (https://www.postgresql.org/docs/18/runtime-config-statistics.html), and transaction_read_only, the
// access mode of the current transaction (https://www.postgresql.org/docs/18/sql-set-transaction.html).
var checkSettings = map[string]string{
	"read_only":           "transaction_read_only",
	"track_io_timing":     "track_io_timing",
	"track_wal_io_timing": "track_wal_io_timing",
	"track_functions":     "track_functions",
}

// checkHolds says whether a check holds for the value of its setting.
func checkHolds(check, value string) bool {
	if check == "track_functions" {
		return value != "none"
	}
	return value == "on"
}

// readChecks reads the live checks in tx, each in a savepoint so that a failing one leaves the transaction
// usable. A check that cannot be read is omitted and its error joined into the returned one.
func readChecks(ctx context.Context, tx pgx.Tx, settings map[string]string) (map[string]bool, error) {
	checks := make(map[string]bool, len(settings)+1)
	var errs error
	read := func(name, sql string, args ...any) *string {
		sp, err := tx.Begin(ctx)
		if err != nil {
			errs = errors.Join(errs, fmt.Errorf("check %s: begin savepoint: %w", name, err))
			return nil
		}
		var value *string
		if err := sp.QueryRow(ctx, sql, args...).Scan(&value); err != nil {
			errs = errors.Join(errs, fmt.Errorf("check %s: %w", name, err), rollbackSavepoint(ctx, name, sp))
			return nil
		}
		if err := sp.Commit(ctx); err != nil {
			errs = errors.Join(errs, fmt.Errorf("check %s: release savepoint: %w", name, err))
			return nil
		}
		return value
	}
	if v := read("pg_monitor", "SELECT pg_catalog.pg_has_role(current_user, oid, 'MEMBER')::text FROM pg_catalog.pg_roles WHERE rolname = 'pg_monitor'"); v != nil {
		checks["pg_monitor"] = *v == "true"
	}
	for check, setting := range settings {
		if v := read(check, "SELECT pg_catalog.current_setting($1::text, true)", setting); v != nil {
			checks[check] = checkHolds(check, *v)
		}
	}
	return checks, errs
}

func rollbackSavepoint(ctx context.Context, check string, sp pgx.Tx) error {
	if err := sp.Rollback(ctx); err != nil && !errors.Is(err, pgx.ErrTxClosed) {
		return fmt.Errorf("check %s: roll back savepoint: %w", check, err)
	}
	return nil
}

// GatherFacts reads the server version, the recovery state, wal_segment_size, the live checks and the connectable
// databases in one read-only transaction on conn, which must be connected to the default database.
// guard (pg.Pool.Guard) runs first and sets the transaction's limits. A session role that is a superuser
// gives ErrSuperuser and Facts with only the superuser check.
func GatherFacts(ctx context.Context, conn *pgx.Conn, guard string) (Facts, error) {
	return gatherFacts(ctx, conn, guard, checkSettings)
}

func gatherFacts(ctx context.Context, conn *pgx.Conn, guard string, settings map[string]string) (Facts, error) {
	var facts Facts
	superuser, err := pg.ReadOnly(ctx, conn, guard, func(tx pgx.Tx) (err error) {
		facts, err = readFacts(ctx, tx, settings)
		return err
	})
	if superuser {
		return Facts{Checks: map[string]bool{"superuser": true}}, ErrSuperuser
	}
	if err != nil {
		return Facts{}, fmt.Errorf("facts transaction: %w", err)
	}
	return facts, nil
}

func readFacts(ctx context.Context, tx pgx.Tx, settings map[string]string) (Facts, error) {
	var versionNum string
	if err := tx.QueryRow(ctx, "SHOW server_version_num").Scan(&versionNum); err != nil {
		return Facts{}, fmt.Errorf("show server_version_num: %w", err)
	}
	version, err := ParseVersionNum(versionNum)
	if err != nil {
		return Facts{}, err
	}

	var inRecovery bool
	if err := tx.QueryRow(ctx, "SELECT pg_catalog.pg_is_in_recovery()").Scan(&inRecovery); err != nil {
		return Facts{}, fmt.Errorf("check recovery state: %w", err)
	}

	var segment string
	if err := tx.QueryRow(ctx, walSegmentSizeQuery).Scan(&segment); err != nil {
		return Facts{}, fmt.Errorf("read wal_segment_size: %w", err)
	}
	walSegmentSize, err := parseWALSegmentSize(segment)
	if err != nil {
		return Facts{}, err
	}

	checks, checksErr := readChecks(ctx, tx, settings)
	checks["superuser"] = false

	rows, err := tx.Query(ctx, databasesQuery)
	if err != nil {
		return Facts{}, fmt.Errorf("discover databases: %w", err)
	}
	var databases, skipped []string
	for rows.Next() {
		var name string
		var canConnect bool
		if err := rows.Scan(&name, &canConnect); err != nil {
			rows.Close()
			return Facts{}, fmt.Errorf("scan pg_database row: %w", err)
		}
		switch {
		case !canConnect:
		case utf8.ValidString(name):
			databases = append(databases, name)
		default:
			skipped = append(skipped, strconv.QuoteToASCII(name))
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return Facts{}, fmt.Errorf("read pg_database rows: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return Facts{}, fmt.Errorf("commit facts transaction: %w", err)
	}

	sort.Strings(databases)
	sort.Strings(skipped)
	return Facts{
		Version: version, InRecovery: inRecovery, WALSegmentSize: walSegmentSize,
		Databases: databases, SkippedDatabases: skipped, Checks: checks, ChecksErr: checksErr,
	}, nil
}
