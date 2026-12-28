# Testing and CI

Tests come first for every behaviour. They use Ginkgo and Gomega, except the fuzz test of the queries parser. A Makefile drives them: `make build test test-integration lint`.

## Unit tests

`make test` runs them with the race detector. They cover:

- source loading: the caller's queries load first, as `builtin`, and a file key replaces one (`sources/sources_test.go`);
- the queries parser and validation, with golden files of reference queries files and table-driven parser cases (`queries/testdata`);
- conversions and histograms;
- the scheduler and the pool's reconnect backoff under `testing/synctest`. The export and engine suites block on network I/O, which a synctest bubble does not treat as idle, so they replace `internal/clock` with a fake one. The public API has no clock;
- snapshot and start-time logic;
- settings parsing and validation, including a missing `postgres.user` and the metric name with and without `metricPrefix`;
- reload, through an in-memory `engine.Config` with no file and no watch backend: a metric and an event reach `test/otlptest`, and a change through its `Watch` callback reloads;
- the server log reader on a temporary directory: positions at start and for new files, rename, truncation, removal, the newest `maxFiles`, partial lines, each cap, a full queue that pauses reading, each selection rule key, `include` and `exclude` together, redaction, `dropFields`, the severity and attribute mapping, and invalid UTF-8;
- the state file: a restart after a stop and after a kill at any point between two saves loses no log entry and no row; a log file that was rotated, truncated or replaced under the same inode number while no engine ran; a missing, damaged, oversized or unwritable file, and a disk that hangs, neither stop nor block the engine;
- `Options.Logger` nil and non-nil; `Options.Resource` on every metric and event, rebuilt in place when its attributes change and left alone when they don't; `Options.Extra` exported in the same batch as the query samples, capped by `maxSeriesTotal`, recovered when it panics, and skipped while a call outlasts half the time to the tick's deadline.

The queries parser is also fuzzed (`queries/fuzz_test.go`).

## Integration tests

Build tag `integration`, in files named `*_integration_test.go`. `make test-integration` runs only those specs and the `Example`; the unit specs run in `make test`. `test/pgtest` starts the official `postgres` image in a container through testcontainers-go, as the `postgres` OS user with a data directory that user owns. `PG_MAJOR=18` (the default) picks 18.7 and `PG_MAJOR=19` picks 19.0, each pinned by digest (`Makefile`). The test server is not crash-safe: initdb skips its sync, and `fsync`, `synchronous_commit` and `full_page_writes` are off. No spec crashes the server. Specs that depend on the server version read it from the server. Integration tests keep the real clock.

The Ginkgo CLI, a `tool` of `go.mod`, runs the specs of `engine` and `internal/pg` in parallel processes. Each process starts a server of its own, because specs change roles, stop the server and count its sessions. `INTEGRATION_SHARD=engine`, `pg` or `rest` runs one share of the packages; without it, `make test-integration` runs all three. The integration tests cover:

- reference queries under a `pg_monitor`-only role;
- statement and lock timeouts, the row and series caps, and read-only transactions;
- type conversions;
- the facts round and the live checks, and the superuser refusal;
- `application_name` `pgotlp` on every engine session in `pg_stat_activity`;
- event queries: the window bounds on a first and a later run, a failed run that keeps `lower`, the overlap set that skips a re-read row, each row and byte cap, a burst over the cap and a full queue that lose no row and send none twice, each drop reason and the type of every body value of [events.md](events.md#the-record);
- the connection pool: a release closes the connection and returns once its backend has exited; a connection released mid-statement is closed and frees its slot; the pool stays within a role connection limit equal to `maxConnections` (`internal/pg/pool_integration_test.go`);
- shared connections: a batch runs on one connection; a setting, a role and an advisory lock that one query leaves are gone in the next; a limit that one query switches off holds for the next; a query that reads `pg_settings` sees the server's values; `DROP DATABASE` succeeds while queries of that database run without a pause; a query that runs into its timeout doesn't hold back a query of 1 s;
- kept connections: a lane keeps its connection between runs; `DROP DATABASE`, a rename and a copy of a database succeed while its connection is kept, and `DROP DATABASE` also while its queries run without a pause; a superuser role, a smart shutdown and a watch that fails close the idle connections; the open connections stay within `maxConnections`, the watch included (`internal/pg/watch_integration_test.go`);
- the server log: `test/pgtest` starts PostgreSQL with `logging_collector=on`, `log_destination=jsonlog` and `log_directory` on a directory the test reads; an entry of each rule key reaches `test/otlptest`, and a rotation (`pg_rotate_logfile()`) loses no entry;
- a restart with a state file: rows written while no engine runs are sent, and no row of the overlap is sent twice;
- `example_test.go`: `engine.FileConfig` and `engine.Run` against `test/pgtest` and `test/otlptest`, until one metric is received.

## CI

GitHub Actions, with every action pinned by SHA and a `# vX.Y.Z` comment naming its release (`.github/workflows/ci.yml`):

- unit: `make build test`, once;
- integration: `make test-integration` on PostgreSQL 18 and 19, each split into the three shards `engine`, `pg` and `rest`, one job each;
- lint: `go mod tidy -diff`, `golangci-lint config verify` and golangci-lint v2, actionlint, shellcheck on `hack/*.sh`, and `govulncheck` with the `integration` tag; then `git status --porcelain` must be empty;
- the generate check: `make generate` leaves no diff in `docs/self-metrics.md`.

Every workflow starts from `permissions: {}` and grants each job only what it needs. Every job has a timeout. Checkout never persists credentials.

## Releases

A release workflow runs on pushes to `main` (`.github/workflows/release.yml`). release-please keeps a release PR with the next semantic version, derived from Conventional Commits, and the changelog, and the workflow merges it by itself. The merge tags `vX.Y.Z` and creates the GitHub Release. While the version is 0.x, an incompatible change bumps the minor version. It is the only workflow with write permissions.
