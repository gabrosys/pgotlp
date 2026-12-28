# Architecture

## Packages

| Package | Visibility | Role |
|---|---|---|
| `engine` | public | `Run`, `Options`, `Config`, `FileConfig`: the control loop that watches the configuration, plans, schedules, records results and runs the export loops. `Definitions` and `EventDefinitions` give a caller the definitions the engine uses |
| `settings` | public | Schema, defaults, parsing and validation of the settings |
| `sources` | public | Loads queries files in order, keeps each file's last good version, parses event queries, and watches directories for `FileConfig` |
| `queries` | public | Parses the queries format and turns each query into a `Definition`; converts rows into `Sample`s |
| `events` | public | Event runs: the window state, the overlap sets and the conversion of rows into records |
| `planner` | public | Turns definitions, settings and the server facts (`Facts`) into jobs |
| `executor` | public | `New`, `Facts`, `Run`, `RunEvent`, `Close`: reads the server facts and runs one query or event query under the caps, as the engine does, on connections it opens itself |
| `internal/pg` | internal | The connection pool, the session and transaction settings, and the read-only transaction |
| `export` | public | The OTLP exporters, the export loops, and the event and log queues |
| `selfmetrics` | public | The self-metric catalogue and its registration |
| `internal/serverlog` | internal | The server log reader: directory polling, file positions, parsing, selection rules, redaction and the conversion of entries into records ([logs.md](logs.md)) |
| `safe` | public | `Call` and `Go`: panic recovery that logs each panicking site once to a `*slog.Logger` |
| `internal/scheduler` | internal | Due times, jitter and skips |
| `internal/producer` | internal | The metric producer: turns the snapshot and the `Extra` samples into metric data |
| `internal/snapshot` | internal | The last good result of every query and database, and counter start times |
| `internal/latch` | internal | Log-once-until-recovered state |
| `internal/logctx` | internal | Carries the `*slog.Logger` in a context; none means discard |
| `internal/clock` | internal | The time source of the engine, the producer, the scheduler, the executor, the `pg` pool and the export loops, which their tests replace |
| `internal/version` | internal | The module version from the build information |
| `internal/bubble` | internal | Runs Ginkgo spec bodies in a `testing/synctest` bubble |
| `internal/logtest` | internal | Records log lines for tests |

The test helpers `test/pgtest` (a PostgreSQL server in a container), `test/otlptest` (an in-process OTLP receiver) and `test/fixture` (test files and golden files read through an `os.Root`) serve the tests of every package ([testing.md](testing.md)).

## Data flow

```
engine.Config ── Settings, ReadFile, Watch ──> engine (control loop)
                                                 │ reload: settings + queries files -> definitions
                                                 │ facts round (planner) -> plan -> scheduler
                                                 v
PostgreSQL <── pg pool (read-only tx) <── executor (one job per query and database)
                                                 │
                     metric results ─────────────┼──────── event records
                           v                     │               v
                     snapshot                    │         event queue
                           v                     │               v
   producer (+ Options.Extra samples, self-metrics)        event export loop
                           v                                     v
                   metric export loop ── OTLP ──> collector <── OTLP
                                                     ^
logs.directory ── serverlog reader ── log queue ── log export loop
```

One control goroutine owns the configuration, the plan, the facts rounds, the server log reader and the export loops. The reader runs on a goroutine of its own and touches no PostgreSQL connection. The scheduler runs jobs on their own goroutines, at most `postgres.maxConnections` at once through the pool.

## The `engine.Config` seam

The engine reads every input through `engine.Config` (`engine/config.go`). Metrics and events read their settings and the files those settings name through it, whatever stores them.

```go
type Config interface {
	Name() string
	Settings() (settings.Settings, []byte, error)
	ReadFile(name string) ([]byte, error)
	Watch(ctx context.Context, files func() []string, notify func()) error
	Sensitive(name string) bool
}
```

| Method | Contract |
|---|---|
| `Name` | Labels the settings in logs and in the `source` attribute of the self-metrics |
| `Settings` | Reads and validates the settings. The bytes identify what they came from and enter the reload digest, also when they don't parse. An error that wraps `engine.ErrNoConfiguration` means there is nothing to run; one that wraps `engine.ErrNotReady` means an input is not available yet |
| `ReadFile` | Reads a file the settings name: a queries file, an event queries file, the password file, the headers file or a TLS file. The server log directory is not read through it: the engine opens `logs.directory` itself ([logs.md](logs.md#reading)). It returns an error that wraps `fs.ErrNotExist` when the file is missing, and one that wraps `sources.ErrDenied` when the store refuses the read |
| `Watch` | Calls `notify` once it is watching, then after each change to the settings or to the files `files()` lists. It returns nil only when `ctx` ends. If it returns early or panics, the engine logs the error and starts it again 5 s later |
| `Sensitive` | Reports whether a named file holds secret data. A sensitive source's parse errors give line numbers and quote none of its content, and a query from it that fails with a PostgreSQL error is logged with its SQLSTATE only ([configuration.md](configuration.md#sources)) |

File names are opaque to the engine: they are whatever the settings list, and the `Config` decides what each name means. No method or type names a storage kind.

`engine.FileConfig(path)` is the implementation for a YAML settings file on disk: it parses the file strictly, resolves relative paths against the file's directory, reads the other files from disk, watches their directories, and reports no file as sensitive ([configuration.md](configuration.md#the-settings-file)). Any other store implements the same five methods: an in-memory `Config` that returns fixed settings and serves files from a map works, with `Watch` calling `notify` when the map changes.

## `engine.Options`

```go
type Options struct {
	Config           Config
	Logger           *slog.Logger
	Resource         func() *resource.Resource
	Rand             *rand.Rand
	Extra            func(engine.Round) []queries.Sample
	Queries          queries.UserQueries
	ReservedPrefixes []string
	StateFile        string
}
```

| Field | Meaning |
|---|---|
| `Config` | Where the settings and the files they name are read. Required: `Run` returns an error when it is nil |
| `Logger` | Where the engine logs. Nil discards every record. The engine passes it to the packages it calls through the context |
| `Resource` | Returns the OpenTelemetry resource of every exported metric, event and server log record. No setting adds attributes to it. The engine calls it at start and at every reload; a caller whose attributes change calls `notify` from its `Config.Watch`. When the attribute set differs from the one in force, the engine rebuilds the exporters in place ([configuration.md](configuration.md#hot-reload)). Nil, or a nil result, means an empty resource |
| `Rand` | Seeds the jitter of the scheduler and the export loops. Nil means a random seed |
| `Extra` | Samples the caller computes from the newest facts round, exported with each collection. A counter or histogram sample exports its `Start` as its start time, and a call that has not returned halfway to the tick's deadline exports nothing ([engine.md](engine.md#the-extra-hook)). Nil means none |
| `Queries` | Queries in the queries format, loaded before the queries files under the source name `builtin` (`sources.BuiltinSource`). A file can replace one by its key ([configuration.md](configuration.md#sources)) |
| `ReservedPrefixes` | Metric name prefixes the caller reserves. A query with a metric name, after `metricPrefix`, that starts with one is disabled at load with the reason `metric names start with <prefix>`, as for `pgotlp_` ([configuration.md](configuration.md#parsing-and-validation)). `engine.Definitions` takes the same list. Nil reserves none |
| `StateFile` | The path of the file that holds how far the events and the server log were sent, so that a later `Run` goes on from there ([engine.md](engine.md#the-state-file)). Relative to the working directory of the process. Empty means none: the engine writes nothing to disk, and a restart begins anew |

There is no clock in the public API ([testing.md](testing.md#unit-tests)).

`engine.Round` describes the newest facts round (`engine/engine.go`):

| Field | Meaning |
|---|---|
| `Outcome` | `RoundNone` before a round has ended since the configuration came into force, `RoundOK`, or `RoundFailed` |
| `Err` | Why the round failed; nil unless `RoundFailed`. During a superuser refusal it wraps `planner.ErrSuperuser` |
| `Duration` | How long the round took |
| `Facts` | The facts read; zero unless `RoundOK` |
| `Rounds`, `Failures` | Facts rounds ended, and failed, since `Run` started |

`engine.Run(ctx, opts)` blocks until `ctx` ends. Invalid settings at start leave the engine idle until they become valid; invalid settings on reload keep the last good ones in force.

## Parts for a caller's own pipeline

A caller that exports metrics of its own builds on the same parts: `selfmetrics.NewMeterProvider(reader, views...)` gives a MeterProvider with the catalogue's views followed by the caller's, `selfmetrics.RegisterExport` registers the export self-metrics on its meter, and `export.NewLoop` exports what a `ManualReader` collects on its own tick. `sources.NewLoader(read, files, sensitive, builtin)` loads queries in the order the engine uses, `builtin` first. `executor.New(settings, read, logger)` returns an `Executor` that connects with the `postgres` settings and reads the password file through `read`:

| Method | Does |
|---|---|
| `Facts` | Reads the server facts from `postgres.database`, within the time of a facts round. While the session role is a superuser the error wraps `planner.ErrSuperuser` |
| `Run` | Runs a query once, the way the engine runs it |
| `RunEvent` | Runs an event query once, whose window an `events.Windows` holds |
| `Close` | Closes the connections. Every later call fails |

An error of `Facts` and of a run wraps `executor.ErrConnect` when no connection could be opened, so a caller tells an unreachable server from a failed query.

## PostgreSQL sessions

The engine connects to one server, at `postgres.host` and `postgres.port`, as `postgres.user`. A host that starts with `/` is a Unix socket directory. The password, if any, is read from `postgres.passwordFile` through `Config.ReadFile` at every connect.

The library opens every connection it uses and closes each one itself. No public function or type takes or returns a connection, a transaction or a pool, except the test helper `test/pgtest`, because the limits below hold only on a session whose start the library controls.

The role needs `pg_monitor` and nothing more. The library refuses to run queries while the session role is a superuser ([engine.md](engine.md#planning)).

Startup and transaction settings (`internal/pg/config.go`):

- The startup packet sets `search_path=pg_catalog, public, pg_temp`, `standard_conforming_strings=on` and `application_name=pgotlp`, and the limits: `statement_timeout` to the query timeout, `lock_timeout` to `limits.lockTimeout`, `idle_in_transaction_session_timeout` to twice the query timeout, `jit=off` and `max_parallel_workers_per_gather=0`. `RESET ALL` returns to these values, so a limit that one query changes holds again for the next.
- After each connect the library reads `rolsuper` of the session role, once for the connection.
- The connection string sets every key that pgx would otherwise take from a `PG*` environment variable or from `$HOME` (`passfile`, `sslrootcert`, `options` and the rest), and the engine replaces the runtime parameters with its own, so the process environment changes no connection.
- One limit: pgx has no switch for `PGSERVICE`. When it is set, pgx reads the service it names, and the connection string overrides every key that service sets. If pgx can't read that service, every connect fails with an error that names `PGSERVICE`.
- `postgres.sslMode` takes the libpq values and defaults to `disable`. `verify-ca` and `verify-full` check the server against the system roots; the library sets no client certificate.
- Every run and every facts round opens a read-only transaction.
- A query that reads `pg_settings` or `pg_show_all_settings` gets a connection of its own for each run, without the limits, so it sees the server's values. The cancel request the connection sends at the run deadline bounds it (`internal/executor/executor.go`, `queries/define.go`).
- At a context's end the connection sends a cancel request, and closes the socket 2 s later if the statement hasn't ended.
- Parse errors leave out the connection string, because pgx keeps the password in it.

## Exporter environment

The exporters use their own HTTP client and gRPC connection, built from the settings, so no `OTEL_EXPORTER_OTLP_*` or proxy variable changes where or how they send. Go's system CA pool still honours `SSL_CERT_FILE` and `SSL_CERT_DIR`.

The SDK's OTLP exporters still read the `OTEL_EXPORTER_OTLP_*` variables when they are built, and the settings replace what they read. They log a malformed headers value, the value included, to stderr through the OTel global logger.

The LoggerProvider of the event and server log records adds the attributes of `OTEL_RESOURCE_ATTRIBUTES` and `OTEL_SERVICE_NAME` that `Options.Resource` does not set, because `sdk/log` merges `resource.Environment()` into any resource it is given. Metrics carry `Options.Resource` alone.

`export.ClearEnv` unsets every `OTEL_*` variable in the process. The engine doesn't call it; the host decides whether to.
