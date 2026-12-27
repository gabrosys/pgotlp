# Configuration

The engine reads its settings through `engine.Config` ([architecture.md](architecture.md#the-engineconfig-seam)). The settings name the queries files, the event queries files and the exporter's files; the engine reads each through `Config.ReadFile`.

## Settings

`settings.Settings` holds these keys. `settings.Defaults`, `settings.DefaultEvents` and `settings.DefaultLogs` give the defaults (`settings/load.go`); `Settings.Validate` checks every rule and reports all violations together (`settings/settings.go`).

| Key | Default | Rule |
|---|---|---|
| `postgres.host` | none | Required. A leading `/` means a Unix socket directory |
| `postgres.port` | 5432 | Not 0 |
| `postgres.user` | none | Required |
| `postgres.sslMode` | `disable` | `disable`, `allow`, `prefer`, `require`, `verify-ca` or `verify-full` |
| `postgres.passwordFile` | empty | A file read at every connect; empty means no password |
| `postgres.database` | `postgres` | Required. The facts round's database and the default target database |
| `postgres.maxConnections` | 4 | At least 1. Connections open at once, dials included. With 1, a slow query holds back the others ([engine.md](engine.md#scheduling)) |
| `postgres.keepConnections` | `false` | `true` keeps the connections of the queries open between runs, which saves PostgreSQL the cost of new ones, and closes those to a database that a `DROP DATABASE` waits for ([engine.md](engine.md#execution)). Needs `postgres.maxConnections` of at least 3 |
| `metricPrefix` | empty | Starts every query metric name |
| `planInterval` | 30s | At least 1s. The planning cycle |
| `defaultInterval` | 30s | At least 1s. The interval of a query that no group matches |
| `groups[].name` | none | Required and unique |
| `groups[].interval` | `defaultInterval` | At least 1s |
| `groups[].queries` | none | At least one `path.Match` pattern over query keys |
| `limits.queryTimeout` | 10s | From 100ms to 1073741823ms, so that twice it fits `idle_in_transaction_session_timeout` |
| `limits.lockTimeout` | 1s | From 1ms to 2147483647ms |
| `limits.maxRowsPerQuery` | 10000 | At least 1 |
| `limits.maxSeriesPerQuery` | 10000 | At least 1 |
| `limits.maxSeriesTotal` | 50000 | At least 1 |
| `limits.maxDatabases` | 50 | At least 1. Databases one query expands to, taken in name order |
| `limits.maxLabelValueLength` | 1024 | At least 1. Bytes |
| `limits.maxLabelsPerSeries` | 32 | At least 1 |
| `exclude.queries`, `exclude.metrics`, `exclude.databases` | empty | Names or `path.Match` patterns to skip |
| `sources` | empty | Queries files, in load order |
| `exporter.protocol` | `http/protobuf` | `http/protobuf` or `grpc` |
| `exporter.endpoint` | none | Required. The full metrics URL: http or https, with a host and no user info, query or fragment. `http://` is plaintext |
| `exporter.tls.caFile` | empty | Added to the system roots |
| `exporter.tls.certFile`, `exporter.tls.keyFile` | empty | Client certificate; both or neither |
| `exporter.tls.serverName` | empty | Overrides the name checked in the server certificate |
| `exporter.tls.minVersion` | `1.2` | `1.2` or `1.3` |
| `exporter.headersFile` | empty | Headers in the `OTEL_EXPORTER_OTLP_HEADERS` format |
| `exporter.compression` | `gzip` | `gzip` or `none` |
| `exporter.interval` | 30s | At least 1s. The metric export cadence |
| `exporter.timeout` | the lower of 10s and half the interval | Above 0, at most half of `exporter.interval`. Per attempt |
| `exporter.maxPointsPerRequest` | 2000 | At least 1 |
| `events` | absent | Without it there are no event queries and no events exporter ([events.md](events.md#configuration)) |
| `logs` | absent | Without it the engine reads no server log ([logs.md](logs.md#configuration)) |

Any TLS option with an `http://` endpoint is rejected. Messages about the endpoint show it redacted: user info, query and fragment become `xxxxx`.

`endpoint` follows the OTel declarative configuration: it is the full signal URL, used as is.

## Queries files

A queries file is YAML that maps a query key to a definition. Parsing is not strict: unknown keys are ignored.

| Key | Where | Meaning |
|---|---|---|
| `query` | query | The SQL |
| `predicate_query` | query | SQL that must return one boolean; it gates the run |
| `primary`, `master` | query | Run only on a server that is not in recovery |
| `runonserver` | query | Semver constraint on the server version |
| `target_databases` | query | Database names and globs |
| `cache_seconds` | query | Minimum collection interval |
| `name` | query | Replaces the key in metric names |
| `metrics` | query | List of one-key maps: result column to its mapping |
| `usage` | column | `LABEL`, `COUNTER`, `GAUGE`, `HISTOGRAM`, `MAPPEDMETRIC`, `DURATION` or `DISCARD`; case-sensitive |
| `description` | column | The metric description |
| `metric_mapping` | column | Text-to-number table for `MAPPEDMETRIC` |
| `name` | column | Replaces the column name in metric names |
| `pg_version` | column | Parsed and ignored |

[engine.md](engine.md#field-semantics) gives the behaviour of each key. `metrics_mapping` is not a key: it is ignored like any unknown key.

## Sources

`Options.Queries` load first, as the source `builtin`. The files follow in `sources` order. A later duplicate key overwrites an earlier one, so a file can replace a query of `Options.Queries`, with a warning and a count in `pgotlp_config_duplicate_queries_total`. Event queries files are a separate list with their own keys ([events.md](events.md#configuration)).

Outcomes of one source (`sources/sources.go`):

| Outcome | When | Effect |
|---|---|---|
| `ok` | It parses | Becomes its last good version |
| `missing` | `ReadFile` returns `fs.ErrNotExist` | Warning, skipped |
| `invalid` | It doesn't parse | Keeps its last good version, also one from before it went missing. A source that never loaded is skipped |
| `denied` | `ReadFile` returns `sources.ErrDenied` | Keeps its last good version, like `invalid` |

`pgotlp_config_loads_total` counts `ok`, `denied`, and `error` for the other outcomes. A parse error of a sensitive source gives line numbers and quotes none of its content. A query from a sensitive source that fails with a PostgreSQL error is logged as `PostgreSQL error, SQLSTATE <code>`, next to the query, the database and the outcome, and never with PostgreSQL's message, which can quote parts of the SQL. Other queries keep the message.

## Parsing and validation

- Query validation has two tiers. Hard errors, such as YAML that doesn't parse, reject that source, which keeps its last good version; the other sources' changes still apply. Warnings cover what still runs, such as an unknown `usage`, which leaves that column unmapped.
- A query is disabled at load, with the reason, when its SQL is empty, its `runonserver` doesn't parse, it has more than `limits.maxLabelsPerSeries` label columns, or one of its metric names starts with `pgotlp_` or with a prefix the caller reserves (`engine.Options.ReservedPrefixes`).
- A query that reads a cluster-wide view, such as a shared catalog, and targets several databases gets a load warning, because every database returns the same rows (`queries/clusterwide.go`). The list includes `pg_stat_lock` and `pg_stat_recovery`, which PostgreSQL 19 adds.
- A `pg_version` that doesn't parse gets a load warning.
- A query that several groups match, and a group pattern that matches no query, get a load warning; the first matching group wins.

## The settings file

`engine.FileConfig(path)` reads the settings from a YAML file (`engine/config.go`, `settings/load.go`):

- strict YAML: one document, unknown keys rejected, `resourceAttributes` among them, since `Options.Resource` is the only source of resource attributes;
- relative paths resolved against the file's directory, `logs.directory` included;
- an `exporter.timeout` or a group `interval` written as 0 is kept, and fails validation, instead of taking the default.

It watches the directories of the settings file and of every file the settings name, not the files themselves, so a rename or a symlink swap counts as a change. It re-reads the file list every 5 s, retries a failed watch at that pace, and logs each failure once when it starts and once when it recovers (`sources/watch.go`).

## Hot reload

- Change notifications coalesce: the reload runs 1 s after the first notification of a burst, so a steady stream can't postpone it (`engine/engine.go`).
- The reload digests the settings bytes, the content of every queries and event queries file, and the exporter's headers and TLS files. It reads each file once, and the load and the exporters use the bytes it digested. A notification that changes none of them, and finds the resource attributes unchanged, does nothing (`engine/reload.go`).
- A change to the settings or to a queries file validates and swaps the plan atomically, with a new configuration generation (`pgotlp_config_info`). The rebuild keeps the next due time of every job whose interval and definition are unchanged, and the snapshot entry of every job whose definition is unchanged, so its series never vanish.
- A change to the exporter settings, or to the content of its headers or TLS files, builds a new exporter and a new export loop; the old loop shuts its exporter down. A change to the exporter's files alone keeps the generation.
- Each reload also calls `Options.Resource`. When the attribute set it returns differs from the one in force, the engine builds a new metrics exporter and export loop and, with events, a new events exporter, pipeline and export loop, with no new generation. The scheduler, the plan, the event windows, the event queue and the self-metric counters keep their state.
- A change to the connection settings, the limits or the planning cycle swaps the connection pool.
- A change to the `logs` block follows [logs.md](logs.md#configuration); the reader keeps the positions of the files it still tracks.
- When `Settings` returns an error that wraps `ErrNotReady`, the engine keeps the configuration in force, counts no load, logs the reason once at info level, and waits for the next notification.
- When it returns an error that wraps `ErrNoConfiguration`, the engine stops its export loops, its queries and its pool, logs the reason once, and keeps watching.
- A reload that panics counts a `pgotlp_config_loads_total` error, shuts down any exporter it built, and runs again 1 s later on the same input, so a deterministic panic retries every second and is logged once.
