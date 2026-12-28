# Metrics engine

## Field semantics

| Field | Behaviour |
|---|---|
| `query` | Runs in its own read-only transaction |
| `predicate_query` | Runs first in the same transaction and must return one boolean, converted with `database/sql`'s rules for booleans. No row, NULL or false skips the query: the run counts as `ok`, and the query exports no series until a run collects again (`executor/executor.go`) |
| `primary`, `master` | Run only while `pg_is_in_recovery()` is false |
| `runonserver` | Masterminds semver constraint checked against the server version. `server_version_num` 180007 reads as 18.0.7 |
| `target_databases` | Defaults to `postgres.database`. Entries containing `[`, `]`, `*` or `?` are `path.Match` globs over the databases that allow connections, are not templates, and grant CONNECT to the role. Other entries are used as given, also when the server has no such database: they count against `maxDatabases`, and their runs fail until it exists (`planner/plan.go`) |
| `name`, on the query | Replaces the query key in metric names |
| `usage` | `LABEL`, `COUNTER`, `GAUGE`, `HISTOGRAM`, `MAPPEDMETRIC`, `DURATION`, `DISCARD` |
| `name`, on a column | Replaces the column name in metric names |
| `metric_mapping` | Text-to-number table for `MAPPEDMETRIC`. Unmapped text drops the sample |
| `description` | The metric description |
| `cache_seconds` | Minimum collection interval for the query ([Scheduling](#scheduling)). It changes when the SQL runs, not the series |
| `pg_version` | Parsed and ignored |

Naming and values:

- Metric names are `metricPrefix` + `<query key or name>_<column or name>`, with `_milliseconds` appended for `DURATION` (`queries/define.go`). With the default empty prefix, query `pg_x` and column `n` give `pg_x_n`.
- Conversions (`queries/convert.go`):
  - NULL becomes NaN for `COUNTER` and `GAUGE`;
  - `DURATION` parses Go duration strings and drops NULL and `-1`;
  - booleans become 0 or 1;
  - timestamps become Unix seconds;
  - pgx's native types (`int2`, `int4`, `int8`, `float4`, `float8`, `numeric`, `text`, `bool`, `timestamp`, `timestamptz`) are converted explicitly.
- Labels are matched to result columns by name.
- A label that can't be turned into text, or whose value isn't valid UTF-8, drops its row, so one bad value can't fail a whole OTLP request.
- A column-count mismatch fails the run with outcome `error` and an error-level log.
- A column listed twice takes its last declaration, and a label column listed twice counts once.
- `HISTOGRAM` column `x` reads `x` (upper bounds), `x_bucket` (cumulative counts), `x_sum` and `x_count`. A row whose bounds or counts array is empty exports its count and sum with no buckets. A NULL array drops the sample. A NaN bound drops the sample, because OTLP requires explicit bounds to be strictly increasing (`queries/histogram.go`).
- A file that stops parsing keeps its last good version; a file that never parsed is skipped.

Golden files of reference queries files pin the metric names, kinds and labels (`queries/testdata`). Table tests pin the values (`queries/convert_test.go`, `queries/sample_test.go`).

## Planning

The engine gathers facts on the planning cycle (`planInterval`) and after a connection error (`planner/facts.go`):

- the server version;
- `pg_is_in_recovery()`;
- `wal_segment_size`;
- the live checks of [Self-metrics](#self-metrics), `superuser` among them;
- the databases it can connect to. A database whose name isn't valid UTF-8 is never monitored, and a warning names it once.

When the version, the recovery state or the database list changes, the plan is rebuilt. After a promotion or a demotion, primary-only queries start or stop within one planning cycle.

A failed facts round is retried after 1s, 2s, 4s and so on, up to one planning cycle. A run that loses its connection asks for an early round, at most once a second. Facts rounds bypass the pool's reconnect backoff, so the plan follows a recovered server within one cycle (`engine/engine.go`). A facts round is bounded by the 5 s connect timeout plus two run deadlines, 29 s with the defaults.

Superuser refusal. Every new connection, of a facts round or a run, reads `rolsuper` for the session role. A role that becomes a superuser is therefore noticed at the next connect, at most 3 s plus the run in progress later while queries follow each other. On a kept connection the watch notices it, about 1 s plus the run in progress later ([Execution](#execution)). While it is true, the engine publishes an empty plan, closes its connections and opens a new pool, runs no query, logs the reason once, and exports `pgotlp_check{check="superuser"}` = 1 with its other self-metrics and the `Extra` samples. `Extra` sees a `RoundFailed` round whose `Err` wraps `planner.ErrSuperuser`. The next round comes after one planning cycle, with no backoff, and lifts the refusal once the role is no longer a superuser. A run whose new connection finds the role a superuser runs no query and asks for a facts round (`engine/engine.go`, `internal/executor/executor.go`).

## Scheduling

- A query's effective interval is the larger of its group interval (or `defaultInterval`) and its `cache_seconds`.
- Group patterns are `path.Match` globs over query keys. `*` stops at a `/`. A query takes the first group that matches it (`settings/settings.go`).
- Each target database has two lanes, the normal one and the slow one, and each lane runs one query at a time. A query whose last run took 1 s or longer, counted from when it had its connection, takes the slow lane until a run is shorter. A new query starts in the normal lane, so a slow one holds back the others of its database once.
- Slow runs hold at most `postgres.maxConnections` - 1 connections at once over all databases, so they never take the last one. With `maxConnections` 1 there is no slow lane. With `postgres.keepConnections` on, the watch takes one more of them ([Execution](#execution)), so slow runs hold at most `maxConnections` - 2.
- Queries of one database that enter the plan together with the same interval form a batch: they are due at the same time, so they run one after the other on one connection ([Execution](#execution)). A query that a later plan adds starts a batch of its own, because waiting for an existing batch can delay its first run by a whole interval.
- The first run of a batch comes after `U[0, min(interval, 10s))`. Each later run is due one interval plus `U[0, min(interval/10, 1s))` after the previous due time, with one draw for the whole batch. A query never starts sooner than one interval after its previous run started. Jitter is never negative, because `cache_seconds` is a minimum (`internal/scheduler/scheduler.go`).
- Of the runs that are due in a lane, the one whose following run is due first goes first. A query of a short interval therefore waits for at most one run of a batch with a longer one, as long as the batch gets through its runs within its interval. A run that has waited for almost its whole interval goes before the short query, so short intervals don't starve a long one: beside a batch of 60 s that holds 80 s of work, a query of 1 s pauses for up to about 30 s.
- If a run is still going when the next one is due, the next is skipped and counted.
- A run waits for a pool slot for at most its interval, and its deadline starts once it has its connection. A run that gets no slot in time is skipped and counted, and stops its series like a timeout. A pool swap wakes every run waiting for a slot in the earlier pool: the run ends as `skipped`, and the job's next run uses the new pool.
- A failed query keeps its share of `maxSeriesTotal` until its next success, or until a plan change drops its entry (`internal/snapshot/snapshot.go`).
- Queries are not pipelined: a lane sends a query once the one before it has ended.

## Execution

- The pool has at most `postgres.maxConnections` connections open at once, dials in flight included, shared by the lanes. The runs of a lane that follow each other share a connection, and each facts round opens its own. At the cap a run waits for a slot (`internal/pg/pool.go`).
  - Without `postgres.keepConnections`, after each run the lane closes its connection when one of these holds: no other run of the lane is due within 100 ms; the connection has been open for 3 s; another run or a facts round waits for a slot; the pool was swapped; or the run ended with an error, a timeout or a cap.
  - Why: PostgreSQL's smart shutdown waits for every open session, and a session that stays open makes PostgreSQL refuse `DROP DATABASE` without `FORCE` with SQLSTATE 55006, after a wait of about 5 s. A session is idle for at most 100 ms and ends after 3 s plus the run in progress, so both wait only for that. Once either has started, PostgreSQL lets no new session into the database.
  - Between two runs on one connection the engine resets the session's role, resets its settings to those of the [startup packet](architecture.md#postgresql-sessions) and releases its advisory locks, so no query sees what an earlier one left. A connection whose reset fails is closed.
  - A release sends Terminate and waits until the server closes the socket, which it does once the backend has exited, then frees the slot. On a server that doesn't answer it gives up after 2 s, and the ping it sends first can take up to 2 s more. A connection that broke during a run, or one released mid-statement, frees its slot while its backend may still count against the role's limit, so the role's connection limit must be at least `maxConnections` + 1.
  - Cost: at least one connection per batch, one per facts round, and one per run of a query that reads `pg_settings`. With `log_connections` and `log_disconnections` on, each connection writes log lines on the server.
  - At `max_connections`, a role without reserved slots can't connect, so runs and facts rounds fail until PostgreSQL accepts a connection again. With `reserved_connections` of at least `maxConnections` and the engine's role granted the privileges of `pg_use_reserved_connections`, the engine still connects. Superuser sessions take free slots of that reserve too.
  - A failed connect backs off for 1s, 2s, 4s and so on, up to one planning cycle, per database. A run refused by that backoff keeps the outcome of the connect error behind it, so `denied` stays `denied`.
- With `postgres.keepConnections` on, a lane keeps its connection between its runs, and the pool closes it when somebody else needs the database (`internal/pg/watch.go`).
  - A kept connection closes after 60 s without a run, or after the run in which it turns 10 min old. The other reasons above still close it. A changed password, or a setting changed with `ALTER ROLE` or `ALTER DATABASE`, therefore reaches a lane up to 10 min later.
  - One more connection, to `postgres.database`, is the watch. It counts towards `postgres.maxConnections`, so the queries and facts rounds share the others. It is open while any other connection is.
  - Every second the watch reads `pg_locks`. `DROP DATABASE`, `ALTER DATABASE` with `RENAME` or `SET TABLESPACE`, and `CREATE DATABASE` with the database as its template lock the database first, then wait about 5 s for its other sessions. When the watch sees such a lock, the pool closes the idle connections to that database, and a connection in use closes after its run. A lock on `postgres.database` counts as a failure of the watch, since the watch has to leave that database too.
  - So these statements wait at most about 1 s plus the run in progress. As without the setting, one fails when a run takes longer than PostgreSQL waits.
  - The watch also reads `rolsuper` of the session role. A superuser role counts as a failure too, so the next run opens a new connection, which refuses it ([Planning](#planning)).
  - The watch connects anew every 10 s, because only a new connection shows that a smart shutdown has started: PostgreSQL refuses it, and the watch fails. A smart shutdown therefore waits up to about 10 s plus the run in progress.
  - The watch fails when it can't connect, or when a read fails or takes longer than 2 s. The pool then closes every idle connection and the watch's own, and works as without the setting until the watch reads again. It tries again after 1 s, 2 s, 4 s and so on, up to one planning cycle. The engine logs the start of a failure and the recovery once each.
  - Cost: one session per lane stays open. A lane that finds no free slot takes the idle connection of another lane and opens a new one, so the setting saves less when `maxConnections` is below the number of databases plus 2: the watch and the facts round. Each database with slow queries needs one more.
- `limits.maxDatabases` caps how many databases one query expands to, and `exclude.databases` removes databases by name or glob.
- Groups set only an interval. A query's `target_databases` picks its databases.
- Each run's context deadline is the query timeout plus 2 s from when it has its connection, so PostgreSQL's `statement_timeout` fires first and the connection survives.
- `limits.maxRowsPerQuery` and `limits.maxSeriesPerQuery` cap each run. A run over either is discarded and counted as `capped`. A run over the row cap cancels its statement on the server. A run over the series cap reads to the end and keeps counting without keeping samples; its duplicate check remembers at most `maxSeriesPerQuery + 1` series IDs, so it can overcount a series that repeats. `pgotlp_query_capped_series` records the series counted when the run stopped (`executor/executor.go`).
- `limits.maxSeriesTotal` caps the whole snapshot. A run that would exceed it is discarded and counted the same way. `Extra` samples take only the room the snapshot leaves under the cap ([The `Extra` hook](#the-extra-hook)).
- A row with a label value longer than `limits.maxLabelValueLength` bytes is dropped and counted as `label_too_long`.
- An excluded metric's column becomes a discard, so the column-count check still holds. A query whose every metric is excluded never runs.
- Every goroutine that runs on outside data recovers a panic, logs it with its stack and keeps running: a query run (counted as an error), the control loop's events, the scheduler's runs and skips, the export ticks, the `Watch` call and the `Extra` call (`safe/safe.go`). A site that panics again with the same text logs nothing more until it returns normally once. The record keeps at most 1024 sites and starts over when full, so a repeat can log once more. A query run that panics fails with the error `panic in query <query> on <database>`; the panic's value appears only in the line that carries the stack.
- A repeated error is logged once when a failure starts and once when it recovers: query failures by query, database and outcome, facts rounds, the configuration watch and the export loops. The export loop also logs again when the kind of failure changes: another `error.type`, a failed collection or a rejection (`engine/errlog.go`, `export/loop.go`).

## Snapshot

- For each query and database, the snapshot holds the last successful result as ready-to-export points, plus the time it was observed.
- A successful run replaces its entry atomically.
- A failed run stops the export of its series. The entry keeps its counters' start times and its share of `maxSeriesTotal` until the next success or a plan change that drops it. A run that gets no pool slot in time, or that finds a superuser role, fails the entry the same way. A run caught in a pool swap leaves the entry as it was. A skipped run is only counted, because the run that made it late has just stored fresh data.
- A result expires three intervals of its query, one run deadline and 10 s after its run ended, 112 s with the default interval and query timeout. So a query that takes longer than its interval has no gap between its runs, and one whose interval changes has none before its first run, which comes [within 10 s](#scheduling). From then on it is treated like the result of a failed run, so a query that waits too long leaves a gap instead of an old value that looks current. The next successful run exports the series again, with the same counter start times.
- If one result holds two rows with the same label set, the first row is kept, and the rest are dropped and counted as `duplicate`.
- Two entries can hold the same series, for example a query that targets several databases and returns no database label. At export the entry first by query key, then by database, keeps the series, and every other copy counts as `duplicate` on each export. `pgotlp_series` and the `maxSeriesTotal` cap count every copy.
- Across queries, a metric name keeps the kind of its first series; series of another kind are dropped and counted as `duplicate`. An `Extra` sample wins over a snapshot series of the same name and labels, and over snapshot series of its name and another kind; those snapshot series count as `duplicate` (`internal/producer/producer.go`).

## Export

- One OTel MeterProvider with a `ManualReader`, fed by a Producer that reads the snapshot, and the engine's own export loop at `exporter.interval`. A `PeriodicReader` can't offset its first tick, and its batching gives every batch a full timeout. Producer data bypasses the SDK's temporality and aggregation selectors.
- The loop exports one tick at a time and counts the ticks it skips. A tick is split into requests of at most `exporter.maxPointsPerRequest` points, and one deadline of 0.9 × `exporter.interval` covers every request and retry of that tick. A request the SDK refuses as too large is halved and sent again as two requests, under the same deadline (`export/loop.go`, `export/classify.go`).
- The tick starts at a random offset, so engines that start together don't export in step.
- Every export sends the latest snapshot, stamped with the export time. Query intervals set when the SQL runs and when a result [expires](#snapshot).
- Counter StartTime follows the OTel reset rule: the first point of a series has StartTime equal to its time, and when a value drops, a new sequence starts at the previous observation time. The snapshot tracks this per series.
- Histograms: cumulative bucket counts become per-bucket counts, and a cumulative count below the previous one gives a bucket of 0; an explicit `+Inf` bound is dropped; the overflow bucket is the count minus the last cumulative count, clamped at 0.
- Units stay empty, and descriptions come from the queries file.
- OTLP exporter (`export/exporter.go`):
  - `http/protobuf` by default, as the OTLP spec says, or gRPC. Over gRPC the connection reconnects with grpc-go's backoff capped at half the export interval, so a collector that comes back is used within one interval;
  - TLS with server name, minimum version, the system CA pool plus an optional CA, optional mTLS and optional headers. The exporter reads its TLS and headers files once when it is built;
  - its own HTTP client, which follows no redirect, so headers never reach another host, and a redirect is an export error;
  - gzip by default, or none;
  - a per-attempt timeout of `exporter.timeout`;
  - retries with backoff for transient errors, bounded to finish within `exporter.interval`;
  - partial-success responses counted as rejected points and never retried; the SDK's error type is internal, so the exporter recognises its text;
  - requests capped at 16 MiB over HTTP and 4 MiB over gRPC.
- Resource: what `Options.Resource` returned at the last reload. The loop sets it on each collection itself.
- Instrumentation scope: `github.com/gabrosys/pgotlp`, with the module version from the build information, or `(devel)` (`internal/version/version.go`).

A series that disappears can't be marked stale, because the Go SDK has no flags field, so backends see it age out.

## The state file

With `Options.StateFile` set, the engine saves how far the events and the server log were sent, and a later `engine.Run` with the same file goes on from there. It covers the time between the two, whether the process stopped, was killed or panicked. Without it the event windows and the log positions live in memory only.

| Saved | Content |
|---|---|
| Per event query and database | The definition's fingerprint, the window state and the overlap hashes with their event times ([events.md](events.md#after-a-restart)) |
| Per tracked server log file | The position, the name and a hash of the start of the file ([logs.md](logs.md#after-a-restart)) |
| Once | A format version, the random key of the row hashes, and `logs.directory` and `logs.files` |

The file holds no row, no log entry and no setting besides these two. Its mode is `0600`.

- The state covers only records that left the queue: the collector accepted them, or an export dropped them. Records still in the queue count as not sent, so the next process reads them again from the database or the log files.
- A save follows each tick of the events and the logs export loop, and the last export at shutdown. It is skipped when nothing changed.
- A save writes a temporary file, `StateFile` with `.tmp` appended, syncs it and renames it over `StateFile`, so a kill or a crash of the machine leaves the old state or the new one. The host gives the process a directory it can write to.
- Saves run on a goroutine of their own, one at a time, so a slow disk delays no query and no export. At shutdown the engine waits at most 2 s for the last one.
- A failed save is logged once until one succeeds, and counted in `pgotlp_state_save_errors_total`. The engine goes on, and the next tick saves again.
- At start the engine reads the file once and waits at most 2 s for it. A missing file is a first start. A file that can't be read in that time, is larger than 64 MiB, doesn't parse or has another format version is logged as a warning. The engine then begins as without a state, and the next save replaces the file.
- One file belongs to one engine and one server. Two engines that share a file overwrite each other's state, and nothing detects it.

Cost: a record that the collector accepted after the last save is sent again after a kill, at most the records of one tick. With the 50000 hashes of the default `maxOverlapHashes` a save writes about 1 MiB.

Metrics have no saved state: a counter's start time begins anew, as OTLP expects after a restart.

## The `Extra` hook

`Options.Extra func(engine.Round) []queries.Sample` adds samples the caller computes from the newest facts round to each export (`engine/engine.go`, `internal/producer/producer.go`):

- The producer calls it once per collection, on a goroutine of its own, while a valid configuration is in force, and waits for it for half the time left before the tick's deadline of 0.9 × `exporter.interval`, so the export keeps the other half. It gets the newest `Round` ([architecture.md](architecture.md#engineoptions)): `RoundNone` before the first round ends, `RoundFailed` with `Err` after a failed round or during a superuser refusal, and `RoundOK` with the facts otherwise. `Rounds` and `Failures` count every round since `Run` started, and `Duration` is the round's own.
- Its samples go through the same producer as the query samples, with the same resource and scope and in the same batch. Of two returned samples with the same name and labels, the first is kept.
- A counter or histogram sample exports its `Start` as its start time; a zero `Start` exports none. A gauge exports no start time. Query samples take their start times from the snapshot ([Export](#export)), which ignores `Start`.
- Its samples count against `limits.maxSeriesTotal`: they take the room the snapshot leaves under the cap. The rest are dropped and counted in `pgotlp_query_dropped_series_total{query="extra",reason="series_total"}`; plan changes keep that count. `pgotlp_series` does not count them.
- A panic in `Extra` is recovered and logged once per site. That collection exports no `Extra` samples, and the engine keeps running.
- A call still running when the wait ends exports no samples, and no other call starts until it returns, so the collections in between export no `Extra` samples either. The first of those collections logs `extra samples skipped`, and the next call that returns in time logs `extra samples in time again`. A call still running when `Run` returns is left to finish.

## Self-metrics

The prefix is `pgotlp_`, and every attribute value comes from configuration, so the series count is bounded:

| Metric | Attributes | Meaning |
|---|---|---|
| `pgotlp_query_runs_total` | query, database, outcome | Runs by outcome: `ok`, `error`, `timeout`, `skipped`, `capped`, and `denied` for SQLSTATE 42501. `skipped` counts a run skipped because the previous one was still going, a run with no pool slot in time, a run caught in a pool swap, and a run that found a superuser role |
| `pgotlp_query_last_duration_seconds` | query, database | Duration of the last run |
| `pgotlp_query_last_success_timestamp_seconds` | query, database | Time of the last run with outcome `ok` |
| `pgotlp_query_interval_seconds` | query | Effective interval |
| `pgotlp_query_capped_series` | query, database | Series a capped run had counted when it stopped |
| `pgotlp_query_dropped_series_total` | query, database, reason | Series dropped: `conversion`, `label`, `label_too_long`, `duplicate`, and `series_total` for `Extra` samples, under query `extra` |
| `pgotlp_series` | | Series held in the snapshot; `Extra` samples are not counted |
| `pgotlp_config_loads_total` | source, outcome | Loads by source: `ok`, `error`, `denied`. The series of a source stop when it leaves the configuration |
| `pgotlp_config_duplicate_queries_total` | source | Duplicate query keys found while loading a source |
| `pgotlp_config_info` | generation, hash | Always 1; the active configuration generation |
| `pgotlp_check` | check | 1 if a live check holds: `pg_monitor`, `read_only`, `track_io_timing`, `track_wal_io_timing`, `track_functions`, `superuser`. From the last facts round that reached PostgreSQL; a failed round leaves them as they were. `read_only` reads `transaction_read_only` inside the engine's read-only transaction. A check whose setting the server lacks is omitted, and no check can fail a facts round |
| `pgotlp_exports_total` | outcome | Export requests: `ok`, `error`, `skipped` |
| `pgotlp_last_export_success_timestamp_seconds` | | Heartbeat: the last request with at least one accepted point. A push pipeline has no scrape `up`, so alerting uses this |
| `otel.sdk.exporter.metric_data_point.exported` | `error.type` when failed, component and server attributes | Points accepted or rejected |
| `otel.sdk.exporter.operation.duration` | `error.type` when failed, `http.response.status_code`, component and server attributes | Duration of a request after its last retry |
| `pgotlp_state_save_errors_total` | | Failed saves of the [state file](#the-state-file) |
| `go.*` | | Go runtime metrics of `go.opentelemetry.io/contrib/instrumentation/runtime` |

The event self-metrics are in [events.md](events.md#self-metrics).

`docs/self-metrics.md` is generated from `selfmetrics/catalogue.yaml` with names, instruments, units and attributes. Registration fails at start for a counter or gauge that has no reader, so no metric callback fails at run time and one metric can't drop the others (`selfmetrics/register.go`). A query and database pair stops reporting when it leaves the plan. The `otel.sdk.exporter.*` series of an endpoint no longer configured are dropped at the next export. The last-success time moves only on outcome `ok`. Each instrument allows 10000 series.
