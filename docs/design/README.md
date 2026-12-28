# Design

pgotlp is a Go library that runs SQL queries against one PostgreSQL server and sends the results to an OpenTelemetry Collector over OTLP: query columns as metrics, rows read from a time window as events, and the server's own JSON log as log records.

Files:

- [README.md](README.md): what the library is, targets, goals, non-goals, hard rules and names.
- [architecture.md](architecture.md): the packages, the data flow, the `engine.Config` seam, `engine.Options` and the PostgreSQL sessions.
- [configuration.md](configuration.md): the settings, the queries files, loading, validation and hot reload.
- [engine.md](engine.md): field semantics, planning, scheduling, execution, snapshot, export, the state file, the `Extra` hook and the self-metrics.
- [events.md](events.md): event queries: the window, duplicates, bounds, the record and its export.
- [logs.md](logs.md): the server log: reading, selection rules, secrets, the record, bounds and export.
- [performance.md](performance.md): what bounds memory, connections and series.
- [testing.md](testing.md): unit and integration tests, CI and releases.

File references such as `internal/pg/pool.go` point into this repository. References into a dependency name the version they were read at.

## What the library is

The caller gives the engine a source of settings (`engine.Config`), a logger and an OpenTelemetry resource, and calls `engine.Run`. The caller can also pass queries of its own, and a hook that adds samples computed from the server facts. The engine reads the settings and the queries files they name. It plans the queries from facts it reads from the server, runs them on a schedule in read-only transactions, and keeps the latest result of each in a snapshot. On its own cadence it exports the snapshot as OTLP metrics. Event queries go through the same pool, and the engine sends their rows as OTLP log records with an event name. With a `logs` block, the engine also reads the server's JSON log files from a directory and sends the entries its rules select as OTLP log records.

What uses the library is not its concern: it reads no environment variable for identity, names no deployment platform and adds no resource attribute of its own.

## Targets

- PostgreSQL 18 and 19. The integration tests run on the official `postgres` images 18.7 and 19.0, pinned by digest (`Makefile`).
- Go 1.27.5 (`go.mod`).
- The OpenTelemetry Go SDK v1.48.0.
- OTLP over `http/protobuf` and gRPC, with or without TLS.

## Goals

1. Read the custom-queries YAML format by its keys and semantics ([engine.md](engine.md#field-semantics)), so an existing queries file loads with the same meaning.
2. A collection interval per query and per group of queries, and an export cadence of its own.
3. A timeout on every statement, connection and export.
4. Hot reload of settings and queries files, with no restart of the host process.
5. Event queries: each run reads the rows of a time window since the previous run and sends each row as an OTLP event, with bounded memory ([events.md](events.md)).
6. A configuration source that any store can implement, a file or anything else ([architecture.md](architecture.md#the-engineconfig-seam)).
7. The server log: entries of the `jsonlog` files that the `logs` rules select, sent as OTLP log records, with bounded memory and no connection to the server ([logs.md](logs.md)).
8. With a state file, event queries and the server log go on after a restart or a kill of the host process where the collector had accepted their records ([engine.md](engine.md#the-state-file)).

## Non-goals

- Server log formats other than `jsonlog`, and log sources other than files in a directory: `stderr`, `csvlog`, syslog, the event log and pipes.
- Traces.
- Prometheus compatibility as a requirement. Metric names come from the queries files and the `metricPrefix` setting; how a Prometheus backend translates them is up to that backend.
- Tracking executed queries. Metrics are per server and per database. No deny-list stops query text from becoming a label, beyond the cardinality caps, and an event query sends whatever its SQL selects.
- Identity of the monitored instance. The caller passes the resource; the library sets only the instrumentation scope.
- Alert rules. The export heartbeat self-metric is there for a backend's alerts.

## Hard rules

These count as failures even if everything else works:

- A fault in the library, such as a failing query, a panic or an unreachable collector, blocks or crashes the host process. Panics are recovered and reported, and every call into PostgreSQL and the exporter has a timeout.
- The library connects with credentials other than those the caller gives it, runs a query outside a read-only transaction, runs queries as a superuser role, or logs a secret value.
- A queries file loads with a meaning other than its established one, or a file that loaded before fails to load.
- Memory, the number of series, the event queue or the log queue grows without bound. Every cap, timeout, bounded retry and panic recovery stays.

## Names

| Name | Value |
|---|---|
| Go module path | `github.com/gabrosys/pgotlp` |
| Instrumentation scope of metrics, events and server log records | `github.com/gabrosys/pgotlp`, with the module version from the build information, or `(devel)` |
| Self-metric prefix | `pgotlp_` |
| `application_name` of every session | `pgotlp` |
| Query metric name | `metricPrefix` + query key or `name` + `_` + column or `name`; `metricPrefix` defaults to empty |
