# Events

An event query reads the rows that appeared in a time window since its previous run and sends each row as an OpenTelemetry event: an OTLP log record with an event name. It runs through the same connection pool and the same exporter connection settings as the metric queries.

## Defining event queries

`events.sources` lists event queries files, at most 16. Each maps a query key to a definition, at most 128 per file. Keys match `^[a-zA-Z_][a-zA-Z0-9_]{0,62}$`. When a key appears in two files, the later file wins, with the warning and the duplicate-key count of [configuration.md](configuration.md#sources). Event keys and metric keys are separate namespaces.

| Field | Required | Behaviour |
|---|---|---|
| `query` | yes | SQL that uses `$1` as the window's lower bound and `$2` as its upper bound, both `timestamptz`. It runs in the engine's read-only transaction, with its limits ([architecture.md](architecture.md#postgresql-sessions)) |
| `timestampColumn` | yes | The result column that holds each row's event time. It must be `timestamptz` |
| `interval` | yes | How often the query runs. At least 1 s |
| `tolerance` | yes | How far back each run re-reads before the previous run's upper bound. From 0 to 1 h |
| `instances` | no | `primary` (the default) or `all` |
| `predicate_query`, `runonserver`, `target_databases` | no | As for a metric query ([engine.md](engine.md#field-semantics)) |
| `name` | no | Replaces the query key as the event name |

Unknown keys are ignored. The parser rejects a file with a missing required field, an empty `query` or `timestampColumn`, a key that doesn't match, or a duration out of range, and reports all violations together (`sources/events.go`). Nothing checks that the SQL uses both parameters; a query that doesn't fails each run, because the engine always binds two arguments.

`instances` defaults to `primary`, so the query runs only while the server is not in recovery: a query on a replicated table returns the same rows on every server, and each would send every event. `all` suits per-server views such as `pg_stat_activity`. Metric queries default the other way: `primary` is false unless set.

## The window

Each run of a query on a database reads the half-open window `[lower, upper)` (`events/window.go`):

| Bound | Value |
|---|---|
| `upper` | The server's `now()` in the run's transaction |
| `lower`, after a successful run | That run's `upper` minus `tolerance` |
| `lower`, on the first run | `upper` minus `interval` minus `tolerance` |

A first run is the first run of the query on that database after the engine starts, after its definition changes, or after the plan drops and adds it again, for example when a promotion moves a primary-only query. The window state lives in memory only. Cost: rows written while no engine runs the query are lost when the gap is longer than `interval` + `tolerance`.

A failed, timed-out, skipped or refused run leaves `lower` where it was, so the next run covers the missed window too. A plan rebuild that keeps the query's definition keeps its window state, as it keeps the snapshot entry of an unchanged metric query ([configuration.md](configuration.md#hot-reload)).

The tolerance exists because a row can become visible after a run has read its window: a row stamped with its transaction's start time and committed later, clock skew between the writer and this server, and replication lag on a standby all do that. The right value is the longest of those delays for the table, so the field has no default.

## Duplicates

Consecutive windows overlap by `tolerance`, so a row in the overlap is read twice. For each query and database the engine keeps the hashes of the rows it read whose event time falls in `[upper − tolerance, upper)` of the last successful run, and skips a row whose hash it holds. A row's hash covers every column name and value, so two rows with the same values in every column count as one event.

The set holds at most `maxRowsPerRun` hashes, because it holds only rows of one run. All sets together hold at most `maxOverlapHashes`. A run that would pass it keeps no hashes for its overlap, so the next run can send those rows again, and counts them in `pgotlp_event_overlap_unkept_total`. A hash is 64 bits from Go's `hash/maphash`, seeded per process, so a run of 10000 rows against a full set of 10000 hashes drops a distinct row as a duplicate with a chance of about 5 in 10^12 (10^8 pairs over 2^64). The sets are lost with the window state, so a first run can send again the rows the previous process sent in its last overlap.

## Bounds

| Limit | Default | Range | Effect |
|---|---|---|---|
| `maxRowsPerRun` | 10000 | 1 to 100000 | A run that reads more rows cancels its statement, sends the rows read so far, and counts the run as `capped` |
| `maxBytesPerRun` | 1 MiB | 64 KiB to 16 MiB | The same, on the sum of the record sizes |
| `maxRecordBytes` | 64 KiB | 1 KiB to `maxBytesPerRun` | A record with a larger body size, or a record larger than `maxBytesPerRun`, is dropped and counted as `too_large` |
| `maxQueuedBytes` | 4 MiB | 64 KiB to 64 MiB | A run whose records don't fit in the queue is dropped whole and counted as `queue_full` |
| `maxOverlapHashes` | 50000 | 0 to 1000000 | The hashes all overlap sets hold together ([Duplicates](#duplicates)) |

A record's body size is the length of its body's JSON encoding. A record's size is its body size, plus a fixed cost per record and per value (each map entry and list element, nested ones included), plus the bytes Go's allocator adds when it rounds up each text and bytes value and each nested map key (`events/size.go`). The size covers the memory the record holds; `maxBytesPerRun`, `maxQueuedBytes` and `pgotlp_event_queue_bytes` count it. `maxQueuedBytes` and `pgotlp_event_queue_bytes` also count the queue's unused slots.

A capped run still advances `lower` to its `upper`. Cost: a window over a cap, for example after a long outage, loses its rows past the cap, in the order the query returned them. A capped run that kept `lower` would read the same window, and hit the same cap, on every run.

A run buffers its records and puts them in the queue only once it has ended without error: its statement read every row and its transaction committed, or the run was capped, which cancels its statement and aborts its transaction. A run that fails halfway sends nothing and leaves its window for the next run. Events hold at most `maxQueuedBytes`, plus twice `maxBytesPerRun` for each run in flight (its records and, while it queues them, their copies), plus the `maxOverlapHashes` hashes. At most `postgres.maxConnections` runs are in flight.

A row is dropped and counted when it can't become a record:

| Reason | When |
|---|---|
| `outside_window` | Its event time is NULL or outside `[lower, upper)` |
| `conversion` | A value can't be converted, or a text value isn't valid UTF-8 |
| `duplicate` | Its hash is in the overlap set |
| `too_large` | Its body size is larger than `maxRecordBytes`, or its size is larger than `maxBytesPerRun` |

A result with two columns of the same name fails the run with outcome `error`, because a body can hold each key once.

## The record

| Record field | Value |
|---|---|
| Event name | The query's `name`, else its key |
| Timestamp | The value of `timestampColumn` |
| Observed timestamp | The time the run started |
| Severity | Unset |
| Body | A map with one entry per result column, keyed by the column name, the `timestampColumn` included |
| Attributes | `db.namespace`: the database the run read |
| Resource and scope | Those of the metrics, plus the attributes of `OTEL_RESOURCE_ATTRIBUTES` and `OTEL_SERVICE_NAME` that the resource does not set, when the process sets those variables ([architecture.md](architecture.md#exporter-environment)) |

The body keeps each value's type (`events/convert.go`):

| PostgreSQL value | Body value |
|---|---|
| NULL | Empty value |
| `bool` | Boolean |
| `int2`, `int4`, `int8`, `oid` | Integer |
| `float4`, `float8` | Double |
| `numeric` | String, so no digit is lost |
| `text`, `varchar`, `name`, `char`, `uuid`, `inet`, `cidr`, `interval` and every other type | String, in PostgreSQL's text form |
| `timestamptz` | String, RFC 3339 in UTC |
| `timestamp`, `date` | String, in PostgreSQL's text form, because neither has an offset |
| `json`, `jsonb` | Map, list or scalar, as parsed. A number that is an integer and fits 64 bits is an integer, any other number a double |
| `bytea` | Bytes |
| One-dimensional arrays | List of the element values. Arrays of more dimensions are strings, in PostgreSQL's text form |

## Export

- An export loop sends the queue every `events.exportInterval`. The tick has a random start offset, as the metrics loop has (`export/eventloop.go`).
- A request carries at most `events.maxRecordsPerRequest` records and stays under the request size caps of [engine.md](engine.md#export).
- The events exporter uses `events.endpoint` as is, and the metrics exporter's protocol, TLS, headers and compression. Its per-attempt timeout is `exporter.timeout` when the settings file sets it, else the lower of 10 s and half of `events.exportInterval`; it must be at most half of `events.exportInterval`.
- `Settings` built in Go can set `Events.Protocol`, `Events.Compression`, `Events.HeadersFile` and `Events.Timeout`. An empty or zero field takes the value above (`Settings.EventsExporter`). Retries follow the metrics exporter's rules within one `exportInterval`.
- Records leave the queue only once the collector has accepted them. A transient failure leaves them at the head of the queue for the next tick. A permanent error drops the request's records and counts them. Rejected records of a partial success are counted and never retried.
- At shutdown the loop makes one last export, bounded by the per-attempt timeout. Records still queued after it are lost.
- A record can reach the collector twice: when a first run re-reads the previous process's overlap, and when a retry resends a request the collector had accepted before its response was lost.

## Configuration

The `events` block of the settings:

| Key | Default | Rule |
|---|---|---|
| `events.sources` | empty | Event queries files, at most 16, in load order |
| `events.endpoint` | none | Required. The full logs URL, under the rules of `exporter.endpoint`; it must be `https://` when TLS is set |
| `events.exportInterval` | 10s | At least 1s |
| `events.maxRecordsPerRequest` | 1000 | 1 to 10000 |
| `events.limits.*` | see [Bounds](#bounds) | See [Bounds](#bounds) |

Event queries files load, reload and report their outcomes like queries files: the outcomes `ok`, `missing`, `invalid` and `denied`, and the last good version kept ([configuration.md](configuration.md#sources)).

## Self-metrics

| Metric | Attributes | Meaning |
|---|---|---|
| `pgotlp_event_runs_total` | query, database, outcome | Runs, with the outcomes of metric query runs |
| `pgotlp_event_last_success_timestamp_seconds` | query, database | Time of the last successful run |
| `pgotlp_event_records_total` | query, database | Records put in the queue |
| `pgotlp_event_records_dropped_total` | query, database, reason | Rows and records dropped: the row reasons above, `queue_full`, and `export` for records an export dropped. A capped run shows as outcome `capped` of the runs, because its statement is cancelled before the rows past the cap are counted |
| `pgotlp_event_queue_bytes` | | Bytes in the queue |
| `pgotlp_event_overlap_unkept_total` | query, database | Overlap rows whose hash wasn't kept because the sets were full |
| `otel.sdk.exporter.log.exported` | `error.type` when failed, component and server attributes | Records the collector accepted or rejected |
| `pgotlp_last_event_export_success_timestamp_seconds` | | Heartbeat: the last export with at least one accepted record |

Every attribute value comes from configuration, so the series count is bounded. The series of a query stop when it leaves the plan.
