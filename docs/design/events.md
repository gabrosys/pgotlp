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
| `upper` | The server's `now()` in the run's transaction, or an earlier time after a window that was too long for one run ([Rows left behind](#rows-left-behind)) |
| `lower`, after a run that finished its window | That run's `upper` minus `tolerance` |
| `lower`, on the first run | `upper` minus `interval` minus `tolerance` |

A first run is the first run of the query on that database after the engine starts, after its definition changes, or after the plan drops and adds it again, for example when a promotion moves a primary-only query. The window state lives in memory only, unless the engine has a state file ([After a restart](#after-a-restart)). Without one, rows written while no engine runs the query are lost when the gap is longer than `interval` + `tolerance`.

A run that sends nothing leaves `lower` where it was, so the next run covers the missed window too. That holds for a failed, timed-out, skipped or refused run, and for one whose records don't fit in the queue. One that hits a cap moves `lower` only as far as it sent every row ([Rows left behind](#rows-left-behind)). A plan rebuild that keeps the query's definition keeps its window state, as it keeps the snapshot entry of an unchanged metric query ([configuration.md](configuration.md#hot-reload)).

The tolerance exists because a row can become visible after a run has read its window: a row stamped with its transaction's start time and committed later, clock skew between the writer and this server, and replication lag on a standby all do that. The right value is the longest of those delays for the table, so the field has no default.

## After a restart

With a [state file](engine.md#the-state-file) the first run of a query on a database takes the saved window state instead of a first window, when the definition's fingerprint is the same:

- `lower` is the saved one, however long ago that is. A long gap is read like a backlog, the oldest rows first and over several runs ([Rows left behind](#rows-left-behind)). Rows deleted in the meantime are lost.
- The saved `lower` is never later than the event time of the oldest row that was still in the queue, so those rows are read again.
- The saved hashes leave out the rows still in the queue, so the rows sent before are skipped and the others are not.
- The state of a query that is not in the first plan is dropped, for example a primary-only query on a server that is a standby by then. Until there is a plan, the saves keep it.

Besides overlap rows without a hash ([Duplicates](#duplicates)), a restart sends a row twice in two cases:

- The collector accepted it after the last save.
- An outage of the collector kept an older row in the queue for longer than `tolerance`, so the saved `lower` goes back further than the hashes do.

## Rows left behind

The rows a run leaves behind are still in the database, so later runs send them (`events/window.go`):

- A run reads its whole window and keeps the oldest rows by event time, up to `maxRowsPerRun` and `maxBytesPerRun`. So every row older than the oldest one it leaves behind is sent, whatever the order of the query. The rows an earlier run sent don't count.
- After such a run `lower` is the event time of the oldest row left behind minus `tolerance`, and never earlier than before. The next run reads at most twice the time this run got ahead, and at least one `interval`, so it doesn't read a long backlog again and again.
- A run whose records don't fit in the queue sends nothing. During an outage of the collector the queue fills up, and the rows after that wait in the database.
- A run that timed out sends nothing either, and the next run reads half the time since the last finished window, but at least one `interval`.
- A run that finishes a shorter window doubles that time for the next one, until `upper` is `now()` again.

A run that leaves rows behind counts as `capped`: it hit a cap, its records didn't fit in the queue, or its `upper` was earlier than `now()`. `pgotlp_event_last_success_timestamp_seconds` therefore stands still until the query has caught up.

Cost: after a burst or an outage the events arrive late, and the query reads a longer window until it has caught up. A table that gets more rows in an `interval` than one run sends, or more in an `events.exportInterval` than the queue holds, falls further behind for as long as that lasts. A higher limit or a shorter interval makes up for it.

A run gives rows up in two cases:

- One instant of event time holds more rows than the hashes have room for. The run that fills the room moves `lower` just past that instant, and the rest of its rows are lost.
- A run reads `maxRowsPerRun` rows outside its window, because the SQL ignores `$1` or `$2`. It cancels its statement, sends what it kept and counts as `capped`, and its window is finished.

## Duplicates

Consecutive windows overlap by `tolerance`, so a row in the overlap is read twice. For each query and database the engine keeps the hashes of the rows it read whose event time isn't before the next `lower`, and skips a row whose hash it holds. A row's hash covers every column name and value, so two rows with the same values in every column count as one event.

All sets together hold at most `maxOverlapHashes`. A run that finishes its window and would pass it keeps the hashes that fit. The next run can send the other rows again, and `pgotlp_event_overlap_unkept_total` counts them. A run that leaves rows behind first gives up the hashes of rows newer than the oldest one it left, which count the same way. If the others still don't fit, it keeps the newest and moves `lower` up to them, so a row committed later and older than that is lost. A query that is catching up takes room from the others. A hash is the first 64 bits of a SHA-256 over a random key and the row, so nobody who can write to the table can build a row that hides another one, and the key can be saved with the hashes. A run of 10000 rows against a full set of 10000 hashes drops a distinct row as a duplicate with a chance of about 5 in 10^12 (10^8 pairs over 2^64). Without a state file the sets are lost with the window state, so a first run can send again the rows the previous process sent in its last overlap.

## Bounds

| Limit | Default | Range | Effect |
|---|---|---|---|
| `maxRowsPerRun` | 10000 | 1 to 100000 | The rows a run keeps, the dropped ones included: the oldest ones. A run that leaves others behind counts as `capped` ([Rows left behind](#rows-left-behind)) |
| `maxBytesPerRun` | 4 MiB | 64 KiB to 16 MiB | The same, on the sum of the record sizes. A `maxQueuedBytes` below it counts instead, so the records of one run always fit in an empty queue |
| `maxRecordBytes` | 64 KiB | 1 KiB to `maxBytesPerRun` | A record with a larger body size, or a record larger than one run may hold, is dropped and counted as `too_large` |
| `maxQueuedBytes` | 16 MiB | 64 KiB to 64 MiB | A run whose records don't fit in the queue queues none of them and leaves its window for the next run |
| `maxOverlapHashes` | 50000 | 0 to 1000000 | The hashes all overlap sets hold together ([Duplicates](#duplicates)) |

A record's body size is the length of its body's JSON encoding. A record's size is its body size, plus a fixed cost per record and per value (each map entry and list element, nested ones included), plus the bytes Go's allocator adds when it rounds up each text and bytes value and each nested map key (`events/size.go`). The size covers the memory the record holds; `maxBytesPerRun`, `maxQueuedBytes` and `pgotlp_event_queue_bytes` count it. `maxQueuedBytes` and `pgotlp_event_queue_bytes` also count the queue's unused slots.

A run buffers its records and puts them in the queue only once it has ended without error: its statement read every row and its transaction committed, or it read too many rows outside its window, which cancels its statement and aborts its transaction. A run that fails halfway sends nothing and leaves its window for the next run. Events hold at most `maxQueuedBytes`, plus twice `maxBytesPerRun` for each run in flight (its records and, while it queues them, their copies), plus the `maxOverlapHashes` hashes. At most `postgres.maxConnections` runs are in flight.

A row is dropped and counted when it can't become a record:

| Reason | When |
|---|---|
| `outside_window` | Its event time is NULL or outside `[lower, upper)` |
| `conversion` | A value can't be converted, or a text value isn't valid UTF-8 |
| `duplicate` | Its hash is in the overlap set |
| `too_large` | Its body size is larger than `maxRecordBytes`, or its size is larger than `maxBytesPerRun` or `maxQueuedBytes` |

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
- At shutdown the loop makes one last export, bounded by the per-attempt timeout. Records still queued after it are lost, unless the engine has a state file: the next process then reads them again.
- A record can reach the collector twice: when a run after a restart reads rows again that the previous process had sent, and when a retry resends a request the collector had accepted before its response was lost.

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
| `pgotlp_event_runs_total` | query, database, outcome | Runs, with the outcomes of metric query runs. `capped` counts a run that left rows for the next one ([Rows left behind](#rows-left-behind)) |
| `pgotlp_event_last_success_timestamp_seconds` | query, database | Time of the last run that read everything up to `now()` |
| `pgotlp_event_records_total` | query, database | Records put in the queue |
| `pgotlp_event_records_dropped_total` | query, database, reason | Rows and records dropped: the row reasons above, and `export` for records an export dropped. A run that sends nothing because its records or its hashes don't fit counts no row |
| `pgotlp_event_queue_bytes` | | Bytes in the queue |
| `pgotlp_event_overlap_unkept_total` | query, database | Overlap rows whose hash wasn't kept because the sets were full |
| `otel.sdk.exporter.log.exported` | `error.type` when failed, component and server attributes | Records the collector accepted or rejected |
| `pgotlp_last_event_export_success_timestamp_seconds` | | Heartbeat: the last export with at least one accepted record |

Every attribute value comes from configuration, so the series count is bounded. The series of a query stop when it leaves the plan.
