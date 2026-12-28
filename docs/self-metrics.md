# Self-metrics

## Engine

Metrics the engine reports about itself. The engine also exports the Go runtime metrics of `go.opentelemetry.io/contrib/instrumentation/runtime` (`go.memory.*`, `go.goroutine.count`, `go.processor.limit`, `go.config.gogc`), which this table does not list. Its sessions show in `pg_stat_activity` with `application_name` `pgotlp`.

| Name | Instrument | Unit | Attributes | Description |
|---|---|---|---|---|
| `pgotlp_query_runs_total` | counter | `{run}` | `query`, `database`, `outcome` | Query runs by outcome (ok, error, timeout, skipped, capped, denied). |
| `pgotlp_query_last_duration_seconds` | gauge | `s` | `query`, `database` | Duration of the last run of a query. |
| `pgotlp_query_last_success_timestamp_seconds` | gauge | `s` | `query`, `database` | Unix time of the last run of a query with outcome ok, zero rows included. |
| `pgotlp_query_interval_seconds` | gauge | `s` | `query` | Effective run interval of a query. |
| `pgotlp_query_capped_series` | gauge | `{series}` | `query`, `database` | Series a capped run had counted when it stopped. |
| `pgotlp_query_dropped_series_total` | counter | `{series}` | `query`, `database`, `reason` | Series dropped from a query, by reason (conversion, label, label_too_long, duplicate, series_total). Samples of the Extra hook count under query "extra". |
| `pgotlp_series` | gauge | `{series}` |  | Series currently held in the snapshot for export. Samples of the Extra hook are not counted, though they count against limits.maxSeriesTotal. |
| `pgotlp_config_loads_total` | counter | `{load}` | `source`, `outcome` | Configuration loads by source and outcome (ok, error, denied). |
| `pgotlp_config_duplicate_queries_total` | counter | `{query}` | `source` | Duplicate query keys found while loading a source. |
| `pgotlp_config_info` | gauge |  | `generation`, `hash` | Always 1; the active configuration generation and hash are attributes. |
| `pgotlp_check` | gauge |  | `check` | 1 if a live check holds, 0 otherwise, from the last facts round that reached PostgreSQL (pg_monitor, read_only, track_io_timing, track_wal_io_timing, track_functions, superuser). read_only checks the engine's transactions, so it is 1 while they run read-only (transaction_read_only=on). superuser is 1 while the session role is a superuser; the engine then runs no query. |
| `pgotlp_event_runs_total` | counter | `{run}` | `query`, `database`, `outcome` | Event query runs by outcome (ok, error, timeout, skipped, capped, denied). |
| `pgotlp_event_last_success_timestamp_seconds` | gauge | `s` | `query`, `database` | Unix time of the last run of an event query with outcome ok. |
| `pgotlp_event_records_total` | counter | `{record}` | `query`, `database` | Event records put in the queue. |
| `pgotlp_event_records_dropped_total` | counter | `{record}` | `query`, `database`, `reason` | Event rows and records dropped, by reason (outside_window, conversion, duplicate, too_large, export). |
| `pgotlp_event_queue_bytes` | gauge | `By` |  | Event records waiting for export, as the sum of their sizes (each body's JSON length plus the memory the record holds beyond it) and of the queue's unused slots. |
| `pgotlp_event_overlap_unkept_total` | counter | `{row}` | `query`, `database` | Overlap rows of an event query whose hashes were not kept because the overlap sets were full. |
| `otel.sdk.exporter.log.exported` | counter | `{log_record}` | `error.type`, `otel.component.type`, `otel.component.name`, `server.address`, `server.port` | Event and server log records an export request sent; rejected records count as failed with error.type=rejected. error.type is set only on failure. otel.component.name ends in /0 for the events exporter and /1 for the logs exporter. |
| `pgotlp_last_event_export_success_timestamp_seconds` | gauge | `s` |  | Unix time of the last events export request with at least one record the backend accepted. |
| `pgotlp_log_lines_total` | counter | `{line}` | `outcome` | Server log lines read, by outcome (queued, filtered, invalid, too_large). |
| `pgotlp_log_records_dropped_total` | counter | `{record}` | `reason` | Server log records dropped, by reason (export). |
| `pgotlp_log_queue_bytes` | gauge | `By` |  | Server log records waiting for export, counted as pgotlp_event_queue_bytes counts event records. |
| `pgotlp_log_files` | gauge | `{file}` |  | Server log files tracked. |
| `pgotlp_log_lag_bytes` | gauge | `By` |  | Bytes of the tracked server log files not yet read, at the end of the last poll. |
| `pgotlp_log_read_errors_total` | counter | `{error}` |  | Failed server log directory listings and file reads. |
| `pgotlp_last_log_export_success_timestamp_seconds` | gauge | `s` |  | Unix time of the last logs export request with at least one record the backend accepted. |
| `pgotlp_state_save_errors_total` | counter | `{error}` |  | Failed saves of the state file. |

## Export

Metrics each export loop reports about its own OTLP exports, under the resource of the loop.

| Name | Instrument | Unit | Attributes | Description |
|---|---|---|---|---|
| `pgotlp_exports_total` | counter | `{export}` | `outcome` | Export requests by outcome (ok, error, skipped). A tick split into several requests counts each one, a partially rejected request is ok, a failed collection counts one error, and each skipped tick counts one skipped. |
| `pgotlp_last_export_success_timestamp_seconds` | gauge | `s` |  | Unix time of the last export request with at least one point the backend accepted. |
| `otel.sdk.exporter.metric_data_point.exported` | counter | `{data_point}` | `error.type`, `otel.component.type`, `otel.component.name`, `server.address`, `server.port` | Data points an export request sent; rejected points count as failed with error.type=rejected. error.type is set only on failure. |
| `otel.sdk.exporter.operation.duration` | histogram | `s` | `error.type`, `http.response.status_code`, `otel.component.type`, `otel.component.name`, `server.address`, `server.port` | Duration of an export request after the last retry, in a single bucket. error.type is set only on failure, http.response.status_code only for HTTP. |
