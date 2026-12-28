# Server log

The engine reads PostgreSQL's server log in the JSON format (`log_destination = jsonlog`) from a directory, keeps the entries that the `logs` rules select, and sends each as an OTLP log record. It needs no connection to the server, so it also reads entries written while the server starts, stops or refuses connections.

## Server requirements

- `logging_collector = on` and `jsonlog` in `log_destination`. PostgreSQL then writes one JSON object per line, in files under `log_directory` named after `log_filename`, with `.log` replaced by `.json`, or `.json` appended.
- The process that runs the engine can list `log_directory` and read its files: the host mounts it, and `log_file_mode` and the file owner allow the read (`0640` and a shared group, for example).
- `log_timezone = 'UTC'`, or a zone that PostgreSQL writes as a numeric offset ([The record](#the-record)).

## Reading

`logs.directory` names the directory; `logs.files` is a `path.Match` pattern over the file names in it. The engine opens the directory as an `os.Root`, so a symlink or a `..` in a name can't make it read outside it.

Every `logs.pollInterval` the reader (`internal/serverlog`):

1. lists the directory and keeps the `limits.maxFiles` matching regular files with the newest modification times;
2. identifies each file by `os.SameFile`, so a rename keeps a file's position and a new file under a reused name starts at 0;
3. reads the files oldest first, from each file's position, so a rotated file's tail goes out before the next file's head;
4. reads whole lines only: bytes after the last newline wait for the next poll;
5. stops after `limits.maxBytesPerPoll` bytes in all, or when the queue has no room for the next record; the rest waits for the next poll.

A file is opened, read and closed in each poll, so no descriptor outlives a poll and a removed file is never held open. The reader opens a file with `O_NONBLOCK` and reads it only when `fstat` shows a regular file, so a FIFO put in its place can't block it.

| Event | Position |
|---|---|
| A file matched at the first poll after a start without saved positions, or after `logs.directory` or `logs.files` changes | Its size at that poll: entries written before are not sent |
| A file that appears later, also across a reload that changes neither `logs.directory` nor `logs.files` | 0 |
| A file whose size drops below its position | 0, because the server truncated it (`log_truncate_on_rotation`) |
| A file that leaves the newest `limits.maxFiles`, or is removed | Forgotten, with its unread bytes |

Positions live in memory only, unless the engine has a state file ([After a restart](#after-a-restart)). Without one, entries written while no engine runs are lost. The unread tail of a file removed before the reader reaches it is lost either way.

A full queue pauses reading. A record larger than `limits.maxQueuedBytes`, which no queue state can take, is dropped and counted as `too_large` instead. The entries wait in their file, and `pgotlp_log_lag_bytes` shows how far behind the reader is.

A missing or unreadable directory, and a file that fails to open or read, are logged once until they recover and counted in `pgotlp_log_read_errors_total`; the reader tries again at the next poll. Log lines about the server log name the file and a byte offset, and never quote an entry. At shutdown, and when a reload replaces the reader, the engine waits at most 2 s for a reader stuck in a file call, such as a read on a hung network mount, and then goes on without it. The stuck poll keeps its descriptors and buffer until the call returns, reports nothing after that, and the next reader doesn't poll until it has returned, so within one `engine.Run` at most one poll is stuck at a time.

### After a restart

With a [state file](engine.md#the-state-file) the first poll takes the saved positions:

| File at the first poll | Position |
|---|---|
| Its start has the hash of a saved file | The saved one, or 0 when the file is shorter than that |
| No saved file has that hash, and `logs.directory` and `logs.files` are the saved ones | 0: PostgreSQL wrote it while no engine ran |
| No saved file has that hash, and the directory or the pattern changed | Its size |

- The hash covers the first 1024 bytes of a file, or the bytes before the position when they are fewer. The reader doesn't compare inode numbers across a restart, because a file system gives the number of a deleted file to a new one.
- The saved position of a file is the start of its oldest entry that was still in the queue, so entries that no collector had accepted are read again.
- However long the engine was away, it sends every selected entry of the newest `limits.maxFiles` files. Entries in older or removed files are lost.
- A file that was tracked with nothing read of it has no hash and starts at 0.

Cost: entries that the collector accepted after the last save are sent again.

## Parsing

Each line is one JSON object. PostgreSQL omits a key whose value is empty. A line that is not a JSON object is dropped and counted as `invalid`. A line longer than `limits.maxLineBytes`, newline excluded, is skipped up to its newline and counted as `too_large`. Invalid UTF-8 in a string value, which a server encoding other than UTF8 can write, is replaced with U+FFFD.

## Selecting entries

An entry is sent when it matches at least one rule of `logs.include`, or `logs.include` is empty, and no rule of `logs.exclude`. Within a rule, every key it sets must match.

| Rule key | Matches when |
|---|---|
| `minSeverity` | `error_severity` is at least this level, in the order of `log_min_messages`: `DEBUG`, `INFO`, `NOTICE`, `WARNING`, `ERROR`, `LOG`, `FATAL`, `PANIC`. PostgreSQL writes every level from `DEBUG5` to `DEBUG1` as `DEBUG` |
| `backendTypes` | `backend_type` matches one of the `path.Match` patterns |
| `databases` | `dbname` matches one of the patterns |
| `users` | `user` matches one of the patterns |
| `applicationNames` | `application_name` matches one of the patterns |
| `sqlstates` | `state_code` equals one of the 5-character codes, or starts with one of the 2-character classes |
| `message` | `message` matches the RE2 expression |

A rule key whose entry field is absent doesn't match, so a rule with `databases` never selects a background process's entry. PostgreSQL writes `error_severity` untranslated, whatever `lc_messages` is; a value outside the list, such as `???`, matches no `minSeverity`.

```yaml
logs:
  include:
    - minSeverity: WARNING
    - sqlstates: ["28"]            # authentication failures
    - backendTypes: [checkpointer]
  exclude:
    - applicationNames: [pgotlp]
```

## Secrets

The server log can hold a password in clear text: `ALTER ROLE ... PASSWORD '...'`, a user mapping's `OPTIONS (password '...')` or the connection string of `CREATE SUBSCRIPTION` or `dblink_connect`, in `message` under `log_statement`, and in `statement`, `detail`, `context` or `internal_query` when such a statement fails. The log backend's readers would gain passwords they can't read on the server. Redaction and `logs.dropFields` limit that:

- Redaction is always on. In every string value, the string literal after the keyword `PASSWORD` or `SSLPASSWORD` (any case; `''`, `E''`, `U&''` or dollar-quoted), with any comments between them, becomes `xxxxx`. That includes a statement that is itself inside a string literal, such as `EXECUTE 'ALTER ROLE r PASSWORD ''...'''` or the argument of `dblink_exec`, at any depth: its quotes are doubled once per level, or written `\'` in an `E''` literal. Where the end of such a literal isn't clear, more of the text becomes `xxxxx`. So does the value of `password=` or `sslpassword=` in a connection string, also when the connection string is itself an SQL literal with `''` quotes, and the password of a `postgresql://` or `postgres://` URI: the text between the first `:` and the first `@`, when no `/` or end of literal comes before that `@`. A password in any other literal stays.
- `logs.dropFields` lists entry keys to leave out of the record. `message` can't be dropped.

## The record

| Record field | Value |
|---|---|
| Timestamp | `timestamp`; unset when absent or when its zone can't be resolved |
| Observed timestamp | The time the reader read the line |
| Severity text | `error_severity`, as written |
| Severity number | From the table below; unset for any other text |
| Body | `message`, as a string; empty when absent |
| Event name | Unset |
| Attributes | The other keys, as below, minus `logs.dropFields` |
| Resource and scope | Those of the events ([events.md](events.md#the-record)) |

PostgreSQL writes `timestamp` as `YYYY-MM-DD HH:MM:SS.mmm`, a space and the abbreviation of `log_timezone` at that time: `UTC`, `-03` and `+0545` have one meaning, `CET` and `IST` don't. The reader resolves `UTC`, `GMT` and the offsets `±HH` and `±HHMM`; any other abbreviation leaves the timestamp unset.

| `error_severity` | Severity number |
|---|---|
| `DEBUG` | `DEBUG` |
| `LOG`, `INFO`, `NOTICE` | `INFO`, `INFO2`, `INFO3` |
| `WARNING` | `WARN` |
| `ERROR` | `ERROR` |
| `FATAL` | `FATAL` |
| `PANIC` | `FATAL4` |

Attributes use the names of semconv v1.43.0 where one fits, and `postgresql.` followed by the key otherwise:

| Key | Attribute | Type |
|---|---|---|
| `dbname` | `db.namespace` | string |
| `state_code` | `db.response.status_code` | string |
| `statement` | `db.query.text` | string |
| `remote_host` | `client.address` | string |
| `remote_port` | `client.port` | int |
| `pid` | `process.pid` | int |
| `func_name` | `code.function.name` | string |
| `file_name` | `code.file.path` | string |
| `file_line_num` | `code.line.number` | int |
| any other key, those PostgreSQL adds later included | `postgresql.<key>` | string, or int for a JSON integer |

Every record also carries `db.system.name` = `postgresql`.

## Bounds

| Limit | Default | Range | Effect |
|---|---|---|---|
| `limits.maxFiles` | 8 | 1 to 64 | Files tracked |
| `limits.maxLineBytes` | 64 KiB | 1 KiB to 1 MiB | A longer line is dropped as `too_large` |
| `limits.maxBytesPerPoll` | 1 MiB | `maxLineBytes` to 16 MiB | Bytes read in one poll, and at least `maxLineBytes` + 1, so a line of `maxLineBytes` and its newline fit |
| `limits.maxQueuedBytes` | 4 MiB | 64 KiB to 64 MiB | Record bytes waiting for export, counted as for events ([events.md](events.md#bounds)); a larger record is dropped as `too_large` |

The server log holds at most `maxQueuedBytes`, the read buffer of `maxLineBytes` + 1 bytes, the entry, record and redacted copies of the line being converted (a few times `maxLineBytes`), the state of `maxFiles` files, and the buffer and descriptors of at most one stuck poll ([Reading](#reading)).

## Export

The logs have their own queue and export loop, with the rules of the events export ([events.md](events.md#export)): `logs.endpoint`, `logs.exportInterval`, `logs.maxRecordsPerRequest`, the metrics exporter's protocol, TLS, headers and compression, the same timeout rule, the same retries, and one last export at shutdown. `Settings` built in Go can set `Logs.Protocol`, `Logs.Compression`, `Logs.HeadersFile` and `Logs.Timeout`, as for events (`Settings.LogsExporter`).

## Configuration

The `logs` block of the settings. Without it the engine reads no server log.

| Key | Default | Rule |
|---|---|---|
| `logs.directory` | none | Required. Relative to the settings file's directory under `engine.FileConfig` |
| `logs.files` | `*.json` | A valid `path.Match` pattern |
| `logs.pollInterval` | 1s | 100ms to 1m |
| `logs.include`, `logs.exclude` | empty | At most 32 rules each. A rule sets at least one key; each list holds 1 to 64 entries; a pattern is valid for `path.Match`; `minSeverity` is a level of the list above; `sqlstates` entries are 2 or 5 characters of `0-9A-Z`; `message` is RE2 of at most 1024 bytes |
| `logs.dropFields` | empty | Keys matching `^[a-z_]{1,63}$`, not `message` |
| `logs.endpoint` | none | Required. The full logs URL, under the rules of `events.endpoint` |
| `logs.exportInterval` | 10s | At least 1s |
| `logs.maxRecordsPerRequest` | 1000 | 1 to 10000 |
| `logs.limits.*` | see [Bounds](#bounds) | See [Bounds](#bounds) |

Hot reload ([configuration.md](configuration.md#hot-reload)):

- A change to the rules or `dropFields` applies from the next line read.
- A change to `logs.directory` or `logs.files` starts a new reader; positions of the files it still tracks are kept.
- A change to the logs exporter's settings builds a new exporter and export loop, as for events; the queue keeps its records.
- Removing the `logs` block stops the reader and the export loop after one last export.

## Self-metrics

| Metric | Attributes | Meaning |
|---|---|---|
| `pgotlp_log_lines_total` | outcome | Lines read: `queued`, `filtered`, `invalid`, `too_large` (a line over `maxLineBytes` or a record over `maxQueuedBytes`) |
| `pgotlp_log_records_dropped_total` | reason | Records an export dropped: `export` |
| `pgotlp_log_queue_bytes` | | Bytes in the queue |
| `pgotlp_log_files` | | Files tracked |
| `pgotlp_log_lag_bytes` | | Bytes of tracked files not yet read, at the end of the last poll |
| `pgotlp_log_read_errors_total` | | Failed directory listings and file reads |
| `otel.sdk.exporter.log.exported` | as for events | Records the collector accepted or rejected. `otel.component.name` is the component type followed by `/1`, where the events exporter's ends in `/0` |
| `pgotlp_last_log_export_success_timestamp_seconds` | | Heartbeat: the last export with at least one accepted record |

Every attribute value is a fixed word, so the series count is fixed.
