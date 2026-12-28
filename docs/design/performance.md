# Performance and resources

The settings bound the engine's memory, connections, series and time; each bound below names the setting or constant behind it.

## Bounded by design

- Connections: at most `postgres.maxConnections` open at once, dials included, each idle for at most 100 ms and closed after the run in which it turns 3 s old. With `postgres.keepConnections` on, the times are 60 s and 10 min, and one of the connections watches for `DROP DATABASE` ([engine.md](engine.md#execution)).
- Series: `limits.maxSeriesPerQuery` per run and `limits.maxSeriesTotal` for the snapshot. A run over either cap is discarded, and a failed entry keeps its share of the total until it is replaced or dropped. `Extra` samples take only the room the snapshot leaves under `maxSeriesTotal`.
- Rows: `limits.maxRowsPerQuery`; a run over it cancels its statement on the server.
- Labels: `limits.maxLabelsPerSeries` columns and `limits.maxLabelValueLength` bytes per value.
- Databases: `limits.maxDatabases` per query.
- Export size: `exporter.maxPointsPerRequest` points per request, 16 MiB per HTTP request and 4 MiB per gRPC request, one tick in flight, and one deadline per tick.
- Event memory: `maxQueuedBytes`, twice `maxBytesPerRun` per run in flight, and `maxOverlapHashes` hashes, with record sizes that cover each record's memory ([events.md](events.md#bounds)).
- Server log memory: `logs.limits.maxQueuedBytes`, a read buffer and a few copies of one line of `logs.limits.maxLineBytes`, the state of `logs.limits.maxFiles` files, and at most one stuck poll per `engine.Run`; a full queue pauses reading ([logs.md](logs.md#bounds)).
- Server log time: no file descriptor outlives a poll, except in a poll stuck in a file call, and each poll reads at most `logs.limits.maxBytesPerPoll`.
- State file: one save at a time, with one copy of the state in memory while it is written. It holds at most `maxOverlapHashes` hashes, one window for each definition of an event query on a database that is planned or has records in the queue, and `logs.limits.maxFiles` positions; a file over 64 MiB is not read ([engine.md](engine.md#the-state-file)).
- Self-metrics: every attribute value comes from configuration, and each instrument allows 10000 series.
- Panic log: at most 1024 sites remembered ([engine.md](engine.md#execution)).
- `Extra`: one call at a time; a call that never returns holds one goroutine ([engine.md](engine.md#the-extra-hook)).
- Time: every statement has `statement_timeout` and a context deadline, every connect a 5 s timeout, every facts round a deadline, every export attempt `exporter.timeout`, and every retry sequence ends within its export interval.

## Not bounded

- Histogram buckets: the snapshot keeps every distinct bound a histogram row returns, so `limits.maxSeriesTotal` bounds the number of series but not their size. The engine trusts the queries files and does not cap the buckets; keep the bound arrays of histogram queries short.

## Cost per run

The queries of a batch share a connection ([engine.md](engine.md#scheduling)). On PostgreSQL 18.7 a new connection costs PostgreSQL about 4 ms of CPU time, and each run of a small query on it about 0.3 ms. The limits and the `rolsuper` check belong to the connection, and each run has its own transaction. A database runs at most two queries at once, one in each lane, without pipelining.

## Scale

- One engine monitors one server.
- A collector gateway stays stateless, because the data is cumulative.
- Memory grows with `limits.maxSeriesTotal`. The caller sizes the process for the caps it sets; the default cap is 50000 series.
