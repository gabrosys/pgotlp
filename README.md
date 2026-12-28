[![Go Reference](https://pkg.go.dev/badge/github.com/gabrosys/pgotlp.svg)](https://pkg.go.dev/github.com/gabrosys/pgotlp)
[![CI](https://github.com/gabrosys/pgotlp/actions/workflows/ci.yml/badge.svg)](https://github.com/gabrosys/pgotlp/actions/workflows/ci.yml)

# pgotlp - PostgreSQL metrics, events and logs over OTLP

pgotlp is a Go library that runs your SQL queries against PostgreSQL and pushes the results to an OpenTelemetry Collector over OTLP.

You describe metrics in the postgres_exporter queries format: each query maps its columns to labels and values. You describe events as queries over a time window: every new row becomes an OTLP log record. pgotlp runs both on a schedule, keeps memory bounded whatever the queries return, and reloads its configuration while it runs. It can also read the server's own JSON log files and send the entries you select as OTLP log records.

pgotlp is pre-release. The API can change before v1.

## Features

- [Metrics](#metrics) from SQL: gauges, counters, histograms, mapped values and durations
- [Events](#events) from rows in a time window, with rows read twice in the overlap sent once
- [Server log](#server-log) entries from `jsonlog` files, selected by severity, SQLSTATE, backend type, database, user, application name or message
- Push over OTLP/HTTP or OTLP/gRPC, with TLS
- Hot reload of settings and query files; an invalid change keeps the last valid configuration
- [Going on after a restart](#going-on-after-a-restart): with a state file, events and server log entries written while the process was down are sent when it is back
- [Settings from any store](#settings-from-your-own-store), not only files
- [Metrics of your own](#metrics-of-your-own) exported with the query results
- Read-only transactions with statement and lock timeouts; nothing runs under a superuser role
- Caps on rows, series, databases, event bytes and log bytes; panics are recovered, so a bad query never takes down your process
- Self-metrics (`pgotlp_*`) for every run, drop, reload and export

## Quick Start

### Installation

```bash
go get github.com/gabrosys/pgotlp
```

### Example Usage

```go
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/resource"

	"github.com/gabrosys/pgotlp/engine"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	res := resource.NewSchemaless(attribute.String("service.name", "orders-db"))

	// Run blocks until ctx ends and reloads pgotlp.yaml when it changes.
	err := engine.Run(ctx, engine.Options{
		Config:   engine.FileConfig("pgotlp.yaml"),
		Logger:   slog.New(slog.NewJSONHandler(os.Stderr, nil)),
		Resource: func() *resource.Resource { return res },
	})
	if err != nil {
		slog.Error("pgotlp stopped", "error", err)
		os.Exit(1)
	}
}
```

`pgotlp.yaml` says where PostgreSQL and the collector are, and which query files to load:

```yaml
postgres:
  host: /var/run/postgresql   # a socket directory, or a host name
  user: monitoring            # a role with pg_monitor
sources:
  - queries.yaml
exporter:
  endpoint: http://localhost:4318/v1/metrics
events:
  endpoint: http://localhost:4318/v1/logs
  sources:
    - events.yaml
```

## Examples

### Metrics

Each top-level key of `queries.yaml` is a query. Its columns become labels or values:

```yaml
pg_database:
  query: |
    SELECT datname, pg_catalog.pg_database_size(datname) AS size_bytes
    FROM pg_catalog.pg_database WHERE datallowconn
  metrics:
    - datname:
        usage: LABEL
    - size_bytes:
        usage: GAUGE
        description: Disk space used by the database
```

This exports the gauge `pg_database_size_bytes` with a `datname` attribute, every 30 seconds. Use `groups` in the settings to give queries their own interval, `cache_seconds` to run a query less often, and `metricPrefix` to prefix every name.

### Events

An event query receives the window bounds as `$1` and `$2`. Every row it returns becomes one OTLP log record:

```yaml
session_started:
  query: |
    SELECT pid, usename, application_name, backend_start
    FROM pg_catalog.pg_stat_activity
    WHERE backend_start >= $1 AND backend_start < $2
  timestampColumn: backend_start
  interval: 1m
  tolerance: 10s
  instances: all
```

Each run starts `tolerance` before the previous run's upper bound, so rows that commit late are not missed. A row read twice in that overlap is sent once, up to `events.limits.maxOverlapHashes` remembered rows; past it the row can repeat, and `pgotlp_event_overlap_unkept_total` counts it. A run that hits a limit or finds the queue full leaves its rows in the database, and the next runs send them.

### Server log

With `logging_collector = on` and `jsonlog` in `log_destination`, PostgreSQL writes one JSON object per line. A `logs` block points pgotlp at the directory and picks the entries to send:

```yaml
logs:
  endpoint: http://localhost:4318/v1/logs
  directory: /var/log/postgresql   # log_directory, as mounted for this process
  include:
    - minSeverity: WARNING
    - sqlstates: ["28"]   # authentication failures
```

pgotlp reads the files without a database connection, so it also gets the entries written while the server refuses connections. The string literal after `PASSWORD` or `SSLPASSWORD`, the value of `password=` or `sslpassword=` in a connection string and the password of a `postgresql://` or `postgres://` URI are replaced with `xxxxx`. A password in any other text is sent as written; `logs.dropFields` leaves out whole fields.

### Going on after a restart

Without a state file, a restart begins anew: log entries and most rows written while the process was down are not sent. `Options.StateFile` names a file where pgotlp saves how far the collector took the events and the server log:

```go
err := engine.Run(ctx, engine.Options{
	Config:    engine.FileConfig("pgotlp.yaml"),
	StateFile: "/var/lib/myapp/pgotlp-state.json",
})
```

After a stop, a crash or a kill, the next `Run` goes on from there, however long the process was down. What the collector accepted after the last save, at most one export interval ago, is sent again. Rows deleted and log files removed in the meantime are lost.

- The process must be able to write to the directory: a save writes a temporary file and renames it. In a container, put it on a volume that outlives the container.
- Give each engine a file of its own.
- The file holds no rows and no log entries, and its mode is `0600`.
- A file that can't be read or written stops nothing. pgotlp logs it and counts failed saves in `pgotlp_state_save_errors_total`.
- An event query whose definition changed begins anew.

### Settings from your own store

`engine.FileConfig` reads files from disk. To keep the settings somewhere else, implement `engine.Config`. This one serves them from memory and reloads the engine on every `Set`:

```go
type memoryConfig struct {
	mu     sync.Mutex
	files  map[string][]byte // "settings" and the query files it names
	notify func()
}

func (c *memoryConfig) Name() string          { return "memory" }
func (c *memoryConfig) Sensitive(string) bool { return false }

func (c *memoryConfig) Settings() (settings.Settings, []byte, error) {
	data, err := c.ReadFile("settings")
	if err != nil {
		return settings.Settings{}, nil, err
	}
	s, err := settings.Parse(data, "/")
	return s, data, err
}

func (c *memoryConfig) ReadFile(name string) ([]byte, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	data, ok := c.files[name]
	if !ok {
		return nil, fs.ErrNotExist
	}
	return data, nil
}

func (c *memoryConfig) Watch(ctx context.Context, _ func() []string, notify func()) error {
	c.mu.Lock()
	c.notify = notify
	c.mu.Unlock()
	notify()
	<-ctx.Done()
	return nil
}

// Set replaces a file and reloads the engine.
func (c *memoryConfig) Set(name string, data []byte) {
	c.mu.Lock()
	c.files[name] = data
	notify := c.notify
	c.mu.Unlock()
	if notify != nil {
		notify()
	}
}
```

The engine calls `Options.Resource` at every reload too, so resource attributes can change without a restart.

### Metrics of your own

`Options.Extra` adds samples to every export. An export goes out without them when `Extra` has not returned halfway to the export's deadline. `Extra` receives the newest facts about the server:

```go
err := engine.Run(ctx, engine.Options{
	Config:   engine.FileConfig("pgotlp.yaml"),
	Resource: func() *resource.Resource { return res },
	Extra: func(r engine.Round) []queries.Sample {
		if r.Outcome != engine.RoundOK {
			return nil
		}
		primary := 1.0
		if r.Facts.InRecovery {
			primary = 0
		}
		return []queries.Sample{{Metric: "myapp_is_primary", Kind: queries.KindGauge, Value: primary}}
	},
	ReservedPrefixes: []string{"myapp_"}, // no query may export a metric under this prefix
})
```

To run a single query once, for a test or an inspection command, use the [`executor`](https://pkg.go.dev/github.com/gabrosys/pgotlp/executor) package.

## Supported Versions

pgotlp is tested against PostgreSQL 18 and 19. It requires Go 1.27. The role it connects as needs `pg_monitor`.

## Documentation

The API reference is on [pkg.go.dev](https://pkg.go.dev/github.com/gabrosys/pgotlp). The design documents describe the behaviour in detail:

- [configuration.md](docs/design/configuration.md): every settings key, validation and hot reload
- [engine.md](docs/design/engine.md): query fields, scheduling, execution and export
- [events.md](docs/design/events.md): event queries, windows and duplicates
- [logs.md](docs/design/logs.md): reading the server log, selection rules, secrets and bounds
- [architecture.md](docs/design/architecture.md): packages, data flow and PostgreSQL sessions
- [performance.md](docs/design/performance.md): the caps and how they scale
- [testing.md](docs/design/testing.md): unit and integration tests, CI and releases
- [self-metrics.md](docs/self-metrics.md): the `pgotlp_*` metrics

## License

Apache-2.0. `internal/pg/values.go` contains code from pgx under the MIT license; see [THIRD_PARTY_NOTICES](THIRD_PARTY_NOTICES).
