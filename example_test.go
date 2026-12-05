//go:build integration

package pgotlp_test

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/resource"

	"github.com/gabrosys/pgotlp/engine"
	"github.com/gabrosys/pgotlp/test/otlptest"
	"github.com/gabrosys/pgotlp/test/pgtest"
)

// Example runs the engine on a settings file with one query and prints the metric the collector receives.
func Example() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	server, err := pgtest.Start(ctx, os.Getenv("POSTGRES_IMAGE"))
	if err != nil {
		fmt.Println(err)
		return
	}
	defer func() { _ = server.Terminate(context.WithoutCancel(ctx)) }()
	collector := otlptest.NewHTTP(nil)
	defer collector.Close()

	dir, err := os.MkdirTemp("", "pgotlp-example")
	if err != nil {
		fmt.Println(err)
		return
	}
	defer func() { _ = os.RemoveAll(dir) }()
	pc := server.MonitorConfig(dir)
	queries := "example:\n  query: SELECT 1 AS answer\n  metrics:\n    - answer: {usage: GAUGE}\n"
	settings := fmt.Sprintf(`postgres:
  host: %s
  port: %d
  user: %s
  passwordFile: %s
defaultInterval: 1s
planInterval: 1s
sources: [queries.yaml]
exporter:
  endpoint: %s/v1/metrics
  interval: 1s
`, pc.Host, pc.Port, pc.User, pc.PasswordFile, collector.URL)
	for name, content := range map[string]string{"queries.yaml": queries, "settings.yaml": settings} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600); err != nil {
			fmt.Println(err)
			return
		}
	}

	runCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		done <- engine.Run(runCtx, engine.Options{
			Config:   engine.FileConfig(filepath.Join(dir, "settings.yaml")),
			Logger:   slog.New(slog.DiscardHandler),
			Resource: func() *resource.Resource { return resource.NewSchemaless(attribute.String("service.name", "example")) },
		})
	}()
	defer func() {
		stop()
		if err := <-done; err != nil {
			fmt.Println(err)
		}
	}()

	for ctx.Err() == nil {
		if value, ok := gauge(collector, "example_answer"); ok {
			fmt.Println("example_answer", value)
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	fmt.Println(ctx.Err())
	// Output: example_answer 1
}

// gauge returns the last value of the gauge name the collector received.
func gauge(collector *otlptest.Server, name string) (float64, bool) {
	var value float64
	found := false
	for _, req := range collector.Requests() {
		for _, rm := range req.Metrics.GetResourceMetrics() {
			for _, sm := range rm.GetScopeMetrics() {
				for _, m := range sm.GetMetrics() {
					if m.GetName() != name {
						continue
					}
					for _, dp := range m.GetGauge().GetDataPoints() {
						value, found = dp.GetAsDouble(), true
					}
				}
			}
		}
	}
	return value, found
}
