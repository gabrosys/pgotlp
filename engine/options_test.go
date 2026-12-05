package engine_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"sync"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/gabrosys/pgotlp/engine"
	"github.com/gabrosys/pgotlp/export"
	"github.com/gabrosys/pgotlp/planner"
	"github.com/gabrosys/pgotlp/queries"
	"github.com/gabrosys/pgotlp/settings"
	"github.com/gabrosys/pgotlp/test/otlptest"
)

// mapConfig is an in-memory engine.Config: fixed settings and files served from a map, no watch backend.
type mapConfig struct {
	mu     sync.Mutex // guards doc, files and notify
	doc    string
	files  map[string]string
	notify func()
}

func (*mapConfig) Name() string { return "memory" }

func (c *mapConfig) Settings() (settings.Settings, []byte, error) {
	c.mu.Lock()
	doc := c.doc
	c.mu.Unlock()
	s, err := settings.Parse([]byte(doc), "/")
	return s, []byte(doc), err
}

func (c *mapConfig) ReadFile(name string) ([]byte, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	data, ok := c.files[name]
	if !ok {
		return nil, fmt.Errorf("read %s: %w", name, fs.ErrNotExist)
	}
	return []byte(data), nil
}

// Watch notifies once and then whenever set changes a file.
func (c *mapConfig) Watch(ctx context.Context, _ func() []string, notify func()) error {
	c.mu.Lock()
	c.notify = notify
	c.mu.Unlock()
	notify()
	<-ctx.Done()
	return nil
}

func (*mapConfig) Sensitive(string) bool { return false }

// set replaces the file name and notifies the watch.
func (c *mapConfig) set(name, content string) {
	c.mu.Lock()
	c.files[name] = content
	notify := c.notify
	c.mu.Unlock()
	if notify != nil {
		notify()
	}
}

// gaugeQuery is a queries file with the gauge query key.
func gaugeQuery(key string) string {
	return key + ":\n  query: SELECT 1 AS n\n  metrics:\n    - n: {usage: GAUGE}\n"
}

// newMapConfig serves settings that export to srv every second, the queries file /q.yaml with query
// alpha and the event queries file /ev.yaml with event query ev.
func newMapConfig(srv *otlptest.Server) *mapConfig {
	return &mapConfig{
		doc: fmt.Sprintf(`postgres: {host: 127.0.0.1, port: 1, user: monitor}
planInterval: 1s
defaultInterval: 1s
sources: [/q.yaml]
exporter:
  endpoint: %[1]s/v1/metrics
  interval: 1s
events:
  endpoint: %[1]s/v1/logs
  exportInterval: 1s
  sources: [/ev.yaml]
`, srv.URL),
		files: map[string]string{"/q.yaml": gaugeQuery("alpha"), "/ev.yaml": eventQueries("ev")},
	}
}

// syncBuffer is a bytes.Buffer safe for concurrent use.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// startEngine runs engine.Run with o until the spec ends, and returns a function that stops it and returns
// Run's error.
func startEngine(o engine.Options) (stop func() error) {
	GinkgoHelper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- engine.Run(ctx, o) }()
	var once sync.Once
	var err error
	stop = func() error {
		once.Do(func() {
			cancel()
			Eventually(done).WithTimeout(10 * time.Second).Should(Receive(&err))
		})
		return err
	}
	DeferCleanup(func() { _ = stop() })
	return stop
}

var _ = Describe("Options.Logger", func() {
	It("receives the start record, which names the Config", func() {
		srv := otlptest.NewHTTP(nil)
		DeferCleanup(srv.Close)
		var buf syncBuffer
		startEngine(engine.Options{Config: newMapConfig(srv), Logger: slog.New(slog.NewTextHandler(&buf, nil))})

		Eventually(buf.String).Should(And(ContainSubstring(`msg="starting the metrics engine"`), ContainSubstring("config=memory")))
	})

	It("discards every record when nil, and nothing reaches stderr", func() {
		srv := otlptest.NewHTTP(nil)
		DeferCleanup(srv.Close)
		r, w, err := os.Pipe()
		Expect(err).NotTo(HaveOccurred())
		stderr := os.Stderr
		os.Stderr = w
		DeferCleanup(func() { os.Stderr = stderr })
		captured := make(chan []byte, 1)
		go func() {
			data, _ := io.ReadAll(r)
			captured <- data
		}()

		stop := startEngine(engine.Options{Config: newMapConfig(srv)})
		Eventually(func() int { return len(srv.Requests()) }).WithTimeout(10 * time.Second).Should(BeNumerically(">=", 2))
		Expect(stop()).To(Succeed())
		os.Stderr = stderr
		Expect(w.Close()).To(Succeed())
		Expect(string(<-captured)).To(BeEmpty())
	})
})

var _ = Describe("Options.Config", func() {
	It("makes Run return an error when nil", func(ctx SpecContext) {
		Expect(engine.Run(ctx, engine.Options{})).To(MatchError("engine: Options.Config is nil"))
	})
})

var _ = Describe("Options.Extra", func() {
	It("keeps the dropped series count of the extra samples across a plan that has no such query", func(ctx SpecContext) {
		n, err := engine.ExtraDropsAfterReplan(ctx, engine.Options{Config: engine.FileConfig("/x")})
		Expect(err).NotTo(HaveOccurred())
		Expect(n).To(Equal(int64(2)))
	})

	It("exports its gauge in the same collection as the query samples", func(ctx SpecContext) {
		extra := func(engine.Round) []queries.Sample {
			return []queries.Sample{{Metric: "extra_gauge", Kind: queries.KindGauge, Value: 7}}
		}
		rm, err := engine.CollectWithExtra(ctx, engine.Options{Config: engine.FileConfig("/x"), Extra: extra},
			[]queries.Sample{{Metric: "q_n", Kind: queries.KindGauge, Value: 1}})
		Expect(err).NotTo(HaveOccurred())

		var names []string
		for _, sm := range rm.ScopeMetrics {
			if sm.Scope.Name != export.ScopeName {
				continue
			}
			for _, m := range sm.Metrics {
				if g, ok := m.Data.(metricdata.Gauge[float64]); ok && len(g.DataPoints) > 0 {
					names = append(names, m.Name)
				}
			}
		}
		Expect(names).To(ContainElements("q_n", "extra_gauge"))
	})
})

var _ = Describe("An in-memory Config", func() {
	It("serves the settings and the queries files, and a change through its Watch callback reloads", func() {
		srv := otlptest.NewHTTP(nil)
		DeferCleanup(srv.Close)
		cfg := newMapConfig(srv)
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() {
			done <- engine.RunWith(ctx, engine.Options{Config: cfg}, func(context.Context, settings.Settings) (planner.Facts, error) {
				return memPrimary, nil
			})
		}()
		DeferCleanup(func() {
			cancel()
			Eventually(done).WithTimeout(10 * time.Second).Should(Receive(BeNil()))
		})
		has := func(name, query string) func() bool {
			return func() bool {
				for _, p := range points(srv, name, time.Time{}) {
					if p.attrs["query"] == query {
						return true
					}
				}
				return false
			}
		}

		Eventually(has("pgotlp_query_interval_seconds", "alpha")).WithTimeout(10 * time.Second).Should(BeTrue())
		Eventually(has("pgotlp_event_runs_total", "ev")).WithTimeout(10 * time.Second).Should(BeTrue())

		cfg.set("/q.yaml", gaugeQuery("alpha")+gaugeQuery("gamma"))
		Eventually(has("pgotlp_query_interval_seconds", "gamma")).WithTimeout(10 * time.Second).Should(BeTrue())
	})
})

var _ = Describe("Options.ReservedPrefixes", func() {
	It("disables a query whose metric names start with a reserved prefix", func() {
		srv := otlptest.NewHTTP(nil)
		DeferCleanup(srv.Close)
		cfg := newMapConfig(srv)
		cfg.files["/q.yaml"] = gaugeQuery("otel_x")
		var buf syncBuffer
		startEngine(engine.Options{
			Config: cfg, Logger: slog.New(slog.NewTextHandler(&buf, nil)), ReservedPrefixes: []string{"otel_"},
		})

		Eventually(buf.String).WithTimeout(10 * time.Second).Should(And(
			ContainSubstring(`msg="query disabled" query=otel_x`),
			ContainSubstring(`reason="metric names start with otel_"`)))
	})
})

var _ = Describe("Options.Queries", func() {
	It("loads its queries before the sources, and a source query of the same key replaces one", func() {
		srv := otlptest.NewHTTP(nil)
		DeferCleanup(srv.Close)
		cfg := newMapConfig(srv)
		base, err := queries.Parse([]byte(gaugeQuery("base")))
		Expect(err).NotTo(HaveOccurred())
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() {
			done <- engine.RunWith(ctx, engine.Options{Config: cfg, Queries: base},
				func(context.Context, settings.Settings) (planner.Facts, error) { return memPrimary, nil })
		}()
		DeferCleanup(func() {
			cancel()
			Eventually(done).WithTimeout(10 * time.Second).Should(Receive(BeNil()))
		})
		// interval returns the last pgotlp_query_interval_seconds of query base received since since.
		interval := func(since time.Time) func() (float64, bool) {
			return func() (float64, bool) {
				ps := points(srv, "pgotlp_query_interval_seconds", since)
				for i := len(ps) - 1; i >= 0; i-- {
					if ps[i].attrs["query"] == "base" {
						return ps[i].value, true
					}
				}
				return 0, false
			}
		}
		found := func(since time.Time, want float64) func() bool {
			return func() bool { v, ok := interval(since)(); return ok && v == want }
		}

		Eventually(found(time.Time{}, 1)).WithTimeout(10 * time.Second).Should(BeTrue())
		var sources []string
		for _, p := range points(srv, "pgotlp_config_loads_total", time.Time{}) {
			sources = append(sources, p.attrs["source"])
		}
		Expect(sources).To(ContainElement("builtin"))

		since := time.Now()
		cfg.set("/q.yaml", gaugeQuery("alpha")+"base:\n  query: SELECT 2 AS n\n  cache_seconds: 7\n  metrics:\n    - n: {usage: GAUGE}\n")
		Eventually(found(since, 7)).WithTimeout(10 * time.Second).Should(BeTrue())
	})
})
