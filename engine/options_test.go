package engine_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log"
	"log/slog"
	"os"
	"strings"
	"sync"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/gabrosys/pgotlp/engine"
	"github.com/gabrosys/pgotlp/export"
	"github.com/gabrosys/pgotlp/internal/metrictest"
	"github.com/gabrosys/pgotlp/planner"
	"github.com/gabrosys/pgotlp/queries"
	"github.com/gabrosys/pgotlp/settings"
	"github.com/gabrosys/pgotlp/sources"
	"github.com/gabrosys/pgotlp/test/otlptest"
)

// gaugeQuery is a queries file with the gauge query key.
func gaugeQuery(key string) string {
	return key + ":\n  query: SELECT 1 AS n\n  metrics:\n    - n: {usage: GAUGE}\n"
}

// newServingConfig is a memConfig with settings that export to srv every second, the queries file /q.yaml with query
// alpha and the event queries file /ev.yaml with event query ev.
func newServingConfig(srv *otlptest.Server) *memConfig {
	return newMemConfig(fmt.Sprintf(`postgres: {host: 127.0.0.1, port: 1, user: monitor}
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
`, srv.URL), map[string]string{"/q.yaml": gaugeQuery("alpha"), "/ev.yaml": eventQueries("ev")})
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
	DeferCleanup(func() { Expect(stop()).To(Succeed()) })
	return stop
}

var _ = Describe("Options.Logger", func() {
	It("receives the start record, which names the Config", func() {
		srv := otlptest.NewHTTP(nil)
		DeferCleanup(srv.Close)
		var buf syncBuffer
		startEngine(engine.Options{Config: newServingConfig(srv), Logger: slog.New(slog.NewTextHandler(&buf, nil))})

		Eventually(buf.String).Should(And(ContainSubstring(`msg="starting the metrics engine"`), ContainSubstring("config=mem")))
	})

	It("discards every record when nil, and nothing reaches stderr", func() {
		srv := otlptest.NewHTTP(nil)
		DeferCleanup(srv.Close)
		r, w, err := os.Pipe()
		Expect(err).NotTo(HaveOccurred())
		// The log package's default logger, behind slog.Default, keeps the os.Stderr it was built with.
		stderr, logOut := os.Stderr, log.Writer()
		os.Stderr = w
		log.SetOutput(w)
		DeferCleanup(func() {
			os.Stderr = stderr
			log.SetOutput(logOut)
		})
		captured := make(chan []byte, 1)
		go func() {
			data, _ := io.ReadAll(r)
			captured <- data
		}()

		stop := startEngine(engine.Options{Config: newServingConfig(srv)})
		Eventually(func() int { return len(srv.Requests()) }).WithTimeout(10 * time.Second).Should(BeNumerically(">=", 2))
		Expect(stop()).To(Succeed())
		os.Stderr = stderr
		log.SetOutput(logOut)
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
		for _, m := range metrictest.Metrics(rm, export.ScopeName) {
			if g, ok := m.Data.(metricdata.Gauge[float64]); ok && len(g.DataPoints) > 0 {
				names = append(names, m.Name)
			}
		}
		Expect(names).To(ContainElements("q_n", "extra_gauge"))
	})
})

var _ = Describe("An in-memory Config", func() {
	It("serves the settings and the queries files, and a change through its Watch callback reloads", func() {
		srv := otlptest.NewHTTP(nil)
		DeferCleanup(srv.Close)
		cfg := newServingConfig(srv)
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

		cfg.setFile("/q.yaml", gaugeQuery("alpha")+gaugeQuery("gamma"))
		Eventually(has("pgotlp_query_interval_seconds", "gamma")).WithTimeout(10 * time.Second).Should(BeTrue())
	})
})

var _ = Describe("Options.ReservedPrefixes", func() {
	It("disables a query whose metric names start with a reserved prefix", func() {
		srv := otlptest.NewHTTP(nil)
		DeferCleanup(srv.Close)
		cfg := newServingConfig(srv)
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
		cfg := newServingConfig(srv)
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
		cfg.setFile("/q.yaml", gaugeQuery("alpha")+"base:\n  query: SELECT 2 AS n\n  cache_seconds: 7\n  metrics:\n    - n: {usage: GAUGE}\n")
		Eventually(found(since, 7)).WithTimeout(10 * time.Second).Should(BeTrue())
	})
})

// secretConfig marks the sources under secret/ as sensitive.
type secretConfig struct{ engine.Config }

func (secretConfig) Sensitive(name string) bool { return strings.HasPrefix(name, "secret/") }

var _ = Describe("Definitions", func() {
	It("quotes no value of a source the Config marks sensitive", func() {
		q := queries.UserQuery{Query: "SELECT 1", RunOnServer: "nope!"}
		res := sources.Result{Entries: []sources.Entry{
			{Key: "a", Source: "secret/a", Query: q},
			{Key: "b", Source: "/file/b", Query: q},
		}}

		defs := engine.Definitions(secretConfig{Config: engine.FileConfig("/x")}, settings.Defaults(), res, nil)

		Expect(defs).To(HaveLen(2))
		Expect(defs[0].Disabled).ToNot(ContainSubstring("nope!"))
		Expect(defs[1].Disabled).To(ContainSubstring("nope!"))
	})

	// metricOf defines query pg_x with gauge column n under settings that set metricPrefix to prefix, if any.
	metricOf := func(prefix string) string {
		GinkgoHelper()
		doc := ""
		if prefix != "" {
			doc = "metricPrefix: " + prefix + "\n"
		}
		s, err := settings.Parse([]byte(doc+"postgres: {host: db, user: monitor}\n"+
			"exporter: {endpoint: http://collector:4318/v1/metrics}\n"), "/")
		Expect(err).NotTo(HaveOccurred())
		parsed, err := queries.Parse([]byte("pg_x:\n  query: SELECT 1 AS n\n  metrics:\n    - n: {usage: GAUGE}\n"))
		Expect(err).NotTo(HaveOccurred())
		res := sources.Result{Entries: []sources.Entry{{Key: "pg_x", Source: "/q.yaml", Query: parsed["pg_x"]}}}

		defs := engine.Definitions(engine.FileConfig("/x"), s, res, nil)
		Expect(defs).To(HaveLen(1))
		return defs[0].Columns["n"].Metric
	}

	It("names query pg_x, column n, pg_x_n without metricPrefix", func() {
		Expect(metricOf("")).To(Equal("pg_x_n"))
	})

	It("starts the metric name with metricPrefix", func() {
		Expect(metricOf("myapp_")).To(Equal("myapp_pg_x_n"))
	})
})
