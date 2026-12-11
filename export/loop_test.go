package export_test

import (
	"context"
	"errors"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/instrumentation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/sdk/resource"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	"google.golang.org/grpc/codes"

	"github.com/gabrosys/pgotlp/export"
	"github.com/gabrosys/pgotlp/internal/clock"
	"github.com/gabrosys/pgotlp/internal/clock/clocktest"
	"github.com/gabrosys/pgotlp/internal/logctx"
	"github.com/gabrosys/pgotlp/internal/logtest"
	"github.com/gabrosys/pgotlp/selfmetrics"
	"github.com/gabrosys/pgotlp/settings"
	"github.com/gabrosys/pgotlp/test/otlptest"
)

// fixedProducer produces one gauge of n points, and err when set.
type fixedProducer struct {
	mu  sync.Mutex // guards n and err
	n   int
	err error

	panics   int  // the next Produce calls that panic
	numbered bool // one point whose value is the number of the call
	calls    int
	size     int // bytes of each of the 8 labels of a point; 0 gives one small label
}

func (p *fixedProducer) Produce(context.Context) ([]metricdata.ScopeMetrics, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.panics > 0 {
		p.panics--
		panic("producer broke")
	}
	p.calls++
	if p.numbered {
		rm := batch(1, 1)
		rm.ScopeMetrics[0].Metrics[0].Data = metricdata.Gauge[float64]{DataPoints: []metricdata.DataPoint[float64]{{
			Attributes: attribute.NewSet(attribute.String("k", "v")), Time: time.Unix(1, 0), Value: float64(p.calls),
		}}}
		return rm.ScopeMetrics, p.err
	}
	if p.size > 0 {
		return wide(p.n, 8, p.size).ScopeMetrics, p.err
	}
	return batch(p.n, 1).ScopeMetrics, p.err
}

// wide returns one gauge of n points, each with labels attributes of size bytes.
func wide(n, labels, size int) *metricdata.ResourceMetrics {
	v := strings.Repeat("x", size)
	dps := make([]metricdata.DataPoint[float64], n)
	for i := range dps {
		kvs := []attribute.KeyValue{attribute.Int("i", i)}
		for l := range labels {
			kvs = append(kvs, attribute.String("l"+strconv.Itoa(l), v))
		}
		dps[i] = metricdata.DataPoint[float64]{Attributes: attribute.NewSet(kvs...), Time: time.Unix(1, 0), Value: float64(i)}
	}
	return &metricdata.ResourceMetrics{
		Resource: loopResource,
		ScopeMetrics: []metricdata.ScopeMetrics{{
			Scope:   instrumentation.Scope{Name: "s"},
			Metrics: []metricdata.Metrics{{Name: "g", Data: metricdata.Gauge[float64]{DataPoints: dps}}},
		}},
	}
}

func (p *fixedProducer) set(n int, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.n, p.err = n, err
}

var loopResource = resource.NewWithAttributes("", attribute.String("service.name", "pg"))

// loopHarness runs a Loop on a fake clock over a MeterProvider with the self-metrics,
// and reads them back through a second reader.
type loopHarness struct {
	clk   *clocktest.Fake
	prod  *fixedProducer
	probe *sdkmetric.ManualReader
	loop  *export.Loop

	reader *sdkmetric.ManualReader
	rnd    *rand.Rand
	stats  *selfmetrics.Stats

	cancel context.CancelFunc
	done   chan error

	rec    *logtest.Recorder // the log lines of the loop
	logger *slog.Logger      // writes to rec
}

// logged returns the log lines so far.
func (h *loopHarness) logged() []string { return h.rec.Lines() }

func newLoopHarness(seed uint64) *loopHarness {
	GinkgoHelper()
	h := &loopHarness{
		clk:   clocktest.New(time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)),
		prod:  &fixedProducer{n: 3},
		probe: sdkmetric.NewManualReader(),
	}
	h.rec, h.logger = logtest.NewAt(slog.LevelInfo)
	DeferCleanup(clock.Set(h.clk))
	stats := selfmetrics.NewStats()
	reader := sdkmetric.NewManualReader(sdkmetric.WithProducer(h.prod))
	mp := sdkmetric.NewMeterProvider(
		sdkmetric.WithResource(resource.NewSchemaless(attribute.String("sdk", "default"))),
		sdkmetric.WithReader(reader),
		sdkmetric.WithReader(h.probe),
		sdkmetric.WithView(sdkmetric.NewView(sdkmetric.Instrument{Name: selfmetrics.OperationDuration},
			sdkmetric.Stream{Aggregation: sdkmetric.AggregationExplicitBucketHistogram{Boundaries: []float64{}}})),
	)
	DeferCleanup(mp.Shutdown)
	Expect(selfmetrics.Register(mp.Meter("self"), stats)).To(Succeed())
	rnd := rand.New(rand.NewPCG(seed, seed)) //nolint:gosec // seeded for reproducible timing
	h.reader, h.rnd, h.stats = reader, rnd, stats
	return h
}

// use makes the harness's loop export through e, as the engine builds a new Loop for each exporter.
func (h *loopHarness) use(e *export.Exporter, interval time.Duration, maxPoints int) {
	h.loop = export.NewLoop(h.reader, loopResource, h.rnd, h.stats, e, interval, maxPoints)
}

func (h *loopHarness) start() {
	GinkgoHelper()
	var ctx context.Context
	ctx, h.cancel = context.WithCancel(logctx.Into(context.Background(), h.logger))
	h.done = make(chan error, 1)
	go func() { h.done <- h.loop.Run(ctx) }()
	DeferCleanup(h.stop)
}

func (h *loopHarness) stop() {
	GinkgoHelper()
	if h.cancel == nil {
		return
	}
	h.cancel()
	Eventually(h.done).Should(Receive(BeNil()))
	h.cancel = nil
}

// stepUntil steps the clock by one 10 s interval until cond holds, within a bound.
func (h *loopHarness) stepUntil(cond func() bool) {
	GinkgoHelper()
	Eventually(func() bool {
		if cond() {
			return true
		}
		h.step(10 * time.Second)
		return cond()
	}).WithTimeout(time.Minute).WithPolling(0).Should(BeTrue())
}

// step advances the clock by d while the loop waits for its next tick, and returns once it waits again.
func (h *loopHarness) step(d time.Duration) {
	GinkgoHelper()
	Eventually(h.clk.HasWaiters).Should(BeTrue())
	h.clk.Step(d)
	Eventually(h.clk.HasWaiters).Should(BeTrue())
}

// stepUntilSent steps the clock by one second while the loop waits until srv has a request.
func (h *loopHarness) stepUntilSent(srv *otlptest.Server) {
	GinkgoHelper()
	for i := 0; len(srv.Requests()) == 0; i++ {
		Expect(i).To(BeNumerically("<", 300), "no export")
		Eventually(h.clk.HasWaiters, 10*time.Second).Should(BeTrue())
		h.clk.Step(time.Second)
		Eventually(func() bool { return h.clk.HasWaiters() || len(srv.Requests()) > 0 }, 10*time.Second).Should(BeTrue())
	}
}

// stepUntilRequest steps by one second until srv has a request and returns the steps taken.
func (h *loopHarness) stepUntilRequest(srv *otlptest.Server, maxSteps int) int {
	GinkgoHelper()
	for i := 1; i <= maxSteps; i++ {
		h.step(time.Second)
		if len(srv.Requests()) > 0 {
			return i
		}
	}
	Fail("no export")
	return 0
}

func (h *loopHarness) collect() map[string]metricdata.Metrics {
	GinkgoHelper()
	var rm metricdata.ResourceMetrics
	Expect(h.probe.Collect(context.Background(), &rm)).To(Succeed())
	out := map[string]metricdata.Metrics{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			out[m.Name] = m
		}
	}
	return out
}

// value returns the counter or gauge value, or the histogram count, of the point with exactly attrs.
func (h *loopHarness) value(name string, attrs ...attribute.KeyValue) float64 {
	GinkgoHelper()
	want := attribute.NewSet(attrs...)
	switch d := h.collect()[name].Data.(type) {
	case metricdata.Sum[int64]:
		for _, p := range d.DataPoints {
			if p.Attributes.Equals(&want) {
				return float64(p.Value)
			}
		}
	case metricdata.Gauge[float64]:
		for _, p := range d.DataPoints {
			if p.Attributes.Equals(&want) {
				return p.Value
			}
		}
	case metricdata.Histogram[float64]:
		for _, p := range d.DataPoints {
			if p.Attributes.Equals(&want) {
				return float64(p.Count)
			}
		}
	}
	return 0
}

func (h *loopHarness) exports(outcome string) float64 {
	GinkgoHelper()
	return h.value("pgotlp_exports_total", attribute.String("outcome", outcome))
}

func httpExporter(srv *otlptest.Server) *export.Exporter {
	GinkgoHelper()
	return newExporter(exporterSettings(settings.ProtocolHTTP, srv.URL+"/v1/metrics"))
}

// componentAttrs are the attributes otel.sdk.exporter.* carry for an HTTP exporter sending to srv.
func componentAttrs(srv *otlptest.Server, extra ...attribute.KeyValue) []attribute.KeyValue {
	GinkgoHelper()
	return protocolAttrs(settings.ProtocolHTTP, srv, extra...)
}

func protocolAttrs(protocol string, srv *otlptest.Server, extra ...attribute.KeyValue) []attribute.KeyValue {
	GinkgoHelper()
	u, err := url.Parse(srv.URL)
	Expect(err).NotTo(HaveOccurred())
	port, err := strconv.Atoi(u.Port())
	Expect(err).NotTo(HaveOccurred())
	component := "otlp_http_metric_exporter"
	if protocol == settings.ProtocolGRPC {
		component = "otlp_grpc_metric_exporter"
	}
	return append([]attribute.KeyValue{
		attribute.String("otel.component.type", component),
		attribute.String("otel.component.name", component+"/0"),
		attribute.String("server.address", u.Hostname()),
		attribute.Int("server.port", port),
	}, extra...)
}

// idsOf returns the value of the "i" attribute of every delivered point.
func idsOf(reqs []otlptest.Request) []int {
	var ids []int
	for _, r := range reqs {
		for _, rm := range r.Metrics.GetResourceMetrics() {
			for _, sm := range rm.GetScopeMetrics() {
				for _, m := range sm.GetMetrics() {
					for _, dp := range m.GetGauge().GetDataPoints() {
						for _, kv := range dp.GetAttributes() {
							if kv.GetKey() == "i" {
								ids = append(ids, int(kv.GetValue().GetIntValue()))
							}
						}
					}
				}
			}
		}
	}
	return ids
}

// stepUntilTick steps the clock by step until srv has a request or an export failed,
// then waits for the loop to idle.
func (h *loopHarness) stepUntilTick(srv *otlptest.Server, step time.Duration) {
	GinkgoHelper()
	for i := 0; i < 300 && len(srv.Requests()) == 0 && h.exports("error") == 0; i++ {
		Eventually(h.clk.HasWaiters).Should(BeTrue())
		h.clk.Step(step)
		Eventually(func() bool { return h.clk.HasWaiters() || len(srv.Requests()) > 0 || h.exports("error") > 0 }).Should(BeTrue())
	}
	Eventually(h.clk.HasWaiters, 5*time.Second).Should(BeTrue())
}

func pointsOf(reqs []otlptest.Request) int {
	n := 0
	for _, r := range reqs {
		n += r.Points()
	}
	return n
}

var _ = Describe("Loop", func() {
	It("waits a random offset below one interval before the first export", func() {
		first := func(seed uint64) int {
			srv := newHTTPServer(nil)
			h := newLoopHarness(seed)
			h.use(httpExporter(srv), 100*time.Second, 1000)
			h.start()
			return h.stepUntilRequest(srv, 100)
		}

		a, b := first(1), first(2)

		Expect(a).To(BeNumerically("<=", 100))
		Expect(b).To(BeNumerically("<=", 100))
		Expect(a).NotTo(Equal(b))
	})

	It("exports first at the start plus the seeded offset", func() {
		const interval = 100 * time.Second
		offset := time.Duration(rand.New(rand.NewPCG(7, 7)).Int64N(int64(interval))) //nolint:gosec // the seed under test
		Expect(offset).To(BeNumerically(">", time.Nanosecond))
		srv := newHTTPServer(nil)
		h := newLoopHarness(7)
		h.use(httpExporter(srv), interval, 1000)
		h.start()

		h.step(offset - time.Nanosecond)
		Consistently(srv.Requests, 200*time.Millisecond).Should(BeEmpty())
		h.step(time.Nanosecond)
		Eventually(srv.Requests).Should(HaveLen(1))
	})

	It("exports once per interval, independent of query intervals", func() {
		srv := newHTTPServer(nil)
		h := newLoopHarness(1)
		h.use(httpExporter(srv), 10*time.Second, 1000)
		h.start()
		h.stepUntilRequest(srv, 10)

		for k := 1; k <= 3; k++ {
			for i := 1; i < 10; i++ {
				h.prod.set(3+i, nil)
				h.step(time.Second)
				Expect(srv.Requests()).To(HaveLen(k))
			}
			h.step(time.Second)
			Expect(srv.Requests()).To(HaveLen(k + 1))
		}
	})

	It("skips a tick while an export runs and counts it", func() {
		srv := newHTTPServer(nil)
		release := make(chan struct{})
		srv.Respond(otlptest.Response{Block: release}, otlptest.Response{})
		h := newLoopHarness(1)
		h.use(httpExporter(srv), 10*time.Second, 1000)
		h.start()

		for i := 0; len(srv.Requests()) == 0; i++ {
			Expect(i).To(BeNumerically("<", 10), "no export within one interval")
			Eventually(h.clk.HasWaiters).Should(BeTrue())
			h.clk.Step(time.Second)
			Eventually(func() bool { return h.clk.HasWaiters() || len(srv.Requests()) > 0 }).Should(BeTrue())
		}
		h.clk.Step(25 * time.Second)
		Consistently(srv.Requests, 100*time.Millisecond).Should(HaveLen(1))
		close(release)
		Eventually(h.clk.HasWaiters).Should(BeTrue())

		Expect(h.exports("ok")).To(Equal(1.0))
		Expect(h.exports("skipped")).To(Equal(2.0))
		h.step(4 * time.Second)
		Expect(srv.Requests()).To(HaveLen(1))
		h.step(time.Second)
		Expect(srv.Requests()).To(HaveLen(2))
	})

	It("replaces the SDK resource with its own, whatever OTEL_RESOURCE_ATTRIBUTES says", func() {
		GinkgoT().Setenv("OTEL_RESOURCE_ATTRIBUTES", "evil=1")
		GinkgoT().Setenv("OTEL_SERVICE_NAME", "evil")
		srv := newHTTPServer(nil)
		h := newLoopHarness(1)
		var sdk metricdata.ResourceMetrics
		Expect(h.probe.Collect(context.Background(), &sdk)).To(Succeed())
		_, found := sdk.Resource.Set().Value("evil")
		Expect(found).To(BeTrue())

		h.use(httpExporter(srv), 10*time.Second, 1000)
		h.start()
		h.stepUntilRequest(srv, 10)

		got := map[string]string{}
		for _, kv := range srv.Requests()[0].Metrics.GetResourceMetrics()[0].GetResource().GetAttributes() {
			got[kv.GetKey()] = kv.GetValue().GetStringValue()
		}
		Expect(got).To(Equal(map[string]string{"service.name": "pg"}))
	})

	It("records exports_total, the last success time and otel.sdk.exporter.* per request", func() {
		srv := newHTTPServer(nil)
		h := newLoopHarness(1)
		h.use(httpExporter(srv), 10*time.Second, 2)
		h.start()
		exported := "otel.sdk.exporter.metric_data_point.exported"
		duration := "otel.sdk.exporter.operation.duration"

		h.stepUntilRequest(srv, 10)
		tick1 := h.clk.Now()
		first := srv.Requests()
		Expect(first).To(HaveLen(2))
		Expect(pointsOf(first)).To(Equal(3))
		Expect(h.exports("ok")).To(Equal(2.0))
		Expect(h.value(exported, componentAttrs(srv)...)).To(Equal(3.0))
		Expect(h.value(duration, componentAttrs(srv, attribute.Int("http.response.status_code", 200))...)).To(Equal(2.0))
		lastOK := float64(tick1.UnixNano()) / float64(time.Second)
		Expect(h.value("pgotlp_last_export_success_timestamp_seconds")).To(Equal(lastOK))

		srv.Respond(otlptest.Response{HTTPStatus: 400})
		h.step(10 * time.Second)
		failed := srv.Requests()[len(first):]
		Expect(failed).NotTo(BeEmpty())
		Expect(h.exports("error")).To(Equal(float64(len(failed))))
		Expect(h.value(exported, componentAttrs(srv, attribute.String("error.type", "400"))...)).To(Equal(float64(pointsOf(failed))))
		Expect(h.value(duration, componentAttrs(srv,
			attribute.String("error.type", "400"), attribute.Int("http.response.status_code", 400))...)).To(Equal(float64(len(failed))))
		Expect(h.value("pgotlp_last_export_success_timestamp_seconds")).To(Equal(lastOK))

		srv.Respond(otlptest.Response{Rejected: 1})
		h.step(10 * time.Second)
		partial := srv.Requests()[len(first)+len(failed):]
		Expect(partial).NotTo(BeEmpty())
		Expect(h.exports("ok")).To(Equal(float64(2 + len(partial))))
		Expect(h.value(exported, componentAttrs(srv, attribute.String("error.type", "rejected"))...)).To(Equal(float64(len(partial))))
		Expect(h.value(exported, componentAttrs(srv)...)).To(Equal(float64(3 + pointsOf(partial) - len(partial))))
	})

	It("counts a request answered 200 with a body that does not decode as ok", func() {
		srv := newHTTPServer(nil)
		srv.Respond(otlptest.Response{Body: []byte("not a protobuf message")}, otlptest.Response{Body: []byte("x")})
		h := newLoopHarness(1)
		h.use(httpExporter(srv), 10*time.Second, 2)
		h.start()

		h.stepUntilRequest(srv, 10)
		Expect(srv.Requests()).To(HaveLen(2))
		Expect(h.exports("ok")).To(Equal(2.0))
		Expect(h.exports("error")).To(BeZero())
	})

	It("exports no otel.sdk.exporter.* series of the previous endpoint", func() {
		old, cur := newHTTPServer(nil), newHTTPServer(nil)
		h := newLoopHarness(1)
		h.use(httpExporter(old), 10*time.Second, 1000)
		h.start()
		h.stepUntilRequest(old, 10)
		h.stop()

		h.use(httpExporter(cur), 10*time.Second, 1000)
		h.start()
		h.stepUntilRequest(cur, 10)
		h.step(10 * time.Second) // the first request to cur predates its own export records

		reqs := cur.Requests()
		ports := map[string][]int64{}
		for _, rm := range reqs[len(reqs)-1].Metrics.GetResourceMetrics() {
			for _, sm := range rm.GetScopeMetrics() {
				for _, m := range sm.GetMetrics() {
					if !strings.HasPrefix(m.GetName(), "otel.sdk.exporter.") {
						continue
					}
					var attrs [][]*commonpb.KeyValue
					for _, dp := range m.GetSum().GetDataPoints() {
						attrs = append(attrs, dp.GetAttributes())
					}
					for _, dp := range m.GetHistogram().GetDataPoints() {
						attrs = append(attrs, dp.GetAttributes())
					}
					for _, kvs := range attrs {
						port := int64(-1) // a point without server.port
						for _, kv := range kvs {
							if kv.GetKey() == "server.port" {
								port = kv.GetValue().GetIntValue()
							}
						}
						ports[m.GetName()] = append(ports[m.GetName()], port)
					}
				}
			}
		}
		u, err := url.Parse(cur.URL)
		Expect(err).NotTo(HaveOccurred())
		port, err := strconv.ParseInt(u.Port(), 10, 64)
		Expect(err).NotTo(HaveOccurred())
		Expect(ports).To(HaveKeyWithValue("otel.sdk.exporter.metric_data_point.exported", HaveEach(port)))
		Expect(ports).To(HaveKeyWithValue("otel.sdk.exporter.operation.duration", HaveEach(port)))
	})

	It("records a failed collection as a failed export with no points", func() {
		srv := newHTTPServer(nil)
		h := newLoopHarness(1)
		h.prod.set(3, errors.New("producer failed"))
		h.use(httpExporter(srv), 10*time.Second, 1000)
		h.start()

		for i := 0; i < 10 && h.exports("error") == 0; i++ {
			h.step(time.Second)
		}

		Expect(h.exports("error")).To(Equal(1.0))
		Expect(srv.Requests()).To(BeEmpty())
		Expect(h.value("otel.sdk.exporter.operation.duration", componentAttrs(srv, attribute.String("error.type", "_OTHER"))...)).To(Equal(1.0))
		Expect(h.value("otel.sdk.exporter.metric_data_point.exported", componentAttrs(srv, attribute.String("error.type", "_OTHER"))...)).To(BeZero())
	})

	It("logs a long run of export errors once at the start and once at recovery, holding no growing state", func() {
		srv := newHTTPServer(nil)
		srv.Respond(otlptest.Response{HTTPStatus: 503})
		h := newLoopHarness(1)
		s := exporterSettings(settings.ProtocolHTTP, srv.URL+"/v1/metrics")
		s.Timeout = 9*time.Second - time.Nanosecond // the retry budget is spent after the first attempt
		h.use(newExporter(s), 10*time.Second, 1000)
		h.start()

		h.stepUntil(func() bool { return h.exports("error") >= 100 })
		srv.Respond(otlptest.Response{})
		h.stepUntil(func() bool { return h.exports("ok") > 0 })

		lines := h.logged()
		Expect(lines).To(HaveLen(2))
		Expect(lines[0]).To(And(ContainSubstring(`msg="export metrics"`), ContainSubstring(`error.type=503`)))
		Expect(lines[1]).To(ContainSubstring(`msg="export recovered"`))
		reqs := srv.Requests()
		Expect(len(reqs)).To(BeNumerically(">", 100))
		for _, r := range reqs[1:] { // the first lacks the self-metrics a failed export adds
			Expect(r.Points()).To(Equal(reqs[1].Points()), "a request never grows with the failures before it")
		}
	})

	It("logs no recovery for a tick that panics, and one at the next good tick", func() {
		srv := newHTTPServer(nil)
		srv.Respond(otlptest.Response{HTTPStatus: 400})
		h := newLoopHarness(1)
		h.use(httpExporter(srv), 10*time.Second, 1000)
		h.start()
		recoveries := func() int {
			n := 0
			for _, l := range h.logged() {
				if strings.Contains(l, `msg="export recovered"`) {
					n++
				}
			}
			return n
		}

		h.stepUntil(func() bool { return h.exports("error") >= 1 })
		h.prod.mu.Lock()
		h.prod.panics = 1
		h.prod.mu.Unlock()
		srv.Respond(otlptest.Response{})
		h.stepUntil(func() bool { return h.exports("error") >= 2 })
		Expect(recoveries()).To(BeZero())

		h.stepUntil(func() bool { return h.exports("ok") > 0 })
		Expect(recoveries()).To(Equal(1))
		Expect(h.logged()).To(HaveLen(3), "the failure, the panic and the recovery")
	})

	It("logs a new line when the error type changes", func() {
		srv := newHTTPServer(nil)
		h := newLoopHarness(1)
		h.use(httpExporter(srv), 10*time.Second, 1000)
		h.start()

		for _, status := range []int{400, 400, 413, 400} {
			srv.Respond(otlptest.Response{HTTPStatus: status})
			want := h.exports("error") + 1
			h.stepUntil(func() bool { return h.exports("error") >= want })
		}
		lines := h.logged()
		Expect(lines).To(HaveLen(3))
		Expect(lines[0]).To(ContainSubstring(`error.type=400`))
		Expect(lines[1]).To(ContainSubstring(`error.type=413`))
		Expect(lines[2]).To(ContainSubstring(`error.type=400`))
	})

	It("logs a collection failure and a rejection once each, and the recovery once", func() {
		srv := newHTTPServer(nil)
		h := newLoopHarness(1)
		h.prod.set(3, errors.New("producer failed"))
		h.use(httpExporter(srv), 10*time.Second, 1000)
		h.start()

		h.stepUntil(func() bool { return h.exports("error") >= 3 })
		h.prod.set(3, nil)
		srv.Respond(otlptest.Response{Rejected: 1})
		h.stepUntil(func() bool { return len(srv.Requests()) >= 3 })
		srv.Respond(otlptest.Response{})
		sent := len(srv.Requests())
		h.stepUntil(func() bool { return len(srv.Requests()) > sent })

		lines := h.logged()
		Expect(lines).To(HaveLen(3))
		Expect(lines[0]).To(ContainSubstring(`msg="collect metrics"`))
		Expect(lines[1]).To(ContainSubstring(`msg="export partially rejected"`))
		Expect(lines[2]).To(ContainSubstring(`msg="export recovered"`))
	})

	It("counts a panicking tick as one failed export and exports at the next one", func() {
		srv := newHTTPServer(nil)
		h := newLoopHarness(1)
		h.prod.mu.Lock()
		h.prod.panics = 1
		h.prod.mu.Unlock()
		h.use(httpExporter(srv), 10*time.Second, 1000)
		h.start()

		for i := 0; i < 10 && h.exports("error") == 0; i++ {
			h.step(time.Second)
		}
		Expect(h.exports("error")).To(Equal(1.0))
		Expect(srv.Requests()).To(BeEmpty())
		Expect(h.value("otel.sdk.exporter.operation.duration", componentAttrs(srv, attribute.String("error.type", "_OTHER"))...)).To(Equal(1.0))

		h.stepUntilRequest(srv, 11)
		Expect(h.exports("error")).To(Equal(1.0))
		Expect(h.exports("ok")).To(Equal(1.0))
	})

	It("returns an error for an interval that is not positive, and shuts down its exporter", func(ctx SpecContext) {
		srv := newHTTPServer(nil)
		e := httpExporter(srv)
		h := newLoopHarness(1)
		h.use(e, 0, 1000)
		Expect(h.loop.Run(ctx)).To(MatchError(ContainSubstring("interval")))
		Expect(e.Export(ctx, batch(1, 1))).NotTo(Succeed())
	})

	It("logs no recovery when a stop cuts short the export after a failed one", func() {
		srv := newHTTPServer(nil)
		block := make(chan struct{})
		DeferCleanup(func() { close(block) })
		srv.Respond(otlptest.Response{HTTPStatus: 400}, otlptest.Response{Block: block}, otlptest.Response{})
		h := newLoopHarness(1)
		h.use(httpExporter(srv), 10*time.Second, 1000)
		h.start()
		h.stepUntilRequest(srv, 10)
		Expect(h.logged()).To(ContainElement(ContainSubstring(`msg="export metrics"`)))
		// The blocked export keeps the loop off the clock, so the clock steps without waiting for it.
		Eventually(func() int {
			h.clk.Step(time.Second)
			return len(srv.Requests())
		}).WithTimeout(10 * time.Second).WithPolling(10 * time.Millisecond).Should(Equal(2))

		h.stop()
		Expect(h.logged()).NotTo(ContainElement(ContainSubstring(`msg="export recovered"`)))
	})

	It("logs no failure for an export a stop cuts short", func() {
		srv := newHTTPServer(nil)
		block := make(chan struct{})
		DeferCleanup(func() { close(block) })
		srv.Respond(otlptest.Response{Block: block}, otlptest.Response{})
		h := newLoopHarness(1)
		h.use(httpExporter(srv), 10*time.Second, 1000)
		h.start()
		h.stepUntilSent(srv)

		h.stop()
		Expect(h.logged()).NotTo(ContainElement(ContainSubstring(`msg="export metrics"`)))
	})

	It("shuts down its exporter when Run returns", func(ctx SpecContext) {
		srv := newHTTPServer(nil)
		e := httpExporter(srv)
		h := newLoopHarness(1)
		h.use(e, 10*time.Second, 1000)
		h.start()
		h.stepUntilRequest(srv, 10)

		h.stop()
		sent := len(srv.Requests())
		Expect(e.Export(ctx, batch(1, 1))).NotTo(Succeed())
		Expect(srv.Requests()).To(HaveLen(sent))
	})

	It("sends only the latest collection after an outage, holding nothing back", func() {
		srv := newHTTPServer(nil)
		srv.Respond(otlptest.Response{HTTPStatus: http.StatusServiceUnavailable})
		s := exporterSettings(settings.ProtocolHTTP, srv.URL+"/v1/metrics")
		s.Interval, s.Timeout = time.Second, 400*time.Millisecond
		h := newLoopHarness(1)
		h.prod.numbered = true
		h.use(newExporter(s), time.Second, 1000)
		h.start()

		for i := 0; i < 100 && h.exports("error") < 20; i++ {
			h.step(time.Second)
		}
		Expect(h.exports("error")).To(Equal(20.0))
		srv.Respond(otlptest.Response{})
		for i := 0; i < 100 && h.exports("ok") == 0; i++ {
			h.step(time.Second)
		}

		reqs := srv.Requests()
		Expect(h.exports("ok")).To(Equal(1.0))
		var values []float64
		for _, rm := range reqs[len(reqs)-1].Metrics.GetResourceMetrics() {
			for _, sm := range rm.GetScopeMetrics() {
				for _, m := range sm.GetMetrics() {
					if m.GetName() != "g" {
						continue
					}
					for _, dp := range m.GetGauge().GetDataPoints() {
						values = append(values, dp.GetAsDouble())
					}
				}
			}
		}
		Expect(values).To(Equal([]float64{21}))
	})

	Context("with a request cap of 16 KiB", func() {
		const points = 150
		BeforeEach(func() { DeferCleanup(export.SetMaxRequestSize(16<<10, 16<<10)) })

		for _, protocol := range []string{settings.ProtocolHTTP, settings.ProtocolGRPC} {
			// A fresh server and a harness whose tick carries 150 points of 2.4 KiB.
			setup := func(s settings.Exporter, interval time.Duration) (*otlptest.Server, *loopHarness) {
				var srv *otlptest.Server
				if protocol == settings.ProtocolGRPC {
					srv = newGRPCServer(nil)
				} else {
					srv = newHTTPServer(nil)
				}
				s.Protocol, s.Endpoint = protocol, srv.URL
				h := newLoopHarness(1)
				h.prod.set(points, nil)
				h.prod.size = 300
				h.use(newExporter(s), interval, 5000)
				h.start()
				return srv, h
			}
			complete := func() []int {
				ids := make([]int, points)
				for i := range ids {
					ids[i] = i
				}
				return ids
			}

			It("delivers a tick over the cap in parts with every point once ("+protocol+")", func() {
				srv, h := setup(exporterSettings(protocol, ""), 10*time.Second)

				h.stepUntilTick(srv, time.Second)

				Expect(len(srv.Requests())).To(BeNumerically(">=", 4))
				Expect(idsOf(srv.Requests())).To(ConsistOf(complete()))
				Expect(h.exports("error")).To(BeZero())
				Expect(h.exports("ok")).To(Equal(float64(len(srv.Requests()))))
			})

			It("counts one point over the cap as request_too_large once ("+protocol+")", func() {
				srv, h := setup(exporterSettings(protocol, ""), 10*time.Second)
				h.prod.set(1, nil)
				h.prod.size = 70 << 10

				h.stepUntilTick(srv, time.Second)

				Expect(h.exports("error")).To(Equal(1.0))
				Expect(h.exports("ok")).To(BeZero())
				Expect(srv.Requests()).To(BeEmpty())
				Expect(h.value("otel.sdk.exporter.metric_data_point.exported",
					protocolAttrs(protocol, srv, attribute.String("error.type", "request_too_large"))...)).To(Equal(1.0))
			})

			It("delivers the other parts when one part fails ("+protocol+")", func() {
				srv, h := setup(exporterSettings(protocol, ""), 10*time.Second)
				// A 400 is not retried; a 503 would be retried within the tick and succeed.
				srv.Respond(otlptest.Response{HTTPStatus: http.StatusBadRequest, Code: codes.InvalidArgument}, otlptest.Response{})

				h.stepUntilTick(srv, time.Second)

				reqs := srv.Requests()
				Expect(len(reqs)).To(BeNumerically(">=", 4))
				Expect(h.exports("error")).To(Equal(1.0))
				Expect(h.exports("ok")).To(Equal(float64(len(reqs) - 1)))
				Expect(idsOf(reqs[1:])).To(ConsistOf(slices.DeleteFunc(complete(), func(i int) bool {
					return slices.Contains(idsOf(reqs[:1]), i)
				})))
			})

			It("stops splitting once the tick deadline has passed ("+protocol+")", func() {
				// The first part is held until the tick deadline, about 1.8 s after the tick: time enough to send it,
				// and short of the exporter's 2 s per-attempt timeout.
				srv, h := setup(exporterSettings(protocol, ""), 2*time.Second)
				srv.Respond(otlptest.Response{Block: make(chan struct{})})

				h.stepUntilTick(srv, 10*time.Millisecond)

				Expect(srv.Requests()).To(HaveLen(1))
				Expect(h.exports("ok")).To(BeZero())
				Expect(h.exports("error")).To(BeNumerically(">=", 2))
				Expect(h.exports("error")).To(BeNumerically("<=", 10)) // one per halving level, not one per part
			})
		}
	})
})

func logSettings(protocol, endpoint string) settings.Settings {
	return settings.Settings{
		Exporter: settings.Exporter{Protocol: protocol, Compression: "gzip", TLS: settings.TLS{MinVersion: "1.2"}},
		Logs: &settings.Logs{
			Endpoint:             endpoint,
			ExportInterval:       10 * time.Second,
			MaxRecordsPerRequest: 2,
			Limits:               settings.LogLimits{MaxQueuedBytes: 64 << 20},
			Timeout:              2 * time.Second,
		},
	}
}

// newLogHarness is an eventHarness whose queue and loop are those of the server log.
func newLogHarness(seed uint64, s settings.Settings) *eventHarness {
	GinkgoHelper()
	h := &eventHarness{loopHarness: newLoopHarness(seed), pipe: export.NewEventPipeline(eventResource)}
	h.queue = export.NewLogQueue(s.Logs.Limits.MaxQueuedBytes, h.stats)
	e, err := export.NewLogsExporter(context.Background(), s, os.ReadFile)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(func(ctx SpecContext) { Expect(e.Shutdown(ctx)).To(Succeed()) })
	h.eloop = export.NewLogLoop(h.queue, e, h.rnd, h.stats, s.Logs.ExportInterval, s.Logs.MaxRecordsPerRequest)
	return h
}

// emitLogs is emit for server log records, which carry no query or database.
func emitLogs(p *export.EventPipeline, first, n int) []export.EventRecord {
	GinkgoHelper()
	recs := emit(p, first, n, 1)
	for i := range recs {
		recs[i].Query, recs[i].Database = "", ""
	}
	return recs
}

// logsAttrs are the attributes otel.sdk.exporter.log.exported carries for the logs exporter sending to srv.
func logsAttrs(protocol string, srv *otlptest.Server, extra ...attribute.KeyValue) []attribute.KeyValue {
	GinkgoHelper()
	attrs := logAttrs(protocol, srv, extra...)
	attrs[1] = attribute.String("otel.component.name", strings.TrimSuffix(attrs[1].Value.AsString(), "/0")+"/1")
	return attrs
}

// expectNoEventSeries checks that h reports no series of the events export.
func expectNoEventSeries(h *eventHarness) {
	GinkgoHelper()
	got := h.collect()
	for _, name := range []string{"pgotlp_event_queue_bytes", "pgotlp_last_event_export_success_timestamp_seconds"} {
		g, _ := got[name].Data.(metricdata.Gauge[float64])
		Expect(g.DataPoints).To(BeEmpty(), name)
	}
	dropped, _ := got["pgotlp_event_records_dropped_total"].Data.(metricdata.Sum[int64])
	Expect(dropped.DataPoints).To(BeEmpty())
	exported, _ := got["otel.sdk.exporter.log.exported"].Data.(metricdata.Sum[int64])
	for _, p := range exported.DataPoints {
		name, _ := p.Attributes.Value("otel.component.name")
		Expect(name.AsString()).To(HaveSuffix("/1"))
	}
}

var _ = Describe("Logs export", func() {
	for _, protocol := range []string{settings.ProtocolHTTP, settings.ProtocolGRPC} {
		It("log loop: sends at most maxRecordsPerRequest per request and counts a permanent error ("+protocol+")", func() {
			srv := newLogServer(protocol)
			h := newLogHarness(1, logSettings(protocol, logsEndpoint(protocol, srv)))
			h.enqueue(emitLogs(h.pipe, 0, 5))
			h.start()

			h.stepUntilRequests(srv, 3)
			reqs := srv.Requests()
			Expect(reqs).To(HaveLen(3))
			Expect([]int{reqs[0].Records(), reqs[1].Records(), reqs[2].Records()}).To(Equal([]int{2, 2, 1}))
			Expect(bodyIDs(reqs)).To(Equal(seq(0, 5)))
			Eventually(func() float64 {
				return h.value("otel.sdk.exporter.log.exported", logsAttrs(protocol, srv)...)
			}).Should(Equal(5.0))
			Expect(h.value("pgotlp_log_queue_bytes")).To(BeZero())
			Expect(h.value("pgotlp_last_log_export_success_timestamp_seconds")).NotTo(BeZero())

			fail := otlptest.Response{HTTPStatus: http.StatusBadRequest}
			errorType := "400"
			if protocol == settings.ProtocolGRPC {
				fail = otlptest.Response{Code: codes.InvalidArgument}
				errorType = "InvalidArgument"
			}
			srv.Respond(fail)
			h.enqueue(emitLogs(h.pipe, 5, 3))
			h.stepUntilRequests(srv, 5)
			Expect(bodyIDs(srv.Requests()[3:])).To(Equal(seq(5, 3)))
			Eventually(func() float64 {
				return h.value("pgotlp_log_records_dropped_total", attribute.String("reason", "export"))
			}).Should(Equal(3.0))
			Expect(h.value("otel.sdk.exporter.log.exported", logsAttrs(protocol, srv, attribute.String("error.type", errorType))...)).
				To(Equal(3.0))
			Expect(h.value("pgotlp_log_queue_bytes")).To(BeZero())
			expectNoEventSeries(h)
		})

		It("log shutdown: makes one last export within the per-attempt timeout ("+protocol+")", func() {
			srv := newLogServer(protocol)
			block := make(chan struct{})
			DeferCleanup(func() { close(block) })
			srv.Respond(otlptest.Response{Block: block})
			s := logSettings(protocol, logsEndpoint(protocol, srv))
			s.Logs.ExportInterval, s.Logs.Timeout = 100*time.Second, 500*time.Millisecond
			h := newLogHarness(1, s)
			h.start()
			Eventually(h.clk.HasWaiters).Should(BeTrue())
			h.enqueue(emitLogs(h.pipe, 0, 1))

			start := time.Now()
			h.cancel()
			// Below the 5 s shutdown timeout and the 90 s export timeout, so only the per-attempt timeout ends it.
			Eventually(h.done, 4*time.Second).Should(Receive(BeNil()))
			h.cancel = nil
			Expect(time.Since(start)).To(BeNumerically(">=", 500*time.Millisecond))
			reqs := srv.Requests()
			Expect(reqs).To(HaveLen(1))
			Expect(bodyIDs(reqs)).To(Equal([]int{0}))
		})
	}
})
