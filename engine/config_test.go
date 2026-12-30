package engine_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"maps"
	"math/big"
	mathrand "math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Masterminds/semver/v3"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"go.opentelemetry.io/otel/attribute"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	metricpb "go.opentelemetry.io/proto/otlp/metrics/v1"

	"go.opentelemetry.io/otel/sdk/resource"

	"github.com/gabrosys/pgotlp/engine"
	"github.com/gabrosys/pgotlp/events"
	"github.com/gabrosys/pgotlp/export"
	"github.com/gabrosys/pgotlp/internal/clock"
	"github.com/gabrosys/pgotlp/internal/clock/clocktest"
	"github.com/gabrosys/pgotlp/internal/logctx"
	"github.com/gabrosys/pgotlp/internal/logtest"
	"github.com/gabrosys/pgotlp/planner"
	"github.com/gabrosys/pgotlp/queries"
	"github.com/gabrosys/pgotlp/settings"
	"github.com/gabrosys/pgotlp/sources"
	"github.com/gabrosys/pgotlp/test/otlptest"
)

// memConfig is an engine.Config held in memory. Its paths exist nowhere on disk.
type memConfig struct {
	mu          sync.Mutex // guards every field below
	doc         string
	noConfig    string // when set, Settings fails with ErrNoConfiguration for this reason
	notReady    string // when set, Settings fails with ErrNotReady for this reason
	files       map[string]string
	fileErrs    map[string]error
	reads       map[string]int
	calls       int             // of Settings
	watchErr    []error         // returned at once by the next Watch calls, one each
	panics      int             // the next Settings calls that panic
	readFails   map[string]int  // per file, the read, counted from 1, that fails
	watchPanics int             // the next Watch calls that panic
	watches     int             // Watch calls
	watched     func() []string // the files Watch was given
	notify      func()          // the notify Watch was given
}

func newMemConfig(doc string, files map[string]string) *memConfig {
	return &memConfig{doc: doc, files: files, fileErrs: map[string]error{}, reads: map[string]int{}}
}

func (c *memConfig) Name() string { return "mem" }

func (*memConfig) Sensitive(string) bool { return false }

func (c *memConfig) Settings() (settings.Settings, []byte, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls++
	if c.panics > 0 {
		c.panics--
		panic("settings broke")
	}
	if c.noConfig != "" {
		return settings.Settings{}, nil, fmt.Errorf("%w: %s", engine.ErrNoConfiguration, c.noConfig)
	}
	if c.notReady != "" {
		return settings.Settings{}, nil, fmt.Errorf("%w: %s", engine.ErrNotReady, c.notReady)
	}
	s, err := settings.Parse([]byte(c.doc), "/mem")
	return s, []byte(c.doc), err
}

func (c *memConfig) ReadFile(name string) ([]byte, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.reads[name]++
	if c.reads[name] == c.readFails[name] {
		return nil, fmt.Errorf("read %s: %w", name, fs.ErrPermission)
	}
	if err := c.fileErrs[name]; err != nil {
		return nil, fmt.Errorf("get %s: %w", name, err)
	}
	data, ok := c.files[name]
	if !ok {
		return nil, fmt.Errorf("read %s: %w", name, fs.ErrNotExist)
	}
	return []byte(data), nil
}

// Watch returns the next error of watchErr, if any; else it records files and notify, notifies once
// and waits for ctx to end.
func (c *memConfig) Watch(ctx context.Context, files func() []string, notify func()) error {
	c.mu.Lock()
	c.watches++
	if c.watchPanics > 0 {
		c.watchPanics--
		defer c.mu.Unlock()
		panic("watch broke badly")
	}
	if len(c.watchErr) > 0 {
		err := c.watchErr[0]
		c.watchErr = c.watchErr[1:]
		c.mu.Unlock()
		return err
	}
	c.watched, c.notify = files, notify
	c.mu.Unlock()
	notify()
	<-ctx.Done()
	return nil
}

func (c *memConfig) watching() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.notify != nil
}

// Notify tells the engine that something changed, as a watch does.
func (c *memConfig) Notify() {
	c.mu.Lock()
	notify := c.notify
	c.mu.Unlock()
	notify()
}

// Files returns the files the engine asks the watch to cover now.
func (c *memConfig) Files() []string {
	c.mu.Lock()
	files := c.watched
	c.mu.Unlock()
	return files()
}

func (c *memConfig) watchCalls() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.watches
}

func (c *memConfig) set(f func()) {
	c.mu.Lock()
	defer c.mu.Unlock()
	f()
}

// setFile replaces the file name and notifies the watch, once there is one.
func (c *memConfig) setFile(name, content string) {
	c.mu.Lock()
	c.files[name] = content
	notify := c.notify
	c.mu.Unlock()
	if notify != nil {
		notify()
	}
}

func (c *memConfig) settingsCalls() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.calls
}

func (c *memConfig) readCount(name string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.reads[name]
}

func (c *memConfig) readNames() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Sorted(maps.Keys(c.reads))
}

// panickyError is an error whose text can't be read.
type panickyError struct{}

func (panickyError) Error() string { panic("error text broke") }

// memSettings exports over TLS to a port nothing listens on.
const memSettings = `postgres:
  host: 127.0.0.1
  user: monitor
  port: 1
  passwordFile: /mem/pw
defaultInterval: 30s
sources:
  - /mem/queries.yaml
exporter:
  endpoint: https://127.0.0.1:1/v1/metrics
  headersFile: /mem/headers
  tls:
    caFile: /mem/ca.pem
    certFile: /mem/tls.crt
    keyFile: /mem/tls.key
`

// httpSettings exports to endpoint every second, with the headers of /mem/headers.
func httpSettings(endpoint string) string {
	return fmt.Sprintf(`postgres:
  host: 127.0.0.1
  user: monitor
  port: 1
  passwordFile: /mem/pw
defaultInterval: 30s
sources:
  - /mem/queries.yaml
exporter:
  endpoint: %s/v1/metrics
  interval: 1s
  headersFile: /mem/headers
`, endpoint)
}

// selfSigned returns a certificate and its key, PEM encoded.
func selfSigned() (certPEM, keyPEM string) {
	GinkgoHelper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	Expect(err).NotTo(HaveOccurred())
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "mem"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	Expect(err).NotTo(HaveOccurred())
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	Expect(err).NotTo(HaveOccurred())
	return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})),
		string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}))
}

func memFiles() map[string]string {
	GinkgoHelper()
	cert, key := selfSigned()
	return map[string]string{
		"/mem/queries.yaml": alphaBeta,
		"/mem/pw":           "secret\n",
		"/mem/headers":      "authorization=Bearer x",
		"/mem/ca.pem":       cert,
		"/mem/tls.crt":      cert,
		"/mem/tls.key":      key,
	}
}

func httpFiles() map[string]string {
	return map[string]string{"/mem/queries.yaml": alphaBeta, "/mem/pw": "secret\n", "/mem/headers": "a=1"}
}

var memPrimary = planner.Facts{Version: *semver.MustParse("18.0.7"), Databases: []string{"app", "postgres"}}

// factsFunc answers the facts round numbered round, from 0.
type factsFunc func(ctx context.Context, round int) (planner.Facts, error)

func primary(context.Context, int) (planner.Facts, error) { return memPrimary, nil }

func unreachable(context.Context, int) (planner.Facts, error) {
	return planner.Facts{}, fmt.Errorf("acquire a connection: %w", fs.ErrNotExist)
}

// fastSettings is httpSettings with a planning cycle and a query interval of one second.
func fastSettings(endpoint string) string {
	return strings.Replace(httpSettings(endpoint), "defaultInterval: 30s\n", "defaultInterval: 1s\nplanInterval: 1s\n", 1)
}

// harness runs the engine through RunWith on a fake clock, exporting to an OTLP/HTTP receiver.
type harness struct {
	cfg *memConfig
	clk *clocktest.Fake
	srv *otlptest.Server
	rec *logtest.Recorder // the engine's log lines

	mu            sync.Mutex      // guards rounds, factsTimers, loopTimers, metricsTimers and debounces
	debounces     int             // the debounce timers the engine armed
	rounds        []time.Time     // when each facts round started
	factsTimers   []time.Duration // what the engine armed its facts timer with, in order
	loopTimers    []time.Duration // what the events export loops armed their tick timers with, in order
	metricsTimers []time.Duration // what the metrics export loop armed its tick timers with, in order
	stopOnce      sync.Once
	stopEngine    func() // cancels the engine and waits for RunWith to return
}

// factsClock is the fake clock; it records each timer the engine's setFactsTimer and run and the events and
// metrics export loops create.
type factsClock struct {
	*clocktest.Fake
	h *harness
}

func (c factsClock) NewTimer(d time.Duration) clock.Timer {
	t := c.Fake.NewTimer(d) // before the record, so a spec that sees it can step the clock past it
	pcs := make([]uintptr, 12)
	frames := runtime.CallersFrames(pcs[:runtime.Callers(2, pcs)])
	for first := true; ; {
		f, more := frames.Next()
		if strings.Contains(f.Function, "/internal/clock.") {
			if !more {
				break
			}
			continue
		}
		if !first && !more {
			break
		}
		wasFirst := first
		first = false
		if wasFirst && strings.HasSuffix(f.Function, "engine.(*engine).run") {
			c.h.mu.Lock()
			c.h.debounces++
			c.h.mu.Unlock()
			break
		}
		if strings.HasSuffix(f.Function, "export.(*EventLoop).Run") {
			c.h.mu.Lock()
			c.h.loopTimers = append(c.h.loopTimers, d)
			c.h.mu.Unlock()
			break
		}
		if strings.HasSuffix(f.Function, "export.(*Loop).Run") {
			c.h.mu.Lock()
			c.h.metricsTimers = append(c.h.metricsTimers, d)
			c.h.mu.Unlock()
			break
		}
		if strings.HasSuffix(f.Function, "engine.(*engine).setFactsTimer") {
			caller, _ := frames.Next()
			if !strings.HasSuffix(caller.Function, "engine.(*engine).onFactsTimer") { // a gap re-arm is not a backoff step
				c.h.mu.Lock()
				c.h.factsTimers = append(c.h.factsTimers, d)
				c.h.mu.Unlock()
			}
			break
		}

		if !more {
			break
		}
	}
	return t
}

// run starts the engine on the Config cfg returns for the receiver's URL; facts answers its facts rounds.
func run(cfg func(url string) *memConfig, facts factsFunc) *harness {
	GinkgoHelper()
	return runWith(cfg, facts, runOptions{})
}

// memResource is the resource the harness gives the engine.
var memResource = resource.NewSchemaless(attribute.String("service.name", "mem"))

// upExtra is the harness's Options.Extra: gauge up{instance="mem"}, 1 after an ok facts round, 0 after a
// failed one, none before the first.
func upExtra(r engine.Round) []queries.Sample {
	if r.Outcome == engine.RoundNone {
		return nil
	}
	v := 0.0
	if r.Outcome == engine.RoundOK {
		v = 1
	}
	return []queries.Sample{{Metric: "up", Kind: queries.KindGauge, Value: v, Labels: []queries.Label{{Key: "instance", Value: "mem"}}}}
}

// runOptions change what run gives the engine.
type runOptions struct {
	extra   func(engine.Round) []queries.Sample // replaces upExtra when set
	config  func(*memConfig) engine.Config      // the Config the engine runs on; nil means the memConfig
	windows func(*events.Windows)               // when set, gets the engine's event window states before it runs
	// when set, gets the engine's current events sink and a function that queues records through it
	queue    func(current func() (sink any, enqueue func([]events.Record) bool))
	resource func() *resource.Resource       // replaces the memResource function when set
	logger   func(*slog.Logger) *slog.Logger // wraps the engine's logger when set
	// the engine's Options.StateFile
	stateFile string
}

// runWith is run with o.
func runWith(cfg func(url string) *memConfig, facts factsFunc, o runOptions) *harness {
	GinkgoHelper()
	h := &harness{clk: clocktest.New(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)), srv: otlptest.NewHTTP(nil)}
	DeferCleanup(h.srv.Close)
	DeferCleanup(clock.Set(factsClock{Fake: h.clk, h: h}))
	h.cfg = cfg(h.srv.URL)
	var logger *slog.Logger
	h.rec, logger = logtest.NewAt(slog.LevelInfo)
	if o.logger != nil {
		logger = o.logger(logger)
	}
	gather := func(ctx context.Context, _ settings.Settings) (planner.Facts, error) {
		h.mu.Lock()
		round := len(h.rounds)
		h.rounds = append(h.rounds, h.clk.Now())
		h.mu.Unlock()
		return facts(ctx, round)
	}

	ctx, cancel := context.WithCancel(logctx.Into(context.Background(), logger))
	done := make(chan error, 1)
	var config engine.Config = h.cfg
	if o.config != nil {
		config = o.config(h.cfg)
	}
	extra := o.extra
	if extra == nil {
		extra = upExtra
	}
	opts := engine.Options{
		Config:   config,
		Logger:   logger,
		Resource: func() *resource.Resource { return memResource },
		Rand:     mathrand.New(mathrand.NewPCG(1, 2)), //nolint:gosec // seeded jitter for the test
		Extra:    extra,

		StateFile: o.stateFile,
	}
	if o.resource != nil {
		opts.Resource = o.resource
	}
	go func() { done <- engine.RunWithHooks(ctx, opts, gather, o.windows, o.queue) }()
	h.stopEngine = func() {
		h.stopOnce.Do(func() {
			cancel()
			Eventually(done).WithTimeout(10 * time.Second).Should(Receive(BeNil()))
		})
	}
	DeferCleanup(h.stopEngine)
	Eventually(h.cfg.watchCalls).Should(BeNumerically(">", 0))
	return h
}

// logged counts the log lines that contain every one of texts.
func (h *harness) logged(texts ...string) int { return h.rec.Count(texts...) }

// roundTimes returns when each facts round started.
func (h *harness) roundTimes() []time.Time {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.rounds)
}

// advance moves the fake clock forward in steps of 100 ms until cond holds.
func (h *harness) advance(cond func() bool) {
	GinkgoHelper()
	h.advanceBy(100*time.Millisecond, cond)
}

// advanceBy moves the fake clock forward in steps of step until cond holds.
func (h *harness) advanceBy(step time.Duration, cond func() bool) {
	GinkgoHelper()
	Eventually(func() bool {
		h.clk.Step(step)
		return cond()
	}).WithTimeout(20 * time.Second).WithPolling(2 * time.Millisecond).Should(BeTrue())
}

// timersArmed returns the waits the engine chose for its facts timer so far, without the earlyFactsGap re-arms.
func (h *harness) timersArmed() []time.Duration {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.factsTimers)
}

// eventLoopTimers returns what the events export loops armed their tick timers with so far, in order.
func (h *harness) eventLoopTimers() []time.Duration {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.loopTimers)
}

// exportTick steps the clock by the wait the metrics export loop armed last, and returns once the loop armed its
// next one: the tick starts at its own time, with its whole deadline, and no step lands while it runs.
func (h *harness) exportTick() {
	GinkgoHelper()
	metricsTimers := func() []time.Duration {
		h.mu.Lock()
		defer h.mu.Unlock()
		return slices.Clone(h.metricsTimers)
	}
	Eventually(metricsTimers).ShouldNot(BeEmpty())
	armed := metricsTimers()
	h.clk.Step(armed[len(armed)-1])
	Eventually(metricsTimers).WithTimeout(10 * time.Second).Should(HaveLen(len(armed) + 1))
}

// debounceTimers counts the debounce timers the engine armed.
func (h *harness) debounceTimers() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.debounces
}

// change notifies the engine, lets the debounce pass and returns once the engine has read the settings.
func (h *harness) change() {
	GinkgoHelper()
	Eventually(h.cfg.watching).Should(BeTrue())
	n := h.cfg.settingsCalls()
	h.cfg.Notify()
	// Every debounce timer but the one of the first notification ends in one Settings call.
	Eventually(func() bool { return h.debounceTimers() > h.cfg.settingsCalls()-1 }).Should(BeTrue())
	h.clk.Step(engine.Debounce)
	Eventually(h.cfg.settingsCalls).Should(BeNumerically(">", n))
}

// reload is change twice: the second notification starts only after the first one's reload is done.
func (h *harness) reload() {
	GinkgoHelper()
	h.change()
	h.change()
}

// panicExporter makes the exporter constructor panic while panics, decremented at each call, stays at 0 or above:
// a panic in a reload past its digest.
func panicExporter(panics *atomic.Int32) {
	DeferCleanup(engine.SetNewExporter(func(ctx context.Context, s settings.Exporter, read sources.ReadFile) (*export.Exporter, error) {
		if panics.Add(-1) >= 0 {
			panic("exporter broke")
		}
		return export.NewExporter(ctx, s, read)
	}))
}

// lastValue returns the last value of the series of name whose attributes include want.
func (h *harness) lastValue(name string, want map[string]string) (float64, bool) {
	return last(h.srv, name, want)
}

// has reports whether the last value of the series of name with want is value.
func (h *harness) has(name string, want map[string]string, value float64) func() bool {
	return func() bool {
		v, ok := h.lastValue(name, want)
		return ok && v == value
	}
}

// requests returns the requests received so far.
func (h *harness) requests() []otlptest.Request { return h.srv.Requests() }

// point is one exported data point.
type point struct {
	attrs map[string]string
	value float64
	at    time.Time
	start uint64 // StartTimeUnixNano
}

func attrMap(kvs []*commonpb.KeyValue) map[string]string {
	out := make(map[string]string, len(kvs))
	for _, kv := range kvs {
		switch v := kv.GetValue().GetValue().(type) {
		case *commonpb.AnyValue_StringValue:
			out[kv.GetKey()] = v.StringValue
		case *commonpb.AnyValue_IntValue:
			out[kv.GetKey()] = strconv.FormatInt(v.IntValue, 10)
		default:
			out[kv.GetKey()] = kv.GetValue().String()
		}
	}
	return out
}

func numberValue(p *metricpb.NumberDataPoint) float64 {
	if v, ok := p.GetValue().(*metricpb.NumberDataPoint_AsInt); ok {
		return float64(v.AsInt)
	}
	return p.GetAsDouble()
}

// requestPoints returns the data points of the metric called name in req.
func requestPoints(req otlptest.Request, name string) []point {
	var out []point
	for _, m := range otlptest.MetricsOf(req) {
		if m.GetName() != name {
			continue
		}
		dps := append(m.GetGauge().GetDataPoints(), m.GetSum().GetDataPoints()...)
		for _, dp := range dps {
			out = append(out, point{
				attrs: attrMap(dp.GetAttributes()), value: numberValue(dp), at: req.Received, start: dp.GetStartTimeUnixNano(),
			})
		}
	}
	return out
}

// points returns the data points of the metric called name in the requests received at or after since, in order.
func points(srv *otlptest.Server, name string, since time.Time) []point {
	var out []point
	for _, req := range srv.Requests() {
		if req.Received.Before(since) {
			continue
		}
		out = append(out, requestPoints(req, name)...)
	}
	return out
}

// last returns the last value of the series of name whose attributes include want.
func last(srv *otlptest.Server, name string, want map[string]string) (float64, bool) {
	value, found := 0.0, false
	for _, p := range points(srv, name, time.Time{}) {
		if matches(p.attrs, want) {
			value, found = p.value, true
		}
	}
	return value, found
}

// metricNames lists the names of the metrics received, sorted.
func metricNames(srv *otlptest.Server) []string {
	seen := map[string]bool{}
	for _, m := range otlptest.MetricsOf(srv.Requests()...) {
		seen[m.GetName()] = true
	}
	return slices.Sorted(maps.Keys(seen))
}

// attrValues returns the value of the attribute key of each of pts.
func attrValues(pts []point, key string) []string {
	out := make([]string, 0, len(pts))
	for _, p := range pts {
		out = append(out, p.attrs[key])
	}
	return out
}

// values returns the value of each of pts.
func values(pts []point) []float64 {
	out := make([]float64, 0, len(pts))
	for _, p := range pts {
		out = append(out, p.value)
	}
	return out
}

func matches(attrs, want map[string]string) bool {
	for k, v := range want {
		if attrs[k] != v {
			return false
		}
	}
	return true
}

var _ = Describe("FileConfig", func() {
	It("fails with fs.ErrNotExist when the settings file is missing", func() {
		_, _, err := engine.FileConfig(filepath.Join(GinkgoT().TempDir(), "absent.yaml")).Settings()
		Expect(err).To(MatchError(fs.ErrNotExist))
	})

	It("resolves logs.directory", func() {
		dir := GinkgoT().TempDir()
		write := func(logsDir string) string {
			p := filepath.Join(dir, "settings.yaml")
			data := "postgres: {host: db, user: monitor}\nexporter: {endpoint: http://c/v1/metrics}\n" +
				"logs: {directory: " + logsDir + ", endpoint: http://c/v1/logs}\n"
			Expect(os.WriteFile(p, []byte(data), 0o600)).To(Succeed())
			return p
		}

		s, _, err := engine.FileConfig(write("logs")).Settings()
		Expect(err).NotTo(HaveOccurred())
		Expect(s.Logs.Directory).To(Equal(filepath.Join(dir, "logs")))

		s, _, err = engine.FileConfig(write("/var/log/pg")).Settings()
		Expect(err).NotTo(HaveOccurred())
		Expect(s.Logs.Directory).To(Equal("/var/log/pg"))
	})

	It("notifies once for a relative path beside its queries file", func() {
		dir := GinkgoT().TempDir()
		wd, err := os.Getwd()
		Expect(err).NotTo(HaveOccurred())
		rel, err := filepath.Rel(wd, dir)
		Expect(err).NotTo(HaveOccurred())

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var count atomic.Int32
		done := make(chan error, 1)
		go func() {
			done <- engine.FileConfig(filepath.Join(rel, "settings.yaml")).Watch(ctx,
				func() []string { return []string{filepath.Join(dir, "queries.yaml")} }, func() { count.Add(1) })
		}()
		Eventually(count.Load, 5*time.Second).Should(Equal(int32(1)))
		Consistently(count.Load, 200*time.Millisecond).Should(Equal(int32(1)))
		cancel()
		Eventually(done, 5*time.Second).Should(Receive(BeNil()))
	})
})

var _ = Describe("An engine on an in-memory Config", func() {
	generation := func(g string) map[string]string { return map[string]string{"generation": g} }

	It("reloads once, Debounce after the first change of a burst", func() {
		h := run(func(url string) *memConfig { return newMemConfig(httpSettings(url), httpFiles()) }, unreachable)
		h.reload()
		n, armed := h.cfg.settingsCalls(), h.debounceTimers()

		for range 10 {
			h.cfg.Notify()
		}
		Eventually(h.debounceTimers).Should(Equal(armed + 1))
		h.clk.Step(engine.Debounce / 2)
		Consistently(h.cfg.settingsCalls, 50*time.Millisecond).Should(Equal(n))
		// A change inside the window must not postpone the reload past Debounce after the first one.
		h.cfg.Notify()
		Consistently(h.cfg.settingsCalls, 50*time.Millisecond).Should(Equal(n))
		h.clk.Step(engine.Debounce/2 - time.Millisecond)
		Consistently(h.cfg.settingsCalls, 50*time.Millisecond).Should(Equal(n))
		h.clk.Step(time.Millisecond)

		Eventually(h.cfg.settingsCalls).Should(Equal(n + 1))
		Expect(h.debounceTimers()).To(Equal(armed + 1))
	})

	It("drops the load series of a source that leaves the configuration at the next export", func() {
		h := run(func(url string) *memConfig {
			files := httpFiles()
			files["/mem/extra.yaml"] = gamma
			doc := strings.Replace(httpSettings(url), "  - /mem/queries.yaml\n", "  - /mem/queries.yaml\n  - /mem/extra.yaml\n", 1)
			return newMemConfig(doc, files)
		}, unreachable)
		extra := map[string]string{"source": "/mem/extra.yaml"}
		h.advance(h.has("pgotlp_config_loads_total", map[string]string{"source": "/mem/extra.yaml", "outcome": "ok"}, 1))

		h.cfg.set(func() { h.cfg.doc = strings.Replace(h.cfg.doc, "  - /mem/extra.yaml\n", "", 1) })
		h.reload()
		h.advance(h.has("pgotlp_config_info", generation("2"), 1))
		since := len(h.requests())
		h.advance(func() bool { return len(h.requests()) > since })

		var left []point
		for _, p := range requestPoints(h.requests()[len(h.requests())-1], "pgotlp_config_loads_total") {
			if matches(p.attrs, extra) {
				left = append(left, p)
			}
		}
		Expect(left).To(BeEmpty())
	})

	It("reloads on a settings or sources change and not on identical bytes", func() {
		h := run(func(url string) *memConfig { return newMemConfig(httpSettings(url), httpFiles()) }, unreachable)
		loads := map[string]string{"source": "mem", "outcome": "ok"}
		h.advance(h.has("pgotlp_config_loads_total", loads, 1))
		h.advance(h.has("pgotlp_config_info", generation("1"), 1))

		h.reload()
		since := len(h.requests())
		h.advance(func() bool { return len(h.requests()) > since+1 })
		value, _ := h.lastValue("pgotlp_config_loads_total", loads)
		Expect(value).To(Equal(1.0), "identical bytes load nothing")

		h.cfg.set(func() { h.cfg.doc += "# same settings, other bytes\n" })
		h.reload()
		h.advance(h.has("pgotlp_config_loads_total", loads, 2))
		Expect(h.logged(`msg="configuration applied"`)).To(Equal(1), "the same settings make no generation")

		h.cfg.set(func() { h.cfg.files["/mem/queries.yaml"] = alphaBeta + gamma })
		h.reload()
		h.advance(h.has("pgotlp_config_info", generation("2"), 1))

		h.cfg.set(func() { h.cfg.doc = strings.Replace(h.cfg.doc, "defaultInterval: 30s", "defaultInterval: 45s", 1) })
		h.reload()
		h.advance(h.has("pgotlp_config_info", generation("3"), 1))
		Expect(h.logged(`msg="configuration applied"`)).To(Equal(3))
	})

	It("keeps the pool when only the query intervals change", func() {
		h := run(func(url string) *memConfig { return newMemConfig(httpSettings(url), httpFiles()) }, primary)
		h.advance(func() bool { return h.logged(`msg="plan updated"`) == 1 && len(h.timersArmed()) == 2 })
		timers := len(h.timersArmed())
		atOnce := func() (n int) { // the facts timers armed since for 0, which a new pool does
			for _, d := range h.timersArmed()[timers:] {
				if d == 0 {
					n++
				}
			}
			return n
		}

		h.cfg.set(func() { h.cfg.doc = strings.Replace(h.cfg.doc, "defaultInterval: 30s", "defaultInterval: 45s", 1) })
		h.change()
		h.advance(h.has("pgotlp_query_interval_seconds", map[string]string{"query": "alpha"}, 45))
		Expect(atOnce()).To(BeZero(), "a kept pool arms no facts timer at once")
		rounds := len(h.roundTimes())

		h.cfg.set(func() { h.cfg.doc = strings.Replace(h.cfg.doc, "port: 1\n", "port: 2\n", 1) })
		h.reload()
		Eventually(atOnce).Should(Equal(1), "a new pool arms the timer at once")
		h.advance(func() bool { return len(h.roundTimes()) > rounds })
	})

	It("keeps the last good configuration when the settings become invalid", func() {
		h := run(func(url string) *memConfig { return newMemConfig(httpSettings(url), httpFiles()) }, primary)
		alpha := map[string]string{"query": "alpha"}
		h.advance(h.has("pgotlp_query_interval_seconds", alpha, 30))

		h.cfg.set(func() { h.cfg.doc = "bogus: 1\n" })
		h.reload()
		Expect(h.logged("invalid configuration, keeping the one in force")).To(Equal(1))
		since := time.Now()
		h.advance(func() bool { return len(points(h.srv, "pgotlp_query_interval_seconds", since)) > 0 })
		Expect(attrValues(points(h.srv, "pgotlp_config_info", since), "generation")).To(HaveEach("1"))
		Expect(attrValues(points(h.srv, "pgotlp_query_interval_seconds", since), "query")).To(ContainElement("alpha"))
	})

	It("logs a not-ready reason once at info, keeps the configuration in force and counts no load", func() {
		h := run(func(url string) *memConfig { return newMemConfig(httpSettings(url), httpFiles()) }, primary)
		alpha := map[string]string{"query": "alpha"}
		h.advance(h.has("pgotlp_query_interval_seconds", alpha, 30))
		loads := map[string]string{"source": "mem", "outcome": "ok"}
		before, _ := h.lastValue("pgotlp_config_loads_total", loads)

		for _, reason := range []string{"reason one", "reason one", "reason two", "reason two", "reason one"} {
			h.cfg.set(func() { h.cfg.notReady = reason })
			h.reload()
		}
		Expect(h.logged("configuration not ready, waiting", "reason one")).To(Equal(2))
		Expect(h.logged("configuration not ready, waiting", "reason two")).To(Equal(1))
		Expect(h.logged("configuration not ready, waiting", `level=INFO`)).To(Equal(3), "logged at info")
		Expect(h.logged("invalid configuration")).To(BeZero())
		Expect(h.logged("no configuration")).To(BeZero())

		h.cfg.set(func() { h.cfg.notReady = "" })
		h.reload()
		h.advance(h.has("pgotlp_query_interval_seconds", alpha, 30))
		after, _ := h.lastValue("pgotlp_config_loads_total", loads)
		Expect(after).To(Equal(before), "a not-ready input counts no load, and the same settings load nothing")
		for _, outcome := range []string{"error", "denied"} {
			_, counted := h.lastValue("pgotlp_config_loads_total", map[string]string{"source": "mem", "outcome": outcome})
			Expect(counted).To(BeFalse(), outcome)
		}
		Expect(h.logged(`msg="configuration applied"`)).To(Equal(1), "the configuration in force was kept")
	})

	It("idles on ErrNoConfiguration, logs its reason once per change and resumes", func() {
		var hold atomic.Bool // set, a facts round waits for release
		release := make(chan struct{})
		h := run(func(url string) *memConfig { return newMemConfig(httpSettings(url), httpFiles()) },
			func(ctx context.Context, round int) (planner.Facts, error) {
				if hold.Load() {
					select {
					case <-release:
					case <-ctx.Done():
						return planner.Facts{}, ctx.Err()
					}
				}
				return primary(ctx, round)
			})
		h.advance(h.has("up", map[string]string{"instance": "mem"}, 1))

		for _, reason := range []string{"reason one", "reason one", "reason two", "reason two", "reason one"} {
			h.cfg.set(func() { h.cfg.noConfig = reason })
			h.reload()
		}
		Expect(h.logged("reason one")).To(Equal(2))
		Expect(h.logged("reason two")).To(Equal(1))
		Expect(h.cfg.Files()).To(BeEmpty())

		// Each step leaves the export loop time to export, so a tick does not miss its deadline.
		idle := len(h.requests())
		for range 30 {
			h.clk.Step(100 * time.Millisecond)
			time.Sleep(20 * time.Millisecond)
		}
		Expect(len(h.requests())).To(BeNumerically("<=", idle+1), "the export loop stops; one export may have been in flight")

		hold.Store(true)
		h.cfg.set(func() { h.cfg.noConfig = "" })
		h.change() // the round the reload starts holds the control goroutine
		resumed := len(h.requests())
		h.advance(func() bool { return len(h.requests()) >= resumed+2 })
		for _, req := range h.requests()[resumed:] {
			Expect(requestPoints(req, "up")).To(BeEmpty(), "the idle forgot the facts round")
		}

		close(release)
		h.advance(func() bool {
			reqs := h.requests()
			up := requestPoints(reqs[len(reqs)-1], "up")
			return len(up) > 0 && up[0].value == 1
		})
		Expect(h.logged(`msg="configuration applied"`)).To(Equal(2))

		h.cfg.set(func() { h.cfg.noConfig = "reason one" })
		h.reload()
		Expect(h.logged("reason one")).To(Equal(3))
	})

	It("marks a denied source denied and keeps its last good version", func() {
		h := run(func(url string) *memConfig { return newMemConfig(httpSettings(url), httpFiles()) }, primary)
		alpha := map[string]string{"query": "alpha"}
		h.advance(h.has("pgotlp_query_interval_seconds", alpha, 30))

		h.cfg.set(func() { h.cfg.fileErrs["/mem/queries.yaml"] = sources.ErrDenied })
		h.reload()
		h.advance(h.has("pgotlp_config_loads_total", map[string]string{"source": "/mem/queries.yaml", "outcome": "denied"}, 1))
		Expect(h.logged("query source denied", `source=/mem/queries.yaml`, `usingPrevious=true`)).To(Equal(1))
		since := time.Now()
		h.advance(func() bool { return len(points(h.srv, "pgotlp_query_interval_seconds", since)) > 0 })
		Expect(attrValues(points(h.srv, "pgotlp_query_interval_seconds", since), "query")).To(ContainElement("alpha"))
	})

	It("reads sources, the password, headers and TLS material through Config.ReadFile only", func() {
		h := run(func(string) *memConfig { return newMemConfig(memSettings, memFiles()) }, primary)
		h.advance(func() bool { return h.cfg.readCount("/mem/pw") > 0 })
		Expect(h.cfg.readNames()).To(ConsistOf(
			"/mem/queries.yaml", "/mem/pw", "/mem/headers", "/mem/ca.pem", "/mem/tls.crt", "/mem/tls.key"))
		Expect(h.logged("configuration applied")).To(Equal(1))
	})

	It("watches the files of the configuration in force", func() {
		h := run(func(string) *memConfig { return newMemConfig(memSettings, memFiles()) }, unreachable)
		Eventually(h.cfg.Files).Should(ConsistOf(
			"/mem/queries.yaml", "/mem/pw", "/mem/headers", "/mem/ca.pem", "/mem/tls.crt", "/mem/tls.key"))

		h.cfg.set(func() {
			h.cfg.files["/mem/other.yaml"] = gamma
			h.cfg.doc = strings.Replace(h.cfg.doc, "/mem/queries.yaml", "/mem/other.yaml", 1)
		})
		h.reload()
		Expect(h.logged("configuration applied")).To(Equal(2))
		Expect(h.cfg.Files()).To(ConsistOf(
			"/mem/other.yaml", "/mem/pw", "/mem/headers", "/mem/ca.pem", "/mem/tls.crt", "/mem/tls.key"))
	})

	It("keeps running and restarts a failed Watch while the log handler panics at its error", func() {
		h := runWith(func(url string) *memConfig {
			c := newMemConfig(httpSettings(url), httpFiles())
			c.watchErr = []error{errors.New("watch broke"), errors.New("watch broke again")}
			return c
		}, unreachable, runOptions{logger: func(l *slog.Logger) *slog.Logger {
			return slog.New(logtest.PanicAt("watch the configuration", l.Handler()))
		}})
		Eventually(h.cfg.watchCalls).Should(Equal(1))
		Eventually(func() int { return h.logged("recovered from a panic") }).Should(Equal(1))
		// Steps until each retry, since a step before the engine arms its timer would be lost.
		h.advanceBy(time.Second, func() bool { return h.cfg.watchCalls() == 2 })
		h.advanceBy(time.Second, h.cfg.watching)
		Expect(h.cfg.watchCalls()).To(Equal(3))
	})

	It("logs a Watch that returns early and restarts it after 5 s", func() {
		h := run(func(url string) *memConfig {
			c := newMemConfig(httpSettings(url), httpFiles())
			c.watchErr = []error{errors.New("watch broke")}
			return c
		}, unreachable)
		Eventually(func() int { return h.logged("watch broke") }).Should(Equal(1))
		Eventually(func() int { return h.logged("configuration applied") }).Should(Equal(1), "the engine reloads without a watch")
		h.clk.Step(4900 * time.Millisecond)
		Consistently(h.cfg.watchCalls, 200*time.Millisecond).Should(Equal(1))
		h.clk.Step(100 * time.Millisecond)
		Eventually(h.cfg.watching).Should(BeTrue())
		Expect(h.cfg.watchCalls()).To(Equal(2))
	})

	It("stops the export loop on ErrNoConfiguration after the first reload panicked once running", func() {
		files := httpFiles()
		files["/mem/queries.yaml"] = alphaBeta + "empty:\n  query: ''\n"
		h := runWith(func(url string) *memConfig { return newMemConfig(httpSettings(url), files) }, unreachable, runOptions{
			// The commit logs the disabled query after apply started the export loop.
			logger: func(l *slog.Logger) *slog.Logger {
				return slog.New(logtest.PanicAt("query disabled", l.Handler()).Once())
			},
		})
		Eventually(func() int { return h.logged("recovered from a panic") }).Should(Equal(1))
		// The retry a debounce after the panic finds no configuration.
		h.cfg.set(func() { h.cfg.noConfig = "switched off" })
		h.advance(func() bool { return h.logged("switched off") == 1 })

		// Each step leaves the export loop time to export, so a tick does not miss its deadline.
		idle := len(h.requests())
		for range 30 {
			h.clk.Step(100 * time.Millisecond)
			time.Sleep(20 * time.Millisecond)
		}
		Expect(len(h.requests())).To(BeNumerically("<=", idle+1), "the export loop stops; one export may have been in flight")
	})

	It("keeps handling events after a reload panics", func() {
		h := run(func(url string) *memConfig {
			c := newMemConfig(httpSettings(url), httpFiles())
			c.panics = 1
			return c
		}, unreachable)
		Eventually(func() int { return h.logged("recovered from a panic") }).Should(Equal(1))
		h.reload()
		Eventually(func() int { return h.logged(`msg="configuration applied"`) }).Should(Equal(1))
	})

	It("reads each file once per reload", func() {
		h := run(func(url string) *memConfig { return newMemConfig(httpSettings(url), httpFiles()) }, unreachable)
		Eventually(func() int { return h.logged(`msg="configuration applied"`) }).Should(Equal(1))
		Expect(h.cfg.settingsCalls()).To(Equal(1))
		Expect(h.cfg.readCount("/mem/queries.yaml")).To(Equal(1))
		Expect(h.cfg.readCount("/mem/headers")).To(Equal(1))
	})

	It("applies a configuration whose exporter file fails its second read", func() {
		h := run(func(url string) *memConfig {
			c := newMemConfig(httpSettings(url), httpFiles())
			c.readFails = map[string]int{"/mem/headers": 2}
			return c
		}, unreachable)
		// Without a step of the clock, no debounce ends in a second reload that reads the file again.
		Eventually(func() int { return h.logged(`msg="configuration applied"`) }).Should(Equal(1))
		Expect(h.logged("create the exporter")).To(Equal(0))
	})

	It("applies the same input again after a reload panics past the digest", func() {
		var panics atomic.Int32
		panics.Store(1)
		panicExporter(&panics)
		h := run(func(url string) *memConfig { return newMemConfig(httpSettings(url), httpFiles()) }, unreachable)
		Eventually(func() int { return h.logged("recovered from a panic") }).Should(Equal(1))
		h.reload()
		Eventually(func() int { return h.logged(`msg="configuration applied"`) }).Should(Equal(1))
	})

	It("reloads the same input again a debounce after a reload panics, with no change notification", func() {
		var panics atomic.Int32
		panicExporter(&panics)
		h := run(func(url string) *memConfig { return newMemConfig(httpSettings(url), httpFiles()) }, unreachable)
		Eventually(func() int { return h.logged(`msg="configuration applied"`) }).Should(Equal(1))
		h.cfg.set(func() { h.cfg.doc = strings.Replace(h.cfg.doc, "interval: 1s", "interval: 2s", 1) })
		panics.Store(1)
		h.change()
		Eventually(func() int { return h.logged("recovered from a panic") }).Should(Equal(1))
		Eventually(func() bool { return h.debounceTimers() > h.cfg.settingsCalls()-1 }).Should(BeTrue())
		h.clk.Step(engine.Debounce)
		Eventually(func() int { return h.logged(`msg="configuration applied"`) }).Should(Equal(2))
	})

	It("retries a reload that panics every time once per debounce and logs the panic once", func() {
		h := run(func(url string) *memConfig {
			c := newMemConfig(httpSettings(url), httpFiles())
			c.panics = 100
			return c
		}, unreachable)
		Eventually(h.cfg.settingsCalls).Should(Equal(1))
		for i := 1; i <= 3; i++ {
			Eventually(h.debounceTimers).Should(Equal(i))
			h.clk.Step(engine.Debounce)
			Eventually(h.cfg.settingsCalls).Should(Equal(i + 1))
		}
		Consistently(h.cfg.settingsCalls, 200*time.Millisecond).Should(Equal(4))
		Expect(h.logged("recovered from a panic")).To(Equal(1))
	})

	It("counts a reload that panics as an error, not ok", func() {
		var panics atomic.Int32
		panicExporter(&panics)
		h := run(func(url string) *memConfig { return newMemConfig(httpSettings(url), httpFiles()) }, unreachable)
		ok := map[string]string{"source": "mem", "outcome": "ok"}
		failed := map[string]string{"source": "mem", "outcome": "error"}
		h.advance(h.has("pgotlp_config_loads_total", ok, 1))
		n := h.cfg.settingsCalls()
		// Every load from now on builds a new exporter, and panics.
		h.cfg.set(func() { h.cfg.doc = strings.Replace(h.cfg.doc, "interval: 1s", "interval: 2s", 1) })
		panics.Store(1000)
		h.change()
		h.advance(func() bool { return h.cfg.settingsCalls() >= n+3 })
		since := len(h.requests())
		h.advance(func() bool { return len(h.requests()) > since+1 })

		okLoads, _ := h.lastValue("pgotlp_config_loads_total", ok)
		Expect(okLoads).To(Equal(1.0))
		failedLoads, found := h.lastValue("pgotlp_config_loads_total", failed)
		Expect(found).To(BeTrue(), "a panicking reload counts an error")
		Expect(failedLoads).To(BeNumerically(">=", 2))
	})

	It("shuts down the exporter a reload built before it panicked", func() {
		var mu sync.Mutex // guards built
		var built []*export.Exporter
		DeferCleanup(engine.SetNewExporter(func(ctx context.Context, s settings.Exporter, read sources.ReadFile) (*export.Exporter, error) {
			exp, err := export.NewExporter(ctx, s, read)
			if err == nil {
				mu.Lock()
				built = append(built, exp)
				mu.Unlock()
			}
			return exp, err
		}))
		// apply builds the events exporter after the metrics exporter.
		DeferCleanup(engine.SetNewEventsExporter(func(context.Context, settings.Settings, sources.ReadFile) (*export.LogExporter, error) {
			panic("events exporter broke")
		}))
		h := runWith(func(url string) *memConfig {
			files := httpFiles()
			files["/mem/events.yaml"] = "{}\n"
			return newMemConfig(httpSettings(url)+fmt.Sprintf("events:\n  endpoint: %s/v1/logs\n  sources: [/mem/events.yaml]\n", url), files)
		}, unreachable, runOptions{})
		Eventually(func() int { return h.logged("recovered from a panic") }).Should(Equal(1))

		mu.Lock()
		defer mu.Unlock()
		Expect(built).To(HaveLen(1))
		Expect(built[0].Shutdown(context.Background())).To(MatchError(ContainSubstring("exporter is shutdown")),
			"the engine already shut it down")
	})

	It("runs the next facts round after factsWait(1) when a round panics, and keeps handling events", func() {
		h := run(func(url string) *memConfig { return newMemConfig(httpSettings(url), httpFiles()) },
			func(_ context.Context, round int) (planner.Facts, error) {
				if round == 0 {
					panic("gather broke")
				}
				return memPrimary, nil
			})
		h.advance(func() bool { return h.logged("recovered from a panic") == 1 })
		h.advance(func() bool { return len(h.roundTimes()) >= 2 })
		rounds := h.roundTimes()
		wait := engine.FactsWait(1, 30*time.Second)
		// The fake clock runs ahead of the engine, so the gap gets a lower bound and the timer its exact value.
		Expect(rounds[1].Sub(rounds[0])).To(BeNumerically(">=", wait))
		Expect(h.timersArmed()).To(ContainElement(wait))
		h.advance(h.has("up", map[string]string{"instance": "mem"}, 1))

		n := h.cfg.settingsCalls()
		h.reload()
		Expect(h.cfg.settingsCalls()).To(BeNumerically(">", n))
	})

	It("backs off a facts round that gathers but panics after its success path", func() {
		h := run(func(url string) *memConfig { return newMemConfig(httpSettings(url), httpFiles()) },
			func(context.Context, int) (planner.Facts, error) {
				return planner.Facts{Version: memPrimary.Version, Databases: memPrimary.Databases, ChecksErr: panickyError{}}, nil
			})
		h.advance(func() bool { return len(h.roundTimes()) >= 4 })
		gotGaps := gaps(h.roundTimes())
		waits := []time.Duration{time.Second, 2 * time.Second, 4 * time.Second}
		for i, wait := range waits {
			Expect(gotGaps[i]).To(BeNumerically(">=", wait), "gap %d", i)
		}
		Expect(h.timersArmed()).To(ContainElements(waits))
	})

	It("gives Extra a failed round when a facts round panics", func() {
		var sawUp atomic.Bool // the facts func panics only once the test has seen up=1
		h := run(func(url string) *memConfig { return newMemConfig(httpSettings(url), httpFiles()) },
			func(_ context.Context, round int) (planner.Facts, error) {
				if round > 0 && sawUp.Load() {
					panic("gather broke")
				}
				return memPrimary, nil
			})
		h.advance(h.has("up", map[string]string{"instance": "mem"}, 1))
		sawUp.Store(true)
		h.advance(h.has("up", map[string]string{"instance": "mem"}, 0))
	})

	It("restarts a Watch that panics after 5 s", func() {
		h := run(func(url string) *memConfig {
			c := newMemConfig(httpSettings(url), httpFiles())
			c.watchPanics = 1
			return c
		}, unreachable)
		Eventually(func() int { return h.logged("recovered from a panic") }).Should(Equal(1))
		// Logged once the retry timer is armed.
		Eventually(func() int { return h.logged(`msg="watch the configuration"`) }).Should(Equal(1))
		h.clk.Step(4900 * time.Millisecond)
		Consistently(h.cfg.watchCalls, 100*time.Millisecond).Should(Equal(1))
		h.clk.Step(100 * time.Millisecond)
		Eventually(h.cfg.watching).Should(BeTrue())
		Expect(h.cfg.watchCalls()).To(Equal(2))
	})

	It("logs a Watch that keeps returning early once, whatever its error text, and its recovery once", func() {
		h := run(func(url string) *memConfig {
			c := newMemConfig(httpSettings(url), httpFiles())
			c.watchErr = []error{errors.New("watch broke"), errors.New("watch broke again"), errors.New("watch broke")}
			return c
		}, unreachable)
		h.advanceBy(time.Second, func() bool { return h.cfg.watchCalls() == 4 })
		Eventually(h.cfg.watching).Should(BeTrue())
		Eventually(func() int { return h.logged("watching the configuration again") }).Should(Equal(1))
		Expect(h.logged(`error="watch broke"`)).To(Equal(1))
		Expect(h.logged(`error="watch broke again"`)).To(BeZero())
	})

	It("logs failed facts rounds once whatever their messages, and the first success after them", func() {
		h := run(func(url string) *memConfig { return newMemConfig(httpSettings(url), httpFiles()) },
			func(_ context.Context, round int) (planner.Facts, error) {
				if round < 6 {
					return planner.Facts{}, fmt.Errorf("acquire a connection: dial tcp 10.0.0.1:%d: refused", 40000+round)
				}
				return memPrimary, nil
			})
		h.advance(func() bool { return h.logged("gathered facts again") == 1 })
		Expect(h.logged(`msg="gather facts"`)).To(Equal(1))
	})

	It("logs unreadable live checks once until their error changes, and their recovery once", func() {
		h := run(func(url string) *memConfig { return newMemConfig(httpSettings(url), httpFiles()) },
			func(_ context.Context, round int) (planner.Facts, error) {
				f := memPrimary
				switch {
				case round < 3:
					f.ChecksErr = errors.New("check x broke")
				case round == 3:
					f.ChecksErr = errors.New("check y broke")
				}
				return f, nil
			})
		h.advanceBy(time.Second, func() bool { return h.logged("live checks readable again") == 1 })
		Expect(h.logged("some live checks could not be read")).To(Equal(2))
		Expect(h.logged(`error="check x broke"`)).To(Equal(1))
		Expect(h.logged(`error="check y broke"`)).To(Equal(1))
		Expect(len(h.roundTimes())).To(BeNumerically(">=", 5))
	})

	header := func(h *harness, value string) func() bool {
		return func() bool {
			reqs := h.requests()
			return len(reqs) > 0 && reqs[len(reqs)-1].Header.Get("a") == value
		}
	}

	It("rebuilds the exporter when its header file changes and keeps the generation", func() {
		h := run(func(url string) *memConfig { return newMemConfig(httpSettings(url), httpFiles()) }, unreachable)
		h.advance(header(h, "1"))

		h.cfg.set(func() { h.cfg.files["/mem/headers"] = "a=2" })
		h.reload()
		h.advance(header(h, "2"))
		Expect(h.logged("rebuilt the exporters")).To(Equal(1))
		Expect(h.logged(`msg="configuration applied"`)).To(Equal(1))
		h.advance(h.has("pgotlp_config_info", generation("1"), 1))
		Expect(attrValues(points(h.srv, "pgotlp_config_info", time.Time{}), "generation")).To(HaveEach("1"))
	})

	It("keeps the exporter in force when a changed exporter file is invalid", func() {
		h := run(func(url string) *memConfig { return newMemConfig(httpSettings(url), httpFiles()) }, unreachable)
		h.advance(header(h, "1"))

		h.cfg.set(func() { h.cfg.files["/mem/headers"] = "a" })
		h.reload()
		Expect(h.logged(`msg="rebuild the exporters"`)).To(Equal(1))
		since := len(h.requests())
		h.advance(func() bool { return len(h.requests()) >= since+3 })
		for _, req := range h.requests()[since:] {
			Expect(req.Header.Get("a")).To(Equal("1"))
		}
		Expect(h.logged(`msg="rebuild the exporters"`)).To(Equal(1))
	})
})
