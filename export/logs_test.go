package export_test

import (
	"context"
	"math/rand/v2"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"go.opentelemetry.io/otel/attribute"
	otellog "go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/sdk/resource"
	logpb "go.opentelemetry.io/proto/otlp/logs/v1"
	"google.golang.org/grpc/codes"

	"github.com/gabrosys/pgotlp/export"
	"github.com/gabrosys/pgotlp/internal/logctx"
	"github.com/gabrosys/pgotlp/internal/version"
	"github.com/gabrosys/pgotlp/selfmetrics"
	"github.com/gabrosys/pgotlp/settings"
	"github.com/gabrosys/pgotlp/test/otlptest"
)

// eventStart is the event time of the first record events emits.
var eventStart = time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)

func eventSettings(protocol, endpoint string) settings.Settings {
	return settings.Settings{
		Exporter: settings.Exporter{Protocol: protocol, Compression: "gzip", TLS: settings.TLS{MinVersion: "1.2"}},
		Events: &settings.Events{
			Endpoint:             endpoint,
			ExportInterval:       10 * time.Second,
			MaxRecordsPerRequest: 1000,
			Limits:               settings.EventLimits{MaxQueuedBytes: 64 << 20},
			Timeout:              2 * time.Second,
		},
	}
}

// logsEndpoint is the events endpoint of srv for protocol.
func logsEndpoint(protocol string, srv *otlptest.Server) string {
	if protocol == settings.ProtocolHTTP {
		return srv.URL + "/v1/logs"
	}
	return srv.URL
}

func newLogServer(protocol string) *otlptest.Server {
	GinkgoHelper()
	if protocol == settings.ProtocolHTTP {
		return newHTTPServer(nil)
	}
	return newGRPCServer(nil)
}

func newEventsExporter(s settings.Settings) *export.LogExporter {
	GinkgoHelper()
	e, err := export.NewEventsExporter(context.Background(), s, os.ReadFile)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(func(ctx SpecContext) { Expect(e.Shutdown(ctx)).To(Succeed()) })
	return e
}

// emit emits n records through p, each with body {"i": first+i, "v": size bytes}, and returns them
// as records of query q on database app.
func emit(p *export.EventPipeline, first, n, size int) []export.EventRecord {
	GinkgoHelper()
	ctx, buf := export.WithRunBuffer(context.Background())
	for i := first; i < first+n; i++ {
		var r otellog.Record
		r.SetEventName("ev")
		r.SetTimestamp(eventStart.Add(time.Duration(i) * time.Second))
		r.SetObservedTimestamp(eventStart.Add(time.Hour))
		r.SetBody(attribute.MapValue(attribute.Int("i", i), attribute.String("v", strings.Repeat("x", size))))
		r.AddAttributes(attribute.String("db.namespace", "app"))
		p.Logger().Emit(ctx, r)
	}
	// Emitted without a run buffer: no buffer keeps it.
	var r otellog.Record
	r.SetEventName("stray")
	p.Logger().Emit(context.Background(), r)

	recs := buf.Records()
	Expect(recs).To(HaveLen(n))
	out := make([]export.EventRecord, n)
	for i, rec := range recs {
		out[i] = export.EventRecord{Record: rec, Query: "q", Database: "app", Size: size + 20}
	}
	return out
}

// eventHarness runs an EventLoop on the fake clock of a loopHarness, whose self-metrics it reads.
type eventHarness struct {
	*loopHarness
	pipe  *export.EventPipeline
	queue *export.EventQueue
	eloop *export.EventLoop
}

var eventResource = resource.NewWithAttributes("https://opentelemetry.io/schemas/1.43.0", attribute.String("service.name", "pg"))

func newEventHarness(seed uint64) *eventHarness {
	GinkgoHelper()
	h := &eventHarness{loopHarness: newLoopHarness(seed), pipe: export.NewEventPipeline(eventResource)}
	h.queue = export.NewEventQueue(64<<20, h.stats)
	return h
}

func (h *eventHarness) use(e *export.LogExporter, interval time.Duration) {
	h.eloop = export.NewEventLoop(h.queue, e, h.rnd, h.stats, interval, 1000)
}

func (h *eventHarness) start() {
	GinkgoHelper()
	var ctx context.Context
	ctx, h.cancel = context.WithCancel(logctx.Into(context.Background(), h.logger))
	h.done = make(chan error, 1)
	loop := h.eloop
	go func() { h.done <- loop.Run(ctx) }()
	DeferCleanup(h.stop)
}

func (h *eventHarness) enqueue(recs []export.EventRecord) {
	GinkgoHelper()
	Expect(h.queue.Enqueue(recs)).To(BeTrue())
}

// stepUntilRequests steps the clock while the loop waits until srv has n requests, then waits for the loop to idle.
func (h *eventHarness) stepUntilRequests(srv *otlptest.Server, n int) {
	GinkgoHelper()
	h.stepUntilSent(srv, n)
	Eventually(h.clk.HasWaiters, 10*time.Second).Should(BeTrue())
}

// stepUntilSent steps the clock while the loop waits until srv has n requests.
func (h *eventHarness) stepUntilSent(srv *otlptest.Server, n int) {
	GinkgoHelper()
	for i := 0; len(srv.Requests()) < n; i++ {
		Expect(i).To(BeNumerically("<", 300), "no export")
		Eventually(h.clk.HasWaiters, 10*time.Second).Should(BeTrue())
		h.clk.Step(time.Second)
		Eventually(func() bool { return h.clk.HasWaiters() || len(srv.Requests()) >= n }, 10*time.Second).Should(BeTrue())
	}
}

// stepIdle advances the clock by d and waits for the loop to idle again.
func (h *eventHarness) stepIdle(d time.Duration) {
	GinkgoHelper()
	Eventually(h.clk.HasWaiters, 10*time.Second).Should(BeTrue())
	h.clk.Step(d)
	Eventually(h.clk.HasWaiters, 10*time.Second).Should(BeTrue())
}

// logAttrs are the attributes otel.sdk.exporter.log.exported carries for the events exporter sending to srv.
func logAttrs(protocol string, srv *otlptest.Server, extra ...attribute.KeyValue) []attribute.KeyValue {
	GinkgoHelper()
	u, err := url.Parse(srv.URL)
	Expect(err).NotTo(HaveOccurred())
	port, err := strconv.Atoi(u.Port())
	Expect(err).NotTo(HaveOccurred())
	component := "otlp_http_log_exporter"
	if protocol == settings.ProtocolGRPC {
		component = "otlp_grpc_log_exporter"
	}
	return append([]attribute.KeyValue{
		attribute.String("otel.component.type", component),
		attribute.String("otel.component.name", component+"/0"),
		attribute.String("server.address", u.Hostname()),
		attribute.Int("server.port", port),
	}, extra...)
}

// logRecords returns every log record of reqs in order.
func logRecords(reqs []otlptest.Request) []*logpb.LogRecord {
	var out []*logpb.LogRecord
	for _, r := range reqs {
		for _, rl := range r.Logs.GetResourceLogs() {
			for _, sl := range rl.GetScopeLogs() {
				out = append(out, sl.GetLogRecords()...)
			}
		}
	}
	return out
}

// bodyIDs returns the "i" entry of the body of every log record of reqs.
func bodyIDs(reqs []otlptest.Request) []int {
	var ids []int
	for _, lr := range logRecords(reqs) {
		for _, kv := range lr.GetBody().GetKvlistValue().GetValues() {
			if kv.GetKey() == "i" {
				ids = append(ids, int(kv.GetValue().GetIntValue()))
			}
		}
	}
	return ids
}

func seq(from, n int) []int {
	out := make([]int, n)
	for i := range out {
		out[i] = from + i
	}
	return out
}

// resourceOf returns the attributes of the resource of the first resource logs of r as strings.
func resourceOf(r otlptest.Request) map[string]string {
	out := map[string]string{}
	for _, kv := range r.Logs.GetResourceLogs()[0].GetResource().GetAttributes() {
		out[kv.GetKey()] = kv.GetValue().GetStringValue()
	}
	return out
}

var _ = Describe("Events export", func() {
	It("returns an error for an interval that is not positive", func(ctx SpecContext) {
		srv := newLogServer(settings.ProtocolHTTP)
		h := newEventHarness(1)
		h.use(newEventsExporter(eventSettings(settings.ProtocolHTTP, logsEndpoint(settings.ProtocolHTTP, srv))), 0)
		Expect(h.eloop.Run(ctx)).To(MatchError(ContainSubstring("interval")))
	})

	It("logs no failure for an export a stop cuts short (http)", func() {
		srv := newLogServer(settings.ProtocolHTTP)
		block := make(chan struct{})
		DeferCleanup(func() { close(block) })
		srv.Respond(otlptest.Response{Block: block}, otlptest.Response{})
		h := newEventHarness(1)
		h.use(newEventsExporter(eventSettings(settings.ProtocolHTTP, logsEndpoint(settings.ProtocolHTTP, srv))), 10*time.Second)
		h.enqueue(emit(h.pipe, 0, 2, 1))
		h.start()
		h.stepUntilSent(srv, 1)

		h.stop()
		Expect(h.logged()).NotTo(ContainElement(ContainSubstring(`msg="export events"`)))
	})

	It("delivered: takes a 200 whose body does not decode as accepted and sends its records once (http)", func() {
		srv := newLogServer(settings.ProtocolHTTP)
		srv.Respond(otlptest.Response{Body: []byte("not a protobuf message")})
		h := newEventHarness(1)
		h.use(newEventsExporter(eventSettings(settings.ProtocolHTTP, logsEndpoint(settings.ProtocolHTTP, srv))), 2*time.Second)
		h.enqueue(emit(h.pipe, 0, 2, 1))
		h.start()

		h.stepUntilRequests(srv, 1)
		for range 3 {
			h.stepIdle(2 * time.Second)
		}
		Expect(srv.Requests()).To(HaveLen(1))
	})

	for _, protocol := range []string{settings.ProtocolHTTP, settings.ProtocolGRPC} {
		It("record: sends each record with its fields and the metrics' resource and scope ("+protocol+")", func() {
			srv := newLogServer(protocol)
			res := resource.NewWithAttributes("https://opentelemetry.io/schemas/1.43.0",
				attribute.String("service.name", "pg"), attribute.String("deployment.environment.name", "test"))
			h := newEventHarness(1)
			h.pipe = export.NewEventPipeline(res)
			h.use(newEventsExporter(eventSettings(protocol, logsEndpoint(protocol, srv))), 10*time.Second)
			h.enqueue(emit(h.pipe, 0, 2, 1))
			h.start()

			h.stepUntilRequests(srv, 1)

			reqs := srv.Requests()
			Expect(reqs).To(HaveLen(1))
			rl := reqs[0].Logs.GetResourceLogs()
			Expect(rl).To(HaveLen(1))
			want := map[string]string{}
			for _, kv := range res.Attributes() {
				want[string(kv.Key)] = kv.Value.AsString()
			}
			Expect(resourceOf(reqs[0])).To(Equal(want))
			Expect(rl[0].GetSchemaUrl()).To(Equal(res.SchemaURL()))
			Expect(rl[0].GetScopeLogs()).To(HaveLen(1))
			scope := rl[0].GetScopeLogs()[0].GetScope()
			Expect(scope.GetName()).To(Equal(export.ScopeName))
			Expect(scope.GetVersion()).To(Equal(version.Version))
			Expect(scope.GetAttributes()).To(BeEmpty())

			recs := logRecords(reqs)
			Expect(recs).To(HaveLen(2))
			for i, lr := range recs {
				Expect(lr.GetEventName()).To(Equal("ev"))
				Expect(lr.GetTimeUnixNano()).To(Equal(uint64(eventStart.Add(time.Duration(i) * time.Second).UnixNano())))
				Expect(lr.GetObservedTimeUnixNano()).To(Equal(uint64(eventStart.Add(time.Hour).UnixNano())))
				Expect(int32(lr.GetSeverityNumber())).To(BeZero())
				Expect(lr.GetSeverityText()).To(BeEmpty())
				Expect(lr.GetAttributes()).To(HaveLen(1))
				Expect(lr.GetAttributes()[0].GetKey()).To(Equal("db.namespace"))
				Expect(lr.GetAttributes()[0].GetValue().GetStringValue()).To(Equal("app"))
			}
			Expect(bodyIDs(reqs)).To(Equal([]int{0, 1}))
		})

		It("env: ignores OTEL_EXPORTER_OTLP_LOGS_ENDPOINT and OTEL_EXPORTER_OTLP_LOGS_HEADERS ("+protocol+")", func() {
			junkEnv(GinkgoT().TempDir())
			GinkgoT().Setenv("OTEL_EXPORTER_OTLP_LOGS_ENDPOINT", "http://127.0.0.1:1/junk")
			GinkgoT().Setenv("OTEL_EXPORTER_OTLP_LOGS_HEADERS", "x-junk=1")
			srv := newLogServer(protocol)
			h := newEventHarness(1)
			h.use(newEventsExporter(eventSettings(protocol, logsEndpoint(protocol, srv))), 10*time.Second)
			h.enqueue(emit(h.pipe, 0, 2, 1))
			h.start()

			h.stepUntilRequests(srv, 1)

			reqs := srv.Requests()
			Expect(reqs).To(HaveLen(1))
			if protocol == settings.ProtocolHTTP {
				Expect(reqs[0].Path).To(Equal("/v1/logs"))
			}
			Expect(reqs[0].Header.Get("X-Junk")).To(BeEmpty())
			Expect(reqs[0].Records()).To(Equal(2))
		})

		It("transport: gzip by default, none with compression none, and the headers file's entries ("+protocol+")", func() {
			dir := GinkgoT().TempDir()
			srv := newLogServer(protocol)
			s := eventSettings(protocol, logsEndpoint(protocol, srv))
			s.Exporter.HeadersFile = writeFile(dir, "headers", []byte("Authorization=Bearer%20one, x-tenant = a\n"))
			h := newEventHarness(1)
			h.use(newEventsExporter(s), 10*time.Second)
			h.enqueue(emit(h.pipe, 0, 1, 1))
			h.start()
			h.stepUntilRequests(srv, 1)
			h.stop()

			plain := eventSettings(protocol, logsEndpoint(protocol, srv))
			plain.Exporter.Compression = "none"
			h.use(newEventsExporter(plain), 10*time.Second)
			h.enqueue(emit(h.pipe, 1, 1, 1))
			h.start()
			h.stepUntilRequests(srv, 2)

			reqs := srv.Requests()
			Expect(reqs).To(HaveLen(2))
			Expect(reqs[0].ContentEncoding).To(Equal("gzip"))
			Expect(reqs[0].Header.Get("Authorization")).To(Equal("Bearer one"))
			Expect(reqs[0].Header.Get("X-Tenant")).To(Equal("a"))
			Expect(reqs[1].ContentEncoding).To(Or(BeEmpty(), Equal("identity")))
			Expect(reqs[1].Header.Get("X-Tenant")).To(BeEmpty())
			Expect(bodyIDs(reqs)).To(Equal([]int{0, 1}))
		})

		It("transient: keeps the records of a failed tick and delivers them at the next ("+protocol+")", func() {
			srv := newLogServer(protocol)
			fail := otlptest.Response{HTTPStatus: http.StatusServiceUnavailable}
			// The SDK retries until its retry time or the export deadline, whichever comes first.
			errorTypes := []string{"503", "timeout"}
			if protocol == settings.ProtocolGRPC {
				fail = otlptest.Response{Code: codes.Unavailable}
				errorTypes = []string{"Unavailable", "timeout"}
			}
			srv.Respond(fail)
			s := eventSettings(protocol, logsEndpoint(protocol, srv))
			s.Events.ExportInterval, s.Events.Timeout = 2*time.Second, time.Second
			h := newEventHarness(1)
			h.use(newEventsExporter(s), 2*time.Second)
			h.enqueue(emit(h.pipe, 0, 3, 10))
			h.start()

			h.stepUntilRequests(srv, 1)
			Eventually(func() float64 {
				n := 0.0
				for _, t := range errorTypes {
					n += h.value("otel.sdk.exporter.log.exported", logAttrs(protocol, srv, attribute.String("error.type", t))...)
				}
				return n
			}, 10*time.Second).Should(Equal(3.0))
			Expect(h.value("pgotlp_event_queue_bytes")).To(Equal(90.0))
			failed := len(srv.Requests())

			srv.Respond()
			h.stepUntilRequests(srv, failed+1)

			reqs := srv.Requests()
			Expect(reqs).To(HaveLen(failed + 1))
			Expect(bodyIDs(reqs[failed:])).To(Equal([]int{0, 1, 2}))
			Expect(h.value("pgotlp_event_queue_bytes")).To(BeZero())
			Expect(h.value("otel.sdk.exporter.log.exported", logAttrs(protocol, srv)...)).To(Equal(3.0))
		})

		It("permanent: drops the records of a refused request and counts them per query ("+protocol+")", func() {
			srv := newLogServer(protocol)
			fail := otlptest.Response{HTTPStatus: http.StatusBadRequest}
			errorType := "400"
			if protocol == settings.ProtocolGRPC {
				fail = otlptest.Response{Code: codes.InvalidArgument}
				errorType = "InvalidArgument"
			}
			srv.Respond(fail)
			h := newEventHarness(1)
			h.use(newEventsExporter(eventSettings(protocol, logsEndpoint(protocol, srv))), 10*time.Second)
			h.enqueue(emit(h.pipe, 0, 4, 10))
			h.start()

			h.stepUntilRequests(srv, 1)
			Eventually(func() float64 {
				return h.value("pgotlp_event_records_dropped_total",
					attribute.String("query", "q"), attribute.String("database", "app"), attribute.String("reason", "export"))
			}).Should(Equal(4.0))
			Expect(h.value("pgotlp_event_queue_bytes")).To(BeZero())
			Expect(h.value("otel.sdk.exporter.log.exported", logAttrs(protocol, srv, attribute.String("error.type", errorType))...)).To(Equal(4.0))

			srv.Respond()
			h.stepIdle(10 * time.Second)
			Consistently(srv.Requests, 200*time.Millisecond).Should(HaveLen(1))
		})

		It("permanent: counts no drop under a query that left the plan ("+protocol+")", func() {
			srv := newLogServer(protocol)
			fail := otlptest.Response{HTTPStatus: http.StatusBadRequest}
			if protocol == settings.ProtocolGRPC {
				fail = otlptest.Response{Code: codes.InvalidArgument}
			}
			srv.Respond(fail)
			h := newEventHarness(1)
			h.use(newEventsExporter(eventSettings(protocol, logsEndpoint(protocol, srv))), 10*time.Second)
			h.enqueue(emit(h.pipe, 0, 4, 10))
			h.stats.RetainEvents(map[selfmetrics.QueryDatabase]bool{{Query: "other", Database: "app"}: true})
			h.start()

			h.stepUntilRequests(srv, 1)
			Eventually(func() float64 { return h.value("pgotlp_event_queue_bytes") }).Should(BeZero())
			dropped, _ := h.collect()["pgotlp_event_records_dropped_total"].Data.(metricdata.Sum[int64])
			Expect(dropped.DataPoints).To(BeEmpty())
		})

		It("partial success: counts rejected records and resends none ("+protocol+")", func() {
			srv := newLogServer(protocol)
			srv.Respond(otlptest.Response{Rejected: 3, Message: "bad"}, otlptest.Response{})
			h := newEventHarness(1)
			h.use(newEventsExporter(eventSettings(protocol, logsEndpoint(protocol, srv))), 10*time.Second)
			h.enqueue(emit(h.pipe, 0, 10, 1))
			h.start()

			h.stepUntilRequests(srv, 1)
			Eventually(func() float64 {
				return h.value("otel.sdk.exporter.log.exported", logAttrs(protocol, srv, attribute.String("error.type", "rejected"))...)
			}).Should(Equal(3.0))
			Expect(h.value("otel.sdk.exporter.log.exported", logAttrs(protocol, srv)...)).To(Equal(7.0))
			Expect(h.value("pgotlp_event_queue_bytes")).To(BeZero())

			h.stepIdle(10 * time.Second)
			h.stepIdle(10 * time.Second)
			Consistently(srv.Requests, 200*time.Millisecond).Should(HaveLen(1))
		})

		It("shutdown: sends the queued records in one last export ("+protocol+")", func() {
			srv := newLogServer(protocol)
			h := newEventHarness(1)
			h.use(newEventsExporter(eventSettings(protocol, logsEndpoint(protocol, srv))), 100*time.Second)
			h.start()
			Eventually(h.clk.HasWaiters).Should(BeTrue())
			h.enqueue(emit(h.pipe, 0, 5, 1))

			h.stop()

			reqs := srv.Requests()
			Expect(reqs).To(HaveLen(1))
			Expect(bodyIDs(reqs)).To(Equal(seq(0, 5)))
		})

		It("shutdown: returns within the per-attempt timeout when the collector doesn't answer ("+protocol+")", func() {
			srv := newLogServer(protocol)
			block := make(chan struct{})
			DeferCleanup(func() { close(block) })
			srv.Respond(otlptest.Response{Block: block})
			s := eventSettings(protocol, logsEndpoint(protocol, srv))
			s.Events.Timeout = 500 * time.Millisecond
			h := newEventHarness(1)
			h.use(newEventsExporter(s), 100*time.Second)
			h.start()
			Eventually(h.clk.HasWaiters).Should(BeTrue())
			h.enqueue(emit(h.pipe, 0, 5, 1))

			start := time.Now()
			h.cancel()
			// Below the 5 s shutdown timeout and the 90 s export timeout, so only the per-attempt timeout ends it.
			Eventually(h.done, 4*time.Second).Should(Receive(BeNil()))
			h.cancel = nil
			Expect(time.Since(start)).To(BeNumerically(">=", 500*time.Millisecond))
			Expect(srv.Requests()).To(HaveLen(1))
		})
	}

	It("split: sends 2500 records in requests of 1000, 1000 and 500", func() {
		srv := newLogServer(settings.ProtocolHTTP)
		h := newEventHarness(1)
		h.use(newEventsExporter(eventSettings(settings.ProtocolHTTP, logsEndpoint(settings.ProtocolHTTP, srv))), 10*time.Second)
		h.enqueue(emit(h.pipe, 0, 2500, 1))
		h.start()

		h.stepUntilRequests(srv, 3)

		reqs := srv.Requests()
		Expect(reqs).To(HaveLen(3))
		Expect([]int{reqs[0].Records(), reqs[1].Records(), reqs[2].Records()}).To(Equal([]int{1000, 1000, 500}))
		Expect(bodyIDs(reqs)).To(Equal(seq(0, 2500)))
	})

	It("split: sends records totalling over 4 MiB over gRPC in requests under 4 MiB", func() {
		srv := newLogServer(settings.ProtocolGRPC)
		h := newEventHarness(1)
		h.use(newEventsExporter(eventSettings(settings.ProtocolGRPC, logsEndpoint(settings.ProtocolGRPC, srv))), 10*time.Second)
		recs := emit(h.pipe, 0, 10, 1<<20)
		for i := range recs {
			recs[i].Size /= 2 // understated, so the SDK's size check splits the requests further
		}
		h.enqueue(recs)
		h.start()

		h.stepUntilRequests(srv, 1)
		Eventually(func() []int { return bodyIDs(srv.Requests()) }, 10*time.Second).Should(Equal(seq(0, 10)))

		reqs := srv.Requests()
		Expect(len(reqs)).To(BeNumerically(">", 1))
		for _, r := range reqs {
			Expect(r.Size).To(BeNumerically("<", 4<<20))
		}
		Expect(h.value("pgotlp_event_queue_bytes")).To(BeZero())
	})

	It("transport: counts a redirect as an export error and doesn't follow it", func() {
		other := newHTTPServer(nil)
		srv := newHTTPServer(nil)
		srv.Respond(otlptest.Response{
			HTTPStatus: http.StatusTemporaryRedirect,
			Header:     http.Header{"Location": []string{other.URL + "/v1/logs"}},
		})
		h := newEventHarness(1)
		h.use(newEventsExporter(eventSettings(settings.ProtocolHTTP, srv.URL+"/v1/logs")), 10*time.Second)
		h.enqueue(emit(h.pipe, 0, 2, 1))
		h.start()

		h.stepUntilRequests(srv, 1)
		Eventually(func() float64 {
			return h.value("otel.sdk.exporter.log.exported", logAttrs(settings.ProtocolHTTP, srv, attribute.String("error.type", "307"))...)
		}).Should(Equal(2.0))
		Expect(other.Requests()).To(BeEmpty())
	})

	It("heartbeat: moves on an export with an accepted record only", func() {
		srv := newLogServer(settings.ProtocolHTTP)
		s := eventSettings(settings.ProtocolHTTP, logsEndpoint(settings.ProtocolHTTP, srv))
		s.Events.ExportInterval, s.Events.Timeout = 2*time.Second, time.Second
		h := newEventHarness(1)
		h.use(newEventsExporter(s), 2*time.Second)
		h.start()
		heartbeat := func() float64 { return h.value("pgotlp_last_event_export_success_timestamp_seconds") }

		h.enqueue(emit(h.pipe, 0, 1, 1))
		h.stepUntilRequests(srv, 1)
		Eventually(heartbeat).ShouldNot(BeZero())
		first := heartbeat()
		Expect(first).To(BeNumerically("<=", float64(h.clk.Now().UnixNano())/1e9))

		h.stepIdle(2 * time.Second) // empty queue
		Expect(heartbeat()).To(Equal(first))

		srv.Respond(otlptest.Response{HTTPStatus: http.StatusBadRequest})
		h.enqueue(emit(h.pipe, 1, 1, 1))
		h.stepUntilRequests(srv, 2)
		Eventually(func() float64 {
			return h.value("otel.sdk.exporter.log.exported", logAttrs(settings.ProtocolHTTP, srv, attribute.String("error.type", "400"))...)
		}, 10*time.Second).Should(Equal(1.0))
		Expect(heartbeat()).To(Equal(first))

		srv.Respond()
		h.enqueue(emit(h.pipe, 2, 1, 1))
		n := len(srv.Requests())
		h.stepUntilRequests(srv, n+1)
		Eventually(heartbeat).Should(BeNumerically(">", first))
	})

	It("cadence: exports first after the seeded offset, then every exportInterval", func() {
		const interval = 10 * time.Second
		offset := time.Duration(rand.New(rand.NewPCG(7, 7)).Int64N(int64(interval))) //nolint:gosec // the seed under test
		Expect(offset).To(BeNumerically(">", time.Nanosecond))
		srv := newLogServer(settings.ProtocolHTTP)
		h := newEventHarness(7)
		h.use(newEventsExporter(eventSettings(settings.ProtocolHTTP, logsEndpoint(settings.ProtocolHTTP, srv))), interval)
		h.enqueue(emit(h.pipe, 0, 1, 1))
		h.start()

		h.stepIdle(offset - time.Nanosecond)
		Consistently(srv.Requests, 200*time.Millisecond).Should(BeEmpty())
		h.stepIdle(time.Nanosecond)
		Expect(srv.Requests()).To(HaveLen(1))

		for k := 1; k <= 3; k++ {
			h.enqueue(emit(h.pipe, k, 1, 1))
			h.stepIdle(interval - time.Nanosecond)
			Expect(srv.Requests()).To(HaveLen(k))
			h.stepIdle(time.Nanosecond)
			Expect(srv.Requests()).To(HaveLen(k + 1))
		}
	})

	It("rebuild: gives the next records the new resource and ticks at the new exportInterval", func() {
		srv := newLogServer(settings.ProtocolHTTP)
		resourceFor := func(attrs map[string]string) *resource.Resource {
			kvs := []attribute.KeyValue{attribute.String("service.name", "pg")}
			for k, v := range attrs {
				kvs = append(kvs, attribute.String(k, v))
			}
			return resource.NewWithAttributes("", kvs...)
		}
		h := newEventHarness(1)
		h.pipe = export.NewEventPipeline(resourceFor(map[string]string{"team": "a"}))
		h.use(newEventsExporter(eventSettings(settings.ProtocolHTTP, logsEndpoint(settings.ProtocolHTTP, srv))), 10*time.Second)
		h.enqueue(emit(h.pipe, 0, 1, 1))
		h.start()
		h.stepUntilRequests(srv, 1)
		h.stop()

		const interval = 3 * time.Second
		h.pipe = export.NewEventPipeline(resourceFor(map[string]string{"team": "b"}))
		s := eventSettings(settings.ProtocolHTTP, logsEndpoint(settings.ProtocolHTTP, srv))
		s.Events.ExportInterval, s.Events.Timeout = interval, time.Second
		h.rnd = rand.New(rand.NewPCG(9, 9))                                          //nolint:gosec // seeded for reproducible timing
		offset := time.Duration(rand.New(rand.NewPCG(9, 9)).Int64N(int64(interval))) //nolint:gosec // the seed under test
		h.use(newEventsExporter(s), interval)
		h.enqueue(emit(h.pipe, 1, 1, 1))
		h.start()
		h.stepIdle(offset)
		Expect(srv.Requests()).To(HaveLen(2))

		reqs := srv.Requests()
		Expect(resourceOf(reqs[0])).To(HaveKeyWithValue("team", "a"))
		Expect(resourceOf(reqs[1])).To(HaveKeyWithValue("team", "b"))

		h.enqueue(emit(h.pipe, 2, 1, 1))
		h.stepIdle(interval - time.Nanosecond)
		Expect(srv.Requests()).To(HaveLen(2))
		h.stepIdle(time.Nanosecond)
		Expect(srv.Requests()).To(HaveLen(3))
	})
})

var _ = Describe("The event queue", func() {
	It("takes a new maxQueuedBytes and keeps its records", func() {
		q := export.NewEventQueue(10, selfmetrics.NewStats())
		rec := func(size int) []export.EventRecord {
			return []export.EventRecord{{Query: "q", Database: "app", Size: size}}
		}
		Expect(q.Enqueue(rec(6))).To(BeTrue())
		Expect(q.Enqueue(rec(10))).To(BeFalse())
		q.SetMaxBytes(16)
		Expect(q.Enqueue(rec(10))).To(BeTrue())
		// 16 bytes stay queued under the lower cap, so not even 1 more fits.
		q.SetMaxBytes(8)
		Expect(q.Enqueue(rec(1))).To(BeFalse())
	})
})
