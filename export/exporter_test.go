package export_test

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/instrumentation"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/sdk/resource"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/gabrosys/pgotlp/export"
	"github.com/gabrosys/pgotlp/settings"
	"github.com/gabrosys/pgotlp/test/otlptest"
)

func exporterSettings(protocol, endpoint string) settings.Exporter {
	return settings.Exporter{
		Protocol:            protocol,
		Endpoint:            endpoint,
		TLS:                 settings.TLS{MinVersion: "1.2"},
		Compression:         "gzip",
		Interval:            10 * time.Second,
		Timeout:             2 * time.Second,
		MaxPointsPerRequest: 1000,
	}
}

// refusing is a listener that closes the first n connections it accepts and hands the others on, and records when
// it did each.
type refusing struct {
	net.Listener
	n        int
	mu       sync.Mutex // guards the fields below
	refused  []time.Time
	accepted []time.Time
	err      error
}

// listenRefusing listens on a free port of 127.0.0.1 and refuses the first n connections.
func listenRefusing(ctx context.Context, n int) *refusing {
	var lc net.ListenConfig
	lis, err := lc.Listen(ctx, "tcp", "127.0.0.1:0")
	Expect(err).NotTo(HaveOccurred())
	return &refusing{Listener: lis, n: n}
}

func (l *refusing) Accept() (net.Conn, error) {
	for {
		conn, err := l.Listener.Accept()
		if err != nil {
			return nil, err
		}
		l.mu.Lock()
		if len(l.refused) == l.n {
			l.accepted = append(l.accepted, time.Now())
			l.mu.Unlock()
			return conn, nil
		}
		l.err = errors.Join(l.err, conn.Close())
		l.refused = append(l.refused, time.Now())
		l.mu.Unlock()
	}
}

// times returns when l closed each refused connection and handed on each other one, and the errors of the closes.
func (l *refusing) times() (refused, accepted []time.Time, err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.refused), slices.Clone(l.accepted), l.err
}

// batch returns one gauge with n points, each with an attribute of size bytes.
func batch(n, size int) *metricdata.ResourceMetrics {
	v := strings.Repeat("x", size)
	dps := make([]metricdata.DataPoint[float64], n)
	for i := range dps {
		dps[i] = metricdata.DataPoint[float64]{
			Attributes: attribute.NewSet(attribute.Int("i", i), attribute.String("v", v)),
			Time:       time.Unix(1, 0),
			Value:      float64(i),
		}
	}
	return &metricdata.ResourceMetrics{
		Resource: resource.NewWithAttributes("", attribute.String("service.name", "pg")),
		ScopeMetrics: []metricdata.ScopeMetrics{{
			Scope:   instrumentation.Scope{Name: "s"},
			Metrics: []metricdata.Metrics{{Name: "g", Data: metricdata.Gauge[float64]{DataPoints: dps}}},
		}},
	}
}

func writeFile(dir, name string, data []byte) string {
	GinkgoHelper()
	p := filepath.Join(dir, name)
	Expect(os.WriteFile(p, data, 0o600)).To(Succeed())
	return p
}

func newExporter(s settings.Exporter) *export.Exporter {
	GinkgoHelper()
	e, err := export.NewExporter(context.Background(), s, os.ReadFile)
	Expect(err).NotTo(HaveOccurred())
	// A Loop shuts its exporter down when it stops, so a second shutdown may report that.
	DeferCleanup(func(ctx SpecContext) {
		Expect(e.Shutdown(ctx)).To(Or(Succeed(), MatchError(ContainSubstring("is shutdown"))))
	})
	return e
}

func serverTLS(ca *otlptest.CA) *tls.Config {
	GinkgoHelper()
	cfg, err := ca.ServerTLS(pki.caA)
	Expect(err).NotTo(HaveOccurred())
	return cfg
}

func newGRPCServer(cfg *tls.Config) *otlptest.Server {
	GinkgoHelper()
	srv, err := otlptest.NewGRPC(cfg)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(srv.Close)
	DeferCleanup(func() { Expect(srv.Err()).NotTo(HaveOccurred()) })
	return srv
}

func newHTTPServer(cfg *tls.Config) *otlptest.Server {
	GinkgoHelper()
	srv := otlptest.NewHTTP(cfg)
	DeferCleanup(srv.Close)
	DeferCleanup(func() { Expect(srv.Err()).NotTo(HaveOccurred()) })
	return srv
}

func expectClass(err error, errorType string, rejected int) {
	GinkgoHelper()
	gotType, gotRejected := export.Classify(err)
	Expect(gotType).To(Equal(errorType))
	Expect(gotRejected).To(Equal(rejected))
}

// junkEnv points every variable the exporters and net/http read somewhere else.
func junkEnv(dir string) {
	GinkgoHelper()
	ca := writeFile(dir, "junk-ca.pem", pki.caB.PEM)
	cert := writeFile(dir, "junk.crt", pki.client2.cert)
	key := writeFile(dir, "junk.key", pki.client2.key)
	for _, p := range []string{"OTEL_EXPORTER_OTLP_", "OTEL_EXPORTER_OTLP_METRICS_"} {
		GinkgoT().Setenv(p+"ENDPOINT", "https://127.0.0.1:1/junk")
		GinkgoT().Setenv(p+"CERTIFICATE", ca)
		GinkgoT().Setenv(p+"CLIENT_CERTIFICATE", cert)
		GinkgoT().Setenv(p+"CLIENT_KEY", key)
		GinkgoT().Setenv(p+"INSECURE", "false")
		GinkgoT().Setenv(p+"HEADERS", "x-junk=1")
		GinkgoT().Setenv(p+"COMPRESSION", "none")
		GinkgoT().Setenv(p+"TIMEOUT", "1")
		GinkgoT().Setenv(p+"PROTOCOL", "http/json")
	}
	GinkgoT().Setenv("OTEL_EXPORTER_OTLP_METRICS_TEMPORALITY_PREFERENCE", "delta")
	GinkgoT().Setenv("OTEL_EXPORTER_OTLP_METRICS_DEFAULT_HISTOGRAM_AGGREGATION", "base2_exponential_bucket_histogram")
	for _, v := range []string{"HTTP_PROXY", "HTTPS_PROXY", "http_proxy", "https_proxy"} {
		GinkgoT().Setenv(v, "http://127.0.0.1:1")
	}
	GinkgoT().Setenv("NO_PROXY", "")
	GinkgoT().Setenv("no_proxy", "")
}

var _ = Describe("Exporter", func() {
	var dir string

	BeforeEach(func() {
		dir = GinkgoT().TempDir()
	})

	Context("over HTTP", func() {
		It("sends gzip-compressed protobuf to the endpoint URL path as given", func(ctx SpecContext) {
			srv := newHTTPServer(nil)
			e := newExporter(exporterSettings(settings.ProtocolHTTP, srv.URL+"/custom/otlp"))

			Expect(e.Export(ctx, batch(3, 1))).To(Succeed())

			reqs := srv.Requests()
			Expect(reqs).To(HaveLen(1))
			Expect(reqs[0].Path).To(Equal("/custom/otlp"))
			Expect(reqs[0].ContentEncoding).To(Equal("gzip"))
			Expect(reqs[0].Header.Get("Content-Type")).To(Equal("application/x-protobuf"))
			Expect(reqs[0].Points()).To(Equal(3))
			Expect(reqs[0].Metrics.GetResourceMetrics()[0].GetScopeMetrics()[0].GetMetrics()[0].GetName()).To(Equal("g"))
			Expect(e.ComponentType()).To(Equal("otlp_http_metric_exporter"))
		})

		It("sends uncompressed protobuf with compression none", func(ctx SpecContext) {
			srv := newHTTPServer(nil)
			s := exporterSettings(settings.ProtocolHTTP, srv.URL+"/v1/metrics")
			s.Compression = "none"
			e := newExporter(s)

			Expect(e.Export(ctx, batch(2, 1))).To(Succeed())

			reqs := srv.Requests()
			Expect(reqs).To(HaveLen(1))
			Expect(reqs[0].ContentEncoding).To(BeEmpty())
			Expect(reqs[0].Points()).To(Equal(2))
		})

		It("ignores every OTEL_EXPORTER_OTLP_* variable and HTTP(S)_PROXY", func(ctx SpecContext) {
			junkEnv(dir)
			srv := newHTTPServer(nil)
			e := newExporter(exporterSettings(settings.ProtocolHTTP, srv.URL+"/v1/metrics"))

			Expect(e.Export(ctx, batch(2, 1))).To(Succeed())

			reqs := srv.Requests()
			Expect(reqs).To(HaveLen(1))
			Expect(reqs[0].Path).To(Equal("/v1/metrics"))
			Expect(reqs[0].ContentEncoding).To(Equal("gzip"))
			Expect(reqs[0].Header.Get("X-Junk")).To(BeEmpty())
			Expect(reqs[0].Points()).To(Equal(2))
			Expect(export.HTTPProxy(e)).To(BeNil())
		})

		It("adds the headers file's entries to every request", func(ctx SpecContext) {
			srv := newHTTPServer(nil)
			s := exporterSettings(settings.ProtocolHTTP, srv.URL+"/v1/metrics")
			s.HeadersFile = writeFile(dir, "headers", []byte("Authorization=Bearer%20one, x-tenant = a\n"))
			e := newExporter(s)

			Expect(e.Export(ctx, batch(1, 1))).To(Succeed())
			Expect(e.Export(ctx, batch(1, 1))).To(Succeed())

			reqs := srv.Requests()
			Expect(reqs).To(HaveLen(2))
			for _, r := range reqs {
				Expect(r.Header.Get("Authorization")).To(Equal("Bearer one"))
				Expect(r.Header.Get("X-Tenant")).To(Equal("a"))
			}
		})

		It("refuses a broken headers file without the values in the error", func() {
			srv := newHTTPServer(nil)
			s := exporterSettings(settings.ProtocolHTTP, srv.URL+"/v1/metrics")
			s.HeadersFile = writeFile(dir, "headers", []byte("x-tenant=secret-value,broken"))

			e, err := export.NewExporter(context.Background(), s, os.ReadFile)

			Expect(err).To(HaveOccurred())
			Expect(e).To(BeNil())
			Expect(err.Error()).NotTo(ContainSubstring("secret-value"))
		})

		It("presents the client certificate", func(ctx SpecContext) {
			srv := newHTTPServer(serverTLS(pki.caA))
			s := exporterSettings(settings.ProtocolHTTP, srv.URL+"/v1/metrics")
			s.TLS.CAFile = writeFile(dir, "ca.pem", pki.caA.PEM)
			s.TLS.CertFile = writeFile(dir, "tls.crt", pki.client1.cert)
			s.TLS.KeyFile = writeFile(dir, "tls.key", pki.client1.key)
			e := newExporter(s)

			Expect(e.Export(ctx, batch(1, 1))).To(Succeed())

			reqs := srv.Requests()
			Expect(reqs).To(HaveLen(1))
			Expect(reqs[0].ClientCN()).To(Equal("client-1"))
		})

		It("trusts a CA file in place of the system roots", func(ctx SpecContext) {
			srv := newHTTPServer(serverTLS(pki.caB))
			s := exporterSettings(settings.ProtocolHTTP, srv.URL+"/v1/metrics")
			s.TLS.CAFile = writeFile(dir, "ca.pem", pki.caA.PEM)
			e := newExporter(s)

			Expect(e.Export(ctx, batch(1, 1))).NotTo(Succeed())
			Expect(srv.Requests()).To(BeEmpty())

			s.TLS.CAFile = writeFile(dir, "ca.pem", pki.caB.PEM)
			e = newExporter(s)
			Expect(e.Export(ctx, batch(1, 1))).To(Succeed())
			Expect(srv.Requests()).To(HaveLen(1))
		})

		It("verifies the server name from tls.serverName and refuses a server below tls.minVersion", func(ctx SpecContext) {
			cfg := serverTLS(pki.caA)
			cfg.MaxVersion = tls.VersionTLS12 //nolint:gosec // a TLS 1.2 server, for the tls.minVersion check
			srv := newHTTPServer(cfg)
			s := exporterSettings(settings.ProtocolHTTP, srv.URL+"/v1/metrics")
			s.TLS.CAFile = writeFile(dir, "ca.pem", pki.caA.PEM)

			s.TLS.ServerName = "otlp.invalid"
			Expect(newExporter(s).Export(ctx, batch(1, 1))).NotTo(Succeed())
			s.TLS.ServerName = "localhost"
			Expect(newExporter(s).Export(ctx, batch(1, 1))).To(Succeed())
			s.TLS.MinVersion = "1.3"
			Expect(newExporter(s).Export(ctx, batch(1, 1))).NotTo(Succeed())

			Expect(srv.Requests()).To(HaveLen(1))
		})

		It("retries 503 with Retry-After and stops within 0.9 × interval", func(ctx SpecContext) {
			srv := newHTTPServer(nil)
			srv.Respond(otlptest.Response{HTTPStatus: 503, RetryAfter: "1"})
			s := exporterSettings(settings.ProtocolHTTP, srv.URL+"/v1/metrics")
			// A 2.2s retry budget holds the first wait of at most 1.5s, so a second attempt always runs.
			s.Interval = 3 * time.Second
			s.Timeout = 500 * time.Millisecond
			e := newExporter(s)

			err := e.Export(ctx, batch(1, 1))

			expectClass(err, "503", 0)
			// The SDK's retry budget, 0.9 × interval minus the per-attempt timeout, ended the retries, not the deadline.
			Expect(err).To(MatchError(ContainSubstring("max retry time")))
			reqs := srv.Requests()
			Expect(len(reqs)).To(BeNumerically(">=", 2))
			Expect(reqs[1].Received.Sub(reqs[0].Received)).To(BeNumerically(">=", time.Second))
		}, SpecTimeout(10*time.Second))

		It("times out each attempt after exporter.timeout and retries", func(ctx SpecContext) {
			srv := newHTTPServer(nil)
			srv.Respond(otlptest.Response{}, otlptest.Response{Delay: 5 * time.Second}, otlptest.Response{})
			s := exporterSettings(settings.ProtocolHTTP, srv.URL+"/v1/metrics")
			s.Timeout = 200 * time.Millisecond
			e := newExporter(s)
			// The first export opens the connection, so no dial counts against the 200 ms of the next one.
			Expect(e.Export(ctx, batch(1, 1))).To(Succeed())

			start := time.Now()
			Expect(e.Export(ctx, batch(1, 1))).To(Succeed())

			Expect(time.Since(start)).To(BeNumerically("<", 3*time.Second))
			Expect(srv.Requests()).To(HaveLen(3))
		}, SpecTimeout(10*time.Second))

		It("doesn't retry 400 and classifies it as error.type 400", func(ctx SpecContext) {
			srv := newHTTPServer(nil)
			srv.Respond(otlptest.Response{HTTPStatus: 400})
			e := newExporter(exporterSettings(settings.ProtocolHTTP, srv.URL+"/v1/metrics"))

			err := e.Export(ctx, batch(1, 1))

			Expect(err).To(HaveOccurred())
			expectClass(err, "400", 0)
			Expect(srv.Requests()).To(HaveLen(1))
		})

		It("doesn't follow a redirect, so the headers never reach another host", func(ctx SpecContext) {
			other := newHTTPServer(nil)
			srv := newHTTPServer(nil)
			srv.Respond(otlptest.Response{
				HTTPStatus: 307,
				Header:     http.Header{"Location": {other.URL + "/v1/metrics"}},
			})
			s := exporterSettings(settings.ProtocolHTTP, srv.URL+"/v1/metrics")
			s.HeadersFile = writeFile(dir, "headers", []byte("authorization=secret"))
			e := newExporter(s)

			err := e.Export(ctx, batch(1, 1))

			expectClass(err, "307", 0)
			Expect(srv.Requests()).To(HaveLen(1))
			Expect(other.Requests()).To(BeEmpty())
		})

		It("counts a partial success as rejected points, not retried", func(ctx SpecContext) {
			srv := newHTTPServer(nil)
			srv.Respond(otlptest.Response{Rejected: 3, Message: "bad points"})
			e := newExporter(exporterSettings(settings.ProtocolHTTP, srv.URL+"/v1/metrics"))

			err := e.Export(ctx, batch(5, 1))

			Expect(err).To(MatchError(ContainSubstring("OTLP partial success: bad points (3 metric data points rejected)")))
			expectClass(err, "rejected", 3)
			Expect(srv.Requests()).To(HaveLen(1))
		})

		It("classifies a context deadline as timeout and an oversized request as request_too_large", func(ctx SpecContext) {
			srv := newHTTPServer(nil)
			srv.Respond(otlptest.Response{Delay: 5 * time.Second}, otlptest.Response{})
			s := exporterSettings(settings.ProtocolHTTP, srv.URL+"/v1/metrics")
			s.Timeout = 200 * time.Millisecond
			e := newExporter(s)

			tctx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
			defer cancel()
			err := e.Export(tctx, batch(1, 1))
			Expect(err).To(HaveOccurred())
			expectClass(err, "timeout", 0)

			sent := len(srv.Requests())
			err = e.Export(ctx, batch(17, 1<<20))
			Expect(err).To(MatchError(ContainSubstring("request body too large: exceeded 16777216 bytes")))
			expectClass(err, "request_too_large", 0)
			Expect(srv.Requests()).To(HaveLen(sent))
		}, SpecTimeout(10*time.Second))
	})

	Context("over gRPC", func() {
		var (
			srv *otlptest.Server
			s   settings.Exporter
		)

		BeforeEach(func() {
			srv = newGRPCServer(serverTLS(pki.caA))
			s = exporterSettings(settings.ProtocolGRPC, srv.URL)
			s.TLS.CAFile = writeFile(dir, "ca.pem", pki.caA.PEM)
			s.TLS.CertFile = writeFile(dir, "tls.crt", pki.client1.cert)
			s.TLS.KeyFile = writeFile(dir, "tls.key", pki.client1.key)
			s.HeadersFile = writeFile(dir, "headers", []byte("x-tenant=a"))
		})

		It("sends gzip-compressed requests over TLS with the client certificate and the headers file's entries", func(ctx SpecContext) {
			e := newExporter(s)

			Expect(e.Export(ctx, batch(3, 1))).To(Succeed())
			Expect(e.Export(ctx, batch(1, 1))).To(Succeed())

			reqs := srv.Requests()
			Expect(reqs).To(HaveLen(2))
			Expect(reqs[0].ContentEncoding).To(Equal("gzip"))
			Expect(reqs[0].ClientCN()).To(Equal("client-1"))
			Expect(reqs[0].Header.Get("X-Tenant")).To(Equal("a"))
			Expect(reqs[0].Points()).To(Equal(3))
			Expect(reqs[1].Header.Get("X-Tenant")).To(Equal("a"))
			Expect(e.ComponentType()).To(Equal("otlp_grpc_metric_exporter"))
		})

		It("fails against a server its CA file doesn't vouch for", func(ctx SpecContext) {
			s.TLS.CAFile = writeFile(dir, "ca.pem", pki.caB.PEM)
			s.Interval = time.Second
			s.Timeout = 300 * time.Millisecond
			e := newExporter(s)

			Expect(e.Export(ctx, batch(1, 1))).NotTo(Succeed())
			Expect(srv.Requests()).To(BeEmpty())
		}, SpecTimeout(10*time.Second))

		It("times out each attempt after exporter.timeout and retries", func(ctx SpecContext) {
			srv.Respond(otlptest.Response{}, otlptest.Response{Delay: 5 * time.Second}, otlptest.Response{})
			s.Timeout = 200 * time.Millisecond
			e := newExporter(s)
			// The first export opens the connection, so no dial counts against the 200 ms of the next one.
			Expect(e.Export(ctx, batch(1, 1))).To(Succeed())

			start := time.Now()
			Expect(e.Export(ctx, batch(1, 1))).To(Succeed())

			Expect(time.Since(start)).To(BeNumerically("<", 3*time.Second))
			Expect(srv.Requests()).To(HaveLen(3))
		}, SpecTimeout(10*time.Second))

		It("retries Unavailable, stops within 0.9 × interval and classifies it as Unavailable", func(ctx SpecContext) {
			srv.Respond(otlptest.Response{Code: codes.Unavailable})
			// A 2.2s retry budget holds the first wait of at most 1.5s, so a second attempt always runs.
			s.Interval = 3 * time.Second
			s.Timeout = 500 * time.Millisecond
			e := newExporter(s)

			err := e.Export(ctx, batch(1, 1))

			expectClass(err, "Unavailable", 0)
			// The SDK's retry budget, 0.9 × interval minus the per-attempt timeout, ended the retries, not the deadline.
			Expect(err).To(MatchError(ContainSubstring("max retry time")))
			Expect(len(srv.Requests())).To(BeNumerically(">=", 2))
		}, SpecTimeout(10*time.Second))

		It("retries Unavailable", func(ctx SpecContext) {
			srv.Respond(otlptest.Response{Code: codes.Unavailable}, otlptest.Response{})
			e := newExporter(s)

			Expect(e.Export(ctx, batch(1, 1))).To(Succeed())

			Expect(srv.Requests()).To(HaveLen(2))
		}, SpecTimeout(10*time.Second))

		It("counts a partial success as rejected points, not retried", func(ctx SpecContext) {
			srv.Respond(otlptest.Response{Rejected: 2, Message: "bad"})
			e := newExporter(s)

			err := e.Export(ctx, batch(4, 1))

			Expect(err).To(MatchError(ContainSubstring("OTLP partial success: bad (2 metric data points rejected)")))
			expectClass(err, "rejected", 2)
			Expect(srv.Requests()).To(HaveLen(1))
		})

		It("classifies a status as its code name, a deadline as timeout and an oversized request as request_too_large", func(ctx SpecContext) {
			srv.Respond(otlptest.Response{Code: codes.InvalidArgument}, otlptest.Response{Delay: 5 * time.Second})
			e := newExporter(s)
			short := s
			short.Interval = time.Second
			short.Timeout = 300 * time.Millisecond
			slow := newExporter(short)

			err := e.Export(ctx, batch(1, 1))
			expectClass(err, "InvalidArgument", 0)
			Expect(srv.Requests()).To(HaveLen(1))

			err = slow.Export(ctx, batch(1, 1))
			expectClass(err, "timeout", 0)

			sent := len(srv.Requests())
			err = e.Export(ctx, batch(5, 1<<20))
			Expect(err).To(MatchError(ContainSubstring("request message too large: exceeded 4194304 bytes")))
			expectClass(err, "request_too_large", 0)
			Expect(srv.Requests()).To(HaveLen(sent))
		}, SpecTimeout(10*time.Second))

		It("ignores every OTEL_EXPORTER_OTLP_* variable and HTTP(S)_PROXY", func(ctx SpecContext) {
			junkEnv(dir)
			plain := newGRPCServer(nil)
			p := exporterSettings(settings.ProtocolGRPC, plain.URL)
			p.HeadersFile = s.HeadersFile
			e := newExporter(p)

			Expect(e.Export(ctx, batch(2, 1))).To(Succeed())

			reqs := plain.Requests()
			Expect(reqs).To(HaveLen(1))
			Expect(reqs[0].ContentEncoding).To(Equal("gzip"))
			Expect(reqs[0].Header.Get("X-Junk")).To(BeEmpty())
			Expect(reqs[0].Header.Get("X-Tenant")).To(Equal("a"))
			Expect(reqs[0].Points()).To(Equal(2))
		})
	})

	DescribeTable("NewExporter never echoes the credentials of an endpoint it rejects",
		func(endpoint string) {
			_, err := export.NewExporter(context.Background(), exporterSettings(settings.ProtocolHTTP, endpoint), os.ReadFile)
			Expect(err).To(MatchError(ContainSubstring("endpoint")))
			Expect(err.Error()).NotTo(ContainSubstring("secret"))
		},
		Entry("a password with another scheme", "ftp://user:secret@127.0.0.1:4318"),
		Entry("a query without a host", "http:///v1/metrics?token=secret"),
		Entry("a password in a URL that does not parse", "http://user:secret@[::1"),
	)

	DescribeTable("NewExporter rejects",
		func(mutate func(s *settings.Exporter, dir string), msg string) {
			s := exporterSettings(settings.ProtocolHTTP, "https://127.0.0.1:4318/v1/metrics")
			mutate(&s, dir)

			_, err := export.NewExporter(context.Background(), s, os.ReadFile)

			Expect(err).To(MatchError(ContainSubstring(msg)))
		},
		Entry("an endpoint that is not an http or https URL",
			func(s *settings.Exporter, _ string) { s.Endpoint = "ftp://127.0.0.1:4318" }, "endpoint"),
		Entry("a missing headers file",
			func(s *settings.Exporter, dir string) { s.HeadersFile = filepath.Join(dir, "missing") }, "headers"),
		Entry("a headers entry without =",
			func(s *settings.Exporter, dir string) {
				s.HeadersFile = writeFile(dir, "headers", []byte("a=1,novalue"))
			}, "headers"),
		Entry("a headers key gRPC metadata can't carry",
			func(s *settings.Exporter, dir string) { s.HeadersFile = writeFile(dir, "headers", []byte("a b=1")) }, "headers"),
		Entry("a headers value that is not printable ASCII",
			func(s *settings.Exporter, dir string) { s.HeadersFile = writeFile(dir, "headers", []byte("a=%C3%A9")) }, "headers"),
		Entry("a CA file without a certificate",
			func(s *settings.Exporter, dir string) { s.TLS.CAFile = writeFile(dir, "ca.pem", []byte("junk")) }, "ca"),
		Entry("a client key pair that doesn't load", func(s *settings.Exporter, dir string) {
			s.TLS.CertFile = writeFile(dir, "tls.crt", []byte("junk"))
			s.TLS.KeyFile = writeFile(dir, "tls.key", []byte("junk"))
		}, "client certificate"),
	)

	DescribeTable("Classify",
		func(err error, errorType string, rejected int) { expectClass(err, errorType, rejected) },
		Entry("no error", nil, "", 0),
		Entry("an unknown error", errors.New("boom"), "_OTHER", 0),
		Entry("a canceled context", fmt.Errorf("x: %w", context.Canceled), "_OTHER", 0),
		Entry("a wrapped context deadline", fmt.Errorf("x: %w", context.DeadlineExceeded), "timeout", 0),
		Entry("a wrapped gRPC status", fmt.Errorf("x: %w", status.Error(codes.Unavailable, "down")), "Unavailable", 0),
		Entry("a gRPC export that ran out of time while retrying (otlpmetricgrpc v1.48.0 retry.go:118-119)",
			fmt.Errorf("failed to upload metrics: %w", fmt.Errorf("%w: %w", context.DeadlineExceeded, status.Error(codes.Unavailable, "down"))),
			"timeout", 0),
		Entry("a partial success wrapped as the SDK wraps it (otlpmetrichttp v1.48.0 exporter.go:81)",
			fmt.Errorf("failed to upload metrics: %w", errors.New("OTLP partial success: m (7) x (7 metric data points rejected)")),
			"rejected", 7),
	)

	DescribeTable("resumes within two export intervals after five failed connection attempts",
		func(ctx SpecContext, protocol string) {
			lis := listenRefusing(ctx, 5)
			endpoint := "http://" + lis.Addr().String()
			if protocol == settings.ProtocolHTTP {
				endpoint += "/v1/metrics"
			}
			s := exporterSettings(protocol, endpoint)
			s.Interval, s.Timeout = time.Second, 400*time.Millisecond // grpc redials after half an interval
			e := newExporter(s)
			var srv *otlptest.Server
			if protocol == settings.ProtocolGRPC {
				srv = otlptest.NewGRPCOn(lis, nil)
			} else {
				srv = otlptest.NewHTTPOn(lis, nil)
			}
			DeferCleanup(srv.Close)
			DeferCleanup(func() { Expect(srv.Err()).NotTo(HaveOccurred()) })

			Eventually(func() error { return e.Export(ctx, batch(1, 1)) }).
				WithTimeout(30 * time.Second).WithPolling(10 * time.Millisecond).Should(Succeed())
			refused, _, err := lis.times()
			Expect(err).NotTo(HaveOccurred())
			Expect(refused).To(HaveLen(5))
			Expect(srv.Requests()[0].Received.Sub(refused[4])).To(BeNumerically("<", 2*s.Interval))
		},
		Entry("http/protobuf", settings.ProtocolHTTP),
		Entry("grpc", settings.ProtocolGRPC),
	)

	It("reconnects half an interval after the first failed connection attempt", func(ctx SpecContext) {
		lis := listenRefusing(ctx, 1)
		s := exporterSettings(settings.ProtocolGRPC, "http://"+lis.Addr().String())
		s.Interval, s.Timeout = time.Second, 500*time.Millisecond
		e := newExporter(s)
		srv := otlptest.NewGRPCOn(lis, nil)
		DeferCleanup(srv.Close)
		DeferCleanup(func() { Expect(srv.Err()).NotTo(HaveOccurred()) })

		// The refused connection fails the first export: its 400 ms retry budget is shorter than the first backoff.
		Expect(e.Export(ctx, batch(1, 1))).NotTo(Succeed())
		Eventually(func() error { return e.Export(ctx, batch(1, 1)) }).
			WithTimeout(10 * time.Second).WithPolling(50 * time.Millisecond).Should(Succeed())
		refused, accepted, err := lis.times()
		Expect(err).NotTo(HaveOccurred())
		Expect(refused).To(HaveLen(1))
		// grpc redials BaseDelay after it sees the failure: half an interval (500 ms) here; 1 s with a full interval
		// or with grpc's default BaseDelay.
		redial := accepted[0].Sub(refused[0])
		Expect(redial).To(BeNumerically(">=", 500*time.Millisecond))
		Expect(redial).To(BeNumerically("<", time.Second))
	})

	It("waits for an export in flight when it shuts down", func(ctx SpecContext) {
		srv := newHTTPServer(nil)
		release := make(chan struct{})
		srv.Respond(otlptest.Response{Block: release})
		e := newExporter(exporterSettings(settings.ProtocolHTTP, srv.URL))

		exported := make(chan error, 1)
		go func() { exported <- e.Export(ctx, batch(1, 1)) }()
		Eventually(srv.Requests).Should(HaveLen(1))

		shut := make(chan error, 1)
		go func() { shut <- e.Shutdown(ctx) }()
		Consistently(shut, 300*time.Millisecond).ShouldNot(Receive())

		close(release)
		Eventually(shut).Should(Receive(Succeed()))
		Eventually(exported).Should(Receive())
	})
})
