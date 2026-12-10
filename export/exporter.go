package export

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetricgrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/encoding/gzip"

	"github.com/gabrosys/pgotlp/settings"
	"github.com/gabrosys/pgotlp/sources"
)

const (
	componentHTTP = "otlp_http_metric_exporter"
	componentGRPC = "otlp_grpc_metric_exporter"

	// shutdownTimeout bounds the shutdown of an exporter that is no longer used.
	shutdownTimeout = 5 * time.Second
)

// Request caps in bytes before compression; the SDK refuses a larger request unsent.
var (
	maxRequestHTTP = 16 << 20
	maxRequestGRPC = 4 << 20
)

// link is the connection of an exporter: its own HTTP client or gRPC connection, so no
// OTEL_EXPORTER_OTLP_* or proxy variable can change where or how it sends.
type link struct {
	s         settings.Exporter
	component string
	address   string
	port      int
	secure    bool

	conn *grpc.ClientConn // gRPC only
	rt   *roundTripper    // HTTP only
}

// newLink parses the endpoint of s and reads its TLS and header files once with read.
func newLink(s settings.Exporter, httpComponent, grpcComponent string, read sources.ReadFile) (link, material, error) {
	component := grpcComponent
	if s.Protocol == settings.ProtocolHTTP {
		component = httpComponent
	}
	if err := settings.CheckEndpoint(s.Endpoint); err != nil {
		return link{}, material{}, fmt.Errorf("exporter endpoint %q: %w", settings.RedactEndpoint(s.Endpoint), err)
	}
	u, err := url.Parse(s.Endpoint)
	if err != nil {
		return link{}, material{}, errors.New("exporter endpoint: does not parse") // url.Parse's error quotes the URL
	}
	l := link{s: s, component: component, address: u.Hostname(), secure: u.Scheme == "https"}
	l.port = 80
	if l.secure {
		l.port = 443
	}
	if p := u.Port(); p != "" {
		if l.port, err = strconv.Atoi(p); err != nil {
			return link{}, material{}, fmt.Errorf("exporter endpoint port %q: %w", p, err)
		}
	}
	m, err := loadMaterial(s, l.secure, read)
	if err != nil {
		return link{}, material{}, err
	}
	return l, m, nil
}

// ComponentType is the semconv otel.component.type of the exporter.
func (l *link) ComponentType() string { return l.component }

// exportTimeout bounds one export with its retries.
func (l *link) exportTimeout() time.Duration { return l.s.Interval * 9 / 10 }

// retry returns the backoff of one export: the first and the longest wait, and the time left for waits after one attempt.
func (l *link) retry() (initial, maxInterval, maxElapsed time.Duration) {
	return time.Second, 5 * time.Second, l.exportTimeout() - l.s.Timeout
}

// maxRequest is the request cap of the protocol in bytes.
func (l *link) maxRequest() int {
	if l.s.Protocol == settings.ProtocolHTTP {
		return maxRequestHTTP
	}
	return maxRequestGRPC
}

// httpClient returns l's HTTP client, which follows no redirect, and its TLS config, nil for plaintext.
func (l *link) httpClient(m material) (*http.Client, *tls.Config) {
	tlsCfg := tlsConfig(l.s.TLS, m)
	if !l.secure {
		tlsCfg = nil
	}
	l.rt = &roundTripper{base: newHTTPTransport(tlsCfg)}
	return &http.Client{
		Transport: l.rt,
		Timeout:   l.s.Timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}, tlsCfg
}

// connectParams are grpc-go's backoff defaults with MaxDelay capped at half an interval and BaseDelay
// at MaxDelay, and MinConnectTimeout set to the per-attempt Timeout instead of grpc's 20s.
func (l *link) connectParams() grpc.ConnectParams {
	maxDelay := min(l.s.Interval/2, 120*time.Second)
	return grpc.ConnectParams{
		Backoff: backoff.Config{
			BaseDelay:  min(time.Second, maxDelay), // grpc waits BaseDelay for the first retry whatever MaxDelay is
			Multiplier: 1.6,
			Jitter:     0.2,
			MaxDelay:   maxDelay,
		},
		MinConnectTimeout: l.s.Timeout,
	}
}

// dial opens l's gRPC connection.
func (l *link) dial(m material, userAgent string) error {
	creds := insecure.NewCredentials()
	if l.secure {
		creds = credentials.NewTLS(tlsConfig(l.s.TLS, m))
	}
	opts := []grpc.DialOption{
		grpc.WithTransportCredentials(creds),
		grpc.WithNoProxy(),
		grpc.WithDisableServiceConfig(),
		grpc.WithConnectParams(l.connectParams()),
		grpc.WithUnaryInterceptor(boundAttempt(l.s.Timeout)),
		grpc.WithUserAgent(userAgent),
	}
	if l.s.Compression != "none" {
		opts = append(opts, grpc.WithDefaultCallOptions(grpc.UseCompressor(gzip.Name)))
	}
	conn, err := grpc.NewClient(net.JoinHostPort(l.address, strconv.Itoa(l.port)), opts...)
	if err != nil {
		return fmt.Errorf("create grpc client: %w", err)
	}
	l.conn = conn
	return nil
}

// close closes l's gRPC connection and idle HTTP connections.
func (l *link) close() error {
	var err error
	if l.conn != nil {
		if cerr := l.conn.Close(); cerr != nil {
			err = fmt.Errorf("close grpc connection: %w", cerr)
		}
	}
	if l.rt != nil {
		l.rt.CloseIdleConnections()
	}
	return err
}

// send runs export under the export timeout and returns the last HTTP status the transport saw,
// 0 for gRPC or no response. The error of a last attempt with a non-2xx status is an httpStatusError; one with a
// 2xx status wraps errAnswerUnread.
func (l *link) send(ctx context.Context, export func(context.Context) error) (int, error) {
	// Created before the SDK's own export timeout, so it expires first with context.DeadlineExceeded.
	ctx, cancel := context.WithTimeout(ctx, l.exportTimeout())
	defer cancel()
	a := &attempts{}
	err := export(withAttempts(ctx, a))
	last, final := int(a.last.Load()), int(a.final.Load())
	if err == nil {
		return last, nil
	}
	switch {
	case final >= 200 && final <= 299:
		err = fmt.Errorf("%w: %w", errAnswerUnread, err)
	case final != 0:
		err = &httpStatusError{code: final, err: err}
	}
	return last, fmt.Errorf("otlp export: %w", err)
}

// Exporter wraps otlpmetrichttp or otlpmetricgrpc on its own link.
// It reads its files once; a configuration change builds a new Exporter.
type Exporter struct {
	link

	exp sdkmetric.Exporter
}

// NewExporter builds the exporter from s and reads its TLS and header files once with read.
func NewExporter(ctx context.Context, s settings.Exporter, read sources.ReadFile) (*Exporter, error) {
	l, m, err := newLink(s, componentHTTP, componentGRPC, read)
	if err != nil {
		return nil, err
	}
	e := &Exporter{link: l}
	if s.Protocol == settings.ProtocolHTTP {
		err = e.initHTTP(ctx, m)
	} else {
		err = e.initGRPC(ctx, m)
	}
	if err != nil {
		return nil, err
	}
	return e, nil
}

// initHTTP builds the OTLP/HTTP exporter on e's own transport.
func (e *Exporter) initHTTP(ctx context.Context, m material) error {
	client, tlsCfg := e.httpClient(m)
	compression := otlpmetrichttp.GzipCompression
	if e.s.Compression == "none" {
		compression = otlpmetrichttp.NoCompression
	}
	initial, maxInterval, maxElapsed := e.retry()

	exp, err := otlpmetrichttp.New(ctx,
		otlpmetrichttp.WithEndpointURL(e.s.Endpoint),
		// WithTLSClientConfig replaces a TLS config read from OTEL_EXPORTER_OTLP_*, which fails an http:// endpoint.
		otlpmetrichttp.WithHTTPClient(client),
		otlpmetrichttp.WithTLSClientConfig(tlsCfg),
		otlpmetrichttp.WithHeaders(m.headers),
		otlpmetrichttp.WithCompression(compression),
		otlpmetrichttp.WithRetry(otlpmetrichttp.RetryConfig{
			Enabled: true, InitialInterval: initial, MaxInterval: maxInterval, MaxElapsedTime: maxElapsed,
		}),
		otlpmetrichttp.WithMaxRequestSize(maxRequestHTTP),
		otlpmetrichttp.WithTemporalitySelector(sdkmetric.CumulativeTemporalitySelector),
		otlpmetrichttp.WithAggregationSelector(sdkmetric.DefaultAggregationSelector),
	)
	if err != nil {
		e.rt.CloseIdleConnections()
		return fmt.Errorf("create otlp http exporter: %w", err)
	}
	e.exp = exp
	return nil
}

// initGRPC builds the OTLP/gRPC exporter on e's own connection.
func (e *Exporter) initGRPC(ctx context.Context, m material) error {
	if err := e.dial(m, "OTel Go OTLP over gRPC metrics exporter/"+otlpmetricgrpc.Version()); err != nil {
		return err
	}
	initial, maxInterval, maxElapsed := e.retry()
	expOpts := []otlpmetricgrpc.Option{
		otlpmetricgrpc.WithGRPCConn(e.conn),
		otlpmetricgrpc.WithHeaders(m.headers),
		otlpmetricgrpc.WithTimeout(e.exportTimeout()),
		otlpmetricgrpc.WithRetry(otlpmetricgrpc.RetryConfig{
			Enabled: true, InitialInterval: initial, MaxInterval: maxInterval, MaxElapsedTime: maxElapsed,
		}),
		otlpmetricgrpc.WithMaxRequestSize(maxRequestGRPC),
		otlpmetricgrpc.WithTemporalitySelector(sdkmetric.CumulativeTemporalitySelector),
		otlpmetricgrpc.WithAggregationSelector(sdkmetric.DefaultAggregationSelector),
	}
	if e.s.Compression != "none" {
		expOpts = append(expOpts, otlpmetricgrpc.WithCompressor(gzip.Name))
	}
	exp, err := otlpmetricgrpc.New(ctx, expOpts...)
	if err != nil {
		return errors.Join(fmt.Errorf("create otlp grpc exporter: %w", err), e.close())
	}
	e.exp = exp
	return nil
}

// export sends rm and returns the last HTTP status the transport saw, 0 for gRPC or no response.
func (e *Exporter) export(ctx context.Context, rm *metricdata.ResourceMetrics) (int, error) {
	return e.send(ctx, func(ctx context.Context) error { return e.exp.Export(ctx, rm) })
}

// Shutdown closes the SDK exporter and its connection.
func (e *Exporter) Shutdown(ctx context.Context) error {
	var errs []error
	if err := e.exp.Shutdown(ctx); err != nil {
		errs = append(errs, fmt.Errorf("shut down otlp exporter: %w", err))
	}
	errs = append(errs, e.close())
	return errors.Join(errs...)
}
