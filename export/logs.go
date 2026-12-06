package export

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"sync"

	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploggrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploghttp"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/encoding/gzip"
	"google.golang.org/grpc/status"

	"github.com/gabrosys/pgotlp/settings"
	"github.com/gabrosys/pgotlp/sources"
)

const (
	componentLogsHTTP = "otlp_http_log_exporter"
	componentLogsGRPC = "otlp_grpc_log_exporter"
)

// LogExporter wraps otlploghttp or otlploggrpc on its own link, with the settings of the metrics
// exporter's: retries within one export interval, request caps, no redirect and no environment.
// It reads its files once; a configuration change builds a new LogExporter.
type LogExporter struct {
	link

	exp      sdklog.Exporter
	shutdown sync.Once
}

// NewEventsExporter builds the events exporter from s.EventsExporter, and reads its TLS and header files
// once with read.
func NewEventsExporter(ctx context.Context, s settings.Settings, read sources.ReadFile) (*LogExporter, error) {
	if s.Events == nil {
		return nil, errors.New("events exporter: no events settings")
	}
	return newLogExporter(ctx, s.EventsExporter(), read)
}

// NewLogsExporter builds the logs exporter from s.LogsExporter, and reads its TLS and header files
// once with read.
func NewLogsExporter(ctx context.Context, s settings.Settings, read sources.ReadFile) (*LogExporter, error) {
	if s.Logs == nil {
		return nil, errors.New("logs exporter: no logs settings")
	}
	return newLogExporter(ctx, s.LogsExporter(), read)
}

// newLogExporter builds an OTLP logs exporter from es.
func newLogExporter(ctx context.Context, es settings.Exporter, read sources.ReadFile) (*LogExporter, error) {
	l, m, err := newLink(es, componentLogsHTTP, componentLogsGRPC, read)
	if err != nil {
		return nil, err
	}
	e := &LogExporter{link: l}
	if l.s.Protocol == settings.ProtocolHTTP {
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
func (e *LogExporter) initHTTP(ctx context.Context, m material) error {
	client, tlsCfg := e.httpClient(m)
	compression := otlploghttp.GzipCompression
	if e.s.Compression == "none" {
		compression = otlploghttp.NoCompression
	}
	initial, maxInterval, maxElapsed := e.retry()
	exp, err := otlploghttp.New(ctx,
		otlploghttp.WithEndpointURL(e.s.Endpoint),
		// As for the metrics: WithTLSClientConfig replaces any TLS config read from OTEL_EXPORTER_OTLP_*.
		otlploghttp.WithHTTPClient(client),
		otlploghttp.WithTLSClientConfig(tlsCfg),
		otlploghttp.WithHeaders(m.headers),
		otlploghttp.WithCompression(compression),
		otlploghttp.WithRetry(otlploghttp.RetryConfig{
			Enabled: true, InitialInterval: initial, MaxInterval: maxInterval, MaxElapsedTime: maxElapsed,
		}),
		otlploghttp.WithMaxRequestSize(maxRequestHTTP),
	)
	if err != nil {
		e.rt.CloseIdleConnections()
		return fmt.Errorf("create otlp http log exporter: %w", err)
	}
	e.exp = exp
	return nil
}

// initGRPC builds the OTLP/gRPC exporter on e's own connection.
func (e *LogExporter) initGRPC(ctx context.Context, m material) error {
	if err := e.dial(m, "OTel Go OTLP over gRPC logs exporter/"+otlploggrpc.Version()); err != nil {
		return err
	}
	initial, maxInterval, maxElapsed := e.retry()
	opts := []otlploggrpc.Option{
		otlploggrpc.WithGRPCConn(e.conn),
		otlploggrpc.WithHeaders(m.headers),
		otlploggrpc.WithTimeout(e.exportTimeout()),
		otlploggrpc.WithRetry(otlploggrpc.RetryConfig{
			Enabled: true, InitialInterval: initial, MaxInterval: maxInterval, MaxElapsedTime: maxElapsed,
		}),
		otlploggrpc.WithMaxRequestSize(maxRequestGRPC),
	}
	if e.s.Compression != "none" {
		opts = append(opts, otlploggrpc.WithCompressor(gzip.Name))
	}
	exp, err := otlploggrpc.New(ctx, opts...)
	if err != nil {
		return errors.Join(fmt.Errorf("create otlp grpc log exporter: %w", err), e.close())
	}
	e.exp = exp
	return nil
}

// export sends recs in one request, retrying within the export timeout.
func (e *LogExporter) export(ctx context.Context, recs []sdklog.Record) error {
	_, err := e.send(ctx, func(ctx context.Context) error { return e.exp.Export(ctx, recs) })
	return err
}

// Shutdown closes the SDK exporter and its connection; later calls do nothing.
func (e *LogExporter) Shutdown(ctx context.Context) error {
	var err error
	e.shutdown.Do(func() {
		var errs []error
		if serr := e.exp.Shutdown(ctx); serr != nil {
			errs = append(errs, fmt.Errorf("shut down otlp log exporter: %w", serr))
		}
		err = errors.Join(append(errs, e.close())...)
	})
	return err
}

// permanent reports whether the collector refused a request for good, so retrying it can't succeed:
// an HTTP status or a gRPC code that the OTLP specification doesn't retry. The rest, such as no
// answer, a timeout or a retryable status, is transient.
func permanent(err error) bool {
	if se, ok := errors.AsType[*httpStatusError](err); ok {
		switch se.code {
		case http.StatusTooManyRequests, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
			return false
		}
		return true
	}
	s, ok := status.FromError(err)
	if !ok {
		return false
	}
	if s.Code() == codes.ResourceExhausted {
		// Retried only when the server says when.
		return !slices.ContainsFunc(s.Details(), func(d any) bool {
			_, ok := d.(*errdetails.RetryInfo)
			return ok
		})
	}
	return !slices.Contains(retryableCodes, s.Code())
}

// retryableCodes are the gRPC codes the events exporter retries, and OK.
var retryableCodes = []codes.Code{
	codes.OK, codes.Canceled, codes.DeadlineExceeded, codes.Aborted, codes.OutOfRange, codes.Unavailable, codes.DataLoss,
}
