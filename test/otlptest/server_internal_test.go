package otlptest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	collogpb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	colmetricpb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// expired returns a context whose deadline has passed.
func expired() context.Context {
	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Millisecond))
	DeferCleanup(cancel)
	return ctx
}

var _ = Describe("A held response", func() {
	held := []Response{{Delay: time.Hour}, {Block: make(chan struct{})}}

	It("ends a gRPC metrics call with the context's error when the deadline passes first", func() {
		for _, r := range held {
			s := newServer()
			s.Respond(r)
			_, err := (&metricsService{s: s}).Export(expired(), &colmetricpb.ExportMetricsServiceRequest{})
			Expect(status.Code(err)).To(Equal(codes.DeadlineExceeded))
		}
	})

	It("ends a gRPC logs call with the context's error when the deadline passes first", func() {
		for _, r := range held {
			s := newServer()
			s.Respond(r)
			_, err := (&logsService{s: s}).Export(expired(), &collogpb.ExportLogsServiceRequest{})
			Expect(status.Code(err)).To(Equal(codes.DeadlineExceeded))
		}
	})

	It("writes no HTTP answer when the request's context ends first", func() {
		for _, r := range held {
			s := newServer()
			s.Respond(r)
			req := httptest.NewRequestWithContext(expired(), http.MethodPost, "/v1/metrics", http.NoBody)
			req.Header.Set("Content-Type", "application/x-protobuf")
			w := httptest.NewRecorder()
			s.serveHTTP(w, req)
			Expect(w.Header()).To(BeEmpty())
			Expect(w.Body.Len()).To(BeZero())
		}
	})
})
