package export

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/gabrosys/pgotlp/settings"
)

// expiredContext is past its deadline but not done, as a context is until its timer fires.
type expiredContext struct{ context.Context }

func (expiredContext) Deadline() (time.Time, bool) { return time.Now().Add(-time.Millisecond), true }

func deadlineStatus(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
	return status.Error(codes.DeadlineExceeded, "context deadline exceeded")
}

var _ = Describe("The gRPC link", func() {
	It("resolves the endpoint host through DNS, also a host named like a resolver scheme", func() {
		s := settings.Exporter{Protocol: settings.ProtocolGRPC, Endpoint: "http://unix:4317", Compression: "none", Timeout: 1}
		l, m, err := newLink(s, componentHTTP, componentGRPC, nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(l.dial(m, "test")).To(Succeed())
		DeferCleanup(l.close)
		Expect(l.conn.Target()).To(Equal("dns:///unix:4317"))
	})
})

var _ = Describe("The gRPC connect parameters", func() {
	It("redial after half an interval at most, and give a connection attempt the per-attempt timeout", func() {
		l := &link{s: settings.Exporter{Interval: time.Second, Timeout: 500 * time.Millisecond}}
		p := l.connectParams()
		Expect(p.Backoff.BaseDelay).To(Equal(500 * time.Millisecond))
		Expect(p.Backoff.MaxDelay).To(Equal(500 * time.Millisecond))
		Expect(p.MinConnectTimeout).To(Equal(500 * time.Millisecond))

		l.s.Interval, l.s.Timeout = time.Minute, 10*time.Second
		p = l.connectParams()
		Expect(p.Backoff.BaseDelay).To(Equal(time.Second))
		Expect(p.Backoff.MaxDelay).To(Equal(30 * time.Second))
		Expect(p.MinConnectTimeout).To(Equal(10 * time.Second))
	})
})

var _ = Describe("A gRPC attempt", func() {
	It("is a timeout when it ends past its deadline, before the context's timer has fired", func() {
		err := boundAttempt(time.Minute)(expiredContext{context.Background()}, "m", nil, nil, nil, deadlineStatus)

		Expect(err).To(MatchError(context.DeadlineExceeded))
		Expect(classify(err)).To(Equal(errorTypeTimeout))
	})

	It("keeps a DeadlineExceeded status the server sends before the deadline", func() {
		err := boundAttempt(time.Minute)(context.Background(), "m", nil, nil, nil, deadlineStatus)

		Expect(err).NotTo(MatchError(context.DeadlineExceeded))
		Expect(classify(err)).To(Equal(codes.DeadlineExceeded.String()))
	})
})
