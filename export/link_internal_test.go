package export

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/gabrosys/pgotlp/settings"
)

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
