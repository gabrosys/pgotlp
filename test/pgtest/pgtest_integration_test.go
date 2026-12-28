//go:build integration

package pgtest_test

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/gabrosys/pgotlp/test/pgtest"
)

var _ = Describe("A test server", func() {
	It("runs without fsync", func(ctx SpecContext) {
		server, err := pgtest.StartFromEnv(ctx)
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(server.Terminate)
		conn, err := server.PlainConn(ctx, "postgres")
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(conn.Close)
		var fsync string
		Expect(conn.QueryRow(ctx, "SHOW fsync").Scan(&fsync)).To(Succeed())
		Expect(fsync).To(Equal("off"))
	}, SpecTimeout(5*time.Minute))

	// Docker serializes the stops of concurrent containers, so these bounds hold only for a test run on its own.
	It("starts within 5 s and stops within 3 s", Label("timing"), func(ctx SpecContext) {
		first, err := pgtest.StartFromEnv(ctx) // may pull the image
		Expect(err).NotTo(HaveOccurred())
		Expect(first.Terminate(ctx)).To(Succeed())

		begin := time.Now()
		server, err := pgtest.StartFromEnv(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(time.Since(begin)).To(BeNumerically("<", 5*time.Second), "Start")

		begin = time.Now()
		Expect(server.Terminate(ctx)).To(Succeed())
		Expect(time.Since(begin)).To(BeNumerically("<", 3*time.Second), "Terminate")
	}, SpecTimeout(5*time.Minute))
})
