//go:build integration

package pgtest_test

import (
	"os"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/gabrosys/pgotlp/test/pgtest"
)

var image string

// The first server may pull the image, so the specs time only the servers after it.
var _ = BeforeSuite(func(ctx SpecContext) {
	image = os.Getenv("POSTGRES_IMAGE")
	Expect(image).NotTo(BeEmpty(), "POSTGRES_IMAGE must name the PostgreSQL image (make test-integration sets it)")
	first, err := pgtest.Start(ctx, image)
	Expect(err).NotTo(HaveOccurred())
	Expect(first.Terminate(ctx)).To(Succeed())
}, NodeTimeout(5*time.Minute))

var _ = Describe("A test server", func() {
	It("runs without fsync", func(ctx SpecContext) {
		server, err := pgtest.Start(ctx, image)
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(server.Terminate)
		conn, err := server.PlainConn(ctx, "postgres")
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(conn.Close)
		var fsync string
		Expect(conn.QueryRow(ctx, "SHOW fsync").Scan(&fsync)).To(Succeed())
		Expect(fsync).To(Equal("off"))
	}, SpecTimeout(time.Minute))

	// Docker serializes the stops of concurrent containers, so these bounds hold only for a test run on its own.
	It("starts within 5 s and stops within 3 s", Label("timing"), func(ctx SpecContext) {
		begin := time.Now()
		server, err := pgtest.Start(ctx, image)
		Expect(err).NotTo(HaveOccurred())
		Expect(time.Since(begin)).To(BeNumerically("<", 5*time.Second), "Start")

		begin = time.Now()
		Expect(server.Terminate(ctx)).To(Succeed())
		Expect(time.Since(begin)).To(BeNumerically("<", 3*time.Second), "Terminate")
	}, SpecTimeout(time.Minute))
})
