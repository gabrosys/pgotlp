package pgtest_test

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/gabrosys/pgotlp/test/pgtest"
)

var _ = Describe("StartFromEnv", func() {
	It("fails at once and starts nothing when POSTGRES_IMAGE is empty", func(ctx SpecContext) {
		GinkgoT().Setenv("POSTGRES_IMAGE", "")
		begin := time.Now()
		server, err := pgtest.StartFromEnv(ctx)
		Expect(err).To(MatchError("POSTGRES_IMAGE must name the PostgreSQL image (make test-integration sets it)"))
		Expect(server).To(BeNil())
		Expect(time.Since(begin)).To(BeNumerically("<", 100*time.Millisecond), "no container started")
	})
})
