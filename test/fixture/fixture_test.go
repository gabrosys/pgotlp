package fixture_test

import (
	"runtime"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/gabrosys/pgotlp/test/fixture"
)

var _ = Describe("HeapAlloc", Serial, func() {
	It("grows by at least 8 MiB while 16 MiB stay reachable, and falls back once they are gone", func() {
		before := fixture.HeapAlloc()
		held := make([]byte, 16<<20)
		for i := range held {
			held[i] = byte(i)
		}
		Expect(fixture.HeapAlloc() - before).To(BeNumerically(">=", 8<<20))
		runtime.KeepAlive(held)
		held = nil //nolint:ineffassign,wastedassign // drops the last reference before the next reading
		Expect(fixture.HeapAlloc() - before).To(BeNumerically("<", 8<<20))
	})
})
