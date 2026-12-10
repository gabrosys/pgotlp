package logtest_test

import (
	"log/slog"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/gabrosys/pgotlp/internal/logtest"
)

var _ = Describe("Recorder", func() {
	It("records attributes in their groups, nested groups included", func() {
		rec, logger := logtest.NewAt(slog.LevelInfo)
		logger.With("a", 1).WithGroup("g").With("b", 2).WithGroup("h").Info("m", "c", 3)
		Expect(rec.Lines()).To(Equal([]string{"level=INFO msg=m a=1 g.b=2 g.h.c=3"}))
	})
})
