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

var _ = Describe("Recorder.Count", func() {
	It("counts the lines that contain every one of the texts", func() {
		rec, logger := logtest.New()
		logger.Info("export failed", "error.type", 400)
		logger.Info("export failed", "error.type", 413)
		logger.Info("export recovered")
		Expect(rec.Count("export")).To(Equal(3))
		Expect(rec.Count("failed", "error.type=400")).To(Equal(1))
		Expect(rec.Count("recovered", "error.type=400")).To(BeZero())
		Expect(rec.Count()).To(Equal(3), "no text: every line")
	})
})

var _ = Describe("Panicking", func() {
	It("panics at a record of its message and passes the others to the handler it wraps", func() {
		rec, inner := logtest.New()
		h := logtest.PanicAt("bad", inner.Handler())
		logger := slog.New(h).With("a", 1)
		Expect(func() { logger.Info("bad") }).To(PanicWith("the log handler broke"))
		Expect(func() { logger.Info("bad") }).To(PanicWith("the log handler broke"))
		logger.Info("good")
		Expect(rec.Lines()).To(Equal([]string{"level=INFO msg=good a=1"}))
		Expect(h.Panics()).To(Equal(2))
	})

	It("panics at every record when its message is empty", func() {
		h := logtest.PanicAt("", nil)
		logger := slog.New(h).WithGroup("g")
		Expect(func() { logger.Info("one") }).To(Panic())
		Expect(func() { logger.Debug("two") }).To(Panic())
		Expect(h.Panics()).To(Equal(2))
	})

	It("panics once, also across the handlers derived from it", func() {
		h := logtest.PanicAt("bad", nil).Once()
		Expect(func() { slog.New(h).With("a", 1).Info("bad") }).To(Panic())
		Expect(func() { slog.New(h).Info("bad") }).NotTo(Panic())
		Expect(h.Panics()).To(Equal(1))
	})
})
