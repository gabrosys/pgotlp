package safe_test

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/gabrosys/pgotlp/internal/logtest"
	"github.com/gabrosys/pgotlp/safe"
)

// panicHandler panics at every record.
type panicHandler struct{ slog.Handler }

func (panicHandler) Handle(context.Context, slog.Record) error { panic("the log handler broke") }

var _ = Describe("safe", func() {
	rec, logger := logtest.New()
	logged := rec.Lines

	BeforeEach(rec.Reset)

	It("Call returns true after a panic and logs what, the value and the stack", func() {
		Expect(safe.Call(logger, "the thing", func() { panic("boom") })).To(BeTrue())

		got := logged()
		Expect(got).To(HaveLen(1))
		Expect(got[0]).To(ContainSubstring(`msg="recovered from a panic"`))
		Expect(got[0]).To(ContainSubstring(`in="the thing"`))
		Expect(got[0]).To(ContainSubstring("panic: boom"))
		Expect(got[0]).To(ContainSubstring(`stack=`))
		Expect(got[0]).To(ContainSubstring("safe_test.go"))
	})

	It("Call returns true when the logger panics as well", func() {
		broken := slog.New(panicHandler{logger.Handler()})
		Expect(safe.Call(broken, "the broken logger", func() { panic("boom") })).To(BeTrue())
	})

	It("Call returns false and logs nothing when fn returns", func() {
		ran := false
		Expect(safe.Call(logger, "the thing", func() { ran = true })).To(BeFalse())
		Expect(ran).To(BeTrue())
		Expect(logged()).To(BeEmpty())
	})

	It("Call logs a repeated panic of a site once, and again after the site returns normally", func() {
		boom := func() { panic("repeat") }
		Expect(safe.Call(logger, "site repeat", boom)).To(BeTrue())
		Expect(safe.Call(logger, "site repeat", boom)).To(BeTrue())
		Expect(logged()).To(HaveLen(1))

		Expect(safe.Call(logger, "site repeat", func() {})).To(BeFalse())
		Expect(safe.Call(logger, "site repeat", boom)).To(BeTrue())
		Expect(logged()).To(HaveLen(2))
	})

	It("Call logs a panic of a site again when its text changes", func() {
		Expect(safe.Call(logger, "site text", func() { panic("one") })).To(BeTrue())
		Expect(safe.Call(logger, "site text", func() { panic("two") })).To(BeTrue())
		Expect(logged()).To(HaveLen(2))
	})

	It("Call keeps the state of each site apart", func() {
		boom := func() { panic("apart") }
		Expect(safe.Call(logger, "site a", boom)).To(BeTrue())
		Expect(safe.Call(logger, "site b", boom)).To(BeTrue())
		Expect(safe.Call(logger, "site a", func() {})).To(BeFalse())
		Expect(safe.Call(logger, "site b", boom)).To(BeTrue())
		Expect(logged()).To(HaveLen(2))
	})

	It("Call keeps at most 1024 sites on record however many panic", func() {
		safe.Reset()
		DeferCleanup(safe.Reset)
		for i := range 3000 {
			safe.Call(nil, fmt.Sprintf("site %d", i), func() { panic("many") })
		}
		Expect(safe.Sites()).To(BeNumerically("<=", 1024))
	})

	It("Go recovers on its goroutine", func() {
		safe.Go(logger, "the goroutine", func() { panic("boom") })

		Eventually(logged).WithTimeout(10 * time.Second).Should(HaveLen(1))
		Expect(logged()[0]).To(ContainSubstring(`in="the goroutine"`))
	})
})
