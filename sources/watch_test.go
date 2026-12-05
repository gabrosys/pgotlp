package sources_test

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

	"github.com/fsnotify/fsnotify"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/gabrosys/pgotlp/internal/logctx"
	"github.com/gabrosys/pgotlp/internal/logtest"
	"github.com/gabrosys/pgotlp/sources"
)

var _ = Describe("Watch", func() {
	var (
		dir     string
		file    string
		tick    chan time.Time
		retried chan struct{}
		count   atomic.Int32
		list    atomic.Pointer[[]string]
		errs    chan error
		cancel  context.CancelFunc
		done    chan error

		rec *logtest.Recorder
	)

	setFiles := func(files ...string) { list.Store(&files) }
	files := func() []string { return *list.Load() }

	logged := func(text string) int {
		n := 0
		for _, l := range rec.Lines() {
			if strings.Contains(l, text) {
				n++
			}
		}
		return n
	}

	// startWith runs watch and returns once it has notified that it is watching.
	startWith := func(watch func(ctx context.Context, notify func()) error, fs ...string) {
		GinkgoHelper()
		setFiles(fs...)
		var logger *slog.Logger
		rec, logger = logtest.New()
		var ctx context.Context
		ctx, cancel = context.WithCancel(logctx.Into(context.Background(), logger))
		go func() {
			done <- watch(ctx, func() { count.Add(1) })
		}()
		Eventually(count.Load, 5*time.Second).Should(Equal(int32(1)), "notifies once watching")
	}

	// signal tells step that a retry is done.
	signal := func() { retried <- struct{}{} }

	// start runs Watch with retries on tick.
	start := func(fs ...string) {
		GinkgoHelper()
		startWith(func(ctx context.Context, notify func()) error {
			return sources.WatchWith(ctx, tick, signal, files, notify)
		}, fs...)
	}

	// step makes Watch retry and returns once the retry is done.
	step := func() {
		GinkgoHelper()
		Eventually(tick, 5*time.Second).Should(BeSent(time.Time{}))
		Eventually(retried, 5*time.Second).Should(Receive())
	}

	// atLeast waits for n notifications; one change can raise several events.
	atLeast := func(n int32) {
		GinkgoHelper()
		Eventually(count.Load, 5*time.Second).Should(BeNumerically(">=", n))
	}

	expect := func(n int32) {
		GinkgoHelper()
		Eventually(count.Load, 5*time.Second).Should(Equal(n))
		Consistently(count.Load, 200*time.Millisecond).Should(Equal(n))
	}

	BeforeEach(func() {
		dir = GinkgoT().TempDir()
		file = filepath.Join(dir, "queries.yaml")
		write(file, "a:\n  query: SELECT 1\n")
		tick = make(chan time.Time)
		retried = make(chan struct{})
		count.Store(0)
		errs = make(chan error)
		done = make(chan error, 1)
	})

	AfterEach(func() {
		cancel()
		Eventually(done, 5*time.Second).Should(Receive(BeNil()))
	})

	It("notifies once watching and not again without a change", func() {
		start(file)
		expect(1)
		step()
		expect(1)
	})

	It("notifies after a write", func() {
		start(file)
		write(file, "a:\n  query: SELECT 2\n")
		atLeast(2)
	})

	It("notifies after an editor-style rename over the file", func() {
		start(file)
		tmp := filepath.Join(dir, ".queries.yaml.swp")
		write(tmp, "a:\n  query: SELECT 2\n")
		Expect(os.Rename(tmp, file)).To(Succeed())
		atLeast(2)
	})

	It("notifies after a ..data symlink swap", func() {
		Expect(os.Remove(file)).To(Succeed())
		v1 := filepath.Join(dir, "..2026_1")
		v2 := filepath.Join(dir, "..2026_2")
		Expect(os.Mkdir(v1, 0o700)).To(Succeed())
		Expect(os.Mkdir(v2, 0o700)).To(Succeed())
		write(filepath.Join(v1, "queries.yaml"), "a:\n  query: SELECT 1\n")
		write(filepath.Join(v2, "queries.yaml"), "a:\n  query: SELECT 2\n")
		Expect(os.Symlink("..2026_1", filepath.Join(dir, "..data"))).To(Succeed())
		Expect(os.Symlink(filepath.Join("..data", "queries.yaml"), file)).To(Succeed())

		start(file)

		Expect(os.Symlink("..2026_2", filepath.Join(dir, "..data_tmp"))).To(Succeed())
		Expect(os.Rename(filepath.Join(dir, "..data_tmp"), filepath.Join(dir, "..data"))).To(Succeed())
		Expect(os.RemoveAll(v1)).To(Succeed())
		atLeast(2)
	})

	It("notifies once after files() adds a directory, then watches it", func() {
		other := filepath.Join(GinkgoT().TempDir(), "headers")
		write(other, "a=1")
		start(file)

		setFiles(file, other)
		step()
		expect(2)

		write(other, "a=2")
		atLeast(3)
	})

	It("stops watching a directory files() no longer lists", func() {
		other := filepath.Join(GinkgoT().TempDir(), "headers")
		write(other, "a=1")
		start(file, other)

		setFiles(file)
		step()
		write(other, "a=2")
		expect(1)
	})

	It("retries a missing directory every 5 s, logging it and its recovery once", func() {
		// The missing directory sits outside the watched ones, so creating it raises no event.
		missing := filepath.Join(GinkgoT().TempDir(), "later")
		start(file, filepath.Join(missing, "q.yaml"))
		Expect(logged("watch the configuration files")).To(Equal(1))

		for range 3 {
			step()
		}
		Expect(logged("watch the configuration files")).To(Equal(1))
		expect(1)

		Expect(os.Mkdir(missing, 0o700)).To(Succeed())
		step()
		expect(2)
		Expect(logged("watching the configuration files again")).To(Equal(1))

		// A rename raises one event; a create followed by a write would raise two, and the second could land after the step.
		tmp := filepath.Join(filepath.Dir(missing), "q.yaml.tmp")
		write(tmp, "b:\n  query: SELECT 1\n")
		Expect(os.Rename(tmp, filepath.Join(missing, "q.yaml"))).To(Succeed())
		expect(3)
		Expect(logged("watch the configuration files")).To(Equal(1))
		Expect(logged("watching the configuration files again")).To(Equal(1))
	})

	It("logs an fsnotify error once and notifies", func() {
		startWith(func(ctx context.Context, notify func()) error {
			return sources.WatchWithErrors(ctx, tick, signal, files, notify, errs)
		}, file)
		errs <- fsnotify.ErrEventOverflow
		expect(2)
		errs <- fsnotify.ErrEventOverflow
		expect(3)
		Expect(logged("overflow")).To(Equal(1))
	})

	It("logs each kind of failure once while they alternate, and each recovery once", func() {
		missing := filepath.Join(dir, "later")
		startWith(func(ctx context.Context, notify func()) error {
			return sources.WatchWithErrors(ctx, tick, signal, files, notify, errs)
		}, file, filepath.Join(missing, "q.yaml"))
		for range 3 {
			errs <- fsnotify.ErrEventOverflow
			step()
		}
		Expect(logged("watch " + missing)).To(Equal(1))
		Expect(logged("overflow")).To(Equal(1))
		Expect(logged("watching the configuration files again")).To(BeZero())

		Expect(os.Mkdir(missing, 0o700)).To(Succeed())
		step()
		Eventually(func() int { return logged("watching the configuration files again") }, 5*time.Second).Should(Equal(2),
			"the directory and the fsnotify errors recover")
		Expect(logged("watch " + missing)).To(Equal(1))
		Expect(logged("overflow")).To(Equal(1))
	})
})
