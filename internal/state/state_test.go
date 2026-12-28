package state_test

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/gabrosys/pgotlp/internal/logctx"
	"github.com/gabrosys/pgotlp/internal/logtest"
	"github.com/gabrosys/pgotlp/internal/serverlog"
	"github.com/gabrosys/pgotlp/internal/state"
)

// at returns a state with one log file sent up to offset.
func at(offset int64) state.State {
	return state.State{Logs: &serverlog.Positions{Directory: "/log", Pattern: "*.json", Files: []serverlog.Position{{
		Name: "pg-1.json", Head: bytes.Repeat([]byte{7}, 32), HeadBytes: 1024, Offset: offset,
	}}}}
}

// lines counts the lines of rec that contain text.
func lines(rec *logtest.Recorder, text string) int {
	return strings.Count(strings.Join(rec.Lines(), "\n"), text)
}

var _ = Describe("The state file", func() {
	var (
		path string
		rec  *logtest.Recorder
		ctx  context.Context
		mu   sync.Mutex // guards cur
		cur  state.State
		errs atomic.Int32
	)
	BeforeEach(func() {
		path = filepath.Join(GinkgoT().TempDir(), "state.json")
		r, logger := logtest.New()
		rec, ctx = r, logctx.Into(context.Background(), logger)
		cur = at(5000)
		errs.Store(0)
	})
	snapshot := func() state.State {
		mu.Lock()
		defer mu.Unlock()
		return cur
	}
	set := func(s state.State) {
		mu.Lock()
		defer mu.Unlock()
		cur = s
	}
	failed := func() { errs.Add(1) }
	offset := func() int64 {
		if l := state.Load(ctx, path).Logs; l != nil {
			return l.Files[0].Offset
		}
		return -1
	}

	Describe("saving the state", func() {
		It("loads again unchanged, with mode 0600", func() {
			Expect(os.WriteFile(path+".tmp", []byte("left behind"), 0o644)).To(Succeed()) //nolint:gosec // the mode under test
			s := state.NewSaver(ctx, path, snapshot, failed)
			s.Wake()
			Eventually(func() error { _, err := os.Stat(path); return err }).Should(Succeed())
			s.Close()

			info, err := os.Stat(path)
			Expect(err).NotTo(HaveOccurred())
			Expect(info.Mode().Perm()).To(Equal(os.FileMode(0o600)))
			Expect(state.Load(ctx, path)).To(Equal(at(5000)))
			Expect(path + ".tmp").NotTo(BeAnExistingFile())
			Expect(rec.Lines()).To(BeEmpty())
		})

		It("saves at Close what was never asked for", func() {
			state.NewSaver(ctx, path, snapshot, failed).Close()
			Expect(offset()).To(Equal(int64(5000)))
		})

		It("keeps the old file when a save fails before the rename", func() {
			s := state.NewSaver(ctx, path, snapshot, failed)
			s.Wake()
			Eventually(offset).Should(Equal(int64(5000)))
			// A directory with a file in it can't be removed.
			Expect(os.MkdirAll(filepath.Join(path+".tmp", "x"), 0o700)).To(Succeed())
			set(at(6000))
			s.Wake()
			Eventually(errs.Load).Should(Equal(int32(1)))
			Expect(offset()).To(Equal(int64(5000)))

			Expect(os.RemoveAll(path + ".tmp")).To(Succeed())
			s.Close()
			Expect(offset()).To(Equal(int64(6000)))
			Expect(lines(rec, `msg="save the state file"`)).To(Equal(1))
			Expect(lines(rec, "saving the state file again")).To(Equal(1))
		})

		It("doesn't write an unchanged state again", func() {
			var syncs atomic.Int32
			s := state.NewSaverWithSync(ctx, path, snapshot, failed, func(*os.File) error { syncs.Add(1); return nil })
			s.Wake()
			Eventually(syncs.Load).Should(Equal(int32(1)))
			s.Wake()
			s.Close()
			Expect(syncs.Load()).To(Equal(int32(1)))
		})
	})

	Describe("The bounds of the saved windows", func() {
		const window = `{"query":"ev","database":"app","fingerprint":"f","lower":"2026-01-02T03:04:05Z","span":%d}`
		content := func(span int) string {
			return fmt.Sprintf(`{"version":1,"events":{"key":"AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8=","windows":[`+window+`]}}`, span)
		}

		It("load and save the windows unchanged", func() {
			write(path, content(5))
			set(state.Load(ctx, path))
			Expect(rec.Lines()).To(BeEmpty())
			state.NewSaver(ctx, path, snapshot, failed).Close()
			data, err := os.ReadFile(path) //nolint:gosec // the test's own file
			Expect(err).NotTo(HaveOccurred())
			Expect(string(data)).To(Equal(content(5)))
		})

		It("load as no state with one warning when a window is damaged", func() {
			write(path, content(-5))
			Expect(state.Load(ctx, path)).To(Equal(state.State{}))
			Expect(lines(rec, "level=WARN")).To(Equal(1))
			Expect(rec.Lines()).To(HaveLen(1))
		})
	})

	Describe("faults of the state file", func() {
		It("takes a missing file as a first start", func() {
			Expect(state.Load(ctx, path)).To(Equal(state.State{}))
			Expect(rec.Lines()).To(BeEmpty())
		})

		DescribeTable("loads as no state with one warning",
			func(damage func()) {
				damage()
				Expect(state.Load(ctx, path)).To(Equal(state.State{}))
				Expect(rec.Lines()).To(HaveLen(1))
				Expect(rec.Lines()[0]).To(HavePrefix("level=WARN"))
			},
			Entry("cut off", func() { write(path, `{"version":1,"logs":{"dir`) }),
			Entry("empty", func() { write(path, "") }),
			Entry("another version", func() { write(path, `{"version":2}`) }),
			Entry("a negative position", func() { write(path, `{"version":1,"logs":{"files":[{"offset":-1}]}}`) }),
			Entry("a position without a hash", func() {
				write(path, `{"version":1,"logs":{"files":[{"offset":9000,"headBytes":1024}]}}`)
			}),
			Entry("larger than 64 MiB", func() {
				write(path, "{}")
				Expect(os.Truncate(path, 64<<20+1)).To(Succeed())
			}),
			Entry("a directory", func() { Expect(os.Mkdir(path, 0o700)).To(Succeed()) }),
		)

		It("gives up a read that hangs", func() {
			Expect(syscall.Mkfifo(path, 0o600)).To(Succeed()) // opening it waits for a writer
			DeferCleanup(func() {
				w, err := os.OpenFile(path, os.O_RDWR, 0) //nolint:gosec // the test's own file
				Expect(err).NotTo(HaveOccurred())
				Expect(w.Close()).To(Succeed())
			})
			start := time.Now()
			Expect(state.Load(ctx, path)).To(Equal(state.State{}))
			Expect(time.Since(start)).To(BeNumerically("~", 2*time.Second, time.Second))
			Expect(lines(rec, "level=WARN")).To(Equal(1))
		})

		It("starts no second save beside one that hangs, and gives it up at Close", func() {
			write(path, "old")
			release, done := make(chan struct{}), make(chan struct{})
			var syncs atomic.Int32
			s := state.NewSaverWithSync(ctx, path, snapshot, failed, func(*os.File) error {
				defer close(done)
				syncs.Add(1)
				<-release
				return nil
			})
			s.Wake()
			Eventually(syncs.Load).Should(Equal(int32(1)))
			for range 5 {
				set(at(6000))
				s.Wake()
			}
			start := time.Now()
			s.Close()
			Expect(time.Since(start)).To(BeNumerically("~", 2*time.Second, time.Second))
			Expect(syncs.Load()).To(Equal(int32(1)))

			// The save left behind neither replaces the file nor counts.
			n := len(rec.Lines())
			close(release)
			Eventually(done).Should(BeClosed())
			Consistently(func() (string, error) { b, err := os.ReadFile(path); return string(b), err }). //nolint:gosec // the test's own file
															WithTimeout(200 * time.Millisecond).Should(Equal("old"))
			Expect(errs.Load()).To(BeZero())
			Expect(rec.Lines()).To(HaveLen(n))
		})

		DescribeTable("survives a log handler that panics",
			func(msg string) {
				dir := filepath.Join(filepath.Dir(path), "missing")
				lctx := logctx.Into(context.Background(), slog.New(brokenHandler{msg}))
				s := state.NewSaver(lctx, filepath.Join(dir, "state.json"), snapshot, failed)
				s.Wake()
				Eventually(errs.Load).Should(Equal(int32(1)))
				Expect(os.Mkdir(dir, 0o700)).To(Succeed())
				s.Close()
				Expect(filepath.Join(dir, "state.json")).To(BeAnExistingFile())

				write(path, "damaged")
				Expect(state.Load(lctx, path)).To(Equal(state.State{}))
			},
			Entry("at a failed save", "save the state file"),
			Entry("at the first save after it", "saving the state file again"),
			Entry("at a damaged file", "starting without the saved state"),
		)

		It("goes on after a snapshot that panics", func() {
			var calls atomic.Int32
			s := state.NewSaver(ctx, path, func() state.State {
				if calls.Add(1) == 1 {
					panic("broke")
				}
				return at(7000)
			}, failed)
			s.Wake()
			Eventually(errs.Load).Should(Equal(int32(1)))
			s.Close()
			Expect(offset()).To(Equal(int64(7000)))
		})
	})
})

// brokenHandler is a log handler of a host that panics at the message msg.
type brokenHandler struct{ msg string }

func (brokenHandler) Enabled(context.Context, slog.Level) bool { return true }

func (p brokenHandler) Handle(_ context.Context, r slog.Record) error {
	if r.Message == p.msg {
		panic("the log handler broke")
	}
	return nil
}

func (p brokenHandler) WithAttrs([]slog.Attr) slog.Handler { return p }
func (p brokenHandler) WithGroup(string) slog.Handler      { return p }

// write replaces the file at path with text.
func write(path, text string) {
	GinkgoHelper()
	Expect(os.WriteFile(path, []byte(text), 0o600)).To(Succeed())
}
