package serverlog_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/gabrosys/pgotlp/internal/clock"
	"github.com/gabrosys/pgotlp/internal/clock/clocktest"
	"github.com/gabrosys/pgotlp/internal/logctx"
	"github.com/gabrosys/pgotlp/internal/serverlog"
	"github.com/gabrosys/pgotlp/safe"
	"github.com/gabrosys/pgotlp/selfmetrics"
	"github.com/gabrosys/pgotlp/settings"
)

// The engine passes its self-metrics to the reader.
var _ serverlog.Stats = (*selfmetrics.Stats)(nil)

// fakeStats records what a reader reports.
type fakeStats struct {
	mu         sync.Mutex // guards the fields below
	lines      map[serverlog.Outcome]int
	files      int
	lag        int64
	lagCalls   int
	readErrors int
	calls      int
}

func (s *fakeStats) LogLines(o serverlog.Outcome, n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	if s.lines == nil {
		s.lines = map[serverlog.Outcome]int{}
	}
	s.lines[o] += n
}

func (s *fakeStats) LogFiles(n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	s.files = n
}

func (s *fakeStats) LogLagBytes(n int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	s.lag = n
	s.lagCalls++
}

func (s *fakeStats) LogReadError() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	s.readErrors++
}

func (s *fakeStats) Lines() map[serverlog.Outcome]int {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := map[serverlog.Outcome]int{}
	for k, v := range s.lines {
		out[k] = v
	}
	return out
}

func (s *fakeStats) Files() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.files
}

func (s *fakeStats) Lag() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lag
}

// Polls is the number of polls that reached their end.
func (s *fakeStats) Polls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lagCalls
}

// Calls is the number of calls to any method.
func (s *fakeStats) Calls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

func (s *fakeStats) ReadErrors() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.readErrors
}

// fakeSink keeps the bodies of the records it accepts.
type fakeSink struct {
	mu       sync.Mutex // guards the fields below
	bodies   []string
	refuse   bool
	panics   bool
	calls    int
	maxBytes int // when set, a larger record is too large
}

func (s *fakeSink) accept(rec serverlog.Record) serverlog.Outcome {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	if s.panics {
		panic("sink failed")
	}
	if s.maxBytes > 0 && rec.Size > s.maxBytes {
		return serverlog.OutcomeTooLarge
	}
	if s.refuse {
		return ""
	}
	s.bodies = append(s.bodies, rec.Record.Body().AsString())
	return serverlog.OutcomeQueued
}

func (s *fakeSink) Sent() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string{}, s.bodies...)
}

func (s *fakeSink) Calls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

func (s *fakeSink) set(refuse, panics bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.refuse, s.panics = refuse, panics
}

// syncBuffer is a bytes.Buffer safe for concurrent use.
type syncBuffer struct {
	mu  sync.Mutex // guards buf
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// harness is a reader on a temporary directory, with a fake sink and fake stats.
type harness struct {
	dir   string
	stats *fakeStats
	sink  *fakeSink
	logs  *syncBuffer
	ctx   context.Context
	r     *serverlog.Reader
}

// newHarness builds a reader of <tmp>/log with the default logs settings changed by mod.
func newHarness(mod func(*settings.Logs)) *harness {
	h := &harness{
		dir:   filepath.Join(GinkgoT().TempDir(), "log"),
		stats: &fakeStats{},
		sink:  &fakeSink{},
		logs:  &syncBuffer{},
	}
	Expect(os.Mkdir(h.dir, 0o700)).To(Succeed())
	h.r = h.newReader(mod)
	h.ctx = logctx.Into(context.Background(),
		slog.New(slog.NewTextHandler(h.logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	return h
}

// newReader builds a reader of h's directory, sink and stats with the default logs settings changed by mod.
func (h *harness) newReader(mod func(*settings.Logs)) *serverlog.Reader {
	l := settings.DefaultLogs()
	l.Directory = h.dir
	l.PollInterval = 100 * time.Millisecond
	if mod != nil {
		mod(&l)
	}
	rules, err := serverlog.NewRules(l)
	Expect(err).NotTo(HaveOccurred())
	return serverlog.NewReader(l, rules, h.sink.accept, h.stats)
}

// replace makes a reader built with mod take over from h's reader, as a reload does.
func (h *harness) replace(mod func(*settings.Logs)) {
	r := h.newReader(mod)
	r.TakeOver(h.r)
	h.r = r
}

func (h *harness) poll() { h.r.Poll(h.ctx) }

// run starts h's reader and returns the function that stops it and waits until Run returns.
func (h *harness) run() (stop func()) {
	ctx, cancel := context.WithCancel(h.ctx)
	done := make(chan struct{})
	r := h.r
	go func() {
		defer GinkgoRecover()
		defer close(done)
		r.Run(ctx)
	}()
	stop = sync.OnceFunc(func() {
		cancel()
		// A stuck poll holds Run for stopWait; the rest is room for a loaded machine.
		Eventually(done).WithTimeout(10 * time.Second).Should(BeClosed())
	})
	DeferCleanup(stop)
	return stop
}

func (h *harness) path(name string) string { return filepath.Join(h.dir, name) }

// write appends raw text to the named file.
func (h *harness) write(name, text string) {
	f, err := os.OpenFile(h.path(name), os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o600)
	Expect(err).NotTo(HaveOccurred())
	_, err = f.WriteString(text)
	Expect(err).NotTo(HaveOccurred())
	Expect(f.Close()).To(Succeed())
}

// add appends one entry line per message to the named file.
func (h *harness) add(name string, messages ...string) {
	var b strings.Builder
	for _, m := range messages {
		b.WriteString(entry(m))
	}
	h.write(name, b.String())
}

// age sets the named file's modification time to d before now.
func (h *harness) age(name string, d time.Duration) {
	t := time.Now().Add(-d)
	Expect(os.Chtimes(h.path(name), t, t)).To(Succeed())
}

// entry returns the line of an entry with message m.
func entry(m string) string { return `{"message":"` + m + `"}` + "\n" }

// sized returns the message whose entry line is n bytes long, newline excluded.
func sized(n int) string { return strings.Repeat("x", n-len(`{"message":""}`)) }

// countingFile counts the bytes read from a file.
type countingFile struct {
	*os.File
	mu *sync.Mutex
	n  *int
}

func (f countingFile) ReadAt(p []byte, off int64) (int, error) {
	n, err := f.File.ReadAt(p, off)
	f.mu.Lock()
	defer f.mu.Unlock()
	*f.n += n
	return n, err
}

// stuck makes the files a reader opens hang in each read until release is called.
type stuck struct {
	waiting atomic.Int32 // reads hanging now
	most    atomic.Int32 // the most reads hanging at once
	ch      chan struct{}
	release func()
}

func newStuck() *stuck {
	s := &stuck{ch: make(chan struct{})}
	s.release = sync.OnceFunc(func() { close(s.ch) })
	DeferCleanup(s.release)
	return s
}

// open is the reader's open hook.
func (s *stuck) open(root *os.Root, name string) (serverlog.File, error) {
	f, err := root.OpenFile(name, os.O_RDONLY, 0)
	if err != nil {
		return nil, err
	}
	return stuckFile{File: f, s: s}, nil
}

// stuckFile is a file whose reads hang until its stuck is released.
type stuckFile struct {
	*os.File
	s *stuck
}

func (f stuckFile) ReadAt(p []byte, off int64) (int, error) {
	n := f.s.waiting.Add(1)
	for {
		m := f.s.most.Load()
		if n <= m || f.s.most.CompareAndSwap(m, n) {
			break
		}
	}
	<-f.s.ch
	f.s.waiting.Add(-1)
	return f.File.ReadAt(p, off)
}

// callsFile counts the reads and stats of a file.
type callsFile struct {
	serverlog.File
	n *atomic.Int32
}

func (f callsFile) ReadAt(p []byte, off int64) (int, error) {
	f.n.Add(1)
	return f.File.ReadAt(p, off)
}

func (f callsFile) Stat() (os.FileInfo, error) {
	f.n.Add(1)
	return f.File.Stat()
}

// openFDs returns the fstat of each descriptor the process holds.
func openFDs() []syscall.Stat_t {
	dir := "/proc/self/fd"
	if runtime.GOOS == "darwin" {
		dir = "/dev/fd"
	}
	entries, err := os.ReadDir(dir)
	Expect(err).NotTo(HaveOccurred())
	var out []syscall.Stat_t
	for _, e := range entries {
		fd, err := strconv.Atoi(e.Name())
		if err != nil {
			continue
		}
		var st syscall.Stat_t
		if syscall.Fstat(fd, &st) == nil { // the listing's own descriptor is closed by now
			out = append(out, st)
		}
	}
	return out
}

var _ = Describe("Reader", func() {
	It("starts a file that exists at the start at its end", func() {
		h := newHarness(nil)
		h.add("a.json", "old")
		h.poll()
		Expect(h.sink.Sent()).To(BeEmpty())
		h.add("a.json", "new")
		h.poll()
		h.poll()
		Expect(h.sink.Sent()).To(Equal([]string{"new"}))
	})

	It("reads a file that appears later from its start", func() {
		h := newHarness(nil)
		h.poll()
		h.add("a.json", "one", "two")
		h.poll()
		Expect(h.sink.Sent()).To(Equal([]string{"one", "two"}))
	})

	It("reads the files oldest modification time first", func() {
		h := newHarness(nil)
		h.poll()
		h.add("a.json", "a1", "a2")
		h.add("b.json", "b1", "b2")
		h.age("a.json", time.Hour)
		h.age("b.json", 2*time.Hour)
		h.poll()
		Expect(h.sink.Sent()).To(Equal([]string{"b1", "b2", "a1", "a2"}))
	})

	It("equal modification times in name order", func() {
		h := newHarness(nil)
		h.poll()
		h.add("pg-2.json", "2")
		h.add("pg-1.json", "1")
		t := time.Now().Add(-time.Hour).Truncate(time.Second)
		Expect(os.Chtimes(h.path("pg-1.json"), t, t)).To(Succeed())
		Expect(os.Chtimes(h.path("pg-2.json"), t, t)).To(Succeed())
		h.poll()
		Expect(h.sink.Sent()).To(Equal([]string{"1", "2"}))
	})

	It("keeps the position of a renamed file", func() {
		h := newHarness(nil)
		h.poll()
		h.add("a.json", "one")
		h.poll()
		Expect(os.Rename(h.path("a.json"), h.path("b.json"))).To(Succeed())
		h.add("b.json", "two")
		h.poll()
		h.poll()
		Expect(h.sink.Sent()).To(Equal([]string{"one", "two"}))
	})

	It("reads a truncated file again from its start", func() {
		h := newHarness(nil)
		h.poll()
		h.add("a.json", "one", "two")
		h.poll()
		Expect(os.Truncate(h.path("a.json"), 0)).To(Succeed())
		h.add("a.json", "three")
		h.poll()
		Expect(h.sink.Sent()).To(Equal([]string{"one", "two", "three"}))
	})

	It("reads only the newest maxFiles files", func() {
		h := newHarness(func(l *settings.Logs) { l.Limits.MaxFiles = 2 })
		h.poll()
		for i, name := range []string{"x.json", "y.json", "z.json"} {
			h.add(name, name)
			h.age(name, time.Duration(3-i)*time.Hour)
		}
		h.poll()
		Expect(h.sink.Sent()).To(Equal([]string{"y.json", "z.json"}))
		Expect(h.stats.Files()).To(Equal(2))
	})

	It("waits for the end of a partial line", func() {
		h := newHarness(nil)
		h.poll()
		h.write("a.json", `{"message":"a"`)
		h.poll()
		Expect(h.sink.Sent()).To(BeEmpty())
		h.write("a.json", "}\n")
		h.poll()
		Expect(h.sink.Sent()).To(Equal([]string{"a"}))
	})

	It("skips a line over maxLineBytes as too_large and reads the next", func() {
		h := newHarness(func(l *settings.Logs) { l.Limits.MaxLineBytes = 1024 })
		h.poll()
		h.add("a.json", sized(1025), "next", sized(1024))
		h.poll()
		Expect(h.sink.Sent()).To(Equal([]string{"next", sized(1024)}))
		Expect(h.stats.Lines()).To(HaveKeyWithValue(serverlog.OutcomeTooLarge, 1))
	})

	It("reads at most maxBytesPerPoll in one poll and the rest in the next", func() {
		h := newHarness(func(l *settings.Logs) {
			l.Limits.MaxLineBytes = 1024
			l.Limits.MaxBytesPerPoll = 64 << 10
		})
		var mu sync.Mutex
		read := 0
		h.r.SetOpen(func(root *os.Root, name string) (serverlog.File, error) {
			f, err := root.OpenFile(name, os.O_RDONLY, 0)
			if err != nil {
				return nil, err
			}
			return countingFile{File: f, mu: &mu, n: &read}, nil
		})
		h.poll()
		var want []string
		var b strings.Builder
		for i := range 2048 { // 2048 lines of 100 bytes: 200 KiB
			m := fmt.Sprintf("%04d%s", i, sized(99)[4:])
			want = append(want, m)
			b.WriteString(entry(m))
		}
		Expect(b.Len()).To(Equal(200 << 10))
		h.write("a.json", b.String())
		for range 4 {
			mu.Lock()
			read = 0
			mu.Unlock()
			h.poll()
			mu.Lock()
			Expect(read).To(BeNumerically("<=", 64<<10))
			mu.Unlock()
		}
		Expect(h.sink.Sent()).To(Equal(want))
	})

	It("pauses while the queue is full and goes on where it stopped", func() {
		h := newHarness(nil)
		h.poll()
		h.add("a.json", "one", "two", "three")
		h.sink.set(true, false)
		h.poll()
		Expect(h.sink.Calls()).To(Equal(1))
		Expect(h.stats.Lines()).To(BeEmpty())
		info, err := os.Stat(h.path("a.json"))
		Expect(err).NotTo(HaveOccurred())
		Expect(h.stats.Lag()).To(Equal(info.Size()))
		h.sink.set(false, false)
		h.poll()
		h.poll()
		Expect(h.sink.Sent()).To(Equal([]string{"one", "two", "three"}))
		Expect(h.stats.Lag()).To(BeZero())
	})

	It("drops a record larger than the queue and reads the next", func() {
		h := newHarness(nil)
		h.sink.maxBytes = 2000
		h.poll()
		h.add("a.json", "one", sized(3000), "two")
		h.poll()
		Expect(h.sink.Sent()).To(Equal([]string{"one", "two"}))
		Expect(h.stats.Lines()).To(Equal(map[serverlog.Outcome]int{
			serverlog.OutcomeQueued: 2, serverlog.OutcomeTooLarge: 1,
		}))
		Expect(h.stats.Lag()).To(BeZero())
	})

	It("reads a file that appears after a reload from its start", func() {
		h := newHarness(nil)
		h.add("a.json", "old")
		h.poll()
		h.add("b.json", "one")
		h.replace(func(l *settings.Logs) { l.Limits.MaxLineBytes = 2048 })
		h.poll()
		h.poll()
		Expect(h.sink.Sent()).To(Equal([]string{"one"}))
	})

	It("reload of the pattern starts new files at their size", func() {
		h := newHarness(nil)
		h.add("a.json", "old")
		h.poll()
		h.add("a.json", "a")
		h.add("b.json", "b")
		h.replace(func(l *settings.Logs) { l.Files = "?.json" })
		h.poll()
		Expect(h.sink.Sent()).To(Equal([]string{"a"}))
	})

	It("warns once while the directory is missing and reads it once it exists", func() {
		h := newHarness(nil)
		Expect(os.Remove(h.dir)).To(Succeed())
		for range 3 {
			h.poll()
		}
		Expect(strings.Count(h.logs.String(), "level=WARN")).To(Equal(1))
		Expect(h.stats.ReadErrors()).To(Equal(3))
		Expect(os.Mkdir(h.dir, 0o700)).To(Succeed())
		h.add("a.json", "one")
		h.poll()
		Expect(h.sink.Sent()).To(Equal([]string{"one"}))
	})

	It("skips a FIFO without blocking", func() {
		h := newHarness(nil)
		h.poll()
		Expect(syscall.Mkfifo(h.path("p.json"), 0o600)).To(Succeed())
		h.add("a.json", "one")
		done := make(chan struct{})
		go func() {
			defer GinkgoRecover()
			defer close(done)
			h.poll()
		}()
		Eventually(done).WithTimeout(time.Second).Should(BeClosed())
		Expect(h.sink.Sent()).To(Equal([]string{"one"}))
	})

	It("skips a FIFO swapped in after the listing without blocking", func() {
		h := newHarness(nil)
		h.poll()
		h.add("a.json", "one")
		fifo := h.path("a.json")
		h.r.SetOpen(func(root *os.Root, name string) (serverlog.File, error) {
			Expect(os.Remove(fifo)).To(Succeed())
			Expect(syscall.Mkfifo(fifo, 0o600)).To(Succeed())
			return serverlog.OpenFile(root, name)
		})
		DeferCleanup(func() {
			// Unblocks an open that waits for a writer.
			if f, err := os.OpenFile(filepath.Clean(fifo), os.O_WRONLY|syscall.O_NONBLOCK, 0); err == nil {
				Expect(f.Close()).To(Succeed())
			}
		})
		done := make(chan struct{})
		go func() {
			defer GinkgoRecover()
			defer close(done)
			h.poll()
		}()
		Eventually(done).WithTimeout(time.Second).Should(BeClosed())
		Expect(h.sink.Calls()).To(BeZero())
	})

	It("reads nothing through a symlink that leaves the directory", func() {
		h := newHarness(nil)
		outside := filepath.Join(filepath.Dir(h.dir), "x.json")
		h.poll()
		Expect(os.WriteFile(outside, []byte(entry("outside")), 0o600)).To(Succeed())
		Expect(os.Symlink("../x.json", h.path("link.json"))).To(Succeed())
		h.poll()
		Expect(os.WriteFile(outside, []byte(entry("outside")+entry("more")), 0o600)).To(Succeed())
		h.poll()
		Expect(h.sink.Sent()).To(BeEmpty())
	})

	It("holds no file descriptor between polls", func() {
		h := newHarness(nil)
		h.poll()
		h.add("a.json", "a")
		h.add("b.json", "b")
		var files []syscall.Stat_t
		for _, name := range []string{"a.json", "b.json"} {
			var st syscall.Stat_t
			Expect(syscall.Stat(h.path(name), &st)).To(Succeed())
			files = append(files, st)
		}
		held := func() bool {
			for _, fd := range openFDs() {
				for _, st := range files {
					if fd.Dev == st.Dev && fd.Ino == st.Ino {
						return true
					}
				}
			}
			return false
		}
		h.poll()
		Expect(h.sink.Sent()).To(Equal([]string{"a", "b"}))
		Expect(held()).To(BeFalse())
		h.add("a.json", "a2")
		h.poll()
		Expect(held()).To(BeFalse())
		Expect(os.Remove(h.path("a.json"))).To(Succeed())
		Expect(os.Remove(h.path("b.json"))).To(Succeed())
		h.poll()
		Expect(held()).To(BeFalse())
	})

	It("logs no entry text for an invalid line, a line too large or a file it cannot read", func() {
		h := newHarness(func(l *settings.Logs) { l.Limits.MaxLineBytes = 1024 })
		h.poll()
		h.write("a.json", `{"message":"SECRET-xyz" x}`+"\n")
		h.add("a.json", "SECRET-xyz"+sized(1100))
		h.add("b.json", "b")
		Expect(os.Chmod(h.path("b.json"), 0)).To(Succeed())
		h.poll()
		Expect(h.stats.Lines()).To(Equal(map[serverlog.Outcome]int{
			serverlog.OutcomeInvalid: 1, serverlog.OutcomeTooLarge: 1,
		}))
		Expect(h.logs.String()).To(ContainSubstring("b.json"))
		Expect(h.logs.String()).NotTo(ContainSubstring("SECRET-xyz"))
	})

	It("recovers from a panic of the sink, logs it once and goes on", func() {
		safe.Reset()
		h := newHarness(nil)
		ctx, cancel := context.WithCancel(h.ctx)
		done := make(chan struct{})
		go func() {
			defer GinkgoRecover()
			defer close(done)
			h.r.Run(ctx)
		}()
		DeferCleanup(func() {
			cancel()
			Eventually(done).Should(BeClosed())
		})
		Eventually(h.stats.Polls).Should(BeNumerically(">=", 1))
		h.sink.set(false, true)
		h.add("a.json", "one")
		Eventually(h.sink.Calls).Should(BeNumerically(">=", 3))
		h.sink.set(false, false)
		Eventually(h.sink.Sent).Should(Equal([]string{"one"}))
		Expect(strings.Count(h.logs.String(), "recovered from a panic")).To(Equal(1))
	})

	It("counts each line by its outcome", func() {
		h := newHarness(func(l *settings.Logs) {
			l.Limits.MaxLineBytes = 1024
			l.Exclude = []settings.LogRule{{ApplicationNames: []string{"skip"}}}
		})
		h.poll()
		filtered := `{"message":"f","application_name":"skip"}` + "\n"
		h.add("a.json", "q1", "q2")
		h.write("a.json", filtered+"nope\n"+filtered)
		h.add("a.json", sized(2000), "q3")
		h.poll()
		Expect(h.sink.Sent()).To(Equal([]string{"q1", "q2", "q3"}))
		Expect(h.stats.Lines()).To(Equal(map[serverlog.Outcome]int{
			serverlog.OutcomeQueued: 3, serverlog.OutcomeFiltered: 2,
			serverlog.OutcomeInvalid: 1, serverlog.OutcomeTooLarge: 1,
		}))
	})

	It("reads only the files that match the pattern", func() {
		h := newHarness(nil)
		h.poll()
		h.add("postgresql.log", "log")
		h.add("a.json", "json")
		h.poll()
		Expect(h.sink.Sent()).To(Equal([]string{"json"}))
	})

	It("forgets a removed file and reads it from its start when it comes back", func() {
		h := newHarness(nil)
		h.poll()
		h.add("a.json", "one")
		h.add("b.json", "b")
		h.poll()
		Expect(h.stats.Files()).To(Equal(2))
		Expect(os.Remove(h.path("a.json"))).To(Succeed())
		h.poll()
		Expect(h.stats.Files()).To(Equal(1))
		h.add("a.json", "again")
		h.poll()
		Expect(h.stats.Files()).To(Equal(2))
		Expect(h.sink.Sent()).To(ContainElement("again"))
	})

	It("returns from Run StopWait after stop while a poll is stuck", func() {
		clk := clocktest.New(time.Now())
		DeferCleanup(clock.Set(clk))
		h := newHarness(nil)
		st := newStuck()
		h.r.SetOpen(st.open)
		ctx, cancel := context.WithCancel(h.ctx)
		DeferCleanup(cancel)
		done := make(chan struct{})
		go func() {
			defer GinkgoRecover()
			defer close(done)
			h.r.Run(ctx)
		}()
		Eventually(h.stats.Polls).Should(BeNumerically(">=", 1))
		h.add("a.json", "one")
		Eventually(clk.HasWaiters).Should(BeTrue())
		clk.Step(100 * time.Millisecond)
		Eventually(st.waiting.Load).Should(BeEquivalentTo(1))

		cancel()
		// The stuck poll arms no timer, so the one armed now is the wait at shutdown.
		Eventually(clk.HasWaiters).Should(BeTrue())
		clk.Step(serverlog.StopWait() - time.Nanosecond)
		Consistently(done, 100*time.Millisecond).ShouldNot(BeClosed())
		clk.Step(time.Nanosecond)
		Eventually(done).Should(BeClosed())
	})

	It("keeps at most one stuck poll across restarts", func() {
		DeferCleanup(serverlog.SetStopWait(100 * time.Millisecond))
		h := newHarness(nil)
		st := newStuck()
		h.r.SetOpen(st.open)
		stop := h.run()
		Eventually(h.stats.Polls).Should(BeNumerically(">=", 1))
		h.add("a.json", "one")
		Eventually(st.waiting.Load).Should(BeEquivalentTo(1))
		stop()
		for range 3 {
			stop()
			h.replace(nil)
			h.r.SetOpen(st.open)
			stop = h.run()
			Consistently(st.waiting.Load).WithTimeout(300 * time.Millisecond).Should(BeEquivalentTo(1))
		}
		Expect(st.most.Load()).To(BeEquivalentTo(1))
		st.release()
		Eventually(h.sink.Sent).Should(Equal([]string{"one"}))
		Expect(st.most.Load()).To(BeEquivalentTo(1))
	})

	It("stuck poll reports nothing after stop", func() {
		DeferCleanup(serverlog.SetStopWait(100 * time.Millisecond))
		h := newHarness(nil)
		st := newStuck()
		h.r.SetOpen(st.open)
		stop := h.run()
		Eventually(h.stats.Polls).Should(BeNumerically(">=", 1))
		h.add("a.json", "one")
		Eventually(st.waiting.Load).Should(BeEquivalentTo(1))
		stop()
		calls := h.stats.Calls()
		st.release()
		Eventually(st.waiting.Load).Should(BeZero())
		Consistently(h.stats.Calls).WithTimeout(300 * time.Millisecond).Should(Equal(calls))
		Expect(h.sink.Calls()).To(BeZero())
	})

	It("stuck poll logs nothing and stops its file calls after stop", func() {
		DeferCleanup(serverlog.SetStopWait(100 * time.Millisecond))
		h := newHarness(func(l *settings.Logs) { l.Limits.MaxLineBytes = 1024 })
		st := newStuck()
		var opens, calls atomic.Int32
		h.r.SetOpen(func(root *os.Root, name string) (serverlog.File, error) {
			if opens.Add(1) == 1 {
				return nil, errors.New("first open fails")
			}
			f, err := st.open(root, name)
			if err != nil {
				return nil, err
			}
			return callsFile{File: f, n: &calls}, nil
		})
		stop := h.run()
		Eventually(h.stats.Polls).Should(BeNumerically(">=", 1))
		h.write("a.json", strings.Repeat("not json\n", 1024)) // 9 KiB of invalid lines: several reads
		Eventually(h.logs.String).Should(ContainSubstring("open a server log file"))
		Eventually(st.waiting.Load).Should(BeEquivalentTo(1))
		stop()
		logs, n := h.logs.String(), calls.Load()
		st.release()
		Eventually(st.waiting.Load).Should(BeZero())
		Consistently(calls.Load).WithTimeout(300 * time.Millisecond).Should(Equal(n))
		Expect(h.logs.String()).To(Equal(logs))
	})

	It("stuck poll delays a restarted reader", func() {
		DeferCleanup(serverlog.SetStopWait(100 * time.Millisecond))
		h := newHarness(nil)
		st := newStuck()
		h.r.SetOpen(st.open)
		stop := h.run()
		Eventually(h.stats.Polls).Should(BeNumerically(">=", 1))
		h.add("a.json", "one")
		Eventually(st.waiting.Load).Should(BeEquivalentTo(1))
		stop()
		prev := h.r
		h.r = h.newReader(nil)
		h.r.After(prev.Idle())
		h.r.SetOpen(st.open)
		polls := h.stats.Polls()
		h.run()
		Consistently(h.stats.Polls).WithTimeout(300 * time.Millisecond).Should(Equal(polls))
		st.release()
		Eventually(h.stats.Polls).Should(BeNumerically(">", polls))
		h.add("a.json", "three")
		Eventually(h.sink.Sent).Should(Equal([]string{"three"}))
	})
})
