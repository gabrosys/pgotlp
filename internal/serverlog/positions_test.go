package serverlog_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/gabrosys/pgotlp/internal/serverlog"
	"github.com/gabrosys/pgotlp/settings"
)

// saving is a harness whose reader keeps its positions.
type saving struct {
	*harness
	unsent atomic.Int64 // the entries still queued
}

func newSaving(mod func(*settings.Logs)) *saving {
	h := &saving{harness: newHarness(mod)}
	h.r.SetUnsent(func() int { return int(h.unsent.Load()) })
	return h
}

// restart replaces the reader with one of a new process, built with mod, that resumes from the saved positions.
func (h *saving) restart(mod func(*settings.Logs)) {
	GinkgoHelper()
	data, err := json.Marshal(h.r.Positions())
	Expect(err).NotTo(HaveOccurred())
	var p *serverlog.Positions
	Expect(json.Unmarshal(data, &p)).To(Succeed())
	h.r = h.newReader(mod)
	h.unsent.Store(0)
	h.r.SetUnsent(func() int { return int(h.unsent.Load()) })
	if p != nil {
		for _, f := range p.Files {
			Expect(f.Valid()).To(BeTrue())
		}
		h.r.Resume(*p)
	}
}

// offsets returns the saved position of each file by name.
func (h *saving) offsets() map[string]int64 {
	GinkgoHelper()
	p := h.r.Positions()
	Expect(p).NotTo(BeNil())
	out := map[string]int64{}
	for _, f := range p.Files {
		out[f.Name] = f.Offset
	}
	return out
}

func inode(path string) uint64 {
	GinkgoHelper()
	var st syscall.Stat_t
	Expect(syscall.Stat(path, &st)).To(Succeed())
	return st.Ino
}

var _ = Describe("A resumed reader", func() {
	It("reads the rest of a file, also after a rename", func() {
		h := newSaving(nil)
		h.add("a.json", "old")
		h.poll()
		h.add("a.json", "1")
		h.poll()
		h.add("a.json", "2")
		h.restart(nil)
		h.poll()
		Expect(h.sink.Sent()).To(Equal([]string{"1", "2"}))

		h.add("a.json", "3")
		Expect(os.Rename(h.path("a.json"), h.path("b.json"))).To(Succeed())
		h.restart(nil)
		h.poll()
		Expect(h.sink.Sent()).To(Equal([]string{"1", "2", "3"}))
	})

	It("reads a file that a rotation added from 0", func() {
		h := newSaving(nil)
		h.poll() // an empty directory
		h.restart(nil)
		h.add("a.json", "1")
		h.poll()
		h.add("a.json", "2")
		h.age("a.json", time.Minute)
		h.add("b.json", "3")
		h.restart(nil)
		h.poll()
		Expect(h.sink.Sent()).To(Equal([]string{"1", "2", "3"}))
	})

	It("reads a new file under the old name and with the old inode number from 0", func() {
		h := newSaving(nil)
		h.poll()
		h.add("a.json", "1", "2")
		h.poll()
		before := inode(h.path("a.json"))
		// Rewritten in place, and longer than before: neither the name, the inode number nor the size tells.
		text := entry("new 1") + entry("new 2") + entry("new 3")
		Expect(os.WriteFile(h.path("a.json"), []byte(text), 0o600)).To(Succeed())
		Expect(inode(h.path("a.json"))).To(Equal(before))
		h.restart(nil)
		h.poll()
		Expect(h.sink.Sent()).To(Equal([]string{"1", "2", "new 1", "new 2", "new 3"}))
	})

	It("reads a truncated file from 0", func() {
		h := newSaving(nil)
		h.poll()
		long := sized(2000)
		h.add("a.json", long, "2")
		h.poll()
		// The first 1024 bytes stay, so only the size tells.
		h.add("b.json", "x")
		Expect(os.Truncate(h.path("a.json"), int64(len(entry(long))))).To(Succeed())
		h.restart(nil)
		h.poll()
		Expect(h.sink.Sent()).To(ConsistOf(long, "2", long, "x"))
	})

	It("keeps the position of a known file with another pattern, and starts an unknown one at its size", func() {
		only := func(pattern string) func(*settings.Logs) { return func(l *settings.Logs) { l.Files = pattern } }
		h := newSaving(only("a.json"))
		h.add("a.json", "old")
		h.add("b.json", "unknown")
		h.poll()
		h.add("a.json", "1")
		h.restart(only("*.json"))
		h.poll()
		Expect(h.sink.Sent()).To(Equal([]string{"1"}))
		h.add("b.json", "2")
		h.poll()
		Expect(h.sink.Sent()).To(Equal([]string{"1", "2"}))
	})

	It("keeps the position of a file that moved to another directory", func() {
		h := newSaving(nil)
		h.add("a.json", "old")
		h.poll()
		h.add("a.json", "1")
		moved := filepath.Join(GinkgoT().TempDir(), "moved")
		Expect(os.Rename(h.dir, moved)).To(Succeed())
		h.dir = moved
		h.add("b.json", "unknown")
		h.restart(nil)
		h.poll()
		Expect(h.sink.Sent()).To(Equal([]string{"1"}))
	})

	It("waits for a directory that is missing at the first poll", func() {
		h := newSaving(nil)
		h.add("a.json", "old")
		h.poll()
		h.add("a.json", "1")
		away := h.dir + ".away"
		h.restart(nil)
		Expect(os.Rename(h.dir, away)).To(Succeed())
		h.poll()
		h.restart(nil) // a second restart before the directory is back
		h.poll()
		Expect(os.Rename(away, h.dir)).To(Succeed())
		h.poll()
		Expect(h.sink.Sent()).To(Equal([]string{"1"}))
	})

	It("waits for a file that can't be opened yet", func() {
		h := newSaving(nil)
		h.add("a.json", "old")
		h.add("b.json", "old")
		h.poll()
		h.add("a.json", "1")
		h.add("b.json", "2")
		var closed atomic.Bool
		closed.Store(true)
		deny := func() {
			h.r.SetOpen(func(root *os.Root, name string) (serverlog.File, error) {
				if closed.Load() && name == "a.json" {
					return nil, os.ErrPermission
				}
				return serverlog.OpenFile(root, name)
			})
		}
		h.restart(nil)
		deny()
		h.poll()
		Expect(h.sink.Sent()).To(Equal([]string{"2"}))
		h.restart(nil) // the position not used yet is still there
		deny()
		h.poll()
		closed.Store(false)
		h.poll()
		Expect(h.sink.Sent()).To(Equal([]string{"2", "1"}))
	})

	It("reads the entries that were still queued again", func() {
		h := newSaving(nil)
		h.poll()
		h.add("a.json", "1", "2", "3")
		h.unsent.Store(3)
		h.poll()
		h.unsent.Store(2)
		h.restart(nil)
		h.poll()
		Expect(h.sink.Sent()).To(Equal([]string{"1", "2", "3", "2", "3"}))
	})

	It("goes on inside a line that is too large", func() {
		small := func(l *settings.Logs) { l.Limits.MaxLineBytes = 1024 }
		h := newSaving(small)
		h.poll()
		h.write("a.json", `{"message":"`+strings.Repeat("x", 5000))
		h.poll()
		h.write("a.json", `"}`+"\n"+entry("1"))
		h.restart(small)
		h.poll()
		Expect(h.sink.Sent()).To(Equal([]string{"1"}))
		Expect(h.stats.Lines()).To(Equal(map[serverlog.Outcome]int{serverlog.OutcomeTooLarge: 1, serverlog.OutcomeQueued: 1}))
	})

	It("recognises a file that no entry was sent of by its name, with another pattern", func() {
		only := func(pattern string) func(*settings.Logs) { return func(l *settings.Logs) { l.Files = pattern } }
		h := newSaving(only("a*.json"))
		h.poll()
		h.add("a1.json", "1", "2")
		h.write("a2.json", `{"message":"3"`)
		h.write("a3.json", "")
		h.unsent.Store(2)
		h.poll()
		h.write("b.json", entry("unknown"))
		h.restart(only("*.json"))
		h.write("a2.json", "}\n")
		h.add("a3.json", "4")
		h.poll()
		Expect(h.sink.Sent()).To(ConsistOf("1", "2", "1", "2", "3", "4"))
	})

	DescribeTable("starts a file of another directory at its size, though a file of its name was saved at 0",
		func(first string, unsent int64) {
			h := newSaving(nil)
			h.poll()
			h.write("a.json", first)
			h.unsent.Store(unsent)
			h.poll()
			n := len(h.sink.Sent())
			h.dir = GinkgoT().TempDir()
			h.add("a.json", "from before")
			h.restart(nil)
			h.poll()
			h.add("a.json", "later")
			h.poll()
			Expect(h.sink.Sent()[n:]).To(Equal([]string{"later"}))
		},
		Entry("empty", "", int64(0)),
		Entry("with a partial line", `{"message":"half`, int64(0)),
		Entry("with its first entry queued", entry("queued"), int64(1)),
	)

	It("starts an unknown file at its size when another directory is missing at the first polls", func() {
		h := newSaving(nil)
		h.add("a.json", "old")
		h.poll()
		h.add("a.json", "1")
		away := filepath.Join(GinkgoT().TempDir(), "away")
		Expect(os.Rename(h.dir, away)).To(Succeed())
		h.dir = filepath.Join(GinkgoT().TempDir(), "moved")
		h.restart(nil)
		h.poll()
		h.poll()
		Expect(os.Rename(away, h.dir)).To(Succeed())
		h.add("b.json", "unknown")
		h.poll()
		Expect(h.sink.Sent()).To(Equal([]string{"1"}))
		h.add("c.json", "2")
		h.poll()
		Expect(h.sink.Sent()).To(Equal([]string{"1", "2"}))
	})

	It("takes the saved positions over at a reload before its first poll", func() {
		h := newSaving(nil)
		h.add("a.json", "old")
		h.poll()
		h.add("a.json", "1")
		h.restart(nil)
		next := h.newReader(nil)
		next.SetUnsent(func() int { return 0 })
		next.TakeOver(h.r)
		h.r = next
		h.poll()
		Expect(h.sink.Sent()).To(Equal([]string{"1"}))
	})
})

var _ = Describe("The snapshot of the positions", func() {
	It("is nil before the first listing", func() {
		h := newSaving(nil)
		h.add("a.json", "old")
		Expect(h.r.Positions()).To(BeNil())
		Expect(os.Rename(h.dir, h.dir+".away")).To(Succeed())
		h.poll()
		Expect(h.r.Positions()).To(BeNil())
	})

	It("names the oldest entry still queued, or how far the file was read", func() {
		h := newSaving(nil)
		h.poll()
		n := int64(len(entry("1")))
		h.add("a.json", "1", "2")
		h.age("a.json", time.Minute)
		h.add("b.json", "3", "4")
		h.unsent.Store(4)
		h.poll()
		// Fewer and fewer, as an export empties the queue.
		for _, c := range []struct{ unsent, a, b int64 }{{4, 0, 0}, {3, n, 0}, {2, 2 * n, 0}, {1, 2 * n, n}, {0, 2 * n, 2 * n}} {
			h.unsent.Store(c.unsent)
			Expect(h.offsets()).To(Equal(map[string]int64{"a.json": c.a, "b.json": c.b}), "%d unsent", c.unsent)
		}
	})

	It("forgets the queued entries of a truncated file", func() {
		h := newSaving(nil)
		h.poll()
		h.unsent.Store(3)
		h.add("a.json", "1", "2", "3")
		h.poll()
		Expect(os.WriteFile(h.path("a.json"), []byte(entry("4")), 0o600)).To(Succeed())
		h.poll()
		h.unsent.Store(3) // 2, 3 and 4 are queued
		Expect(h.offsets()).To(Equal(map[string]int64{"a.json": 0}))
		h.unsent.Store(0)
		Expect(h.offsets()).To(Equal(map[string]int64{"a.json": int64(len(entry("4")))}))
	})

	It("holds no offset of entries that left the queue", func() {
		h := newSaving(func(l *settings.Logs) { l.Limits.MaxBytesPerPoll = 16 << 20 })
		h.poll()
		var b strings.Builder
		for i := range 100000 {
			b.WriteString(entry(strconv.Itoa(i)))
		}
		h.write("a.json", b.String())
		h.unsent.Store(100000)
		h.poll()
		Expect(h.r.Queued()).To(Equal(100000))
		h.unsent.Store(10)
		h.r.Positions()
		Expect(h.r.Queued()).To(Equal(10))
		h.unsent.Store(0)
		h.r.Positions()
		Expect(h.r.Queued()).To(BeZero())
	})

	It("holds at most maxFiles positions, the one of a file that can't be opened among them", func() {
		two := func(l *settings.Logs) { l.Limits.MaxFiles = 2 }
		h := newSaving(two)
		h.add("locked.json", "old")
		h.poll()
		for i := range 20 {
			name := strconv.Itoa(i) + ".json"
			h.add(name, name)
			h.poll()
			h.restart(two)
			h.r.SetOpen(func(root *os.Root, name string) (serverlog.File, error) {
				if name == "locked.json" {
					return nil, os.ErrPermission
				}
				return serverlog.OpenFile(root, name)
			})
			Expect(os.Remove(h.path(name))).To(Succeed()) // rotated away while no engine ran
			h.add("new.json", "new")
			h.poll()
			Expect(len(h.r.Positions().Files)).To(BeNumerically("<=", 2))
			Expect(os.Remove(h.path("new.json"))).To(Succeed())
		}
		h.r.SetOpen(serverlog.OpenFile)
		h.add("locked.json", "last")
		n := len(h.sink.Sent())
		h.poll()
		Expect(h.sink.Sent()[n:]).To(Equal([]string{"last"}))
	})

	It("holds no more offsets than the queue has entries without a snapshot", func() {
		h := newSaving(nil)
		h.poll()
		h.unsent.Store(5)
		for i := range 200 {
			h.add("a.json", strconv.Itoa(i))
		}
		h.poll()
		Expect(h.r.Queued()).To(Equal(5))
	})
})
