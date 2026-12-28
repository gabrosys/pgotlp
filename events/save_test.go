package events_test

import (
	"encoding/json"
	"fmt"
	"runtime"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/gabrosys/pgotlp/events"
)

// newSaved is newWindow with a queue that q stands for, as in an engine with a state file.
func newSaved(q *memQueue) *window {
	GinkgoHelper()
	w := newWindow()
	w.SetUnsent(q.len)
	return w
}

// save returns the bytes of the state file.
func (w *window) save() []byte {
	GinkgoHelper()
	data, err := json.Marshal(&w.Windows)
	Expect(err).NotTo(HaveOccurred())
	return data
}

// restart returns a new process's windows, planned with what w saves.
func (w *window) restart(q *memQueue) *window {
	GinkgoHelper()
	next := &window{def: w.def, key: w.key, stats: w.stats, counter: w.counter, hashes: w.hashes}
	Expect(json.Unmarshal(w.save(), &next.Windows)).To(Succeed())
	next.SetUnsent(q.len)
	next.Plan(map[events.Key]string{w.key: w.def.Fingerprint})
	return next
}

// ids returns the ids of the records queued since the last take.
func ids(q *memQueue) []int64 {
	GinkgoHelper()
	out := []int64{}
	for _, rec := range q.take() {
		out = append(out, body(rec)["id"].AsInt64())
	}
	return out
}

var saveStart = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

var _ = Describe("Saved windows go on", func() {
	at := func(s float64) time.Time { return saveStart.Add(time.Duration(s * float64(time.Second))) }

	It("from the saved lower bound, without the rows sent before", func() {
		q := &memQueue{max: 1 << 30}
		w := newSaved(q)
		table := []row{{1, at(-1)}, {2, at(-0.5)}}
		w.read(at(0), table, q)
		Expect(ids(q)).To(Equal([]int64{1, 2}))

		w = w.restart(q)
		table = append(table, row{3, at(-0.2)}, row{4, at(1)}, row{5, at(3599)})
		w.read(at(3600), table, q)
		Expect(ids(q)).To(Equal([]int64{3, 4, 5}))
	})

	It("with the rows that were still in the queue", func() {
		q := &memQueue{max: 1 << 30}
		w := newSaved(q)
		table := []row{{1, at(-1)}, {2, at(-0.5)}}
		w.read(at(0), table, q)
		Expect(ids(q)).To(Equal([]int64{1, 2}))
		table = append(table, row{3, at(-0.2)}, row{4, at(5)}, row{5, at(9)})
		w.read(at(10), table, q) // nobody takes 3, 4 and 5
		w.read(at(20), table, q)
		Expect(w.state().Lower).To(Equal(at(18)))

		q2 := &memQueue{max: 1 << 30}
		w = w.restart(q2)
		Expect(w.state().Lower).To(Equal(at(-0.2)))
		Expect(w.state().Upper).To(Equal(at(-0.2)))
		w.read(at(30), table, q2)
		Expect(ids(q2)).To(Equal([]int64{3, 4, 5}))
	})

	It("without the hash of a queued row only, when older rows of the overlap were sent", func() {
		q := &memQueue{max: 1 << 30}
		w := newSaved(q)
		table := []row{{1, at(8.5)}}
		w.read(at(10), table, q)
		Expect(ids(q)).To(Equal([]int64{1}))
		table = append(table, row{2, at(9)})
		w.read(at(10.5), table, q)

		q2 := &memQueue{max: 1 << 30}
		w = w.restart(q2)
		Expect(w.state().Lower).To(Equal(at(8.5)))
		w.read(at(20), table, q2)
		Expect(ids(q2)).To(Equal([]int64{2}))
	})

	// The plan without the job is empty on a standby, and nil after the refusal of a superuser.
	DescribeTable("with the queued rows of a job that left the plan", func(gone map[events.Key]string, planned, ran bool) {
		q := &memQueue{max: 1 << 30}
		w := newSaved(q)
		plan := map[events.Key]string{w.key: w.def.Fingerprint}
		table := []row{{1, at(-1)}, {2, at(-0.5)}, {3, at(3599)}}
		w.read(at(0), table, q) // nobody takes 1 and 2
		w.Plan(gone)
		if planned {
			w.Plan(plan)
		}
		if ran {
			w.read(at(3600), table, q)
		}
		q2 := &memQueue{max: 1 << 30}
		w = w.restart(q2)
		Expect(w.state().Lower).To(Equal(at(-1)))
		w.read(at(7200), table, q2)
		Expect(ids(q2)).To(Equal([]int64{1, 2, 3}))
	},
		Entry("refused, and still is", nil, false, false),
		Entry("refused, and came back", nil, true, false),
		Entry("refused, came back and ran", nil, true, true),
		Entry("left, and is still gone", map[events.Key]string{}, false, false),
		Entry("left and came back", map[events.Key]string{}, true, false),
		Entry("left, came back and ran", map[events.Key]string{}, true, true),
	)

	It("for a query edited while its rows were queued, when it changes back", func() {
		q := &memQueue{max: 1 << 30}
		w := newSaved(q)
		table := []row{{1, at(-1)}}
		w.read(at(0), table, q)
		w.Plan(map[events.Key]string{w.key: "edited"})
		q2 := &memQueue{max: 1 << 30}
		w = w.restart(q2)
		w.read(at(3600), table, q2)
		Expect(ids(q2)).To(Equal([]int64{1}))
	})

	It("without the rows of a queue that was given up", func() {
		q := &memQueue{max: 1 << 30}
		w := newSaved(q)
		w.read(at(0), []row{{1, at(-1)}}, q)
		w.SetUnsent(nil)
		w.Plan(nil)
		Expect(string(w.save())).To(HaveSuffix(`"windows":[]}`))
	})

	It("from the window of a run that a full queue refused", func() {
		full := &memQueue{}
		w := newSaved(full)
		table := []row{{1, at(-1)}}
		w.read(at(0), table, full)

		q := &memQueue{max: 1 << 30}
		w = w.restart(q)
		w.read(at(3600), table, q)
		Expect(ids(q)).To(Equal([]int64{1}))
	})

	It("over several runs, the oldest rows first, through restarts in between", func() {
		q := &memQueue{max: 1 << 30}
		w := newSaved(q)
		w.read(at(0), nil, q)
		table := rows(1, 500, at(1), 7*time.Second)
		var got []int64
		for i := range 200 {
			w = w.restart(q)
			left := w.read(at(3600+float64(i)*10), table, q)
			got = append(got, ids(q)...)
			if !left {
				break
			}
		}
		want := make([]int64, 500)
		for i := range want {
			want[i] = int64(i + 1)
		}
		Expect(got).To(Equal(want))
		Expect(w.state().Span).To(BeZero())
	})

	It("with the span of a backlog", func() {
		q := &memQueue{max: 1 << 30}
		w := newSaved(q)
		w.read(at(0), nil, q)
		Expect(w.read(at(3600), rows(1, 500, at(1), time.Second), q)).To(BeTrue())
		Expect(ids(q)).To(HaveLen(50))
		before := w.state()
		Expect(before.Span).NotTo(BeZero())
		Expect(w.restart(q).state()).To(Equal(before))
	})
})

var _ = Describe("Saved windows wait for the first plan", func() {
	It("which keeps the unchanged queries and drops the others", func() {
		q := &memQueue{max: 1 << 30}
		w := newSaved(q)
		other, edited := events.Key{Query: "ev", Database: "other"}, events.Key{Query: "edited", Database: "app"}
		w.Plan(map[events.Key]string{w.key: w.def.Fingerprint, other: w.def.Fingerprint, edited: w.def.Fingerprint})
		for _, k := range []events.Key{w.key, other, edited} {
			w.key = k
			w.read(saveStart, []row{{1, saveStart.Add(-time.Second)}}, q)
		}
		q.take()
		saved := w.save()

		var next events.Windows
		Expect(json.Unmarshal(saved, &next)).To(Succeed())
		again, err := json.Marshal(&next)
		Expect(err).NotTo(HaveOccurred())
		Expect(again).To(Equal(saved))
		next.Plan(nil) // the engine has no facts
		again, err = json.Marshal(&next)
		Expect(err).NotTo(HaveOccurred())
		Expect(again).To(Equal(saved))

		w.key = events.Key{Query: "ev", Database: "app"}
		next.Plan(map[events.Key]string{w.key: w.def.Fingerprint, edited: "another"})
		s, ok := next.Get(w.key, w.def.Fingerprint)
		Expect(ok).To(BeTrue())
		Expect(s).To(Equal(w.state()))
		s, ok = next.Get(edited, "another")
		Expect(ok).To(BeTrue())
		Expect(s.First()).To(BeTrue())
		again, err = json.Marshal(&next)
		Expect(err).NotTo(HaveOccurred())
		Expect(strings.Count(string(again), `"query"`)).To(Equal(1))

		next.Plan(map[events.Key]string{other: w.def.Fingerprint}) // back, but dropped by the first plan
		s, ok = next.Get(other, w.def.Fingerprint)
		Expect(ok).To(BeTrue())
		Expect(s.First()).To(BeTrue())
	})
})

// The key of the worked example, the bytes 0 to 31.
const exampleKey = "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8="

var _ = Describe("The hash of a row", func() {
	It("is the start of a SHA-256 over the saved key and the row", func() {
		q := &memQueue{max: 1 << 30}
		w := newSaved(q)
		Expect(json.Unmarshal(fmt.Appendf(nil, `{"key":%q,"windows":[]}`, exampleKey), &w.Windows)).To(Succeed())
		w.read(saveStart, []row{{1, saveStart.Add(-time.Second)}}, q)
		q.take()
		// The key, 2 columns "id" and "ts" with their lengths, then 0x01, the length and the 8 bytes of each value; after
		// its first 8 bytes comes the event time, 1767323044000000 µs.
		Expect(string(w.save())).To(And(
			ContainSubstring(`"key":%q`, exampleKey), ContainSubstring(`"overlap":"nHG+fNO7cykABkde9j2xAA=="`),
		))
	})

	It("differs between processes and stays the same after a restart", func() {
		var overlaps, keys []string
		note := func(w *window) {
			var s struct {
				Key     string
				Windows []struct{ Overlap string }
			}
			Expect(json.Unmarshal(w.save(), &s)).To(Succeed())
			Expect(s.Windows).To(HaveLen(1))
			overlaps, keys = append(overlaps, s.Windows[0].Overlap), append(keys, s.Key)
		}
		q := &memQueue{max: 1 << 30}
		table := []row{{1, saveStart.Add(-time.Second)}}
		for range 2 {
			w := newSaved(q)
			w.read(saveStart, table, q)
			q.take()
			note(w)
			note(w.restart(q))
		}
		Expect(overlaps[0]).NotTo(BeEmpty())
		Expect(overlaps[1]).To(Equal(overlaps[0]))
		Expect(keys[1]).To(Equal(keys[0]))
		Expect(overlaps[2]).NotTo(Equal(overlaps[0]))
		Expect(keys[2]).NotTo(Equal(keys[0]))
	})
})

var _ = Describe("The bounds of the saved windows", func() {
	It("count restored hashes towards maxOverlapHashes", func() {
		q := &memQueue{max: 1 << 30}
		w := newSaved(q)
		w.hashes = 5
		w.read(saveStart, rows(1, 4, saveStart.Add(-time.Second), time.Millisecond), q)
		q.take()
		w = w.restart(q)
		w.hashes = 5
		other := events.Key{Query: "ev", Database: "other"}
		w.Plan(map[events.Key]string{w.key: w.def.Fingerprint, other: w.def.Fingerprint})
		w.key = other
		w.read(saveStart, rows(10, 4, saveStart.Add(-time.Second), time.Millisecond), q)
		Expect(w.state().Overlap).To(HaveLen(1))
	})

	It("forget the records that left the queue", func() {
		q := &memQueue{max: 1 << 30}
		w := newSaved(q)
		for i := range 2000 {
			now := saveStart.Add(time.Duration(i) * 10 * time.Second)
			w.read(now, rows(i*50, 50, now.Add(-time.Second), time.Millisecond), q)
			Expect(events.Remembered(&w.Windows)).To(Equal(50))
			q.take()
		}
		w.read(saveStart.Add(24*time.Hour), nil, q)
		Expect(events.Remembered(&w.Windows)).To(BeZero())
	})

	It("free the hashes of an edited query while its record is queued", func() {
		q := &memQueue{max: 1 << 30}
		w := newSaved(q)
		w.read(saveStart, []row{{1, saveStart.Add(-time.Second)}}, q)
		alive := events.WindowAlive(&w.Windows, w.key)
		Expect(alive()).To(BeTrue())
		w.Plan(map[events.Key]string{w.key: "edited"})
		Expect(events.Remembered(&w.Windows)).To(Equal(1))
		runtime.GC()
		Expect(alive()).To(BeFalse())
		runtime.KeepAlive(w)
	})

	It("remember no record without a state file", func() {
		q := &memQueue{max: 1 << 30}
		w := newWindow()
		w.read(saveStart, rows(1, 50, saveStart.Add(-time.Second), time.Millisecond), q)
		Expect(events.Remembered(&w.Windows)).To(BeZero())
	})

	It("give the same bytes for an unchanged state", func() {
		q := &memQueue{max: 1 << 30}
		w := newSaved(q)
		w.read(saveStart, rows(1, 50, saveStart.Add(-time.Second), time.Millisecond), q)
		q.take()
		for range 10 {
			Expect(w.restart(q).save()).To(Equal(w.save()))
		}
	})

	DescribeTable("refuse a damaged state", func(state string) {
		var w events.Windows
		Expect(json.Unmarshal([]byte(state), &w)).NotTo(Succeed())
	},
		Entry("a short key", `{"key":"AAEC","windows":[]}`),
		Entry("windows without a key", `{"windows":[{"query":"ev","database":"app","fingerprint":"f","lower":"2026-01-02T03:04:05Z"}]}`),
		Entry("no lower bound", savedWindow(`"upper":"2026-01-02T03:04:05Z"`)),
		Entry("a bound that is no time", savedWindow(`"lower":"yesterday"`)),
		Entry("a negative span", savedWindow(`"lower":"2026-01-02T03:04:05Z","span":-1`)),
		Entry("a cut hash list", savedWindow(`"lower":"2026-01-02T03:04:05Z","overlap":"AAECAwQF"`)),
	)
})

// savedWindow is a state with one window of the given bounds.
func savedWindow(bounds string) string {
	return fmt.Sprintf(`{"key":%q,"windows":[{"query":"ev","database":"app","fingerprint":"f",%s}]}`, exampleKey, bounds)
}
