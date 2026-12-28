package events

import (
	"cmp"
	"container/heap"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"hash"
	"maps"
	"slices"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/log"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"

	"github.com/gabrosys/pgotlp/settings"
)

// Run is one run of an event query on one database: the window it reads and the records it made.
type Run struct {
	Key          Key
	Lower, Upper time.Time // the window [Lower, Upper), bound as $1 and $2
	Records      []Record  // set by End
	Dropped      map[DropReason]int

	def     *Definition
	started time.Time
	prev    map[uint64]int64 // the overlap set of the state r began on
	window  *window
	from    time.Time // the end of the last finished window
	cut     bool      // Upper is earlier than the server's now()
	stopped bool      // too many rows outside the window stopped the run
	hashKey [keySize]byte
	queued  []queuedRow // the row of each of Records, set by End

	kept  rowHeap // the oldest rows read that prev lacks, dropped ones included; a heap once left is set
	left  bool    // rows stay behind
	bound int64   // the lowest event time of a row left behind: every older row is in kept

	// Set by Columns.
	limits  settings.EventLimits
	convert Converter
	typeMap *pgtype.Map
	fields  []pgconn.FieldDescription
	ts      int // the index of the timestamp column
	outside int // the rows read without an event time in the window
	bytes   int // the sizes of the records in kept
	sha     hash.Hash
	head    []byte            // what every row's hash begins with: the key and the column names
	buf     [sha256.Size]byte // scratch space of hash
}

// row is a row that a run read.
type row struct {
	at      int64 // the event time in Unix microseconds
	hash    uint64
	rec     *Record    // nil when dropped
	dropped DropReason // why rec is nil
}

// rowHeap has the newest row on top.
type rowHeap []row

func (h rowHeap) Len() int           { return len(h) }
func (h rowHeap) Less(i, j int) bool { return h[i].at > h[j].at }
func (h rowHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }

// Push implements heap.Interface.
func (h *rowHeap) Push(x any) {
	if add, ok := x.(row); ok {
		*h = append(*h, add)
	}
}

// Pop implements heap.Interface.
func (h *rowHeap) Pop() any {
	old := *h
	last := old[len(old)-1]
	old[len(old)-1] = row{}
	*h = old[:len(old)-1]
	return last
}

// Columns checks the result's columns before the first row: each name once and valid UTF-8, and the
// timestamp column there and of type timestamptz. The rows then run under the limits l.
func (r *Run) Columns(m *pgtype.Map, fields []pgconn.FieldDescription, l settings.EventLimits) error {
	r.ts = -1
	seen := make(map[string]bool, len(fields))
	for i, f := range fields {
		if !utf8.ValidString(f.Name) {
			return fmt.Errorf("column %d: the name is not valid UTF-8", i+1)
		}
		if seen[f.Name] {
			return fmt.Errorf("column %q appears twice in the result", f.Name)
		}
		seen[f.Name] = true
		if f.Name == r.def.TimestampColumn {
			r.ts = i
		}
	}
	if r.ts < 0 {
		return fmt.Errorf("timestampColumn %q is not in the result", r.def.TimestampColumn)
	}
	if oid := fields[r.ts].DataTypeOID; oid != pgtype.TimestamptzOID {
		return fmt.Errorf("timestampColumn %q is of type %s, not timestamptz", r.def.TimestampColumn, typeName(m, oid))
	}
	l.MaxBytesPerRun = min(l.MaxBytesPerRun, l.MaxQueuedBytes) // so an empty queue takes any run
	r.limits, r.convert, r.typeMap, r.fields = l, convert, m, fields
	r.sha = sha256.New()
	r.head = binary.AppendUvarint(r.hashKey[:], uint64(len(fields)))
	for _, f := range fields {
		r.head = append(binary.AppendUvarint(r.head, uint64(len(f.Name))), f.Name...)
	}
	return nil
}

func typeName(m *pgtype.Map, oid uint32) string {
	if t, ok := m.TypeForOID(oid); ok {
		return t.Name
	}
	return fmt.Sprintf("OID %d", oid)
}

// Row adds one row of raw values, after Columns. Over a cap the newest rows stay behind. It reports false when it has
// seen too many rows outside the window to go on.
func (r *Run) Row(raw [][]byte) bool {
	at, ok, err := r.eventTime(raw[r.ts])
	if err != nil || !ok || at.Before(r.Lower) || !at.Before(r.Upper) {
		if r.outside >= r.limits.MaxRowsPerRun {
			r.stopped = true
			return false
		}
		r.outside++
		if err != nil {
			r.Dropped[DropConversion]++
		} else {
			r.Dropped[DropOutsideWindow]++
		}
		return true
	}
	add := row{at: at.UnixMicro()}
	if r.left && add.at >= r.bound {
		return true
	}
	add.hash = r.hash(raw)
	if _, dup := r.prev[add.hash]; dup {
		r.Dropped[DropDuplicate]++
		return true
	}
	rec, body, err := r.record(raw, at)
	switch {
	case err != nil:
		add.dropped = DropConversion
	case body > r.limits.MaxRecordBytes || rec.Size > r.limits.MaxBytesPerRun:
		add.dropped = DropTooLarge
	default:
		add.rec = &rec
	}
	r.keep(add)
	return true
}

// keep adds a row to kept, then takes the newest ones out until kept is within the caps.
func (r *Run) keep(add row) {
	if add.rec != nil {
		r.bytes += add.rec.Size
	} else {
		r.Dropped[add.dropped]++
	}
	if r.left {
		heap.Push(&r.kept, add)
	} else {
		r.kept = append(r.kept, add)
	}
	for len(r.kept) > r.limits.MaxRowsPerRun || r.bytes > r.limits.MaxBytesPerRun {
		if !r.left {
			heap.Init(&r.kept)
			r.left = true
		}
		out := r.kept[0]
		heap.Pop(&r.kept)
		r.bound = out.at
		if out.rec != nil {
			r.bytes -= out.rec.Size
		} else {
			r.Dropped[out.dropped]--
		}
	}
}

// End sets Records after the last Row: in the order of the query, or the oldest first when rows stay behind. Only the
// first call has an effect.
func (r *Run) End() {
	if r.left {
		slices.SortFunc(r.kept, func(a, b row) int { return cmp.Compare(a.at, b.at) })
	}
	j := &job{r.Key, r.def.Fingerprint}
	for i := range r.kept {
		if rec := r.kept[i].rec; rec != nil {
			r.Records = append(r.Records, *rec)
			r.queued = append(r.queued, queuedRow{job: j, hash: r.kept[i].hash, at: r.kept[i].at})
			r.kept[i].rec = nil
		}
	}
}

// hashes returns the event time by hash of the rows in prev and kept whose event time isn't before since.
func (r *Run) hashes(since time.Time) map[uint64]int64 {
	set := make(map[uint64]int64)
	for hash, at := range r.prev {
		if at >= since.UnixMicro() {
			set[hash] = at
		}
	}
	for _, row := range r.kept {
		if row.at >= since.UnixMicro() {
			set[row.hash] = row.at
		}
	}
	return set
}

// fit moves lower up until the hashes of set up to bound leave room for one more. It returns false when bound itself has
// too many: the rest of its rows can't be told from those sent, so lower moves past it.
func (r *Run) fit(set map[uint64]int64, lower time.Time, room int) (time.Time, bool) {
	var times []int64
	for _, at := range set {
		if at <= r.bound {
			times = append(times, at)
		}
	}
	if len(times) == 0 || len(times) < room {
		return lower, true
	}
	slices.Sort(times)
	last := times[len(times)-max(room, 1)] // the newest one to go
	return time.UnixMicro(last + 1).UTC(), last < r.bound
}

// trim returns the rows of set from lower on, without as many as don't fit in room, and the number of these. In a run
// that left rows behind they are newer than bound, since fit made room for the others.
func (r *Run) trim(set map[uint64]int64, lower time.Time, room int) (kept map[uint64]int64, unkept int) {
	all := len(set)
	maps.DeleteFunc(set, func(_ uint64, at int64) bool { return at < lower.UnixMicro() })
	for hash, at := range set {
		if len(set) <= max(room, 0) {
			break
		}
		if !r.left || at > r.bound {
			delete(set, hash)
			unkept++
		}
	}
	if len(set) == all {
		return set, 0
	}
	kept = make(map[uint64]int64, len(set)) // a map keeps its memory after a delete
	maps.Copy(kept, set)
	return kept, unkept
}

// eventTime decodes a binary timestamptz; ok is false for NULL and infinity.
func (r *Run) eventTime(src []byte) (at time.Time, ok bool, err error) {
	if src == nil {
		return time.Time{}, false, nil
	}
	var t pgtype.Timestamptz
	f := r.fields[r.ts]
	if err := r.typeMap.PlanScan(f.DataTypeOID, f.Format, &t).Scan(src, &t); err != nil {
		return time.Time{}, false, fmt.Errorf("scan the event time: %w", err)
	}
	if !t.Valid || t.InfinityModifier != pgtype.Finite {
		return time.Time{}, false, nil
	}
	return t.Time.UTC(), true, nil
}

// hash returns the first 64 bits of a SHA-256 over the key, every column name and every raw value of a row, each with its
// length. Without the key nobody can build a row with the hash of another one. Writes to a hash.Hash never fail.
func (r *Run) hash(raw [][]byte) uint64 {
	r.sha.Reset()
	_, _ = r.sha.Write(r.head)
	for _, v := range raw {
		if v == nil {
			_, _ = r.sha.Write(append(r.buf[:0], 0))
			continue
		}
		_, _ = r.sha.Write(binary.AppendUvarint(append(r.buf[:0], 1), uint64(len(v))))
		_, _ = r.sha.Write(v)
	}
	return binary.BigEndian.Uint64(r.sha.Sum(r.buf[:0]))
}

// record converts one row whose event time is at, and returns the length of its body's JSON encoding.
func (r *Run) record(raw [][]byte, at time.Time) (Record, int, error) {
	kvs := make([]attribute.KeyValue, len(raw))
	for i, v := range raw {
		f := r.fields[i]
		val, err := r.convert(r.typeMap, f.DataTypeOID, f.Format, v)
		if err != nil {
			return Record{}, 0, fmt.Errorf("column %q: %w", f.Name, err)
		}
		kvs[i] = attribute.KeyValue{Key: attribute.Key(f.Name), Value: val}
	}
	body := attribute.MapValue(kvs...)
	n, err := jsonSize(body)
	if err != nil {
		return Record{}, 0, err
	}
	var rec log.Record
	rec.SetEventName(r.def.EventName)
	rec.SetTimestamp(at)
	rec.SetObservedTimestamp(r.started)
	rec.SetBody(body)
	rec.AddAttributes(semconv.DBNamespace(r.Key.Database))
	return Record{Record: rec, Query: r.Key.Query, Database: r.Key.Database, Size: n + overhead(body)}, n, nil
}
