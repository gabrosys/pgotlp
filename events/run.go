package events

import (
	"encoding/binary"
	"fmt"
	"hash/maphash"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/log"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"

	"github.com/gabrosys/pgotlp/settings"
)

// seed keys the row hashes; per process, so the sets die with it.
var seed = maphash.MakeSeed()

// Run is one run of an event query on one database: the window it reads and the records it made.
type Run struct {
	Key          Key
	Lower, Upper time.Time // the window [Lower, Upper), bound as $1 and $2
	Records      []Record
	Dropped      map[DropReason]int

	def     *Definition
	started time.Time
	prev    map[uint64]struct{} // the overlap set of the run before
	overlap map[uint64]struct{} // this run's
	window  *window

	// Set by Columns.
	limits  settings.EventLimits
	convert Converter
	typeMap *pgtype.Map
	fields  []pgconn.FieldDescription
	ts      int // the index of the timestamp column
	rows    int // read so far
	bytes   int // the sizes of Records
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
	r.limits, r.convert, r.typeMap, r.fields = l, convert, m, fields
	return nil
}

func typeName(m *pgtype.Map, oid uint32) string {
	if t, ok := m.TypeForOID(oid); ok {
		return t.Name
	}
	return fmt.Sprintf("OID %d", oid)
}

// Row adds one row of raw values, after Columns, and reports false when a cap stops the run before it.
func (r *Run) Row(raw [][]byte) bool {
	if r.rows >= r.limits.MaxRowsPerRun {
		return false
	}
	r.rows++
	at, ok, err := r.eventTime(raw[r.ts])
	switch {
	case err != nil:
		r.Dropped[DropConversion]++
		return true
	case !ok || at.Before(r.Lower) || !at.Before(r.Upper):
		r.Dropped[DropOutsideWindow]++
		return true
	}
	h := r.hash(raw)
	inBand := !at.Before(r.Upper.Add(-r.def.Tolerance))
	if _, dup := r.prev[h]; dup {
		r.keep(h, inBand)
		r.Dropped[DropDuplicate]++
		return true
	}
	rec, body, err := r.record(raw, at)
	switch {
	case err != nil:
		r.Dropped[DropConversion]++
	case body > r.limits.MaxRecordBytes || rec.Size > r.limits.MaxBytesPerRun:
		r.Dropped[DropTooLarge]++
	case r.bytes+rec.Size > r.limits.MaxBytesPerRun:
		return false
	default:
		r.bytes += rec.Size
		r.Records = append(r.Records, rec)
	}
	r.keep(h, inBand)
	return true
}

// keep adds h to the overlap set when its row is in [Upper − tolerance, Upper).
func (r *Run) keep(h uint64, inBand bool) {
	if inBand {
		r.overlap[h] = struct{}{}
	}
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

// hash covers every column name and raw value of a row, each with its length. maphash.Hash writes never fail.
func (r *Run) hash(raw [][]byte) uint64 {
	var h maphash.Hash
	h.SetSeed(seed)
	var n [binary.MaxVarintLen64]byte
	for i, v := range raw {
		_, _ = h.Write(binary.AppendUvarint(n[:0], uint64(len(r.fields[i].Name))))
		_, _ = h.WriteString(r.fields[i].Name)
		if v == nil {
			_ = h.WriteByte(0)
			continue
		}
		_ = h.WriteByte(1)
		_, _ = h.Write(binary.AppendUvarint(n[:0], uint64(len(v))))
		_, _ = h.Write(v)
	}
	return h.Sum64()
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
