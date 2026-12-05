package events

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"slices"
	"strconv"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5/pgtype"
	"go.opentelemetry.io/otel/attribute"
)

// Converter turns one column value into its body value.
type Converter func(m *pgtype.Map, oid uint32, format int16, src []byte) (attribute.Value, error)

// convert is the Converter of every run; specs replace it.
var convert Converter = Convert

var errInvalidUTF8 = errors.New("not valid UTF-8")

// Convert turns a value of type oid in format into a body value: NULL is empty; bool, integers and floats
// keep their type; bytea is bytes; timestamptz is RFC 3339 in UTC; json and jsonb are parsed; a
// one-dimensional array of a known type is a list; anything else is its text form, which must be UTF-8.
func Convert(m *pgtype.Map, oid uint32, format int16, src []byte) (attribute.Value, error) {
	if src == nil {
		return attribute.Value{}, nil
	}
	switch oid {
	case pgtype.BoolOID:
		var v bool
		err := scan(m, oid, format, src, &v)
		return attribute.BoolValue(v), err
	case pgtype.Int2OID, pgtype.Int4OID, pgtype.Int8OID:
		var v int64
		err := scan(m, oid, format, src, &v)
		return attribute.Int64Value(v), err
	case pgtype.OIDOID:
		var v uint32
		err := scan(m, oid, format, src, &v)
		return attribute.Int64Value(int64(v)), err
	case pgtype.Float4OID:
		var v float32
		err := scan(m, oid, format, src, &v)
		return attribute.Float64Value(float64(v)), err
	case pgtype.Float8OID:
		var v float64
		err := scan(m, oid, format, src, &v)
		return attribute.Float64Value(v), err
	case pgtype.ByteaOID:
		var v []byte
		err := scan(m, oid, format, src, &v)
		return attribute.ByteSliceValue(v), err
	case pgtype.TimestamptzOID:
		var v pgtype.Timestamptz
		if err := scan(m, oid, format, src, &v); err != nil {
			return attribute.Value{}, err
		}
		if v.InfinityModifier != pgtype.Finite {
			return attribute.StringValue(v.InfinityModifier.String()), nil
		}
		return attribute.StringValue(v.Time.UTC().Format(time.RFC3339Nano)), nil
	case pgtype.JSONOID, pgtype.JSONBOID:
		return parseJSON(src)
	}
	if t, ok := m.TypeForOID(oid); ok {
		if a, ok := t.Codec.(*pgtype.ArrayCodec); ok && format == pgtype.TextFormatCode {
			return array(m, a.ElementType.OID, src)
		}
	}
	return text(src)
}

func scan(m *pgtype.Map, oid uint32, format int16, src []byte, dst any) error {
	if err := m.PlanScan(oid, format, dst).Scan(src, dst); err != nil {
		return fmt.Errorf("scan type %d: %w", oid, err)
	}
	return nil
}

func text(src []byte) (attribute.Value, error) {
	if !utf8.Valid(src) {
		return attribute.Value{}, errInvalidUTF8
	}
	return attribute.StringValue(string(src)), nil
}

// array converts a text array of elements of type elem: a list when it has one dimension, its text otherwise.
func array(m *pgtype.Map, elem uint32, src []byte) (attribute.Value, error) {
	if !utf8.Valid(src) {
		return attribute.Value{}, errInvalidUTF8
	}
	var a pgtype.Array[pgtype.Text]
	if err := m.PlanScan(pgtype.TextArrayOID, pgtype.TextFormatCode, &a).Scan(src, &a); err != nil {
		return attribute.Value{}, fmt.Errorf("parse array: %w", err)
	}
	if len(a.Dims) > 1 {
		return attribute.StringValue(string(src)), nil
	}
	values := make([]attribute.Value, len(a.Elements))
	for i, e := range a.Elements {
		if !e.Valid {
			continue
		}
		v, err := Convert(m, elem, pgtype.TextFormatCode, []byte(e.String))
		if err != nil {
			return attribute.Value{}, fmt.Errorf("element %d: %w", i+1, err)
		}
		values[i] = v
	}
	return attribute.SliceValue(values...), nil
}

// parseJSON parses one JSON document; an integer that fits int64 stays an integer, any other number is a double.
func parseJSON(src []byte) (attribute.Value, error) {
	if !utf8.Valid(src) {
		return attribute.Value{}, errInvalidUTF8
	}
	dec := json.NewDecoder(bytes.NewReader(src))
	dec.UseNumber()
	var doc any
	if err := dec.Decode(&doc); err != nil {
		return attribute.Value{}, fmt.Errorf("parse JSON: %w", err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return attribute.Value{}, errors.New("parse JSON: data after the document")
	}
	return jsonValue(doc)
}

func jsonValue(doc any) (attribute.Value, error) {
	switch v := doc.(type) {
	case nil:
		return attribute.Value{}, nil
	case bool:
		return attribute.BoolValue(v), nil
	case string:
		return attribute.StringValue(v), nil
	case json.Number:
		if i, err := strconv.ParseInt(v.String(), 10, 64); err == nil {
			return attribute.Int64Value(i), nil
		}
		f, err := strconv.ParseFloat(v.String(), 64)
		if err != nil {
			return attribute.Value{}, fmt.Errorf("JSON number %s: %w", v, err)
		}
		return attribute.Float64Value(f), nil
	case []any:
		values := make([]attribute.Value, len(v))
		for i, e := range v {
			var err error
			if values[i], err = jsonValue(e); err != nil {
				return attribute.Value{}, err
			}
		}
		return attribute.SliceValue(values...), nil
	case map[string]any:
		kvs := make([]attribute.KeyValue, 0, len(v))
		for _, k := range slices.Sorted(maps.Keys(v)) {
			val, err := jsonValue(v[k])
			if err != nil {
				return attribute.Value{}, err
			}
			kvs = append(kvs, attribute.KeyValue{Key: attribute.Key(k), Value: val})
		}
		return attribute.MapValue(kvs...), nil
	}
	return attribute.Value{}, fmt.Errorf("JSON value of type %T", doc)
}

// jsonSize is the length of v's JSON encoding, with bytes in base64 and NaN and infinities as strings.
func jsonSize(v attribute.Value) (int, error) {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(jsonOf(v)); err != nil {
		return 0, fmt.Errorf("encode the body: %w", err)
	}
	return b.Len() - 1, nil // Encode ends with a newline
}

func jsonOf(v attribute.Value) any {
	switch v.Type() {
	case attribute.EMPTY:
		return nil
	case attribute.FLOAT64:
		if f := v.AsFloat64(); math.IsNaN(f) || math.IsInf(f, 0) {
			return strconv.FormatFloat(f, 'g', -1, 64)
		}
		return v.AsFloat64()
	case attribute.SLICE:
		s := v.AsSlice()
		out := make([]any, len(s))
		for i, e := range s {
			out[i] = jsonOf(e)
		}
		return out
	case attribute.MAP:
		m := v.AsMap()
		out := make(map[string]any, len(m))
		for _, kv := range m {
			out[string(kv.Key)] = jsonOf(kv.Value)
		}
		return out
	case attribute.BOOL, attribute.INT64, attribute.STRING, attribute.BYTESLICE,
		attribute.BOOLSLICE, attribute.INT64SLICE, attribute.FLOAT64SLICE, attribute.STRINGSLICE:
	}
	return v.AsInterface()
}
