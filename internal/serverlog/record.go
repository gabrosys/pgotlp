package serverlog

import (
	"fmt"
	"maps"
	"slices"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/log"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"

	"github.com/gabrosys/pgotlp/events"
)

// Record is one entry ready to queue.
type Record struct {
	Record log.Record
	Size   int // the memory the record holds, events.Size of its attributes and body
}

// attributeKeys are the semconv names of jsonlog keys; any other key becomes postgresql.<key>.
var attributeKeys = map[string]attribute.Key{
	"dbname":        semconv.DBNamespaceKey,
	"state_code":    semconv.DBResponseStatusCodeKey,
	"statement":     semconv.DBQueryTextKey,
	"remote_host":   semconv.ClientAddressKey,
	"remote_port":   semconv.ClientPortKey,
	"pid":           semconv.ProcessPIDKey,
	"func_name":     semconv.CodeFunctionNameKey,
	"file_name":     semconv.CodeFilePathKey,
	"file_line_num": semconv.CodeLineNumberKey,
}

// severities maps error_severity to the severity number; other text leaves it unset.
var severities = map[string]log.Severity{
	"DEBUG":   log.SeverityDebug,
	"LOG":     log.SeverityInfo,
	"INFO":    log.SeverityInfo2,
	"NOTICE":  log.SeverityInfo3,
	"WARNING": log.SeverityWarn,
	"ERROR":   log.SeverityError,
	"FATAL":   log.SeverityFatal,
	"PANIC":   log.SeverityFatal4,
}

// Keys that become record fields, not attributes.
const (
	keyTimestamp = "timestamp"
	keySeverity  = "error_severity"
	keyMessage   = "message"
)

// NewRecord converts e, read at observed, into a record with every string value redacted.
func NewRecord(e Entry, observed time.Time) (Record, error) {
	var rec log.Record
	rec.SetObservedTimestamp(observed)
	if ts, ok := e.str(keyTimestamp); ok {
		if t, ok := parseTimestamp(ts); ok {
			rec.SetTimestamp(t)
		}
	}
	if sev, ok := e.str(keySeverity); ok {
		rec.SetSeverityText(sev)
		rec.SetSeverity(severities[sev])
	}
	msg, _ := e.str(keyMessage) // absent: empty body
	body := attribute.StringValue(redact(msg))
	rec.SetBody(body)

	kvs := make([]attribute.KeyValue, 0, len(e)+1)
	kvs = append(kvs, semconv.DBSystemNamePostgreSQL)
	for _, k := range slices.Sorted(maps.Keys(e)) {
		if k == keyTimestamp || k == keySeverity || k == keyMessage {
			continue
		}
		key, ok := attributeKeys[k]
		if !ok {
			key = attribute.Key("postgresql." + k)
		}
		switch v := e[k].(type) {
		case int64:
			kvs = append(kvs, key.Int64(v))
		case string:
			kvs = append(kvs, key.String(redact(v)))
		}
	}
	rec.AddAttributes(kvs...)

	size, err := events.Size(attribute.MapValue(append(kvs, attribute.KeyValue{Key: keyMessage, Value: body})...))
	if err != nil {
		return Record{}, fmt.Errorf("size of the record: %w", err)
	}
	return Record{Record: rec, Size: size}, nil
}

// parseTimestamp parses "YYYY-MM-DD HH:MM:SS.mmm" followed by a space and UTC, GMT, ±HH or ±HHMM. time.Parse
// isn't used: it gives an unknown zone abbreviation a zero offset.
func parseTimestamp(s string) (time.Time, bool) {
	const layout = "dddd-dd-dd dd:dd:dd.ddd "
	if len(s) <= len(layout) {
		return time.Time{}, false
	}
	for i := range len(layout) {
		if layout[i] == 'd' && !isDigit(s[i]) || layout[i] != 'd' && layout[i] != s[i] {
			return time.Time{}, false
		}
	}
	num := func(i, n int) int {
		v := 0
		for _, c := range []byte(s[i : i+n]) {
			v = v*10 + int(c-'0')
		}
		return v
	}
	year, month, day := num(0, 4), num(5, 2), num(8, 2)
	hour, minute, sec, milli := num(11, 2), num(14, 2), num(17, 2), num(20, 3)
	offset, ok := parseZone(s[len(layout):])
	if !ok || month < 1 || month > 12 || hour > 23 || minute > 59 || sec > 59 {
		return time.Time{}, false
	}
	t := time.Date(year, time.Month(month), day, hour, minute, sec, milli*int(time.Millisecond), time.UTC)
	if t.Day() != day {
		return time.Time{}, false // a day past the month's end
	}
	return t.Add(-time.Duration(offset) * time.Second), true
}

// parseZone returns the offset east of UTC, in seconds, of UTC, GMT, ±HH or ±HHMM.
func parseZone(z string) (int, bool) {
	if z == "UTC" || z == "GMT" {
		return 0, true
	}
	if len(z) != 3 && len(z) != 5 || z[0] != '+' && z[0] != '-' {
		return 0, false
	}
	for i := 1; i < len(z); i++ {
		if !isDigit(z[i]) {
			return 0, false
		}
	}
	hours := int(z[1]-'0')*10 + int(z[2]-'0')
	minutes := 0
	if len(z) == 5 {
		minutes = int(z[3]-'0')*10 + int(z[4]-'0')
	}
	if hours > 23 || minutes > 59 {
		return 0, false
	}
	offset := hours*3600 + minutes*60
	if z[0] == '-' {
		offset = -offset
	}
	return offset, true
}
