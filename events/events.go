// Package events defines event queries, holds the window state of their runs and turns their rows into records.
package events

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"time"

	"go.opentelemetry.io/otel/log"

	"github.com/gabrosys/pgotlp/queries"
	"github.com/gabrosys/pgotlp/sources"
)

// Definition is an event query ready to plan. The embedded Definition carries the fields a metric query
// plans and runs with; its Fingerprint covers every field of the event query instead.
type Definition struct {
	queries.Definition
	EventName       string
	TimestampColumn string
	Interval        time.Duration
	Tolerance       time.Duration
}

// Define turns an event query into its Definition, the planning fields defined as for a metric query.
func Define(key string, q sources.EventQuery, opts queries.Options) Definition {
	d := Definition{
		Definition: queries.Define(key, queries.UserQuery{
			Query: q.Query, PredicateQuery: q.PredicateQuery, Primary: q.Instances != "all",
			RunOnServer: q.RunOnServer, TargetDatabases: q.TargetDatabases,
		}, opts),
		EventName:       key,
		TimestampColumn: q.TimestampColumn,
		Interval:        q.Interval,
		Tolerance:       q.Tolerance,
	}
	if q.Name != "" {
		d.EventName = q.Name
	}
	sum := sha256.Sum256(fmt.Appendf(nil, "%#v", q))
	d.Fingerprint = hex.EncodeToString(sum[:])
	return d
}

// Record is one event ready to queue.
type Record struct {
	Record   log.Record
	Query    string
	Database string
	Size     int // the memory the record holds, Size of its body
}

// Queue takes the records of a run.
type Queue interface {
	// Enqueue adds every record or none, and reports whether it added them.
	Enqueue(records []Record) bool
}

// DropReason is why a row or a record was dropped.
type DropReason string

// Reasons a run drops a row or a record.
const (
	DropOutsideWindow DropReason = "outside_window"
	DropConversion    DropReason = "conversion"
	DropDuplicate     DropReason = "duplicate"
	DropTooLarge      DropReason = "too_large"
	DropQueueFull     DropReason = "queue_full"
)
