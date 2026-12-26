package facts

import (
	"context"

	"github.com/jackc/pgx/v5"

	"github.com/gabrosys/pgotlp/planner"
)

// GatherWith is Gather with the settings the checks read, keyed by check.
func GatherWith(ctx context.Context, conn *pgx.Conn, guard string, settings map[string]string) (planner.Facts, error) {
	return gather(ctx, conn, guard, settings)
}

// ParseWALSegmentSize is parseWALSegmentSize.
var ParseWALSegmentSize = parseWALSegmentSize
