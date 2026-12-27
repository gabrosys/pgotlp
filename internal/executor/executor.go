// Package executor runs one query or event query on one database in a read-only transaction under the caps.
package executor

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"net"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/gabrosys/pgotlp/events"
	"github.com/gabrosys/pgotlp/internal/clock"
	"github.com/gabrosys/pgotlp/internal/logctx"
	"github.com/gabrosys/pgotlp/internal/pg"
	"github.com/gabrosys/pgotlp/planner"
	"github.com/gabrosys/pgotlp/queries"
	"github.com/gabrosys/pgotlp/safe"
	"github.com/gabrosys/pgotlp/selfmetrics"
	"github.com/gabrosys/pgotlp/settings"
)

const (
	// deadlineGrace lets statement_timeout fire before the context deadline.
	deadlineGrace = 2 * time.Second
	// rollbackTimeout bounds the rollback of an unfinished transaction.
	rollbackTimeout = 2 * time.Second
	// cancelTimeout bounds the cancel request sent at the row cap.
	cancelTimeout = 2 * time.Second

	sqlstateQueryCanceled = "57014"
	sqlstateLockNotAvail  = "55P03"
	sqlstateInsufficient  = "42501"

	// userQueryMode prepares a query for each run: one prepared for an earlier run on the same connection fails once
	// its table has changed.
	userQueryMode = pgx.QueryExecModeDescribeExec

	// nowSQL reads the upper bound of an event run's window.
	nowSQL = "SELECT now()"
)

// Result is the outcome of one Run or RunEvent.
type Result struct {
	// Job is the job that ran.
	Job planner.Job
	// Outcome is ok, error, timeout, capped, denied or skipped.
	Outcome selfmetrics.Outcome
	// Samples are the query's samples; nil unless ok.
	Samples []queries.Sample
	// Event is an event run that read its window, ok or capped; nil otherwise.
	Event *events.Run
	// WouldBe is the number of series counted before a capped run gave up.
	WouldBe int
	// Dropped counts the samples dropped per reason.
	Dropped map[queries.DropReason]int
	// Err is why the run did not end ok; nil otherwise.
	Err error
	// ConnectionLost is set when the connection broke during the run or a connect attempt failed.
	ConnectionLost bool
	// Started is when the run started.
	Started time.Time
	// Duration is how long the run took.
	Duration time.Duration
}

// Executor runs jobs on the connections of a pool. Build it with New.
type Executor struct {
	pool   *pg.Pool
	limits settings.Limits
	slow   bool                // the lane the runs take
	held   func(time.Duration) // see InLane; nil outside one
	// cancel asks the server to stop the statement running on conn.
	cancel func(context.Context, *pgx.Conn) error
}

// New returns an Executor that runs jobs on the connections of pool under limits.
func New(pool *pg.Pool, limits settings.Limits) *Executor {
	return &Executor{pool: pool, limits: limits, cancel: cancelStatement}
}

// Classify maps an error to an outcome: SQLSTATE 57014 or 55P03, or a context deadline, is timeout;
// SQLSTATE 42501 is denied; a closed pool, which a pool swap leaves behind, a wait that got no slot in time
// and a superuser session role are skipped.
func Classify(err error) selfmetrics.Outcome {
	if errors.Is(err, pg.ErrPoolClosed) || errors.Is(err, pg.ErrNoSlot) || errors.Is(err, planner.ErrSuperuser) {
		return selfmetrics.OutcomeSkipped
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		switch pgErr.Code {
		case sqlstateQueryCanceled, sqlstateLockNotAvail:
			return selfmetrics.OutcomeTimeout
		case sqlstateInsufficient:
			return selfmetrics.OutcomeDenied
		}
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return selfmetrics.OutcomeTimeout
	}
	return selfmetrics.OutcomeError
}

// InLane returns an Executor whose runs take the slow or the normal lane of their database, and which tells held how
// long a run had its connection. A run without a connection tells it nothing.
func (e *Executor) InLane(slow bool, held func(time.Duration)) *Executor {
	in := *e
	in.slow, in.held = slow, held
	return &in
}

// collectFunc reads the result of job's query in tx into res and reports whether a cap stopped it.
type collectFunc func(ctx context.Context, tx pgx.Tx, job planner.Job, res *Result) (capped bool, err error)

// Run executes job and never panics; a panic becomes an error result.
func (e *Executor) Run(ctx context.Context, job planner.Job) Result {
	return e.execute(ctx, job, "query", e.collect)
}

// RunEvent executes the event job job, whose window w holds, under the limits l, and never panics; a
// panic becomes an error result. The window of an ok or capped run is in Result.Event, for Windows.Finish.
func (e *Executor) RunEvent(ctx context.Context, job planner.Job, w *events.Windows, l settings.EventLimits) Result {
	return e.execute(ctx, job, "event query", func(ctx context.Context, tx pgx.Tx, job planner.Job, res *Result) (bool, error) {
		return e.collectEvents(ctx, tx, job, res, w, l)
	})
}

// execute runs job with collect, the kind of query named for the panic site.
func (e *Executor) execute(ctx context.Context, job planner.Job, kind string, collect collectFunc) (res Result) {
	res = Result{Job: job, Started: clock.Now(), Dropped: map[queries.DropReason]int{}}
	defer func() { res.Duration = clock.Since(res.Started) }()

	var (
		pastDeadline bool
		err          error
	)
	site := kind + " " + job.Query + " on " + job.Database
	if safe.Call(logctx.From(ctx), site, func() { pastDeadline, err = e.run(ctx, job, &res, collect) }) {
		res.Outcome = selfmetrics.OutcomeError
		res.Err = fmt.Errorf("panic in %s", site)
		res.Samples, res.Event = nil, nil
		return res
	}
	if err != nil {
		res.Outcome = Classify(err)
		if res.Outcome != selfmetrics.OutcomeTimeout && pastDeadline {
			res.Outcome = selfmetrics.OutcomeTimeout
		}
		res.Err = err
		res.Samples, res.Event = nil, nil
		res.WouldBe = 0
	}
	return res
}

// RunTimeout is the deadline of one run, which starts when the run has its connection.
func RunTimeout(l settings.Limits) time.Duration { return l.QueryTimeout + deadlineGrace }

// FactsTimeout bounds a whole facts round: waiting for one run to free a connection, connecting, and the
// facts queries.
func FactsTimeout(l settings.Limits) time.Duration {
	return pg.DefaultConnectTimeout + 2*RunTimeout(l)
}

// run waits for a pool slot for at most the job's interval (the query timeout without one), then runs the job
// under a deadline that starts when the run has its connection. An ok run leaves its connection to the next run of
// its lane. pastDeadline reports that this deadline had passed when run returned.
func (e *Executor) run(ctx context.Context, job planner.Job, res *Result, collect collectFunc) (pastDeadline bool, err error) {
	maxWait := job.Interval
	if maxWait <= 0 {
		maxWait = e.limits.QueryTimeout
	}
	conn, release, err := e.acquire(ctx, job, maxWait)
	if err != nil {
		if errors.Is(err, pg.ErrNoSlot) {
			return false, fmt.Errorf("query %s on database %s could not get a connection within %s: %w",
				job.Query, job.Database, maxWait, pg.ErrNoSlot)
		}
		// A cancelled wait, the backoff after a failed connect, a closed pool and a superuser role lose no connection.
		res.ConnectionLost = ctx.Err() == nil && !errors.Is(err, pg.ErrBackoff) && !errors.Is(err, pg.ErrPoolClosed) &&
			!errors.Is(err, planner.ErrSuperuser)
		return false, err
	}
	rctx, cancel := context.WithTimeout(ctx, RunTimeout(e.limits))
	defer cancel()
	ok, connected := false, clock.Now() // not ok after a panic either
	defer func() {
		if e.held != nil {
			e.held(clock.Since(connected))
		}
		release(ok)
	}()

	err = e.inTransaction(rctx, conn, job, res, collect)
	ok = err == nil && res.Outcome == selfmetrics.OutcomeOK
	res.ConnectionLost = conn.IsClosed() || (err != nil && connectionFailed(conn, err))
	return errors.Is(rctx.Err(), context.DeadlineExceeded), err
}

// acquire gets the connection of one run. A query that reads the settings gets one of its own without the limits; the
// cancel request the connection sends at the run deadline bounds it.
func (e *Executor) acquire(ctx context.Context, job planner.Job, maxWait time.Duration) (conn *pgx.Conn, release func(keep bool), err error) {
	lane := pg.Lane{Database: job.Database, Slow: e.slow}
	if job.Def.ReadsSettings {
		var closeConn func()
		conn, closeConn, err = e.pool.AcquireUnlimited(ctx, lane, maxWait)
		release = func(bool) { closeConn() }
	} else {
		conn, release, err = e.pool.AcquireShared(ctx, lane, maxWait)
	}
	if err != nil {
		return nil, nil, fmt.Errorf("acquire connection to %s: %w", job.Database, err)
	}
	return conn, release, nil
}

// inTransaction runs the predicate and the query in one read-only transaction and commits it.
func (e *Executor) inTransaction(ctx context.Context, conn *pgx.Conn, job planner.Job, res *Result, collect collectFunc) (err error) {
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		return fmt.Errorf("begin transaction: %w", err)
	}
	defer func() {
		rbCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), rollbackTimeout)
		defer cancel()
		rbErr := tx.Rollback(rbCtx)
		if rbErr != nil && !errors.Is(rbErr, pgx.ErrTxClosed) {
			// A capped run's statement was cancelled on purpose, so its rollback error is only logged.
			if res.Outcome == selfmetrics.OutcomeCapped {
				logCleanup(ctx, job, "roll back after the row cap", rbErr)
				return
			}
			err = errors.Join(err, fmt.Errorf("roll back: %w", rbErr))
		}
	}()

	if job.Def.Predicate != "" {
		collect, err := predicate(ctx, tx, job.Def.Predicate)
		if err != nil {
			return err
		}
		if !collect {
			res.Outcome = selfmetrics.OutcomeOK
			return commit(ctx, tx)
		}
	}

	capped, err := collect(ctx, tx, job, res)
	if err != nil {
		return err
	}
	if capped {
		res.Outcome = selfmetrics.OutcomeCapped
		res.Samples = nil
		return nil
	}
	res.Outcome = selfmetrics.OutcomeOK
	return commit(ctx, tx)
}

func commit(ctx context.Context, tx pgx.Tx) error {
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit: %w", err)
	}
	return nil
}

// predicate reads the first column of the first row as database/sql scans a sql.NullBool:
// NULL or no row is false, and a value driver.Bool rejects is an error.
func predicate(ctx context.Context, tx pgx.Tx, sql string) (bool, error) {
	rows, err := tx.Query(ctx, sql, userQueryMode, pg.ResultFormats)
	if err != nil {
		return false, fmt.Errorf("run predicate query: %w", err)
	}
	defer rows.Close()

	var first any
	if rows.Next() {
		values, err := pg.Values(tx.Conn().TypeMap(), rows.FieldDescriptions(), rows.RawValues())
		if err != nil {
			return false, fmt.Errorf("read predicate result: %w", err)
		}
		if len(values) == 0 {
			return false, errors.New("predicate query returned no column")
		}
		first = values[0]
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return false, fmt.Errorf("run predicate query: %w", err)
	}
	if first == nil {
		return false, nil
	}

	v, err := driver.Bool.ConvertValue(first)
	if err != nil {
		return false, fmt.Errorf("convert predicate result: %w", err)
	}
	b, ok := v.(bool)
	if !ok {
		return false, fmt.Errorf("convert predicate result: got %T", v)
	}
	return b, nil
}

// collect reads the rows into res.Samples and res.Dropped, and reports whether a cap was hit.
func (e *Executor) collect(ctx context.Context, tx pgx.Tx, job planner.Job, res *Result) (capped bool, err error) {
	rows, err := tx.Query(ctx, job.Def.SQL, userQueryMode, pg.ResultFormats)
	if err != nil {
		return false, fmt.Errorf("run query: %w", err)
	}
	defer rows.Close()

	// seen holds at most maxSeries + 1 series IDs; a series past that is counted but not remembered, so WouldBe
	// can overcount one that repeats. Limits are validated >= 1, so the bound holds whenever a cap is set.
	var (
		fields    []pgconn.FieldDescription
		columns   []string
		typeMap   = tx.Conn().TypeMap()
		seen      = map[string]struct{}{}
		series    int
		rowCount  int
		maxRows   = e.limits.MaxRowsPerQuery
		maxSeries = e.limits.MaxSeriesPerQuery
		overCap   bool
	)
	// The result description can be incomplete until the first row or the end, where a server error shows.
	checkColumns := func() error {
		fields = rows.FieldDescriptions()
		columns = make([]string, len(fields))
		for i, f := range fields {
			columns[i] = f.Name
		}
		if err := job.Def.CheckColumns(columns); err != nil {
			return fmt.Errorf("query %s: %w", job.Query, err)
		}
		return nil
	}
	for rows.Next() {
		if rowCount == 0 {
			if err := checkColumns(); err != nil {
				// The rest of the result is not read.
				e.stopStatement(ctx, tx, job, "send the cancel request at a column mismatch")
				return false, err
			}
		}
		if maxRows > 0 && rowCount >= maxRows {
			res.WouldBe = series
			e.stopStatement(ctx, tx, job, "send the cancel request at the row cap")
			return true, nil
		}
		rowCount++

		values, err := pg.Values(typeMap, fields, rows.RawValues())
		if err != nil {
			return false, fmt.Errorf("read row %d: %w", rowCount, err)
		}
		samples, dropped := job.Def.RowSamples(columns, values, e.limits.MaxLabelValueLength)
		for reason, n := range dropped {
			res.Dropped[reason] += n
		}
		for _, s := range samples {
			id := queries.SeriesID(s.Metric, s.Labels)
			if _, dup := seen[id]; dup {
				res.Dropped[queries.DropDuplicate]++
				continue
			}
			if maxSeries <= 0 || len(seen) <= maxSeries {
				seen[id] = struct{}{}
			}
			series++
			if maxSeries > 0 && series > maxSeries {
				overCap = true
			}
			if !overCap {
				res.Samples = append(res.Samples, s)
			}
		}
	}
	if err := rows.Err(); err != nil {
		return false, fmt.Errorf("read rows: %w", err)
	}
	if rowCount == 0 {
		if err := checkColumns(); err != nil {
			return false, err
		}
	}
	if overCap {
		res.WouldBe = series
		return true, nil
	}
	return false, nil
}

// collectEvents reads the window of the event job job, from w, into res.Event under the limits l: upper is
// the server's now(), bound as $2 with lower as $1. A cap cancels the statement and keeps the rows read.
func (e *Executor) collectEvents(ctx context.Context, tx pgx.Tx, job planner.Job, res *Result, w *events.Windows, l settings.EventLimits) (capped bool, err error) {
	var upper time.Time
	if err := tx.QueryRow(ctx, nowSQL).Scan(&upper); err != nil {
		return false, fmt.Errorf("read the server time: %w", err)
	}
	run := w.Begin(events.Key{Query: job.Query, Database: job.Database}, job.Event, upper, res.Started)
	if run == nil {
		return false, events.ErrNotPlanned
	}
	rows, err := tx.Query(ctx, job.Event.SQL, userQueryMode, pg.EventResultFormats, run.Lower, run.Upper)
	if err != nil {
		return false, fmt.Errorf("run event query: %w", err)
	}
	defer rows.Close()

	typeMap := tx.Conn().TypeMap()
	read := 0
	for rows.Next() {
		if read == 0 {
			if err := run.Columns(typeMap, rows.FieldDescriptions(), l); err != nil {
				e.stopStatement(ctx, tx, job, "send the cancel request at a column error")
				return false, fmt.Errorf("event query %s: %w", job.Query, err)
			}
		}
		read++
		if !run.Row(rows.RawValues()) {
			e.stopStatement(ctx, tx, job, "send the cancel request at the event cap")
			run.End()
			res.Event = run
			return true, nil
		}
	}
	if err := rows.Err(); err != nil {
		return false, fmt.Errorf("read rows: %w", err)
	}
	if read == 0 {
		if err := run.Columns(typeMap, rows.FieldDescriptions(), l); err != nil {
			return false, fmt.Errorf("event query %s: %w", job.Query, err)
		}
	}
	run.End()
	res.Event = run
	return false, nil
}

// stopStatement cancels the statement so that closing the rows does not read the rest of the result.
func (e *Executor) stopStatement(ctx context.Context, tx pgx.Tx, job planner.Job, msg string) {
	if err := e.cancel(ctx, tx.Conn()); err != nil {
		logCleanup(ctx, job, msg, err)
	}
}

// cancelStatement asks the server to stop the running statement, so closing the rows does not
// read the rest of the result. Delivery is not guaranteed (pgconn.PgConn.CancelRequest).
func cancelStatement(ctx context.Context, conn *pgx.Conn) error {
	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cancelTimeout)
	defer cancel()
	if err := conn.PgConn().CancelRequest(cctx); err != nil {
		return fmt.Errorf("cancel request: %w", err)
	}
	return nil
}

// logCleanup logs an error that does not change the outcome of the run.
func logCleanup(ctx context.Context, job planner.Job, msg string, err error) {
	logctx.From(ctx).Debug(msg, "query", job.Query, "database", job.Database, "error", err.Error())
}

// connectionFailed reports whether the connection broke: pgx closes the connection on a network error.
// At a context's end the server cancels the statement and the connection stays usable, unless the cancel
// did not end it in time.
func connectionFailed(conn *pgx.Conn, err error) bool {
	if conn.IsClosed() || pgconn.SafeToRetry(err) {
		return true
	}
	var netErr net.Error
	return errors.As(err, &netErr)
}
