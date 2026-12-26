// Package executor reads the server facts and runs one query or event query on one database, in a read-only transaction
// under the caps, on connections it opens itself.
package executor

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/gabrosys/pgotlp/events"
	"github.com/gabrosys/pgotlp/internal/executor"
	"github.com/gabrosys/pgotlp/internal/facts"
	"github.com/gabrosys/pgotlp/internal/logctx"
	"github.com/gabrosys/pgotlp/internal/pg"
	"github.com/gabrosys/pgotlp/planner"
	"github.com/gabrosys/pgotlp/queries"
	"github.com/gabrosys/pgotlp/safe"
	"github.com/gabrosys/pgotlp/selfmetrics"
	"github.com/gabrosys/pgotlp/settings"
)

// ErrConnect is what an error wraps when no connection could be opened.
var ErrConnect = pg.ErrConnect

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

// Executor reads facts and runs jobs on its own connections, at most postgres.maxConnections at once. Build it with New.
type Executor struct {
	settings settings.Settings
	logger   *slog.Logger
	pool     *pg.Pool
	exec     *executor.Executor
}

// New returns an Executor that connects with the postgres settings of s and runs under its limits. It opens no
// connection yet. read reads the password file at every connect; nil means os.ReadFile. A nil logger discards.
func New(s settings.Settings, read func(name string) ([]byte, error), logger *slog.Logger) *Executor {
	logger = logctx.OrDiscard(logger)
	pool := pg.NewPool(pg.FromSettings(s, read), s.Postgres.MaxConnections, logger, s.PlanInterval)
	return &Executor{settings: s, logger: logger, pool: pool, exec: executor.New(pool, s.Limits)}
}

// Facts reads the server facts from postgres.database, within the connect timeout of 5s plus two run deadlines. While
// the session role is a superuser it gives planner.ErrSuperuser and Facts with only that check. It never panics; a
// panic becomes an error.
func (e *Executor) Facts(ctx context.Context) (f planner.Facts, err error) {
	if safe.Call(e.logger, "facts", func() { f, err = e.facts(ctx) }) {
		return planner.Facts{}, errors.New("panic while reading the facts")
	}
	return f, err
}

func (e *Executor) facts(ctx context.Context) (planner.Facts, error) {
	ctx, cancel := context.WithTimeout(ctx, executor.FactsTimeout(e.settings.Limits))
	defer cancel()
	conn, release, err := e.pool.AcquireNow(ctx, e.settings.Postgres.Database)
	if err != nil {
		return planner.Facts{}, fmt.Errorf("acquire a connection: %w", err)
	}
	defer release()
	f, err := facts.Gather(ctx, conn, e.pool.Guard())
	if err != nil {
		return f, fmt.Errorf("gather facts: %w", err)
	}
	return f, nil
}

// Run executes job once, as the engine does, and never panics; a panic becomes an error result.
func (e *Executor) Run(ctx context.Context, job planner.Job) Result {
	return Result(e.exec.Run(logctx.Into(ctx, e.logger), job))
}

// RunEvent executes the event job job once, whose window w holds, under the limits l, and never panics; a panic becomes
// an error result. The window of an ok or capped run is in Result.Event, for Windows.Finish.
func (e *Executor) RunEvent(ctx context.Context, job planner.Job, w *events.Windows, l settings.EventLimits) Result {
	return Result(e.exec.RunEvent(logctx.Into(ctx, e.logger), job, w, l))
}

// Close closes the connections, each one in use once its run ends. Every later call fails.
func (e *Executor) Close() { e.pool.Close() }
