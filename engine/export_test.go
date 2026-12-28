package engine

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Masterminds/semver/v3"
	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/sdk/resource"

	"github.com/gabrosys/pgotlp/events"
	"github.com/gabrosys/pgotlp/export"
	"github.com/gabrosys/pgotlp/internal/clock"
	"github.com/gabrosys/pgotlp/internal/executor"
	"github.com/gabrosys/pgotlp/internal/producer"
	"github.com/gabrosys/pgotlp/internal/scheduler"
	"github.com/gabrosys/pgotlp/internal/serverlog"
	"github.com/gabrosys/pgotlp/internal/snapshot"
	"github.com/gabrosys/pgotlp/planner"
	"github.com/gabrosys/pgotlp/queries"
	"github.com/gabrosys/pgotlp/selfmetrics"
	"github.com/gabrosys/pgotlp/settings"
	"github.com/gabrosys/pgotlp/sources"
)

// SetReadFacts makes the facts round read the facts on its connection with read until restore is called.
func SetReadFacts(read func(context.Context, *pgx.Conn) (planner.Facts, error)) (restore func()) {
	prev := readFacts
	readFacts = read
	return func() { readFacts = prev }
}

// RunWith is Run with gather in place of the facts round's PostgreSQL queries; nil means those queries.
func RunWith(ctx context.Context, o Options, gather func(context.Context, settings.Settings) (planner.Facts, error)) error {
	e, err := newEngine(ctx, o, gather)
	if err != nil {
		return err
	}
	e.run(ctx)
	return nil
}

// RunWithHooks is RunWith that first hands windows, when set, the engine's event window states, and queue,
// when set, a function that returns the engine's current events sink, nil without one, and a function that
// queues records through that sink and reports whether it took them.
func RunWithHooks(
	ctx context.Context, o Options, gather func(context.Context, settings.Settings) (planner.Facts, error),
	windows func(*events.Windows), queue func(current func() (sink any, enqueue func([]events.Record) bool)),
) error {
	e, err := newEngine(ctx, o, gather)
	if err != nil {
		return err
	}
	if windows != nil {
		windows(e.plan.windows)
	}
	if queue != nil {
		queue(func() (any, func([]events.Record) bool) {
			sink := e.events.Load()
			if sink == nil || sink.pipeline == nil {
				return nil, func([]events.Record) bool { return false }
			}
			return sink, runQueue{ctx: ctx, sink: sink}.Enqueue
		})
	}
	e.run(ctx)
	return nil
}

// CollectWithExtra builds an engine on o with a valid configuration in force and an ok facts round,
// stores samples as the result of query q on database app, and collects once.
func CollectWithExtra(ctx context.Context, o Options, samples []queries.Sample) (metricdata.ResourceMetrics, error) {
	var rm metricdata.ResourceMetrics
	e, err := newEngine(ctx, o, nil)
	if err != nil {
		return rm, err
	}
	e.active.Store(true)
	e.recordRound(RoundOK, nil, 0, planner.Facts{})
	if err := e.store.Put(snapshot.Key{Query: "q", Database: "app"}, "fp", samples, time.Now(), time.Time{}); err != nil {
		return rm, errors.Join(err, e.mp.Shutdown(ctx))
	}
	err = e.reader.Collect(ctx, &rm)
	return rm, errors.Join(err, e.mp.Shutdown(ctx))
}

// ExtraDropsAfterReplan counts two extra samples dropped for the series cap, sets a plan with no job,
// and returns pgotlp_query_dropped_series_total of query extra from one collection; -1 when absent.
func ExtraDropsAfterReplan(ctx context.Context, o Options) (int64, error) {
	e, err := newEngine(ctx, o, nil)
	if err != nil {
		return 0, err
	}
	e.drops(map[snapshot.Key]map[queries.DropReason]int{producer.ExtraKey: {queries.DropSeriesTotal: 2}})
	e.plan.setPlanned(planner.Plan{}, planner.Plan{})
	var rm metricdata.ResourceMetrics
	if err := e.reader.Collect(ctx, &rm); err != nil {
		return 0, errors.Join(err, e.mp.Shutdown(ctx))
	}
	want := attribute.NewSet(attribute.String("query", "extra"), attribute.String("database", ""),
		attribute.String("reason", string(queries.DropSeriesTotal)))
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			sum, ok := m.Data.(metricdata.Sum[int64])
			if m.Name != "pgotlp_query_dropped_series_total" || !ok {
				continue
			}
			for _, dp := range sum.DataPoints {
				if dp.Attributes.Equals(&want) {
					return dp.Value, e.mp.Shutdown(ctx)
				}
			}
		}
	}
	return -1, e.mp.Shutdown(ctx)
}

// Discard is an events.Queue that takes every record and drops it.
type Discard struct{}

// Enqueue drops the records and reports true.
func (Discard) Enqueue([]events.Record) bool { return true }

// ErrorLog is errorLog.
type ErrorLog = errorLog

// FactsWait is the wait before the next facts round after failures consecutive failed ones.
func FactsWait(failures int, planInterval time.Duration) time.Duration {
	return factsWait(failures, planInterval)
}

// RunWithBrokenBookkeeping runs job n times through a scheduler over the engine's RunFunc with
// bookkeeping that panics, and returns the runs counted with outcome error and whether the job's
// snapshot entry is still there.
func RunWithBrokenBookkeeping(ctx context.Context, job planner.Job, n int) (errorRuns int64, kept bool, err error) {
	e, err := newEngine(ctx, Options{Config: FileConfig("engine.yaml")}, nil)
	if err != nil {
		return 0, false, err
	}
	s := settings.Settings{
		Postgres: settings.Postgres{Host: "127.0.0.1", Port: 1, User: "u", Database: "app", MaxConnections: 2},
		Limits:   settings.Limits{QueryTimeout: time.Second, LockTimeout: time.Second},
	}
	e.swapPool(ctx, s)
	// record dereferences the replanner first, so a nil one makes it panic.
	e.plan = nil
	key := snapshot.Key{Query: job.Query, Database: job.Database}
	sample := queries.Sample{Metric: job.Query + "_value", Kind: queries.KindGauge, Value: 1}
	if err := e.store.Put(key, job.Fingerprint, []queries.Sample{sample}, time.Now(), time.Time{}); err != nil {
		return 0, false, errors.Join(err, e.mp.Shutdown(ctx))
	}

	rctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var runs atomic.Int32
	e.sched = scheduler.New(e.newRand(), func(c context.Context, j planner.Job, slow bool) (time.Duration, bool) {
		defer func() {
			if int(runs.Add(1)) == n {
				cancel()
			}
		}()
		return e.runJob(c, j, slow)
	}, func(planner.Job, int) {}, e.closeIdle)
	job.Interval = 10 * time.Millisecond
	e.sched.Update(planner.Plan{Jobs: []planner.Job{job}})
	e.sched.Run(rctx)

	points, _ := e.store.Points()
	for _, p := range points {
		kept = kept || p.Key == key
	}
	errorRuns, err = queryRuns(ctx, e, job, selfmetrics.OutcomeError)
	if r := e.setRunner(nil); r != nil {
		r.pool.Close()
	}
	return errorRuns, kept, errors.Join(err, e.mp.Shutdown(ctx))
}

// RecordResult records res for its planned job, whose snapshot entry holds one sample, and reports
// whether that entry is still there and the runs counted with res's outcome.
func RecordResult(ctx context.Context, res executor.Result) (kept bool, runs int64, err error) {
	e, err := newEngine(ctx, Options{Config: FileConfig("engine.yaml")}, nil)
	if err != nil {
		return false, 0, err
	}
	job := res.Job
	key := snapshot.Key{Query: job.Query, Database: job.Database}
	e.plan.planned = map[snapshot.Key]string{key: job.Fingerprint}
	sample := queries.Sample{Metric: job.Query + "_value", Kind: queries.KindGauge, Value: 1}
	if err := e.store.Put(key, job.Fingerprint, []queries.Sample{sample}, time.Now(), time.Time{}); err != nil {
		return false, 0, errors.Join(err, e.mp.Shutdown(ctx))
	}

	e.record(ctx, res, time.Minute)
	points, _ := e.store.Points()
	for _, p := range points {
		kept = kept || p.Key == key
	}
	runs, err = queryRuns(ctx, e, job, res.Outcome)
	return kept, runs, errors.Join(err, e.mp.Shutdown(ctx))
}

// StoredResult is an engine that recorded one ok run of a job.
type StoredResult struct {
	e   *engine
	key snapshot.Key
}

// RecordOK records an ok run of job that ends now, took so long under limits and gives one series.
func RecordOK(ctx context.Context, job planner.Job, limits settings.Limits, took time.Duration) (*StoredResult, error) {
	e, err := newEngine(ctx, Options{Config: FileConfig("engine.yaml")}, nil)
	if err != nil {
		return nil, err
	}
	key := snapshot.Key{Query: job.Query, Database: job.Database}
	e.plan.planned = map[snapshot.Key]string{key: job.Fingerprint}
	sample := queries.Sample{Metric: job.Query + "_value", Kind: queries.KindGauge, Value: 1}
	res := executor.Result{
		Job: job, Outcome: selfmetrics.OutcomeOK, Samples: []queries.Sample{sample}, Started: clock.Now().Add(-took), Duration: took,
	}
	e.record(ctx, res, executor.RunTimeout(limits))
	return &StoredResult{e: e, key: key}, nil
}

// Exported reports whether an export would send the series now.
func (s *StoredResult) Exported() bool {
	points, _ := s.e.store.Points()
	return slices.ContainsFunc(points, func(p snapshot.Point) bool { return p.Key == s.key })
}

// FactsRound ends a facts round.
func (s *StoredResult) FactsRound() { s.e.recordRound(RoundOK, nil, 0, planner.Facts{}) }

// Collect collects the engine's metrics once.
func (s *StoredResult) Collect(ctx context.Context) (rm metricdata.ResourceMetrics, err error) {
	err = s.e.reader.Collect(ctx, &rm)
	return rm, err
}

// Close shuts the engine's meter provider down.
func (s *StoredResult) Close(ctx context.Context) error { return s.e.mp.Shutdown(ctx) }

// RecordFromSource plans res's job as a query that source of cfg defines and records res.
func RecordFromSource(ctx context.Context, cfg Config, source string, res executor.Result) error {
	e, err := newEngine(ctx, Options{Config: cfg}, nil)
	if err != nil {
		return err
	}
	e.plan.current = &configuration{result: sources.Result{Entries: []sources.Entry{{Key: res.Job.Query, Source: source}}}}
	e.plan.publish(ctx, planner.Plan{Jobs: []planner.Job{res.Job}}, planner.Plan{})
	e.record(ctx, res, time.Minute)
	return e.mp.Shutdown(ctx)
}

// RecordAll records results in order for their planned jobs on one engine.
func RecordAll(ctx context.Context, results ...executor.Result) error {
	e, err := newEngine(ctx, Options{Config: FileConfig("engine.yaml")}, nil)
	if err != nil {
		return err
	}
	for _, res := range results {
		e.plan.planned = map[snapshot.Key]string{{Query: res.Job.Query, Database: res.Job.Database}: res.Job.Fingerprint}
		e.record(ctx, res, time.Minute)
	}
	return e.mp.Shutdown(ctx)
}

// RecordFailureBetweenSuccesses records an ok run of a counter at t0, then failed, then an ok run at t0+1m
// with a higher value. It reports whether the job's series were exported after failed and the Start of
// the series after the last run.
func RecordFailureBetweenSuccesses(ctx context.Context, failed executor.Result) (exported bool, start, t0 time.Time, err error) {
	e, err := newEngine(ctx, Options{Config: FileConfig("engine.yaml")}, nil)
	if err != nil {
		return false, time.Time{}, time.Time{}, err
	}
	job := failed.Job
	key := snapshot.Key{Query: job.Query, Database: job.Database}
	e.plan.planned = map[snapshot.Key]string{key: job.Fingerprint}
	ok := func(value float64, started time.Time) executor.Result {
		sample := queries.Sample{Metric: job.Query + "_total", Kind: queries.KindCounter, Value: value}
		return executor.Result{Job: job, Outcome: selfmetrics.OutcomeOK, Samples: []queries.Sample{sample}, Started: started}
	}
	exportedKey := func() (found bool, started time.Time) {
		points, _ := e.store.Points()
		for _, p := range points {
			if p.Key == key {
				return true, p.Start
			}
		}
		return false, time.Time{}
	}

	t0 = time.Now()
	e.record(ctx, ok(10, t0), time.Minute)
	e.record(ctx, failed, time.Minute)
	exported, _ = exportedKey()
	e.record(ctx, ok(15, t0.Add(time.Minute)), time.Minute)
	_, start = exportedKey()
	return exported, start, t0, e.mp.Shutdown(ctx)
}

// queryRuns returns pgotlp_query_runs_total for job with outcome, from one collection of e.
func queryRuns(ctx context.Context, e *engine, job planner.Job, outcome selfmetrics.Outcome) (int64, error) {
	return runs(ctx, e, "pgotlp_query_runs_total", job, outcome)
}

// runs returns the counter name of runs for job with outcome, from one collection of e.
func runs(ctx context.Context, e *engine, name string, job planner.Job, outcome selfmetrics.Outcome) (int64, error) {
	var rm metricdata.ResourceMetrics
	if err := e.reader.Collect(ctx, &rm); err != nil {
		return 0, err
	}
	want := attribute.NewSet(attribute.String("query", job.Query), attribute.String("database", job.Database),
		attribute.String("outcome", string(outcome)))
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			sum, ok := m.Data.(metricdata.Sum[int64])
			if m.Name != name || !ok {
				continue
			}
			for _, dp := range sum.DataPoints {
				if dp.Attributes.Equals(&want) {
					return dp.Value, nil
				}
			}
		}
	}
	return 0, nil
}

// FactsRoundOnStop runs one timed facts round whose gather stops the engine's context and fails, with
// an ok round before it, and returns the outcome of the round Extra sees afterwards.
func FactsRoundOnStop(ctx context.Context) RoundOutcome {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	gather := func(context.Context, settings.Settings) (planner.Facts, error) {
		cancel()
		return planner.Facts{}, errors.New("acquire a connection: context canceled")
	}
	e, err := newEngine(ctx, Options{Config: FileConfig("engine.yaml")}, gather)
	if err != nil {
		panic(fmt.Sprintf("FactsRoundOnStop: new engine: %v", err))
	}
	s := settings.Settings{
		Postgres:     settings.Postgres{Host: "127.0.0.1", Port: 1, User: "u", Database: "app", MaxConnections: 2},
		Limits:       settings.Limits{QueryTimeout: time.Second, LockTimeout: time.Second},
		PlanInterval: time.Minute,
	}
	e.swapPool(ctx, s)
	defer func() {
		if r := e.setRunner(nil); r != nil {
			r.pool.Close()
		}
	}()
	e.plan.current = &configuration{settings: s}
	e.round.Store(&Round{Outcome: RoundOK})
	e.factsRound(ctx, true)
	return e.round.Load().Outcome
}

// FactsFailuresAfterPanicOnStop runs one timed facts round, with 3 failures counted before it, whose
// gather succeeds and stops the engine's context and whose replanning panics, and returns the count after.
func FactsFailuresAfterPanicOnStop(ctx context.Context) int {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	gather := func(context.Context, settings.Settings) (planner.Facts, error) {
		cancel()
		return planner.Facts{Version: *semver.MustParse("18.0.7"), Databases: []string{"app"}}, nil
	}
	e, err := newEngine(ctx, Options{Config: FileConfig("engine.yaml")}, gather)
	if err != nil {
		panic(fmt.Sprintf("FactsFailuresAfterPanicOnStop: new engine: %v", err))
	}
	s := settings.Settings{
		Postgres:     settings.Postgres{Host: "127.0.0.1", Port: 1, User: "u", Database: "app", MaxConnections: 2},
		Limits:       settings.Limits{QueryTimeout: time.Second, LockTimeout: time.Second},
		PlanInterval: time.Minute,
	}
	e.swapPool(ctx, s)
	defer func() {
		if r := e.setRunner(nil); r != nil {
			r.pool.Close()
		}
	}()
	e.plan.current = &configuration{settings: s}
	e.plan.update = func(planner.Plan) { panic("replan") }
	e.factsFailures = 3
	e.factsRound(ctx, true)
	return e.factsFailures
}

// RunJobWhileRefused refuses a superuser session, then runs a job on the engine's runner, which a
// listener stands in for PostgreSQL of, and returns how many connections the listener accepted.
func RunJobWhileRefused(ctx context.Context) (connections int, err error) {
	lis, err := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	var (
		accepted atomic.Int32
		closeErr error // written by the accept goroutine, read after done is closed
		done     = make(chan struct{})
	)
	go func() {
		defer close(done)
		for {
			c, err := lis.Accept()
			if err != nil {
				return
			}
			accepted.Add(1)
			if err := c.Close(); err != nil {
				closeErr = fmt.Errorf("close accepted connection: %w", err)
				return
			}
		}
	}()
	defer func() {
		err = errors.Join(err, lis.Close())
		<-done
		err = errors.Join(err, closeErr)
	}()

	e, err := newEngine(ctx, Options{Config: FileConfig("engine.yaml")}, nil)
	if err != nil {
		return 0, err
	}
	addr, ok := lis.Addr().(*net.TCPAddr)
	if !ok {
		return 0, fmt.Errorf("listener address %v is not TCP", lis.Addr())
	}
	s := settings.Settings{
		Postgres:     settings.Postgres{Host: "127.0.0.1", Port: addr.AddrPort().Port(), User: "u", Database: "app", MaxConnections: 2},
		Limits:       settings.Limits{QueryTimeout: time.Second, LockTimeout: time.Second},
		PlanInterval: time.Minute,
	}
	e.swapPool(ctx, s)
	defer e.teardown()
	cur := &configuration{settings: s}
	e.plan.current = cur
	e.refuse(ctx, cur, map[string]bool{"superuser": true})
	e.runJob(ctx, planner.Job{Query: "backends", Database: "app", Fingerprint: "f", Def: &queries.Definition{}}, false)
	return int(accepted.Load()), e.mp.Shutdown(ctx)
}

// EarlyFactsAfterRefusal records a run that found a superuser role, takes its early facts request as the
// control goroutine does, records a second such run, and then runs the early facts round, which refuses.
// It reports how many early facts requests are still pending and whether the planned facts timer is armed.
func EarlyFactsAfterRefusal(ctx context.Context) (pending int, timerArmed bool, err error) {
	gather := func(context.Context, settings.Settings) (planner.Facts, error) {
		return planner.Facts{Checks: map[string]bool{"superuser": true}}, planner.ErrSuperuser
	}
	e, err := newEngine(ctx, Options{Config: FileConfig("engine.yaml")}, gather)
	if err != nil {
		return 0, false, err
	}
	s := settings.Settings{
		Postgres:     settings.Postgres{Host: "127.0.0.1", Port: 1, User: "u", Database: "app", MaxConnections: 2},
		Limits:       settings.Limits{QueryTimeout: time.Second, LockTimeout: time.Second},
		PlanInterval: time.Minute,
	}
	e.swapPool(ctx, s)
	defer e.teardown()
	e.plan.current = &configuration{settings: s}
	first := planner.Job{Query: "a", Database: "app", Fingerprint: "f"}
	second := planner.Job{Query: "b", Database: "app", Fingerprint: "f"}
	e.plan.planned = map[snapshot.Key]string{
		{Query: first.Query, Database: first.Database}:   first.Fingerprint,
		{Query: second.Query, Database: second.Database}: second.Fingerprint,
	}
	refused := func(job planner.Job) executor.Result {
		return executor.Result{Job: job, Outcome: selfmetrics.OutcomeSkipped, Err: planner.ErrSuperuser}
	}

	e.record(ctx, refused(first), time.Minute)
	<-e.early
	e.record(ctx, refused(second), time.Minute)
	e.onEarlyFacts(ctx)
	return len(e.early), e.factsTimer != nil, e.mp.Shutdown(ctx)
}

// SetNewExporter replaces the exporter constructor and returns the function that restores it.
func SetNewExporter(f func(context.Context, settings.Exporter, sources.ReadFile) (*export.Exporter, error)) (restore func()) {
	prev := newExporter
	newExporter = f
	return func() { newExporter = prev }
}

// SetNewEventsExporter makes apply build its events exporters with f and returns a function that restores the default.
func SetNewEventsExporter(f func(context.Context, settings.Settings, sources.ReadFile) (*export.LogExporter, error)) (restore func()) {
	prev := newEventsExporter
	newEventsExporter = f
	return func() { newEventsExporter = prev }
}

// SkippedEventRun plans the event job job, finishes a run of it that read up to upper and runs it once more
// while a connect that never completes holds the pool's only slot. It returns the job's window state before
// and after that run and the event runs counted skipped.
func SkippedEventRun(ctx context.Context, job planner.Job, upper time.Time) (before, after events.State, skipped int64, err error) {
	lis, err := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		return before, after, 0, err
	}
	var (
		mu       sync.Mutex // guards conns
		conns    []net.Conn // accepted and never answered
		accepted = make(chan struct{}, 1)
		done     = make(chan struct{})
	)
	go func() {
		defer close(done)
		for {
			c, err := lis.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			conns = append(conns, c)
			mu.Unlock()
			select {
			case accepted <- struct{}{}:
			default:
			}
		}
	}()
	defer func() {
		err = errors.Join(err, lis.Close())
		<-done
		mu.Lock()
		defer mu.Unlock()
		for _, c := range conns {
			err = errors.Join(err, c.Close())
		}
	}()

	e, err := newEngine(ctx, Options{Config: FileConfig("engine.yaml")}, nil)
	if err != nil {
		return before, after, 0, err
	}
	addr, ok := lis.Addr().(*net.TCPAddr)
	if !ok {
		return before, after, 0, fmt.Errorf("listener address %v is not TCP", lis.Addr())
	}
	ev := settings.DefaultEvents()
	s := settings.Settings{
		Postgres:     settings.Postgres{Host: "127.0.0.1", Port: addr.AddrPort().Port(), User: "u", Database: job.Database, MaxConnections: 1},
		Limits:       settings.Limits{QueryTimeout: time.Second, LockTimeout: time.Second},
		PlanInterval: time.Minute,
		Events:       &ev,
	}
	e.swapPool(ctx, s)
	defer e.teardown()
	e.setEvents(ctx, s, nil, nil)
	e.plan.facts = &planner.Facts{}
	e.plan.setPlanned(planner.Plan{}, planner.Plan{Jobs: []planner.Job{job}})
	key := events.Key{Query: job.Query, Database: job.Database}
	run := e.plan.windows.Begin(key, job.Event, upper, upper)
	if run == nil {
		return before, after, 0, errors.New("the event job is not planned")
	}
	e.plan.windows.Finish(run, Discard{}, 0, e.stats)
	before, _ = e.plan.windows.Get(key, job.Fingerprint)

	holdCtx, release := context.WithCancel(ctx)
	held := make(chan error, 1)
	go func() {
		_, free, err := e.runner.pool.AcquireNow(holdCtx, job.Database)
		if err == nil {
			free()
		}
		held <- err
	}()
	select {
	case <-accepted:
	case <-ctx.Done():
		release()
		return before, after, 0, errors.Join(ctx.Err(), <-held)
	}
	e.runJob(ctx, job, false)
	release()
	if err := <-held; err == nil {
		return before, after, 0, errors.New("the held connect succeeded")
	}

	after, _ = e.plan.windows.Get(key, job.Fingerprint)
	skipped, err = runs(ctx, e, "pgotlp_event_runs_total", job, selfmetrics.OutcomeSkipped)
	return before, after, skipped, errors.Join(err, e.mp.Shutdown(ctx))
}

// CountEventBuilds makes the constructors of the events exporter, pipeline and loop count their calls. It
// returns the counts so far and the function that restores the constructors.
func CountEventBuilds() (count func() (exporters, pipelines, loops int), restore func()) {
	prevExp, prevPipe, prevLoop := newEventsExporter, newEventPipeline, newEventLoop
	var exporters, pipelines, loops atomic.Int32
	newEventsExporter = func(ctx context.Context, s settings.Settings, read sources.ReadFile) (*export.LogExporter, error) {
		exporters.Add(1)
		return prevExp(ctx, s, read)
	}
	newEventPipeline = func(res *resource.Resource) *export.EventPipeline {
		pipelines.Add(1)
		return prevPipe(res)
	}
	newEventLoop = func(
		q *export.EventQueue, exp *export.LogExporter, rnd *rand.Rand, stats *selfmetrics.Stats, interval time.Duration, maxRecords int,
	) *export.EventLoop {
		loops.Add(1)
		return prevLoop(q, exp, rnd, stats, interval, maxRecords)
	}
	count = func() (int, int, int) { return int(exporters.Load()), int(pipelines.Load()), int(loops.Load()) }
	restore = func() { newEventsExporter, newEventPipeline, newEventLoop = prevExp, prevPipe, prevLoop }
	return count, restore
}

// EventExporterMetricsAfterRemoval sets up events with one accepted events export counted, then sets up settings
// without events, and returns the metrics one collection of the engine has points for, before and after.
func EventExporterMetricsAfterRemoval(ctx context.Context) (before, after []string, err error) {
	e, err := newEngine(ctx, Options{Config: FileConfig("engine.yaml")}, nil)
	if err != nil {
		return nil, nil, err
	}
	ev := settings.DefaultEvents()
	e.setEvents(ctx, settings.Settings{Events: &ev}, nil, nil)
	e.stats.EventExport(selfmetrics.ExportRecord{
		Outcome: selfmetrics.OutcomeOK, At: time.Now(), Points: 1,
		ComponentType: "otlp_http_log_exporter", ServerAddress: "collector", ServerPort: 4318,
	})
	if before, err = collectedNames(ctx, e); err != nil {
		return nil, nil, errors.Join(err, e.mp.Shutdown(ctx))
	}
	e.setEvents(ctx, settings.Settings{}, nil, nil)
	after, err = collectedNames(ctx, e)
	return before, after, errors.Join(err, e.mp.Shutdown(ctx))
}

// EventQueueMetricsAfterRemoval sets up events, then sets up settings without events and enqueues a record
// through the removed sink's queue, as a run that loaded it before the removal does. It returns whether the
// queue took the record and the metrics one collection of the engine has points for afterwards.
func EventQueueMetricsAfterRemoval(ctx context.Context) (queued bool, after []string, err error) {
	e, err := newEngine(ctx, Options{Config: FileConfig("engine.yaml")}, nil)
	if err != nil {
		return false, nil, err
	}
	ev := settings.DefaultEvents()
	e.setEvents(ctx, settings.Settings{Events: &ev}, nil, nil)
	sink := e.events.Load()
	e.setEvents(ctx, settings.Settings{}, nil, nil)
	queued = sink.queue.Enqueue([]export.EventRecord{{Query: "q", Database: "app", Size: 1}})
	after, err = collectedNames(ctx, e)
	return queued, after, errors.Join(err, e.mp.Shutdown(ctx))
}

// collectedNames returns the names of the metrics with points in one collection of e.
func collectedNames(ctx context.Context, e *engine) ([]string, error) {
	var rm metricdata.ResourceMetrics
	if err := e.reader.Collect(ctx, &rm); err != nil {
		return nil, fmt.Errorf("collect: %w", err)
	}
	var names []string
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			switch d := m.Data.(type) {
			case metricdata.Sum[int64]:
				if len(d.DataPoints) > 0 {
					names = append(names, m.Name)
				}
			case metricdata.Gauge[float64]:
				if len(d.DataPoints) > 0 {
					names = append(names, m.Name)
				}
			}
		}
	}
	return names, nil
}

// RecordEvent plans the event job job, finishes a run of it that read up to upper, then begins a run that reads
// up to upper + 10s, replans job out and back in when replan is set, and records the result result makes of
// that run. It returns the job's window state before and after the record, and the event runs counted with
// outcome and the job's last success time, or zero, after it.
func RecordEvent(
	ctx context.Context, job planner.Job, upper time.Time, replan bool, outcome selfmetrics.Outcome,
	result func(*events.Run) executor.Result,
) (before, after events.State, counted int64, lastSuccess float64, err error) {
	e, err := newEngine(ctx, Options{Config: FileConfig("engine.yaml")}, nil)
	if err != nil {
		return before, after, 0, 0, err
	}
	ev := settings.DefaultEvents()
	e.setEvents(ctx, settings.Settings{Events: &ev}, nil, nil)
	e.events.Load().pipeline = newEventPipeline(resource.Empty())
	defer e.teardown()
	plan := planner.Plan{Jobs: []planner.Job{job}}
	e.plan.facts = &planner.Facts{}
	e.plan.setPlanned(planner.Plan{}, plan)
	key := events.Key{Query: job.Query, Database: job.Database}
	first := e.plan.windows.Begin(key, job.Event, upper, upper)
	if first == nil {
		return before, after, 0, 0, errors.New("the event job is not planned")
	}
	e.plan.windows.Finish(first, Discard{}, 0, e.stats)
	before, _ = e.plan.windows.Get(key, job.Fingerprint)

	run := e.plan.windows.Begin(key, job.Event, upper.Add(10*time.Second), upper.Add(10*time.Second))
	if replan {
		e.plan.setPlanned(planner.Plan{}, planner.Plan{})
		e.plan.setPlanned(planner.Plan{}, plan)
	}
	res := result(run)
	e.recordEvent(ctx, res, e.events.Load())

	after, _ = e.plan.windows.Get(key, job.Fingerprint)
	if counted, err = runs(ctx, e, "pgotlp_event_runs_total", job, outcome); err != nil {
		return before, after, 0, 0, errors.Join(err, e.mp.Shutdown(ctx))
	}
	lastSuccess, err = lastValue(ctx, e, "pgotlp_event_last_success_timestamp_seconds", job)
	return before, after, counted, lastSuccess, errors.Join(err, e.mp.Shutdown(ctx))
}

// lastValue returns the value of the gauge name for job, from one collection of e; zero when it has none.
func lastValue(ctx context.Context, e *engine, name string, job planner.Job) (float64, error) {
	var rm metricdata.ResourceMetrics
	if err := e.reader.Collect(ctx, &rm); err != nil {
		return 0, fmt.Errorf("collect: %w", err)
	}
	want := attribute.NewSet(attribute.String("query", job.Query), attribute.String("database", job.Database))
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			g, ok := m.Data.(metricdata.Gauge[float64])
			if m.Name != name || !ok {
				continue
			}
			for _, dp := range g.DataPoints {
				if dp.Attributes.Equals(&want) {
					return dp.Value, nil
				}
			}
		}
	}
	return 0, nil
}

// Debounce is reloadDelay.
const Debounce = reloadDelay

// CountLogBuilds makes the constructors of the logs exporter, pipeline, loop and reader count their calls. It
// returns the counts so far and the function that restores the constructors.
func CountLogBuilds() (count func() []int, restore func()) {
	prevExp, prevPipe, prevLoop, prevReader := newLogsExporter, newLogPipeline, newLogLoop, newLogReader
	var exporters, pipelines, loops, readers atomic.Int32
	newLogsExporter = func(ctx context.Context, s settings.Settings, read sources.ReadFile) (*export.LogExporter, error) {
		exporters.Add(1)
		return prevExp(ctx, s, read)
	}
	newLogPipeline = func(res *resource.Resource) *export.EventPipeline {
		pipelines.Add(1)
		return prevPipe(res)
	}
	newLogLoop = func(
		q *export.EventQueue, exp *export.LogExporter, rnd *rand.Rand, stats *selfmetrics.Stats, interval time.Duration, maxRecords int,
	) *export.EventLoop {
		loops.Add(1)
		return prevLoop(q, exp, rnd, stats, interval, maxRecords)
	}
	newLogReader = func(l settings.Logs, rules *serverlog.Rules, sink func(serverlog.Record) serverlog.Outcome, stats serverlog.Stats) *serverlog.Reader {
		readers.Add(1)
		return prevReader(l, rules, sink, stats)
	}
	count = func() []int {
		return []int{int(exporters.Load()), int(pipelines.Load()), int(loops.Load()), int(readers.Load())}
	}
	restore = func() {
		newLogsExporter, newLogPipeline, newLogLoop, newLogReader = prevExp, prevPipe, prevLoop, prevReader
	}
	return count, restore
}
