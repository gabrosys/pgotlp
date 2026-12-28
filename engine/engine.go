// Package engine runs the metrics engine on a Config, such as a settings file (FileConfig): it watches the
// settings and the queries files, plans the queries from live facts, runs them and exports the results.
package engine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/runtime"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"

	"github.com/gabrosys/pgotlp/events"
	"github.com/gabrosys/pgotlp/export"
	"github.com/gabrosys/pgotlp/internal/clock"
	"github.com/gabrosys/pgotlp/internal/executor"
	"github.com/gabrosys/pgotlp/internal/facts"
	"github.com/gabrosys/pgotlp/internal/latch"
	"github.com/gabrosys/pgotlp/internal/logctx"
	"github.com/gabrosys/pgotlp/internal/pg"
	"github.com/gabrosys/pgotlp/internal/producer"
	"github.com/gabrosys/pgotlp/internal/scheduler"
	"github.com/gabrosys/pgotlp/internal/serverlog"
	"github.com/gabrosys/pgotlp/internal/snapshot"
	"github.com/gabrosys/pgotlp/internal/state"
	"github.com/gabrosys/pgotlp/internal/version"
	"github.com/gabrosys/pgotlp/planner"
	"github.com/gabrosys/pgotlp/queries"
	"github.com/gabrosys/pgotlp/safe"
	"github.com/gabrosys/pgotlp/selfmetrics"
	"github.com/gabrosys/pgotlp/settings"
)

const (
	// reloadDelay is the time from the first change notification of a burst to the reload.
	reloadDelay = time.Second
	// watchRetry is the wait before a Watch that returned early is started again.
	watchRetry = 5 * time.Second
	// earlyFactsGap is the shortest time between the end of a facts round and the start of the next.
	earlyFactsGap = time.Second
	// shutdownTimeout bounds each shutdown step that can block.
	shutdownTimeout = 5 * time.Second

	// factsQuery names the facts round in the log lines of a superuser refusal and of its end.
	factsQuery = "facts"
)

// readFacts reads the facts on a connection of the facts round; tests replace it.
var readFacts = facts.Gather

// errWatchEnded stands for the error of a Watch that returned nil before the engine stopped.
var errWatchEnded = errors.New("the watch ended before the engine stopped")

// errWatchPanicked stands for the error of a Watch that panicked.
var errWatchPanicked = errors.New("the watch panicked")

// errGatherPanicked stands for the error of a facts gathering that panicked.
var errGatherPanicked = errors.New("gathering the facts panicked")

// errRoundPanicked stands for the error of a facts round that panicked after gathering.
var errRoundPanicked = errors.New("the facts round panicked")

// Options configure Run.
type Options struct {
	// Config is where the settings and the files they name are read. Required: Run returns an error without it.
	Config Config
	// Logger receives the engine's records; nil discards them.
	Logger *slog.Logger
	// Resource returns the resource of every exported metric, event and server log record; nil, or a nil result,
	// means an empty resource. The engine calls it at start and at every reload, and rebuilds the exporters when its
	// attributes change.
	Resource func() *resource.Resource
	// Rand seeds the jitter of the scheduler and the export loops; nil means a random seed.
	Rand *rand.Rand
	// Extra returns samples exported with each collection once a valid configuration is in force; nil
	// means none. A collection waits for it for half the time left before the export deadline. A call that
	// panics or is still running then drops its samples, and no other call starts until it returns.
	Extra func(Round) []queries.Sample
	// Queries load before the queries files, under the source name sources.BuiltinSource; a file can
	// replace one by its key.
	Queries queries.UserQueries
	// ReservedPrefixes disables a query with a metric name that starts with one of them, as for pgotlp_.
	ReservedPrefixes []string
	// StateFile is the path of the file that holds how far the events and the server log were sent, so that a later Run
	// goes on from there. The process must be able to write its directory, and one file belongs to one engine. Empty means none:
	// the engine writes nothing to disk, and a restart begins anew.
	StateFile string
}

// RoundOutcome is how a facts round ended.
type RoundOutcome int

// The outcomes of a facts round.
const (
	// RoundNone means no facts round has ended since the configuration came into force.
	RoundNone RoundOutcome = iota
	// RoundOK means the round read the facts.
	RoundOK
	// RoundFailed means the round could not read the facts, or found a superuser session role.
	RoundFailed
)

// Round describes the newest facts round to Options.Extra.
type Round struct {
	Outcome  RoundOutcome
	Err      error         // why the round failed; nil unless Outcome is RoundFailed
	Duration time.Duration // how long the round took
	Facts    planner.Facts // the facts read; zero unless Outcome is RoundOK
	Rounds   uint64        // facts rounds ended since Run started
	Failures uint64        // facts rounds failed since Run started
}

// Run blocks until ctx ends. An invalid configuration at start or on reload is logged;
// at start the engine idles until the settings become valid, later it keeps the last good ones.
// When the Config has nothing to run (ErrNoConfiguration) the engine stops everything and idles
// until it has. When an input is not available yet (ErrNotReady) it keeps the configuration in force
// and waits.
func Run(ctx context.Context, o Options) error {
	ctx = logctx.Into(ctx, o.Logger)
	e, err := newEngine(ctx, o, nil)
	if err != nil {
		return err
	}
	e.run(ctx)
	return nil
}

// openState reads the state file and starts to save to it; without Options.StateFile it does nothing.
func (e *engine) openState(ctx context.Context) {
	if e.stateFile == "" {
		return
	}
	saved := state.Load(ctx, e.stateFile)
	if saved.Events != nil {
		e.plan.windows = saved.Events
	}
	e.savedLogs = saved.Logs
	e.setPositions(func() *serverlog.Positions { return saved.Logs })
	e.saver = state.NewSaver(ctx, e.stateFile, e.state, e.stats.StateSaveError)
}

// state returns what the state file holds now.
func (e *engine) state() state.State {
	s := state.State{Events: e.plan.windows}
	if positions := e.positions.Load(); positions != nil {
		s.Logs = (*positions)()
	}
	return s
}

func (e *engine) setPositions(positions func() *serverlog.Positions) { e.positions.Store(&positions) }

// forgetPositions makes the server log begin anew when it comes back, also after a restart.
func (e *engine) forgetPositions() {
	e.savedLogs = nil
	e.positions.Store(nil)
	e.save()
}

// save asks for a save of the state file; without one it does nothing.
func (e *engine) save() {
	if e.saver != nil {
		e.saver.Wake()
	}
}

// runner runs jobs on a pool with the executor built for one set of limits.
type runner struct {
	spec   poolSpec
	limits settings.Limits
	pool   *pg.Pool
	exec   *executor.Executor
}

// poolSpec is what a pool is built from besides the limits.
type poolSpec struct {
	postgres   settings.Postgres
	maxBackoff time.Duration // the planning cycle
}

func newPoolSpec(s settings.Settings) poolSpec {
	return poolSpec{postgres: s.Postgres, maxBackoff: s.PlanInterval}
}

// eventSink is where event runs put their records, and the limits they run under.
type eventSink struct {
	pipeline *export.EventPipeline // gives the records the resource and the scope
	queue    *export.EventQueue
	limits   settings.EventLimits
}

// runQueue is the events.Queue of one run: it emits the run's records through the sink's pipeline and
// queues them all or none.
type runQueue struct {
	ctx  context.Context // the run's; Enqueue adds its buffer to it
	sink *eventSink
}

// Enqueue emits recs and queues the records the pipeline built from them, all or none.
func (q runQueue) Enqueue(recs []events.Record) bool {
	ctx, buf := export.WithRunBuffer(q.ctx)
	logger := q.sink.pipeline.Logger()
	out := make([]export.EventRecord, len(recs))
	for i := range recs {
		// One record at a time, so the buffer holds one and out is the run's only copy.
		logger.Emit(ctx, recs[i].Record)
		built := buf.Records()
		// The pipeline keeps every record emitted with a buffer; a shortfall would pair records with the wrong query.
		if len(built) != 1 {
			return false
		}
		out[i] = export.EventRecord{Record: built[0], Query: recs[i].Query, Database: recs[i].Database, Size: recs[i].Size}
	}
	return q.sink.queue.Enqueue(out)
}

// logSink is where the server log reader puts its records.
type logSink struct {
	pipeline *export.EventPipeline // gives the records the resource and the scope
	queue    *export.EventQueue
	maxBytes int // the queue's cap: a larger record never fits
}

// enqueue emits rec through the pipeline and queues the record it built. It returns the line's outcome, or ""
// when the queue has no room now.
func (s *logSink) enqueue(ctx context.Context, rec serverlog.Record) serverlog.Outcome {
	if rec.Size > s.maxBytes {
		return serverlog.OutcomeTooLarge
	}
	ctx, buf := export.WithRunBuffer(ctx)
	s.pipeline.Logger().Emit(ctx, rec.Record)
	built := buf.Records()
	if len(built) != 1 || !s.queue.Enqueue([]export.EventRecord{{Record: built[0], Size: rec.Size}}) {
		return ""
	}
	return serverlog.OutcomeQueued
}

// readerSpec is what a server log reader is built from besides the rules.
type readerSpec struct {
	directory, files string
	pollInterval     time.Duration
	maxFiles         int
	maxLineBytes     int
	maxBytesPerPoll  int
}

func newReaderSpec(l *settings.Logs) readerSpec {
	return readerSpec{
		directory: l.Directory, files: l.Files, pollInterval: l.PollInterval,
		maxFiles: l.Limits.MaxFiles, maxLineBytes: l.Limits.MaxLineBytes, maxBytesPerPoll: l.Limits.MaxBytesPerPoll,
	}
}

// readerRun is a running server log reader.
type readerRun struct {
	*loopRun
	reader *serverlog.Reader
	spec   readerSpec
}

// loopRun is a running export loop or server log reader.
type loopRun struct {
	cancel context.CancelFunc
	done   chan struct{}
}

type engine struct {
	cfg       Config
	rnd       *rand.Rand // control goroutine only
	resource  func() *resource.Resource
	extra     func(Round) []queries.Sample
	stateFile string       // Options.StateFile
	saver     *state.Saver // nil without a state file
	gather    func(context.Context, settings.Settings) (planner.Facts, error)

	stats  *selfmetrics.Stats
	store  *snapshot.Store
	reader *sdkmetric.ManualReader
	mp     *sdkmetric.MeterProvider
	sched  *scheduler.Scheduler
	plan   *replanner
	errs   errorLog
	// eventErrs is errs for event queries, whose keys are apart from the metric queries'.
	eventErrs errorLog

	active atomic.Bool               // a valid configuration is in force
	round  atomic.Pointer[Round]     // the newest facts round; nil before the first
	files  atomic.Pointer[[]string]  // what the watch covers besides the settings
	events atomic.Pointer[eventSink] // nil without events in the settings in force
	logs   atomic.Pointer[logSink]   // nil without logs in the settings in force
	// positions returns how far the server log was sent, for the state file; nil when there is nothing to save.
	positions atomic.Pointer[func() *serverlog.Positions]
	changed   chan struct{} // the watch saw a change
	early     chan struct{} // a run lost its connection

	mu      sync.Mutex // guards runner and refused, which only the control goroutine writes
	runner  *runner
	refused bool // the session role is a superuser: runJob runs nothing

	// seriesMu makes reading the snapshot's series and setting pgotlp_series one step, so concurrent runs can't
	// leave an older count.
	seriesMu sync.Mutex

	// The fields below belong to the control goroutine.
	loop          *loopRun
	eventLoop     *loopRun             // nil without events in the settings in force
	logLoop       *loopRun             // nil without logs in the settings in force
	logReader     *readerRun           // nil without logs in the settings in force
	savedLogs     *serverlog.Positions // from the state file, until a reader takes them; nil without
	logIdle       <-chan struct{}      // the Idle of the last reader stopped without a successor; nil without one
	factsTimer    clock.Timer
	earlyTimer    clock.Timer
	lastFacts     time.Time
	rounds        uint64 // facts rounds ended
	roundFailures uint64 // facts rounds failed
	factsFailures int    // consecutive failed facts rounds the timer drove
	factsFailing  bool   // a failed facts round was logged and no round has succeeded since
	checksErr     string // the unreadable-checks error last logged; empty when the checks were readable
	idleReason    string // the ErrNoConfiguration or ErrNotReady reason last logged
}

func newEngine(ctx context.Context, o Options, gather func(context.Context, settings.Settings) (planner.Facts, error)) (*engine, error) {
	if o.Config == nil {
		return nil, errors.New("engine: Options.Config is nil")
	}
	e := &engine{
		cfg:       o.Config,
		rnd:       o.Rand,
		resource:  o.Resource,
		extra:     o.Extra,
		stateFile: o.StateFile,
		gather:    gather,
		stats:     selfmetrics.NewStats(),
		store:     snapshot.New(0),
		changed:   make(chan struct{}, 1),
		early:     make(chan struct{}, 1),
	}
	if e.rnd == nil {
		e.rnd = rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64())) //nolint:gosec // jitter, not security
	}
	if e.gather == nil {
		e.gather = e.gatherFacts
	}
	if e.resource == nil {
		e.resource = resource.Empty
	}

	e.reader = sdkmetric.NewManualReader(sdkmetric.WithProducer(producer.New(e.store, e.drops, e.extraSamples)))
	e.mp = selfmetrics.NewMeterProvider(e.reader)
	meter := e.mp.Meter(export.ScopeName, metric.WithInstrumentationVersion(version.Version))
	if err := e.instrument(meter); err != nil {
		return nil, errors.Join(err, e.mp.Shutdown(ctx))
	}

	e.sched = scheduler.New(e.newRand(), e.runJob, e.skipped, e.closeIdle)
	e.plan = newReplanner(o.Config, o.ReservedPrefixes, o.Queries, e.stats, e.store, &e.errs, &e.eventErrs, func(p planner.Plan) {
		e.sched.Update(p)
		e.save() // the plan can drop windows
	})
	return e, nil
}

// instrument registers the self-metrics and the Go runtime metrics on meter's provider.
func (e *engine) instrument(meter metric.Meter) error {
	if err := selfmetrics.Register(meter, e.stats); err != nil {
		return fmt.Errorf("register self-metrics: %w", err)
	}
	if err := runtime.Start(runtime.WithMeterProvider(e.mp)); err != nil {
		return fmt.Errorf("start runtime metrics: %w", err)
	}
	return nil
}

// newRand returns a generator seeded from e.rnd. Call it on the control goroutine.
func (e *engine) newRand() *rand.Rand {
	return rand.New(rand.NewPCG(e.rnd.Uint64(), e.rnd.Uint64())) //nolint:gosec // jitter, not security
}

// run is the control goroutine: it reacts to changes, facts rounds and failed runs until ctx ends.
func (e *engine) run(ctx context.Context) {
	logger := logctx.From(ctx)
	logger.Info("starting the metrics engine", "config", e.cfg.Name(), "version", version.Version)
	e.openState(ctx)

	schedCtx, stopSched := context.WithCancel(ctx)
	schedDone := make(chan struct{})
	go func() {
		defer close(schedDone)
		e.sched.Run(schedCtx)
	}()
	watchDone := make(chan struct{})
	go func() {
		defer close(watchDone)
		e.watch(ctx)
	}()
	defer e.shutdown(ctx, stopSched, schedDone, watchDone)

	// A reload that panics counts an error, clears the digest and runs again a reloadDelay later on the same input.
	reload := func() {
		if safe.Call(logger, "reload", func() { e.onChange(ctx) }) {
			e.stats.ConfigLoad(e.cfg.Name(), selfmetrics.OutcomeError, 0)
			e.plan.digest = ""
			e.notify()
		}
	}
	reload()
	var debounce clock.Timer // armed by the first change of a burst
	defer stopTimer(&debounce)
	for {
		select {
		case <-ctx.Done():
			return
		case <-e.changed:
			if debounce == nil {
				debounce = clock.NewTimer(reloadDelay)
			}
		case <-timerC(debounce):
			debounce = nil
			reload()
		case <-timerC(e.factsTimer):
			e.onFactsTimer(ctx)
		case <-e.early:
			safe.Call(logger, "early facts request", func() { e.onEarlyFacts(ctx) })
		case <-timerC(e.earlyTimer):
			e.factsRound(ctx, false)
		}
	}
}

// watch runs the Config's watch until ctx ends, starting it again watchRetry after it returns early.
// A failing Watch is logged once per kind of failure, and once when a Watch notifies again.
func (e *engine) watch(ctx context.Context) {
	logger := logctx.From(ctx)
	files := func() []string {
		if f := e.files.Load(); f != nil {
			return *f
		}
		return nil
	}
	var failing latch.Latch[int] // the kinds of Watch failure logged since a Watch last ran
	notify := func() {
		if failing.ClearAll() {
			logger.Info("watching the configuration again")
		}
		e.notify()
	}
	for {
		var err error
		if safe.Call(logger, "watch the configuration", func() { err = e.cfg.Watch(ctx, files, notify) }) {
			err = errWatchPanicked
		}
		if ctx.Err() != nil {
			return
		}
		if err == nil {
			err = errWatchEnded
		}
		t := clock.NewTimer(watchRetry)
		if failing.Set(watchKind(err)) {
			safe.Call(logger, "log the failed watch of the configuration", func() {
				logger.Error("watch the configuration", "error", err, "restartEvery", watchRetry)
			})
		}
		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-t.C():
		}
	}
}

// watchKind tells a panic and a Watch that ended on its own from any other error.
func watchKind(err error) int {
	switch {
	case errors.Is(err, errWatchPanicked):
		return 0
	case errors.Is(err, errWatchEnded):
		return 1
	}
	return 2
}

// shutdown stops the export loops, the scheduler, the server log reader and the pool, waits for the watch and
// shuts the meter provider down.
func (e *engine) shutdown(ctx context.Context, stopSched context.CancelFunc, schedDone, watchDone <-chan struct{}) {
	logger := logctx.From(ctx)
	ctx = context.WithoutCancel(ctx)
	stopTimer(&e.factsTimer)
	stopTimer(&e.earlyTimer)

	stopRun(&e.loop)
	stopSched()
	<-schedDone
	e.stopEvents()
	e.stopLogs()
	if e.saver != nil {
		e.saver.Close()
	}
	if r := e.setRunner(nil); r != nil {
		r.pool.Close()
	}
	<-watchDone

	sctx, cancel := context.WithTimeout(ctx, shutdownTimeout)
	defer cancel()
	if err := e.mp.Shutdown(sctx); err != nil {
		logger.Error("shut down the meter provider", "error", err)
	}
	logger.Info("metrics engine stopped")
}

// onChange reloads the configuration and logs why it was not applied.
func (e *engine) onChange(ctx context.Context) {
	err := e.reload(ctx)
	logger := logctx.From(ctx)
	switch {
	case err == nil:
		if e.plan.current != nil {
			e.idleReason = ""
		}
	case errors.Is(err, ErrNoConfiguration):
		if reason := err.Error(); reason != e.idleReason {
			e.idleReason = reason
			logger.Info("no configuration, waiting for one", "config", e.cfg.Name(), "reason", reason)
		}
	case errors.Is(err, ErrNotReady):
		if reason := err.Error(); reason != e.idleReason {
			e.idleReason = reason
			logger.Info("configuration not ready, waiting", "config", e.cfg.Name(), "reason", reason)
		}
	case e.plan.current == nil:
		e.idleReason = ""
		logger.Error("invalid configuration, waiting for a valid one", "error", err, "config", e.cfg.Name())
	default:
		e.idleReason = ""
		logger.Error("invalid configuration, keeping the one in force", "error", err, "config", e.cfg.Name(), "generation", e.plan.generation)
	}
}

// newExporter builds the exporter apply hands to the export loop.
var newExporter = export.NewExporter

// newEventsExporter, newEventPipeline and newEventLoop build what the events export runs on.
var (
	newEventsExporter = export.NewEventsExporter
	newEventPipeline  = export.NewEventPipeline
	newEventLoop      = export.NewEventLoop
)

// newLogsExporter, newLogPipeline, newLogLoop and newLogReader build what the server log export runs on.
var (
	newLogsExporter = export.NewLogsExporter
	newLogPipeline  = export.NewEventPipeline
	newLogLoop      = export.NewLogLoop
	newLogReader    = serverlog.NewReader
)

// apply sets up next in place of prev, which is nil the first time: it builds the exporter, and the events
// and logs exporters when s has events or logs, when their settings, their files or the resource changed,
// swaps the pool when the connection settings, the limits or the planning cycle changed, hands each exporter
// to a new export loop and runs the server log reader. On error nothing has changed.
func (e *engine) apply(ctx context.Context, prev, next *configuration) error {
	s := next.settings
	rebuild := prev == nil || prev.exporterDigest != next.exporterDigest || !prev.resource.Equal(next.resource)
	var exp *export.Exporter
	if rebuild || prev.settings.Exporter != s.Exporter {
		var err error
		if exp, err = newExporter(ctx, s.Exporter, e.plan.readFile); err != nil {
			return fmt.Errorf("create the exporter: %w", err)
		}
		// exp is still set when apply fails or panics before the export loop takes it.
		defer func() {
			if exp != nil {
				shutdownExporter(ctx, exp)
			}
		}()
	}
	var logExp *export.LogExporter
	if s.Events != nil && (e.events.Load() == nil || rebuild || eventExport(prev.settings) != eventExport(s)) {
		var err error
		if logExp, err = newEventsExporter(ctx, s, e.plan.readFile); err != nil {
			return fmt.Errorf("create the events exporter: %w", err)
		}
		// logExp is still set when apply fails or panics before the events export loop takes it.
		defer func() {
			if logExp != nil {
				shutdownLogExporter(ctx, logExp, "shut down events exporter")
			}
		}()
	}

	var logsExp *export.LogExporter
	var rules *serverlog.Rules
	if s.Logs != nil {
		var err error
		if rules, err = serverlog.NewRules(*s.Logs); err != nil {
			return fmt.Errorf("compile the logs rules: %w", err)
		}
		if e.logs.Load() == nil || rebuild || logsExport(prev.settings) != logsExport(s) {
			if logsExp, err = newLogsExporter(ctx, s, e.plan.readFile); err != nil {
				return fmt.Errorf("create the logs exporter: %w", err)
			}
			// logsExp is still set only when a panic stops apply before the logs export loop takes it.
			defer func() {
				if logsExp != nil {
					shutdownLogExporter(ctx, logsExp, "shut down logs exporter")
				}
			}()
		}
	}

	// Nothing below fails.
	e.active.Store(true)
	res := next.resource
	e.setEvents(ctx, s, res, logExp)
	logExp = nil
	e.setLogs(ctx, s, res, logsExp, rules)
	logsExp = nil
	e.store.SetMaxSeriesTotal(s.Limits.MaxSeriesTotal)
	newPool := e.runner == nil || e.runner.spec != newPoolSpec(s) || e.runner.limits != s.Limits
	if newPool {
		e.swapPool(ctx, s)
	}
	if exp != nil {
		e.startLoop(ctx, res, exp, s.Exporter)
		exp = nil
	}
	if newPool {
		e.factsFailures = 0
		e.setFactsTimer(0)
	}
	return nil
}

// eventExportSpec is what the events or logs exporter and its loop are built from besides the resource and the files.
type eventExportSpec struct {
	settings.Exporter
	maxRecords int
}

// eventExport returns the eventExportSpec of s; the zero value without events.
func eventExport(s settings.Settings) eventExportSpec {
	if s.Events == nil {
		return eventExportSpec{}
	}
	return eventExportSpec{Exporter: s.EventsExporter(), maxRecords: s.Events.MaxRecordsPerRequest}
}

// logsExport returns the eventExportSpec of the logs export of s; the zero value without logs.
func logsExport(s settings.Settings) eventExportSpec {
	if s.Logs == nil {
		return eventExportSpec{}
	}
	return eventExportSpec{Exporter: s.LogsExporter(), maxRecords: s.Logs.MaxRecordsPerRequest}
}

// setLogs runs the server log of s with rules, and stops it when s has no logs. A new logs exporter exp, nil
// when it is unchanged, takes a pipeline for res and a new export loop; the queue and its records stay. A
// change to the reader's settings starts a new reader with the positions of the old one.
func (e *engine) setLogs(ctx context.Context, s settings.Settings, res *resource.Resource, exp *export.LogExporter, rules *serverlog.Rules) {
	l := s.Logs
	if l == nil {
		e.stopLogs()
		e.forgetPositions()
		return
	}
	next := &logSink{maxBytes: l.Limits.MaxQueuedBytes}
	if prev := e.logs.Load(); prev != nil {
		next.pipeline, next.queue = prev.pipeline, prev.queue
		next.queue.SetMaxBytes(l.Limits.MaxQueuedBytes)
	} else {
		next.queue = export.NewLogQueue(l.Limits.MaxQueuedBytes, e.stats)
	}
	if exp != nil {
		next.pipeline = newLogPipeline(res)
		stopRun(&e.logLoop)
		loop := newLogLoop(next.queue, exp, e.newRand(), e.stats, l.ExportInterval, l.MaxRecordsPerRequest)
		loop.AfterTick(e.save)
		e.logLoop = goRun(ctx, "run the logs export loop", loop.Run)
	}
	e.logs.Store(next)

	spec := newReaderSpec(l)
	if old := e.logReader; old != nil && old.spec == spec {
		old.reader.SetRules(rules)
		return
	}
	sink := func(rec serverlog.Record) serverlog.Outcome {
		if cur := e.logs.Load(); cur != nil {
			return cur.enqueue(ctx, rec)
		}
		return ""
	}
	r := newLogReader(*l, rules, sink, e.stats)
	if e.saver != nil {
		r.SetUnsent(next.queue.Len)
		if e.savedLogs != nil {
			r.Resume(*e.savedLogs)
			e.savedLogs = nil
		}
	}
	if old := e.logReader; old != nil {
		stopRun(&old.loopRun)
		r.TakeOver(old.reader)
	} else if e.logIdle != nil {
		r.After(e.logIdle)
	}
	e.logIdle = nil
	if e.saver != nil {
		e.setPositions(r.Positions)
	}
	e.logReader = &readerRun{reader: r, spec: spec, loopRun: goRun(ctx, "run the server log reader", func(ctx context.Context) error {
		r.Run(ctx)
		return nil
	})}
}

// stopEvents stops the events export after its last export, closes its queue and drops its series.
func (e *engine) stopEvents() {
	if prev := e.events.Swap(nil); prev != nil {
		prev.queue.Close()
	}
	stopRun(&e.eventLoop)
	e.stats.DropEventExport()
}

// stopLogs stops the server log reader, then the logs export loop after one last export.
func (e *engine) stopLogs() {
	if e.logReader != nil {
		stopRun(&e.logReader.loopRun)
		e.logIdle = e.logReader.reader.Idle()
		e.logReader = nil
	}
	if prev := e.logs.Swap(nil); prev != nil {
		prev.queue.Close()
	}
	stopRun(&e.logLoop)
	e.stats.DropLogExport()
}

// setEvents points the event runs at the events export of s, and stops it and drops its series when s
// has no events. A new events exporter logExp, nil when it is unchanged, takes a pipeline for res and a
// new export loop; the queue and its records stay across reloads.
func (e *engine) setEvents(ctx context.Context, s settings.Settings, res *resource.Resource, logExp *export.LogExporter) {
	ev := s.Events
	if ev == nil {
		e.stopEvents()
		e.plan.windows.SetUnsent(nil)
		return
	}
	next := &eventSink{limits: ev.Limits}
	if prev := e.events.Load(); prev != nil {
		next.pipeline, next.queue = prev.pipeline, prev.queue
		next.queue.SetMaxBytes(ev.Limits.MaxQueuedBytes)
	} else {
		next.queue = export.NewEventQueue(ev.Limits.MaxQueuedBytes, e.stats)
		if e.saver != nil {
			e.plan.windows.SetUnsent(next.queue.Len)
		}
	}
	if logExp != nil {
		next.pipeline = newEventPipeline(res)
		stopRun(&e.eventLoop)
		l := newEventLoop(next.queue, logExp, e.newRand(), e.stats, ev.ExportInterval, ev.MaxRecordsPerRequest)
		l.AfterTick(e.save)
		e.eventLoop = goRun(ctx, "run the events export loop", l.Run)
	}
	e.events.Store(next)
}

// shutdownLogExporter shuts exp down within shutdownTimeout and logs a failure with msg.
func shutdownLogExporter(ctx context.Context, exp *export.LogExporter, msg string) {
	sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownTimeout)
	defer cancel()
	if err := exp.Shutdown(sctx); err != nil {
		logctx.From(ctx).Error(msg, "error", err, "otel.component.type", exp.ComponentType())
	}
}

// shutdownExporter shuts exp down within shutdownTimeout and logs a failure.
func shutdownExporter(ctx context.Context, exp *export.Exporter) {
	sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownTimeout)
	defer cancel()
	if err := exp.Shutdown(sctx); err != nil {
		logctx.From(ctx).Error("shut down exporter", "error", err, "otel.component.type", exp.ComponentType())
	}
}

// swapPool makes a pool and an executor for s the runner and closes the old pool: it hands out no more
// connections, and the ones in use close when their runs release them.
func (e *engine) swapPool(ctx context.Context, s settings.Settings) {
	pool := pg.NewPool(pg.FromSettings(s, e.cfg.ReadFile), s.Postgres.MaxConnections, logctx.From(ctx), s.PlanInterval) //nolint:contextcheck // the pool's watch ends with Close
	next := &runner{
		spec:   newPoolSpec(s),
		limits: s.Limits,
		pool:   pool,
		exec:   executor.New(pool, s.Limits),
	}
	if old := e.setRunner(next); old != nil {
		old.pool.Close()
	}
}

// setRunner makes r the runner and returns the one it replaces.
func (e *engine) setRunner(r *runner) *runner {
	e.mu.Lock()
	defer e.mu.Unlock()
	old := e.runner
	e.runner = r
	return old
}

// currentRunner returns the runner, nil without a configuration or while the session role is a superuser.
func (e *engine) currentRunner() *runner {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.refused {
		return nil
	}
	return e.runner
}

// setRefused sets whether the session role is a superuser and returns the previous value.
func (e *engine) setRefused(v bool) (was bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	was, e.refused = e.refused, v
	return was
}

// teardown stops the export loop, the facts rounds and the pool.
func (e *engine) teardown() {
	stopTimer(&e.factsTimer)
	stopTimer(&e.earlyTimer)
	stopRun(&e.loop)
	e.active.Store(false)
	e.stopEvents()
	e.plan.windows.SetUnsent(nil)
	hadLogs := e.logReader != nil
	e.stopLogs()
	if hadLogs { // at a start without a configuration yet, the saved positions wait for one
		e.forgetPositions()
	}
	e.round.Store(&Round{Rounds: e.rounds, Failures: e.roundFailures})
	e.factsFailures = 0
	e.factsFailing = false
	e.checksErr = ""
	e.setRefused(false)
	if r := e.setRunner(nil); r != nil {
		r.pool.Close()
	}
}

// startLoop replaces the export loop with one that exports through exp; the old loop shuts its exporter down.
func (e *engine) startLoop(ctx context.Context, res *resource.Resource, exp *export.Exporter, s settings.Exporter) {
	stopRun(&e.loop)
	l := export.NewLoop(e.reader, res, e.newRand(), e.stats, exp, s.Interval, s.MaxPointsPerRequest)
	e.loop = goRun(ctx, "run the export loop", l.Run)
}

// goRun runs run in a goroutine until the loopRun it returns is stopped, and logs its error or panic as what.
func goRun(ctx context.Context, what string, run func(context.Context) error) *loopRun {
	lctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		logger := logctx.From(ctx)
		safe.Call(logger, what, func() {
			if err := run(lctx); err != nil {
				logger.Error(what, "error", err)
			}
		})
	}()
	return &loopRun{cancel: cancel, done: done}
}

// stopRun stops *l, waits until it has returned and sets *l to nil; a nil *l is left as it is.
func stopRun(l **loopRun) {
	if *l == nil {
		return
	}
	(*l).cancel()
	<-(*l).done
	*l = nil
}

// runJob is the scheduler's RunFunc. With one connection every run counts as short, so the slow lane stays empty.
func (e *engine) runJob(ctx context.Context, job planner.Job, slow bool) (held time.Duration, connected bool) {
	r := e.currentRunner()
	if r == nil {
		return 0, false
	}
	exec := r.exec.InLane(slow, func(d time.Duration) { held, connected = d, true })
	if job.Event == nil {
		e.record(ctx, exec.Run(ctx, job), executor.RunTimeout(r.limits))
	} else if sink := e.events.Load(); sink != nil {
		e.recordEvent(ctx, exec.RunEvent(ctx, job, e.plan.windows, sink.limits), sink)
	}
	// A reload during the run may have changed the number of connections.
	if r := e.currentRunner(); r != nil && r.spec.postgres.MaxConnections == 1 {
		held = 0
	}
	return held, connected
}

// closeIdle is the scheduler's IdleFunc: it closes the connection the last run of the lane left. A pool swapped since
// then has closed its own.
func (e *engine) closeIdle(ctx context.Context, database string, slow bool) {
	if r := e.currentRunner(); r != nil {
		r.pool.CloseIdle(ctx, pg.Lane{Database: database, Slow: slow})
	}
}

// staleIntervals is how many intervals of its query, besides one run deadline and the delay of a first run, a result is
// exported.
const staleIntervals = 3

// record stores the result of a run that is still planned and counts it. deadline is the longest a run may take.
func (e *engine) record(ctx context.Context, res executor.Result, deadline time.Duration) {
	if ctx.Err() != nil {
		return
	}
	job := res.Job
	logger := logctx.From(ctx)
	e.plan.whilePlanned(job, func(sensitive bool) {
		key := snapshot.Key{Query: job.Query, Database: job.Database}
		for reason, n := range res.Dropped {
			if n > 0 {
				e.stats.SeriesDropped(job.Query, job.Database, string(reason), n)
			}
		}

		outcome := res.Outcome
		switch outcome {
		case selfmetrics.OutcomeOK:
			expires := res.Started.Add(res.Duration + deadline + scheduler.MaxInitialDelay)
			for range staleIntervals { // one at a time: the product can overflow a Duration
				expires = expires.Add(job.Interval)
			}
			err := e.store.Put(key, job.Fingerprint, res.Samples, res.Started, expires)
			switch {
			case err == nil:
				e.errs.Succeeded(logger, job.Query, job.Database)
			case errors.Is(err, snapshot.ErrTotalCap):
				outcome = selfmetrics.OutcomeCapped
				e.store.Fail(key)
				e.stats.QueryCapped(job.Query, job.Database, len(res.Samples))
			default:
				outcome = selfmetrics.OutcomeError
				e.store.Fail(key)
				e.errs.Failed(logger, job.Query, job.Database, outcome, fmt.Errorf("store the result: %w", err), sensitive)
			}
		case selfmetrics.OutcomeCapped:
			e.store.Fail(key)
			e.stats.QueryCapped(job.Query, job.Database, res.WouldBe)
		case selfmetrics.OutcomeSkipped:
			// A run caught in a pool swap keeps the entry of the run before it; one without a slot in time
			// stops the export like a timeout and is logged; one that found a superuser role stops it too.
			switch {
			case errors.Is(res.Err, planner.ErrSuperuser):
				// The facts round it asks for does the refusal and its log line.
				e.store.Fail(key)
				e.requestFacts()
			case errors.Is(res.Err, pg.ErrNoSlot):
				e.store.Fail(key)
				e.errs.Failed(logger, job.Query, job.Database, outcome, res.Err, sensitive)
			}
		case selfmetrics.OutcomeError, selfmetrics.OutcomeTimeout, selfmetrics.OutcomeDenied:
			e.store.Fail(key)
			if res.Err != nil {
				e.errs.Failed(logger, job.Query, job.Database, outcome, res.Err, sensitive)
			}
		}
		if res.ConnectionLost {
			e.requestFacts()
		}
		e.stats.QueryRun(job.Query, job.Database, outcome, res.Duration, res.Started)
		e.countSeries()
	})
}

// countSeries sets pgotlp_series to the series the snapshot exports now.
func (e *engine) countSeries() {
	e.seriesMu.Lock()
	defer e.seriesMu.Unlock()
	e.stats.Series(e.store.Series())
}

// recordEvent counts the result of an event run that is still planned on the window it began on, and hands the records
// of an ok or capped run to sink's queue. A run that leaves rows for the next one counts as capped.
func (e *engine) recordEvent(ctx context.Context, res executor.Result, sink *eventSink) {
	if ctx.Err() != nil {
		return
	}
	job := res.Job
	logger := logctx.From(ctx)
	e.plan.whileEventPlanned(job, func(sensitive bool) {
		outcome := res.Outcome
		switch outcome {
		case selfmetrics.OutcomeOK, selfmetrics.OutcomeCapped:
			// A false predicate reads no window; a window replaced in flight belongs to a job counted anew.
			if res.Event != nil {
				left, ok := e.plan.windows.Finish(res.Event, runQueue{ctx: ctx, sink: sink}, sink.limits.MaxOverlapHashes, e.stats)
				if !ok {
					return
				}
				if left {
					outcome = selfmetrics.OutcomeCapped
				}
			}
			e.eventErrs.Succeeded(logger, job.Query, job.Database)
		case selfmetrics.OutcomeSkipped:
			switch {
			case errors.Is(res.Err, planner.ErrSuperuser):
				e.requestFacts()
			case errors.Is(res.Err, pg.ErrNoSlot):
				e.eventErrs.Failed(logger, job.Query, job.Database, outcome, res.Err, sensitive)
			}
		case selfmetrics.OutcomeError, selfmetrics.OutcomeTimeout, selfmetrics.OutcomeDenied:
			if outcome == selfmetrics.OutcomeTimeout {
				e.plan.windows.Shorten(events.Key{Query: job.Query, Database: job.Database}, job.Event)
			}
			if res.Err != nil {
				e.eventErrs.Failed(logger, job.Query, job.Database, outcome, res.Err, sensitive)
			}
		}
		if res.ConnectionLost {
			e.requestFacts()
		}
		e.stats.EventRun(job.Query, job.Database, outcome, res.Started)
	})
}

// skipped is the scheduler's SkipFunc. It only counts: the slow run it follows has just stored its result.
func (e *engine) skipped(job planner.Job, missed int) {
	if job.Event != nil {
		e.plan.whileEventPlanned(job, func(bool) {
			now := clock.Now()
			for range missed {
				e.stats.EventRun(job.Query, job.Database, selfmetrics.OutcomeSkipped, now)
			}
		})
		return
	}
	e.plan.whilePlanned(job, func(bool) {
		now := clock.Now()
		for range missed {
			e.stats.QueryRun(job.Query, job.Database, selfmetrics.OutcomeSkipped, 0, now)
		}
	})
}

// drops counts the series the producer dropped, by query, database and reason.
func (e *engine) drops(dropped map[snapshot.Key]map[queries.DropReason]int) {
	for k, reasons := range dropped {
		for reason, n := range reasons {
			e.stats.SeriesDropped(k.Query, k.Database, string(reason), n)
		}
	}
}

// requestFacts asks the control goroutine for an early facts round.
func (e *engine) requestFacts() {
	select {
	case e.early <- struct{}{}:
	default:
	}
}

// onEarlyFacts runs a facts round now, or once earlyFactsGap has passed since the last one.
func (e *engine) onEarlyFacts(ctx context.Context) {
	if e.earlyTimer != nil {
		return
	}
	if wait := e.factsGapLeft(); wait > 0 {
		e.earlyTimer = clock.NewTimer(wait)
		return
	}
	e.factsRound(ctx, false)
}

// onFactsTimer runs the timed facts round, or arms the timer again for what is left of earlyFactsGap.
func (e *engine) onFactsTimer(ctx context.Context) {
	if wait := e.factsGapLeft(); wait > 0 {
		e.setFactsTimer(wait)
		return
	}
	e.factsRound(ctx, true)
}

// factsGapLeft is how long until earlyFactsGap has passed since the last facts round ended.
func (e *engine) factsGapLeft() time.Duration {
	return e.lastFacts.Add(earlyFactsGap).Sub(clock.Now())
}

// factsRound runs one facts round and sets lastFacts at its end. A round that panics counts as a failed
// one and, when the timer drove it, the timer is armed again with the backoff. A round that fails while
// ctx is done leaves the round Extra sees, the timers and the failure count as they were.
func (e *engine) factsRound(ctx context.Context, timed bool) {
	start := clock.Now()
	defer func() { e.lastFacts = clock.Now() }()
	before, rounds := e.factsFailures, e.rounds
	if !safe.Call(logctx.From(ctx), "facts round", func() { e.gatherRound(ctx, timed) }) {
		return
	}
	// The round may have reset the count, or recorded itself, before it panicked.
	e.factsFailures = before
	if ctx.Err() != nil {
		return
	}
	if e.rounds == rounds {
		e.recordRound(RoundFailed, errRoundPanicked, clock.Since(start), planner.Facts{})
	}
	if cur := e.plan.current; timed && cur != nil {
		e.factsFailures++
		e.setFactsTimer(factsWait(e.factsFailures, cur.settings.PlanInterval))
	}
}

// gatherRound gathers the facts (a panic in gather fails the round), records the round for Extra,
// replans when the facts changed and schedules the next round: a
// planning cycle after a success, sooner with backoff after a failure of a round the timer drove (timed). A
// failed early round leaves the timer as it is.
func (e *engine) gatherRound(ctx context.Context, timed bool) {
	stopTimer(&e.earlyTimer)
	cur := e.plan.current
	if cur == nil || e.runner == nil {
		return
	}
	s := cur.settings
	logger := logctx.From(ctx)

	var facts planner.Facts
	var err error
	start := clock.Now()
	if safe.Call(logger, "gather facts", func() { facts, err = e.gather(ctx, s) }) {
		err = errGatherPanicked
	}
	took := clock.Since(start)
	if err != nil && ctx.Err() != nil {
		return
	}
	if err != nil {
		e.recordRound(RoundFailed, err, took, planner.Facts{})
		if errors.Is(err, planner.ErrSuperuser) {
			e.refuse(ctx, cur, facts.Checks)
			return
		}
		if timed {
			e.factsFailures++
			e.setFactsTimer(factsWait(e.factsFailures, s.PlanInterval))
		}
		if !e.factsFailing {
			e.factsFailing = true
			logger.Error("gather facts", "error", err, "database", s.Postgres.Database)
		}
		return
	}
	if e.setRefused(false) {
		logger.Info("query recovered", "query", factsQuery, "database", s.Postgres.Database)
	}
	e.factsFailures = 0
	e.setFactsTimer(s.PlanInterval)
	if e.factsFailing {
		e.factsFailing = false
		logger.Info("gathered facts again", "database", s.Postgres.Database)
	}
	e.stats.SetChecks(facts.Checks)
	e.logChecks(logger, facts.ChecksErr)
	e.plan.setFacts(ctx, facts)
	// Last, so a round that panics before here counts as failed.
	e.recordRound(RoundOK, nil, took, facts)
}

// recordRound makes a round with outcome o, err, duration d and facts f the one Extra sees.
func (e *engine) recordRound(o RoundOutcome, err error, d time.Duration, f planner.Facts) {
	e.rounds++
	if o == RoundFailed {
		e.roundFailures++
	}
	// Extra gets its own copy of what the planner keeps.
	f.Databases, f.SkippedDatabases, f.Checks = slices.Clone(f.Databases), slices.Clone(f.SkippedDatabases), maps.Clone(f.Checks)
	e.round.Store(&Round{Outcome: o, Err: err, Duration: d, Facts: f, Rounds: e.rounds, Failures: e.roundFailures})
	e.countSeries() // a result expires without a run
}

// refuse handles a facts round that found a superuser session role: the checks (the superuser one) are
// exported, then, when the refusal starts, the runner stops running jobs, the plan is empty, the pool is new
// (the old one refuses new connections at once) and an early facts request from a run that
// found the role is dropped, since this round answers it. No facts are kept. The next round comes after a
// planning cycle, with no backoff.
func (e *engine) refuse(ctx context.Context, cur *configuration, checks map[string]bool) {
	s := cur.settings
	logger := logctx.From(ctx)
	e.stats.SetChecks(checks)
	if !e.setRefused(true) {
		e.plan.refuse(ctx)
		e.swapPool(ctx, s)
		select {
		case <-e.early:
		default:
		}
		err := fmt.Errorf("%w: %s; no query runs until the role is not a superuser", planner.ErrSuperuser, s.Postgres.User)
		logger.Error("query failed", "error", err, "query", factsQuery, "database", s.Postgres.Database,
			"outcome", string(selfmetrics.OutcomeDenied))
	}
	e.factsFailures = 0
	e.setFactsTimer(s.PlanInterval)
}

// logChecks logs unreadable live checks when their error appears or changes, and once when they are readable again.
func (e *engine) logChecks(logger *slog.Logger, err error) {
	switch {
	case err != nil:
		if text := err.Error(); text != e.checksErr {
			e.checksErr = text
			logger.Info("some live checks could not be read", "error", text)
		}
	case e.checksErr != "":
		e.checksErr = ""
		logger.Info("live checks readable again")
	}
}

// extraSamples is the producer's extra: Options.Extra with the newest round, none before a valid
// configuration.
func (e *engine) extraSamples() []queries.Sample {
	if e.extra == nil || !e.active.Load() {
		return nil
	}
	var r Round
	if p := e.round.Load(); p != nil {
		r = *p
	}
	return e.extra(r)
}

// gatherFacts reads the facts from PostgreSQL through the runner's pool. Call it on the control goroutine.
func (e *engine) gatherFacts(ctx context.Context, s settings.Settings) (planner.Facts, error) {
	ctx, cancel := context.WithTimeout(ctx, executor.FactsTimeout(s.Limits))
	defer cancel()
	// factsWait and earlyFactsGap already space the rounds, so they skip the pool's backoff.
	conn, release, err := e.runner.pool.AcquireNow(ctx, s.Postgres.Database)
	if err != nil {
		return facts.Unconnected(err), fmt.Errorf("acquire a connection: %w", err)
	}
	defer release() // also when readFacts panics: the caller recovers it
	f, err := readFacts(ctx, conn)
	if err != nil {
		return f, fmt.Errorf("gather facts: %w", err)
	}
	return f, nil
}

// factsWait is the wait before the next facts round after failures consecutive failed ones:
// planInterval after a success, else 1s, 2s, 4s ... capped at planInterval.
func factsWait(failures int, planInterval time.Duration) time.Duration {
	if failures == 0 {
		return planInterval
	}
	return pg.BackoffDelay(failures-1, planInterval)
}

func (e *engine) setFactsTimer(d time.Duration) {
	stopTimer(&e.factsTimer)
	e.factsTimer = clock.NewTimer(d)
}

func stopTimer(t *clock.Timer) {
	if *t != nil {
		(*t).Stop()
		*t = nil
	}
}

func timerC(t clock.Timer) <-chan time.Time {
	if t == nil {
		return nil
	}
	return t.C()
}

// notify tells the control goroutine that the watch saw a change; it reloads reloadDelay after the first of a burst.
func (e *engine) notify() {
	select {
	case e.changed <- struct{}{}:
	default:
	}
}
