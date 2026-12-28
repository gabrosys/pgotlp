package engine

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"log/slog"
	"reflect"
	"slices"
	"sync"

	"go.opentelemetry.io/otel/sdk/resource"

	"github.com/gabrosys/pgotlp/events"
	"github.com/gabrosys/pgotlp/internal/logctx"
	"github.com/gabrosys/pgotlp/internal/producer"
	"github.com/gabrosys/pgotlp/internal/snapshot"
	"github.com/gabrosys/pgotlp/planner"
	"github.com/gabrosys/pgotlp/queries"
	"github.com/gabrosys/pgotlp/selfmetrics"
	"github.com/gabrosys/pgotlp/settings"
	"github.com/gabrosys/pgotlp/sources"
)

// configuration is a loaded configuration with the definitions of its queries.
type configuration struct {
	settings       settings.Settings
	result         sources.Result
	events         sources.EventResult
	defs           []queries.Definition // in the order of result.Entries
	eventDefs      []events.Definition  // in the order of events.Entries
	exporterDigest string               // of the files the exporter reads
	resource       *resource.Resource   // of every export
}

// replanner holds the configuration in force and rebuilds the plan when it or the facts change.
// whilePlanned and whileEventPlanned may be called from any goroutine; every other method runs on the engine's control goroutine.
type replanner struct {
	cfg      Config
	reserved []string            // metric name prefixes that disable a query
	builtin  queries.UserQueries // loaded before the sources
	stats    *selfmetrics.Stats
	store    *snapshot.Store
	errs     *errorLog
	// eventErrs is errs for the event queries.
	eventErrs *errorLog
	update    func(planner.Plan)

	loader     *sources.Loader
	events     *sources.EventLoader
	current    *configuration // nil until the first valid configuration
	facts      *planner.Facts // nil until the first facts round
	skipped    []string       // the databases skipped for their names in the last facts round
	generation uint64
	digest     string // of the settings bytes, the sources and the exporter files the last reload read

	// mu guards planned, sensitive, eventPlanned and eventSensitive, and orders the window plans; whilePlanned
	// and whileEventPlanned hold it while a result is written.
	mu             sync.RWMutex
	planned        map[snapshot.Key]string // the fingerprint of each planned job
	sensitive      map[string]bool         // the keys of the queries in force whose source cfg marks sensitive
	eventPlanned   map[events.Key]string   // the fingerprint of each planned event job
	eventSensitive map[string]bool         // sensitive, for the event queries

	windows *events.Windows // the window state of each planned event job

	read sources.ReadFile // reads each file once during a reload, and with cfg outside one
}

func newReplanner(
	cfg Config, reserved []string, builtin queries.UserQueries, stats *selfmetrics.Stats, store *snapshot.Store, errs, eventErrs *errorLog,
	update func(planner.Plan),
) *replanner {
	return &replanner{
		cfg: cfg, reserved: reserved, builtin: builtin, stats: stats, store: store, errs: errs, eventErrs: eventErrs, update: update,
		read: cfg.ReadFile, windows: &events.Windows{},
	}
}

// readFile reads name with read; the loaders and the exporters read through it.
func (r *replanner) readFile(name string) ([]byte, error) { return r.read(name) }

// readOnce returns read with the first result for each file kept.
func readOnce(read sources.ReadFile) sources.ReadFile {
	type result struct {
		data []byte
		err  error
	}
	seen := make(map[string]result)
	return func(name string) ([]byte, error) {
		if res, ok := seen[name]; ok {
			return res.data, res.err
		}
		data, err := read(name)
		seen[name] = result{data, err}
		return data, err
	}
}

// reload reads the settings, digests them with the sources and the exporter files, and reads the resource.
// When the digest or the resource changed it loads the sources, defines the queries, applies, commits and
// replans; a change of the exporter files or the resource alone rebuilds the exporters with no new generation.
// On error nothing in force changes, except that ErrNoConfiguration stops everything; a not-ready input
// (ErrNotReady) also leaves the digest and the load counts alone.
func (e *engine) reload(ctx context.Context) error {
	r := e.plan
	// Each file is read once, so the load uses the bytes in the digest and a later change triggers another reload.
	r.read = readOnce(e.cfg.ReadFile)
	defer func() { r.read = e.cfg.ReadFile }()
	read := r.read

	h := sha256.New()
	s, data, err := e.cfg.Settings()
	addSettings(h, data, err)
	if errors.Is(err, ErrNoConfiguration) {
		r.digest = hex.EncodeToString(h.Sum(nil))
		e.files.Store(nil)
		// A reload that panicked after apply leaves the engine active with no configuration in force.
		if r.current != nil || e.active.Load() {
			e.teardown()
			r.idle(ctx)
		}
		return fmt.Errorf("load settings: %w", err)
	}
	if errors.Is(err, ErrNotReady) {
		return fmt.Errorf("load settings: %w", err)
	}
	if err != nil {
		d := hex.EncodeToString(h.Sum(nil))
		if d == r.digest {
			return nil
		}
		r.digest = d
		r.stats.ConfigLoad(r.cfg.Name(), selfmetrics.OutcomeError, 0)
		return fmt.Errorf("load settings: %w", err)
	}

	cur := r.current
	files := watchedFiles(s)
	if cur != nil {
		// Until s is in force, a change to the files of either can fix or replace it.
		files = uniqueFiles(append(files, watchedFiles(cur.settings)...))
	}
	e.files.Store(&files)
	addFiles(h, read, s.Sources)
	addFiles(h, read, eventSources(s))
	exporterDigest := digestOf(read, exporterFiles(s))
	h.Write([]byte(exporterDigest))
	d := hex.EncodeToString(h.Sum(nil))
	res := e.resource()
	if res == nil {
		res = resource.Empty()
	}
	if d == r.digest && (cur == nil || res.Equal(cur.resource)) {
		return nil
	}
	// A failed apply keeps this digest: safe only while every apply failure depends on digested inputs. A panic clears it.
	r.digest = d
	err = e.load(ctx, s, cur, exporterDigest, res)
	// Counted after the load, so a reload that panics counts only the error the control loop records.
	r.stats.ConfigLoad(r.cfg.Name(), selfmetrics.OutcomeOK, 0)
	return err
}

// load loads the sources of s, defines the queries, applies, commits and replans in place of cur.
func (e *engine) load(ctx context.Context, s settings.Settings, cur *configuration, exporterDigest string, res *resource.Resource) error {
	r := e.plan
	logger := logctx.From(ctx)
	if r.loader == nil {
		r.loader = sources.NewLoader(r.readFile, s.Sources, r.cfg.Sensitive, r.builtin)
	} else {
		r.loader.SetFiles(s.Sources)
	}
	if r.events == nil {
		r.events = sources.NewEventLoader(r.readFile, eventSources(s), r.cfg.Sensitive)
	} else {
		r.events.SetFiles(eventSources(s))
	}
	result, events := r.loader.Load(), r.events.Load()
	r.recordLoad(logger, slices.Concat(result.Status, events.Status))

	same := cur != nil && result.Hash == cur.result.Hash && events.Hash == cur.events.Hash && reflect.DeepEqual(s, cur.settings)
	if same && exporterDigest == cur.exporterDigest && res.Equal(cur.resource) {
		return nil
	}
	var next *configuration
	if same {
		c := *cur
		next = &c
	} else {
		next = r.define(s, result, events)
	}
	next.exporterDigest, next.resource = exporterDigest, res
	if err := e.apply(ctx, cur, next); err != nil {
		if same {
			logger.Error("rebuild the exporters", "error", err)
			return nil
		}
		return fmt.Errorf("apply configuration: %w", err)
	}
	if same {
		r.current = next
		logger.Info("rebuilt the exporters")
		return nil
	}
	r.commit(logger, next)
	inForce := watchedFiles(next.settings)
	e.files.Store(&inForce)
	r.replan(ctx)
	return nil
}

// recordLoad counts and logs the outcome of each source and drops the series of the sources gone.
func (r *replanner) recordLoad(logger *slog.Logger, statuses []sources.Status) {
	keep := map[string]bool{r.cfg.Name(): true}
	for _, st := range statuses {
		keep[st.Source] = true
		r.stats.ConfigLoad(st.Source, loadOutcome(st.Outcome), len(st.Duplicates))
		switch st.Outcome {
		case sources.OutcomeMissing:
			logger.Warn("query source missing", "source", st.Source, "error", fmt.Sprint(st.Err))
		case sources.OutcomeInvalid:
			logger.Warn("query source invalid", "source", st.Source, "usingPrevious", st.UsingPrevious,
				"error", fmt.Sprint(st.Err))
		case sources.OutcomeDenied:
			logger.Warn("query source denied", "source", st.Source, "usingPrevious", st.UsingPrevious,
				"error", fmt.Sprint(st.Err))
		}
		if len(st.Duplicates) > 0 {
			logger.Warn("query source overrides earlier queries", "source", st.Source, "queries", st.Duplicates)
		}
	}
	r.stats.RetainSources(keep)
}

// loadOutcome maps the outcome of a source to the self-metric outcome: ok, denied, or error.
func loadOutcome(o string) selfmetrics.Outcome {
	switch o {
	case sources.OutcomeOK:
		return selfmetrics.OutcomeOK
	case sources.OutcomeDenied:
		return selfmetrics.OutcomeDenied
	default:
		return selfmetrics.OutcomeError
	}
}

// Definitions defines the queries of res; a source cfg marks sensitive gets a definition that quotes no value.
// A query with a metric name that starts with one of reserved is disabled.
func Definitions(cfg Config, s settings.Settings, res sources.Result, reserved []string) []queries.Definition {
	defs := make([]queries.Definition, 0, len(res.Entries))
	for _, e := range res.Entries {
		opts := queries.Options{
			MaxLabelsPerSeries: s.Limits.MaxLabelsPerSeries, Sensitive: cfg.Sensitive(e.Source), MetricPrefix: s.MetricPrefix,
			ReservedPrefixes: reserved,
		}
		defs = append(defs, queries.Define(e.Key, e.Query, opts))
	}

	return defs
}

// EventDefinitions defines the event queries of ev; a source cfg marks sensitive gets a definition that quotes no value.
func EventDefinitions(cfg Config, ev sources.EventResult) []events.Definition {
	defs := make([]events.Definition, 0, len(ev.Entries))
	for _, e := range ev.Entries {
		defs = append(defs, events.Define(e.Key, e.Query, queries.Options{Sensitive: cfg.Sensitive(e.Source)}))
	}
	return defs
}

// define builds the configuration of s, res and the event queries ev.
func (r *replanner) define(s settings.Settings, res sources.Result, ev sources.EventResult) *configuration {
	return &configuration{
		settings: s, result: res, events: ev, defs: Definitions(r.cfg, s, res, r.reserved), eventDefs: EventDefinitions(r.cfg, ev),
	}
}

// commit logs the warnings of next and makes it the configuration in force.
func (r *replanner) commit(logger *slog.Logger, next *configuration) {
	keys := make([]string, 0, len(next.defs))
	for i := range next.defs {
		keys = append(keys, next.defs[i].Key)
		logDefinition(logger, &next.defs[i], next.result.Entries[i].Source)
	}
	for i := range next.eventDefs {
		logDefinition(logger, &next.eventDefs[i].Definition, next.events.Entries[i].Source)
	}
	for _, w := range next.settings.Warnings(keys) {
		logger.Warn("settings", "warning", w)
	}

	r.current = next
	r.generation++
	r.stats.ConfigGeneration(r.generation, next.result.Hash)
	logger.Info("configuration applied", "generation", r.generation, "hash", next.result.Hash, "queries", len(next.defs))
}

// logDefinition logs the warnings of d, from source, and why it is disabled.
func logDefinition(logger *slog.Logger, d *queries.Definition, source string) {
	for _, w := range d.Warnings {
		logger.Warn("query definition", "query", d.Key, "source", source, "warning", w)
	}
	if d.Disabled != "" {
		logger.Warn("query disabled", "query", d.Key, "source", source, "reason", d.Disabled)
	}
}

// setFacts records the facts of a round and replans when they changed.
func (r *replanner) setFacts(ctx context.Context, f planner.Facts) {
	if !slices.Equal(r.skipped, f.SkippedDatabases) {
		logger := logctx.From(ctx)
		if len(f.SkippedDatabases) > 0 {
			logger.Warn("databases not monitored, their names are not valid UTF-8", "databases", f.SkippedDatabases)
		} else {
			logger.Info("all databases are monitored again")
		}
	}
	r.skipped = f.SkippedDatabases
	if r.facts != nil && sameFacts(*r.facts, f) {
		return
	}
	r.facts = &f
	r.replan(ctx)
}

func sameFacts(a, b planner.Facts) bool {
	return a.Version.Equal(&b.Version) && a.InRecovery == b.InRecovery && slices.Equal(a.Databases, b.Databases)
}

// replan builds the plan and publishes it. It does nothing before the first configuration and the first facts.
func (r *replanner) replan(ctx context.Context) {
	if r.current == nil || r.facts == nil {
		return
	}
	c := r.current
	r.publish(ctx, planner.Build(c.defs, c.settings, *r.facts), planner.BuildEvents(c.eventDefs, c.settings, *r.facts))
}

// idle drops the configuration in force and hands the scheduler an empty plan.
func (r *replanner) idle(ctx context.Context) {
	r.current, r.facts, r.skipped, r.loader, r.events = nil, nil, nil, nil, nil
	r.publish(ctx, planner.Plan{}, planner.Plan{})
}

// refuse drops the facts in force and hands the scheduler an empty plan; the next good round replans.
func (r *replanner) refuse(ctx context.Context) {
	r.facts, r.skipped = nil, nil
	r.publish(ctx, planner.Plan{}, planner.Plan{})
}

// publish makes p the plan and ev the event plan: it drops the snapshot entries, self-metrics, failures and
// window states the plans no longer have and hands both plans to the scheduler.
func (r *replanner) publish(ctx context.Context, p, ev planner.Plan) {
	r.setPlanned(p, ev)

	logger := logctx.From(ctx)
	for _, s := range p.Skips {
		logger.Debug("query not planned", "query", s.Query, "database", s.Database, "reason", s.Reason)
	}
	logger.Info("plan updated", "jobs", len(p.Jobs), "skipped", len(p.Skips), "eventJobs", len(ev.Jobs), "eventSkipped", len(ev.Skips))
	r.update(planner.Plan{Jobs: slices.Concat(p.Jobs, ev.Jobs)})
}

// setPlanned makes p and ev the planned jobs and drops what they no longer have, while no result is written.
func (r *replanner) setPlanned(p, ev planner.Plan) {
	planned := make(map[snapshot.Key]string, len(p.Jobs))
	// The extra samples' drops stay whatever the plan holds.
	keep := map[selfmetrics.QueryDatabase]bool{{Query: producer.ExtraKey.Query, Database: producer.ExtraKey.Database}: true}
	for _, j := range p.Jobs {
		planned[snapshot.Key{Query: j.Query, Database: j.Database}] = j.Fingerprint
		keep[selfmetrics.QueryDatabase{Query: j.Query, Database: j.Database}] = true
	}
	var eventPlanned map[events.Key]string // nil without facts, so the saved windows wait for a plan
	if r.facts != nil {
		eventPlanned = make(map[events.Key]string, len(ev.Jobs))
	}
	eventKeep := make(map[selfmetrics.QueryDatabase]bool, len(ev.Jobs))
	for _, j := range ev.Jobs {
		eventPlanned[events.Key{Query: j.Query, Database: j.Database}] = j.Fingerprint
		eventKeep[selfmetrics.QueryDatabase{Query: j.Query, Database: j.Database}] = true
	}
	sensitive, eventSensitive := map[string]bool{}, map[string]bool{}
	if r.current != nil {
		for _, e := range r.current.result.Entries {
			sensitive[e.Key] = sensitive[e.Key] || r.cfg.Sensitive(e.Source)
		}
		for _, e := range r.current.events.Entries {
			eventSensitive[e.Key] = eventSensitive[e.Key] || r.cfg.Sensitive(e.Source)
		}
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	r.planned, r.sensitive = planned, sensitive
	r.eventPlanned, r.eventSensitive = eventPlanned, eventSensitive
	for _, j := range p.Jobs {
		r.stats.QueryInterval(j.Query, j.Interval)
	}
	r.store.Retain(func(k snapshot.Key, fingerprint string) bool {
		fp, ok := planned[k]
		return ok && fp == fingerprint
	})
	r.stats.Retain(keep)
	r.stats.RetainEvents(eventKeep)
	r.stats.Series(r.store.Series())
	r.errs.retain(func(k snapshot.Key) bool {
		_, ok := planned[k]
		return ok
	})
	r.eventErrs.retain(func(k snapshot.Key) bool {
		_, ok := eventPlanned[events.Key(k)]
		return ok
	})
	r.windows.Plan(eventPlanned)
}

// whilePlanned calls fn, with whether job's source is sensitive, if job is in the plan with its fingerprint,
// and holds off replans until fn returns.
func (r *replanner) whilePlanned(job planner.Job, fn func(sensitive bool)) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if fp, ok := r.planned[snapshot.Key{Query: job.Query, Database: job.Database}]; ok && fp == job.Fingerprint {
		fn(r.sensitive[job.Query])
	}
}

// whileEventPlanned is whilePlanned for the event job job.
func (r *replanner) whileEventPlanned(job planner.Job, fn func(sensitive bool)) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if fp, ok := r.eventPlanned[events.Key{Query: job.Query, Database: job.Database}]; ok && fp == job.Fingerprint {
		fn(r.eventSensitive[job.Query])
	}
}

// watchedFiles lists every file the settings name that the engine reads.
func watchedFiles(s settings.Settings) []string {
	files := slices.Concat(s.Sources, eventSources(s))
	files = append(files, s.Postgres.PasswordFile)
	return uniqueFiles(append(files, exporterFiles(s)...))
}

// eventSources lists the event query files of s, in load order.
func eventSources(s settings.Settings) []string {
	if s.Events == nil {
		return nil
	}
	return s.Events.Sources
}

// exporterFiles lists the files the exporter, the events exporter and the logs exporter read.
func exporterFiles(s settings.Settings) []string {
	e := s.Exporter
	files := []string{e.HeadersFile, e.TLS.CAFile, e.TLS.CertFile, e.TLS.KeyFile}
	if s.Events != nil {
		files = append(files, s.EventsExporter().HeadersFile)
	}
	if s.Logs != nil {
		files = append(files, s.LogsExporter().HeadersFile)
	}
	return uniqueFiles(files)
}

// uniqueFiles drops empty names and repeats, keeping the order.
func uniqueFiles(files []string) []string {
	seen := make(map[string]bool, len(files))
	out := make([]string, 0, len(files))
	for _, f := range files {
		if f == "" || seen[f] {
			continue
		}
		seen[f] = true
		out = append(out, f)
	}
	return out
}

// digestOf hashes the contents of files in order, read with read; an unreadable file contributes its error.
func digestOf(read sources.ReadFile, files []string) string {
	h := sha256.New()
	addFiles(h, read, files)
	return hex.EncodeToString(h.Sum(nil))
}

func addFiles(h hash.Hash, read sources.ReadFile, files []string) {
	for _, f := range files {
		addFile(h, read, f)
	}
}

// addSettings adds the bytes Config.Settings returned; with none, the error stands for them.
func addSettings(h hash.Hash, data []byte, err error) {
	state := []byte{1}
	if data == nil && err != nil {
		state, data = []byte{0}, []byte(err.Error())
	}
	sum := sha256.Sum256(data)
	h.Write(state)
	h.Write(sum[:])
}

func addFile(h hash.Hash, read sources.ReadFile, file string) {
	state := []byte{1}
	data, err := read(file)
	if err != nil {
		state, data = []byte{0}, []byte(err.Error())
	}
	sum := sha256.Sum256(data)
	h.Write([]byte(file))
	h.Write(state)
	h.Write(sum[:])
}
