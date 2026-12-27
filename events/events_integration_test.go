//go:build integration

package events_test

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"go.opentelemetry.io/otel/attribute"

	"github.com/gabrosys/pgotlp/events"
	"github.com/gabrosys/pgotlp/internal/executor"
	"github.com/gabrosys/pgotlp/internal/pg"
	"github.com/gabrosys/pgotlp/planner"
	"github.com/gabrosys/pgotlp/queries"
	"github.com/gabrosys/pgotlp/selfmetrics"
	"github.com/gabrosys/pgotlp/settings"
	"github.com/gabrosys/pgotlp/sources"
	"github.com/gabrosys/pgotlp/test/pgtest"
)

var server *pgtest.Postgres

var _ = BeforeSuite(func(ctx SpecContext) {
	image := os.Getenv("POSTGRES_IMAGE")
	Expect(image).NotTo(BeEmpty(), "POSTGRES_IMAGE must name the PostgreSQL image (make test-integration sets it)")

	var err error
	server, err = pgtest.Start(ctx, image)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(func(ctx SpecContext) {
		Expect(server.Terminate(ctx)).To(Succeed())
	})
}, NodeTimeout(5*time.Minute))

// runner runs the event query ev on one database and finishes each ok or capped run into its queue.
type runner struct {
	exec    *executor.Executor
	windows *events.Windows
	def     events.Definition
	job     planner.Job
	limits  settings.EventLimits
	queue   *memQueue
	stats   *selfmetrics.Stats
	counter func(name string, attrs ...attribute.KeyValue) int64
}

// wideBand sets a 30 min tolerance, so a row from just before the first run stays in its overlap band.
func wideBand(q *sources.EventQuery, _ *settings.EventLimits) { q.Tolerance = 30 * time.Minute }

// newRunner plans ev, of sql with timestamp column ts, interval 10s and tolerance 3s, on database, with the
// default event limits that change makes.
func newRunner(database, sql string, change ...func(*sources.EventQuery, *settings.EventLimits)) *runner {
	GinkgoHelper()
	q := sources.EventQuery{Query: sql, TimestampColumn: "ts", Interval: 10 * time.Second, Tolerance: 3 * time.Second}
	l := settings.DefaultEvents().Limits
	for _, c := range change {
		c(&q, &l)
	}
	r := &runner{def: events.Define("ev", q, queries.Options{}), limits: l, windows: &events.Windows{}, queue: &memQueue{max: 1 << 30}}
	r.job = planner.Job{
		Query: "ev", Database: database, Interval: q.Interval, Fingerprint: r.def.Fingerprint, Def: &r.def.Definition, Event: &r.def,
	}
	r.windows.Plan(map[events.Key]string{r.key(): r.def.Fingerprint})
	r.stats, r.counter = newStats()

	limits := settings.Limits{QueryTimeout: time.Second, LockTimeout: 500 * time.Millisecond}
	cfg := server.MonitorConfig(GinkgoT().TempDir())
	cfg.QueryTimeout, cfg.LockTimeout = limits.QueryTimeout, limits.LockTimeout
	pool := pg.NewPool(cfg, 2, nil, 0)
	DeferCleanup(pool.Close)
	r.exec = executor.New(pool, limits)
	return r
}

func (r *runner) key() events.Key { return events.Key{Query: r.job.Query, Database: r.job.Database} }

// run runs the job once and, when it read its window, finishes it.
func (r *runner) run(ctx context.Context) executor.Result {
	GinkgoHelper()
	res := r.exec.RunEvent(ctx, r.job, r.windows, r.limits)
	GinkgoWriter.Println("outcome", res.Outcome, "error", res.Err)
	if res.Outcome == selfmetrics.OutcomeOK || res.Outcome == selfmetrics.OutcomeCapped {
		Expect(res.Event).NotTo(BeNil())
		left, ok := r.windows.Finish(res.Event, r.queue, r.limits.MaxOverlapHashes, r.stats)
		Expect(ok).To(BeTrue())
		if left {
			res.Outcome = selfmetrics.OutcomeCapped
		}
	} else {
		Expect(res.Event).To(BeNil())
	}
	return res
}

func (r *runner) state() events.State {
	GinkgoHelper()
	s, ok := r.windows.Get(r.key(), r.def.Fingerprint)
	Expect(ok).To(BeTrue())
	return s
}

// timeOf parses the RFC 3339 string v.
func timeOf(v attribute.Value) time.Time {
	GinkgoHelper()
	Expect(v.Type()).To(Equal(attribute.STRING))
	t, err := time.Parse(time.RFC3339Nano, v.AsString())
	Expect(err).NotTo(HaveOccurred())
	return t
}

// table creates name with columns, owned by postgres and readable by the monitoring role.
func table(ctx context.Context, name, columns string) {
	GinkgoHelper()
	Expect(server.Exec(ctx, fmt.Sprintf("DROP TABLE IF EXISTS %s; CREATE TABLE %s (%s); GRANT SELECT ON %s TO %s",
		name, name, columns, name, pgtest.MonitorUser))).To(Succeed())
}

func literal(t time.Time) string { return "'" + t.UTC().Format(time.RFC3339Nano) + "'" }

// boundsSQL returns $1, $2 and now() as columns, and one row whose event time is just under now().
const boundsSQL = `SELECT $1::timestamptz AS lo, $2::timestamptz AS hi, now() AS n, now() - interval '1 microsecond' AS ts`

var _ = Describe("Event run", func() {
	BeforeEach(func() { DeferCleanup(events.SetConverter(events.Convert)) })

	It("first run", func(ctx SpecContext) {
		r := newRunner("postgres", boundsSQL)
		Expect(r.state().First()).To(BeTrue())
		res := r.run(ctx)
		Expect(res.Outcome).To(Equal(selfmetrics.OutcomeOK), fmt.Sprint(res.Err))

		recs := r.queue.take()
		Expect(recs).To(HaveLen(1))
		b := body(recs[0])
		hi := timeOf(b["hi"])
		Expect(b["hi"]).To(Equal(b["n"]))
		Expect(timeOf(b["lo"])).To(BeTemporally("==", hi.Add(-10*time.Second-3*time.Second)))
		Expect(res.Event.Upper).To(BeTemporally("==", hi))
	})

	It("later run", func(ctx SpecContext) {
		r := newRunner("postgres", boundsSQL)
		Expect(r.run(ctx).Outcome).To(Equal(selfmetrics.OutcomeOK))
		u := timeOf(body(r.queue.take()[0])["hi"])

		Expect(r.run(ctx).Outcome).To(Equal(selfmetrics.OutcomeOK))
		recs := r.queue.take()
		Expect(recs).To(HaveLen(1))
		Expect(timeOf(body(recs[0])["lo"])).To(BeTemporally("==", u.Add(-3*time.Second)))
	})

	It("failed run", func(ctx SpecContext) {
		table(ctx, "ev_ctl", "mode text, zero int")
		Expect(server.Exec(ctx, "INSERT INTO ev_ctl VALUES ('ok', 0)")).To(Succeed())
		r := newRunner("postgres", `SELECT $1::timestamptz AS lo, $2::timestamptz AS hi, now() - interval '1 microsecond' AS ts,
			CASE c.mode WHEN 'fail' THEN 1 / c.zero WHEN 'sleep' THEN (SELECT 0 FROM pg_sleep(2)) ELSE 0 END AS x
			FROM ev_ctl c`)
		Expect(r.run(ctx).Outcome).To(Equal(selfmetrics.OutcomeOK))
		u := timeOf(body(r.queue.take()[0])["hi"])

		Expect(server.Exec(ctx, "UPDATE ev_ctl SET mode = 'fail'")).To(Succeed())
		res := r.run(ctx)
		Expect(res.Outcome).To(Equal(selfmetrics.OutcomeError))
		Expect(res.Err).To(MatchError(ContainSubstring("SQLSTATE 22012")))
		Expect(server.Exec(ctx, "UPDATE ev_ctl SET mode = 'sleep'")).To(Succeed())
		Expect(r.run(ctx).Outcome).To(Equal(selfmetrics.OutcomeTimeout))
		Expect(r.queue.take()).To(BeEmpty())

		Expect(server.Exec(ctx, "UPDATE ev_ctl SET mode = 'ok'")).To(Succeed())
		Expect(r.run(ctx).Outcome).To(Equal(selfmetrics.OutcomeOK))
		recs := r.queue.take()
		Expect(recs).To(HaveLen(1))
		Expect(timeOf(body(recs[0])["lo"])).To(BeTemporally("==", u.Add(-3*time.Second)))
	})

	It("parameters", func(ctx SpecContext) {
		r := newRunner("postgres", `SELECT now() - interval '1 second' AS ts WHERE $2::timestamptz IS NOT NULL`)
		res := r.run(ctx)
		Expect(res.Outcome).To(Equal(selfmetrics.OutcomeError))
		Expect(res.Err).To(MatchError(ContainSubstring("SQLSTATE 42P18")))

		r = newRunner("postgres", `SELECT now() - interval '1 second' AS ts`)
		res = r.run(ctx)
		Expect(res.Outcome).To(Equal(selfmetrics.OutcomeError))
		Expect(res.Err).To(MatchError(ContainSubstring("expected 0 arguments, got 2")))
	})

	It("timestamp column", func(ctx SpecContext) {
		r := newRunner("postgres", `SELECT localtimestamp AS ts WHERE $1::timestamptz < $2`)
		res := r.run(ctx)
		Expect(res.Outcome).To(Equal(selfmetrics.OutcomeError))
		Expect(res.Err).To(MatchError(ContainSubstring(`timestampColumn "ts" is of type timestamp, not timestamptz`)))

		r = newRunner("postgres", `SELECT now() AS t WHERE $1::timestamptz < $2`)
		res = r.run(ctx)
		Expect(res.Outcome).To(Equal(selfmetrics.OutcomeError))
		Expect(res.Err).To(MatchError(ContainSubstring(`timestampColumn "ts" is not in the result`)))
	})

	It("outside window", func(ctx SpecContext) {
		r := newRunner("postgres", `SELECT * FROM (VALUES (1, NULL::timestamptz), (2, $1::timestamptz - interval '1 second'),
			(3, $2::timestamptz - interval '1 second')) v(id, ts)`)
		Expect(r.run(ctx).Outcome).To(Equal(selfmetrics.OutcomeOK))
		recs := r.queue.take()
		Expect(recs).To(HaveLen(1))
		Expect(body(recs[0])["id"]).To(Equal(attribute.Int64Value(3)))
		Expect(r.counter("pgotlp_event_records_dropped_total", dropped("postgres", events.DropOutsideWindow)...)).To(Equal(int64(2)))
	})

	It("overlap", func(ctx SpecContext) {
		table(ctx, "ev_overlap", "id int, ts timestamptz")
		Expect(server.Exec(ctx, "INSERT INTO ev_overlap VALUES (1, now() - interval '1 second')")).To(Succeed())
		// A tolerance that keeps row 1 in the overlap band however long the first run takes to start.
		r := newRunner("postgres", `SELECT id, ts FROM ev_overlap WHERE ts >= $1 AND ts < $2`, wideBand)
		res := r.run(ctx)
		Expect(res.Outcome).To(Equal(selfmetrics.OutcomeOK))
		Expect(r.queue.take()).To(HaveLen(1))
		u := res.Event.Upper

		Expect(server.Exec(ctx, "INSERT INTO ev_overlap VALUES (2, "+literal(u.Add(-2*time.Second))+")")).To(Succeed())
		Expect(r.run(ctx).Outcome).To(Equal(selfmetrics.OutcomeOK))
		recs := r.queue.take()
		Expect(recs).To(HaveLen(1))
		Expect(body(recs[0])["id"]).To(Equal(attribute.Int64Value(2)))
		Expect(r.counter("pgotlp_event_records_dropped_total", dropped("postgres", events.DropDuplicate)...)).To(Equal(int64(1)))
	})

	It("overlap cap", func(ctx SpecContext) {
		table(ctx, "ev_cap", "id int, ts timestamptz")
		Expect(server.Exec(ctx, "INSERT INTO ev_cap VALUES (1, now() - interval '1 second'), (2, now() - interval '1 second')")).To(Succeed())
		r := newRunner("postgres", `SELECT id, ts FROM ev_cap WHERE ts >= $1 AND ts < $2`, wideBand,
			func(_ *sources.EventQuery, l *settings.EventLimits) { l.MaxOverlapHashes = 1 })
		Expect(r.run(ctx).Outcome).To(Equal(selfmetrics.OutcomeOK))
		Expect(r.queue.take()).To(HaveLen(2))
		Expect(r.counter("pgotlp_event_overlap_unkept_total", queryDB("postgres")...)).To(Equal(int64(1)))

		Expect(r.run(ctx).Outcome).To(Equal(selfmetrics.OutcomeOK))
		Expect(r.queue.take()).To(HaveLen(1))
		Expect(r.counter("pgotlp_event_records_dropped_total", dropped("postgres", events.DropDuplicate)...)).To(Equal(int64(1)))
	})

	It("row cap", func(ctx SpecContext) {
		r := newRunner("postgres", `SELECT g AS id, $1::timestamptz AS lo, $2::timestamptz - g * interval '1 millisecond' AS ts
			FROM generate_series(1, 8) g`,
			func(_ *sources.EventQuery, l *settings.EventLimits) { l.MaxRowsPerRun = 5 })
		res := r.run(ctx)
		Expect(res.Outcome).To(Equal(selfmetrics.OutcomeCapped))
		recs := r.queue.take()
		Expect(recs).To(HaveLen(5))
		Expect(body(recs[0])["id"].AsInt64()).To(Equal(int64(8)), "the oldest rows")

		r.run(ctx)
		recs = r.queue.take()
		Expect(recs).NotTo(BeEmpty())
		Expect(timeOf(body(recs[0])["lo"])).To(BeTemporally("==", res.Event.Upper.Add(-3*time.Millisecond-3*time.Second)))
	})

	// drain runs r until a run leaves nothing, and returns how often each id arrived and the runs it took.
	drain := func(ctx context.Context, r *runner) (ids map[int64]int, runs int) {
		GinkgoHelper()
		ids = map[int64]int{}
		for {
			res := r.run(ctx)
			runs++
			Expect(res.Err).NotTo(HaveOccurred())
			for _, rec := range r.queue.take() {
				ids[body(rec)["id"].AsInt64()]++
			}
			if res.Outcome == selfmetrics.OutcomeOK {
				return ids, runs
			}
			Expect(runs).To(BeNumerically("<", 500))
		}
	}
	// each is every id from 1 to n once.
	each := func(n int) map[int64]int {
		ids := map[int64]int{}
		for i := range n {
			ids[int64(i+1)] = 1
		}
		return ids
	}
	const byWindow = `SELECT id, ts FROM ev_left WHERE ts >= $1 AND ts < $2 ORDER BY id`

	It("rows left by a burst", func(ctx SpecContext) {
		table(ctx, "ev_left", "id int, ts timestamptz")
		// Older than the tolerance, so a run that moved lower would lose them.
		Expect(server.Exec(ctx, "INSERT INTO ev_left SELECT g, now() - interval '5 seconds' FROM generate_series(1, 230) g")).To(Succeed())
		r := newRunner("postgres", byWindow, func(_ *sources.EventQuery, l *settings.EventLimits) { l.MaxRowsPerRun = 50 })
		ids, runs := drain(ctx, r)
		Expect(ids).To(Equal(each(230)))
		Expect(runs).To(Equal(5))
		Expect(r.counter("pgotlp_event_records_total", queryDB("postgres")...)).To(Equal(int64(230)))
	})

	It("rows left by a full queue", func(ctx SpecContext) {
		table(ctx, "ev_left", "id int, ts timestamptz")
		Expect(server.Exec(ctx, "INSERT INTO ev_left SELECT g, now() FROM generate_series(1, 20) g")).To(Succeed())
		r := newRunner("postgres", byWindow)
		r.queue.max = 1000
		res := r.run(ctx)
		Expect(res.Outcome).To(Equal(selfmetrics.OutcomeCapped))
		Expect(r.queue.take()).To(BeEmpty())
		Expect(server.Exec(ctx, "INSERT INTO ev_left VALUES (21, now())")).To(Succeed())
		Expect(r.run(ctx).Outcome).To(Equal(selfmetrics.OutcomeCapped))

		r.queue.max = 1 << 30
		ids, runs := drain(ctx, r)
		Expect(ids).To(Equal(each(21)))
		Expect(runs).To(Equal(1))
	})

	It("rows left of a long window", func(ctx SpecContext) {
		table(ctx, "ev_left", "id int, ts timestamptz")
		Expect(server.Exec(ctx, "INSERT INTO ev_left SELECT g, now() - g * interval '1 second' FROM generate_series(1, 1000) g")).To(Succeed())
		// The first run reads 30 min, whose rows need five times the hashes there is room for.
		r := newRunner("postgres", byWindow, func(q *sources.EventQuery, l *settings.EventLimits) {
			q.Interval, l.MaxRowsPerRun, l.MaxOverlapHashes = 30*time.Minute, 50, 200
		})
		ids, _ := drain(ctx, r)
		Expect(ids).To(Equal(each(1000)))
		Expect(r.state().Span).To(BeZero())
		Expect(r.counter("pgotlp_event_overlap_unkept_total", queryDB("postgres")...)).To(BeZero())
	})

	It("rows left of one instant", func(ctx SpecContext) {
		table(ctx, "ev_left", "id int, ts timestamptz")
		Expect(server.Exec(ctx, "INSERT INTO ev_left SELECT g, now() - interval '1 second' FROM generate_series(1, 300) g")).To(Succeed())
		r := newRunner("postgres", byWindow, func(_ *sources.EventQuery, l *settings.EventLimits) {
			l.MaxRowsPerRun, l.MaxOverlapHashes = 50, 100
		})
		ids, _ := drain(ctx, r)
		Expect(ids).To(HaveLen(100))
		Expect(ids).To(HaveEach(1))

		Expect(server.Exec(ctx, "INSERT INTO ev_left VALUES (301, now())")).To(Succeed())
		ids, runs := drain(ctx, r)
		Expect(ids).To(Equal(map[int64]int{301: 1}))
		Expect(runs).To(Equal(1))
	})

	It("rows left by a query that ignores its window", func(ctx SpecContext) {
		r := newRunner("postgres", `SELECT g AS id, $1::timestamptz - interval '1 day' AS ts FROM generate_series(1, 8) g WHERE $1::timestamptz < $2`,
			func(_ *sources.EventQuery, l *settings.EventLimits) { l.MaxRowsPerRun = 5 })
		res := r.run(ctx)
		Expect(res.Outcome).To(Equal(selfmetrics.OutcomeCapped))
		Expect(r.state().Upper).To(BeTemporally("==", res.Event.Upper))
	})

	It("byte cap", func(ctx SpecContext) {
		// {"b":"…","ts":"YYYY-MM-DDTHH:MM:SSZ"} is 36 bytes besides the repeated x, so 20000 bytes of JSON.
		r := newRunner("postgres", `SELECT repeat('x', 19964) AS b, date_trunc('second', $2::timestamptz) - interval '1 second' AS ts
			FROM generate_series(1, 5) WHERE $1::timestamptz < $2`,
			func(_ *sources.EventQuery, l *settings.EventLimits) { l.MaxBytesPerRun = 65536 })
		Expect(r.run(ctx).Outcome).To(Equal(selfmetrics.OutcomeCapped))
		recs := r.queue.take()
		Expect(recs).To(HaveLen(3))
		for _, rec := range recs {
			// The allocator rounds 19964 bytes up to 20480 and 20 up to 24.
			Expect(rec.Size).To(Equal(20000 + events.RecordCost + 2*events.ValueCost + 516 + 4))
		}
	})

	It("record too large", func(ctx SpecContext) {
		r := newRunner("postgres", `SELECT repeat('x', n) AS b, $2::timestamptz - interval '1 second' AS ts
			FROM unnest(ARRAY[10, 70000, 20]) n WHERE $1::timestamptz < $2`)
		Expect(r.run(ctx).Outcome).To(Equal(selfmetrics.OutcomeOK))
		Expect(r.queue.take()).To(HaveLen(2))
		Expect(r.counter("pgotlp_event_records_dropped_total", dropped("postgres", events.DropTooLarge)...)).To(Equal(int64(1)))
	})

	It("fails halfway", func(ctx SpecContext) {
		r := newRunner("postgres", `SELECT g AS id, $2::timestamptz - interval '1 second' AS ts, 1 / (3 - g) AS x
			FROM generate_series(1, 5) g WHERE $1::timestamptz < $2`)
		res := r.run(ctx)
		Expect(res.Outcome).To(Equal(selfmetrics.OutcomeError))
		Expect(res.Err).To(MatchError(ContainSubstring("SQLSTATE 22012")))
		Expect(r.queue.take()).To(BeEmpty())
		Expect(r.counter("pgotlp_event_records_total", queryDB("postgres")...)).To(BeZero())
		Expect(r.state().First()).To(BeTrue())
	})

	It("types", func(ctx SpecContext) {
		r := newRunner("postgres", `SELECT true AS bool, 2::int2 AS int2, 4::int4 AS int4, 8::int8 AS int8, 26::oid AS oid,
			1.5::float4 AS float4, 2.25::float8 AS float8, '12345678901234567890.123'::numeric AS numeric,
			'txt'::text AS text, 'vc'::varchar AS varchar, 'nm'::name AS name, 'c'::char AS char,
			'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'::uuid AS uuid, '10.0.0.1/32'::inet AS inet, '10.0.0.0/8'::cidr AS cidr,
			'1 day 02:03:04'::interval AS interval, '2024-01-02'::date AS date, '2024-01-02 03:04:05.678'::timestamp AS timestamp,
			'2024-01-02 03:04:05.678+02'::timestamptz AS timestamptz, '{"a": 1.5}'::json AS json,
			'{"k":[1,"x",null],"big":9007199254740993}'::jsonb AS jsonb, '\x0102'::bytea AS bytea,
			'{1,2}'::int[] AS int_array, '{{1,2},{3,4}}'::int[][] AS int_matrix, '{a,NULL}'::text[] AS text_array,
			NULL::text AS null, $2::timestamptz - interval '1 second' AS ts WHERE $1::timestamptz < $2`)
		res := r.run(ctx)
		Expect(res.Outcome).To(Equal(selfmetrics.OutcomeOK))
		recs := r.queue.take()
		Expect(recs).To(HaveLen(1))
		b := body(recs[0])
		jsonb := b["jsonb"]
		delete(b, "jsonb")
		delete(b, "ts")
		Expect(b).To(Equal(map[string]attribute.Value{
			"bool": attribute.BoolValue(true), "int2": attribute.Int64Value(2), "int4": attribute.Int64Value(4),
			"int8": attribute.Int64Value(8), "oid": attribute.Int64Value(26),
			"float4": attribute.Float64Value(1.5), "float8": attribute.Float64Value(2.25),
			"numeric": attribute.StringValue("12345678901234567890.123"),
			"text":    attribute.StringValue("txt"), "varchar": attribute.StringValue("vc"), "name": attribute.StringValue("nm"),
			"char": attribute.StringValue("c"), "uuid": attribute.StringValue("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"),
			"inet": attribute.StringValue("10.0.0.1"), "cidr": attribute.StringValue("10.0.0.0/8"),
			"interval": attribute.StringValue("1 day 02:03:04"), "date": attribute.StringValue("2024-01-02"),
			"timestamp":   attribute.StringValue("2024-01-02 03:04:05.678"),
			"timestamptz": attribute.StringValue("2024-01-02T01:04:05.678Z"),
			"json":        attribute.MapValue(attribute.Float64("a", 1.5)),
			"bytea":       attribute.ByteSliceValue([]byte{1, 2}),
			"int_array":   attribute.SliceValue(attribute.Int64Value(1), attribute.Int64Value(2)),
			"int_matrix":  attribute.StringValue("{{1,2},{3,4}}"),
			"text_array":  attribute.SliceValue(attribute.StringValue("a"), attribute.Value{}),
			"null":        {},
		}))
		Expect(jsonb.Type()).To(Equal(attribute.MAP))
		Expect(jsonb.AsMap()).To(ConsistOf(
			attribute.Int64("big", 9007199254740993),
			attribute.Slice("k", attribute.Int64Value(1), attribute.StringValue("x"), attribute.Value{}),
		))
		Expect(recs[0].Record.EventName()).To(Equal("ev"))
		Expect(recs[0].Record.Timestamp()).To(BeTemporally("==", r.state().Upper.Add(-time.Second)))
		Expect(recs[0].Record.ObservedTimestamp()).To(BeTemporally("==", res.Started))
	})

	It("invalid UTF-8", func(ctx SpecContext) {
		Expect(server.Exec(ctx, "DROP DATABASE IF EXISTS ev_ascii")).To(Succeed())
		Expect(server.Exec(ctx, "CREATE DATABASE ev_ascii ENCODING 'SQL_ASCII' LC_COLLATE 'C' LC_CTYPE 'C' TEMPLATE template0")).To(Succeed())
		r := newRunner("ev_ascii", `SELECT * FROM (VALUES (E'\xff'::text), ('ok'::text)) v(t),
			LATERAL (SELECT $2::timestamptz - interval '1 second' AS ts WHERE $1::timestamptz < $2) w`)
		Expect(r.run(ctx).Outcome).To(Equal(selfmetrics.OutcomeOK))
		recs := r.queue.take()
		Expect(recs).To(HaveLen(1))
		Expect(body(recs[0])["t"]).To(Equal(attribute.StringValue("ok")))
		Expect(r.counter("pgotlp_event_records_dropped_total", dropped("ev_ascii", events.DropConversion)...)).To(Equal(int64(1)))
	})

	It("duplicate column", func(ctx SpecContext) {
		r := newRunner("postgres", `SELECT 1 AS a, 2 AS a, now() - interval '1 second' AS ts WHERE $1::timestamptz < $2`)
		res := r.run(ctx)
		Expect(res.Outcome).To(Equal(selfmetrics.OutcomeError))
		Expect(res.Err).To(MatchError(ContainSubstring(`column "a" appears twice`)))
	})

	It("panic", func(ctx SpecContext) {
		events.SetConverter(func(*pgtype.Map, uint32, int16, []byte) (attribute.Value, error) { panic("converter broke") })
		r := newRunner("postgres", boundsSQL)
		res := r.run(ctx)
		Expect(res.Outcome).To(Equal(selfmetrics.OutcomeError))
		Expect(res.Err).To(MatchError("panic in event query ev on postgres"))
		Expect(r.state().First()).To(BeTrue())

		events.SetConverter(events.Convert)
		Expect(r.run(ctx).Outcome).To(Equal(selfmetrics.OutcomeOK))
		Expect(r.queue.take()).To(HaveLen(1))
	})
})
