package planner_test

import (
	"time"

	"github.com/Masterminds/semver/v3"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/gabrosys/pgotlp/events"
	"github.com/gabrosys/pgotlp/planner"
	"github.com/gabrosys/pgotlp/queries"
	"github.com/gabrosys/pgotlp/settings"
	"github.com/gabrosys/pgotlp/sources"
)

func def(key string, mutate ...func(*queries.Definition)) queries.Definition {
	d := queries.Definition{
		Key:         key,
		Namespace:   key,
		Fingerprint: "fp-" + key,
		Columns: map[string]queries.Column{
			"datname": {Name: "datname", Role: queries.RoleLabel},
			"value":   {Name: "value", Role: queries.RoleValue, Metric: key + "_value", Kind: queries.KindGauge},
		},
	}
	for _, m := range mutate {
		m(&d)
	}
	return d
}

func constraint(s string) *semver.Constraints {
	GinkgoHelper()
	c, err := semver.NewConstraint(s)
	Expect(err).NotTo(HaveOccurred())
	return c
}

func baseSettings() settings.Settings {
	return settings.Settings{
		Postgres:        settings.Postgres{Database: "postgres"},
		DefaultInterval: 30 * time.Second,
		Limits:          settings.Limits{MaxDatabases: 100},
	}
}

func facts(dbs ...string) planner.Facts {
	return planner.Facts{Version: *semver.MustParse("18.0.7"), Databases: dbs}
}

func jobDBs(p planner.Plan) []string {
	var out []string
	for _, j := range p.Jobs {
		out = append(out, j.Query+"@"+j.Database)
	}
	return out
}

var _ = Describe("ParseVersionNum", func() {
	DescribeTable("parses server_version_num",
		func(in, want string) {
			v, err := planner.ParseVersionNum(in)
			Expect(err).NotTo(HaveOccurred())
			Expect(v.String()).To(Equal(want))
		},
		Entry("18.7", "180007", "18.0.7"),
		Entry("17.4", "170004", "17.0.4"),
		Entry("9.6.24", "90624", "9.6.24"),
	)

	It("rejects a non-number", func() {
		_, err := planner.ParseVersionNum("abc")
		Expect(err).To(HaveOccurred())
	})
})

var _ = Describe("Build", func() {
	It("runs primary and master queries only when not in recovery", func() {
		defs := []queries.Definition{def("q", func(d *queries.Definition) { d.PrimaryOnly = true })}

		f := facts()
		p := planner.Build(defs, baseSettings(), f)
		Expect(jobDBs(p)).To(Equal([]string{"q@postgres"}))

		f.InRecovery = true
		p = planner.Build(defs, baseSettings(), f)
		Expect(p.Jobs).To(BeEmpty())
		Expect(p.Skips).To(Equal([]planner.Skip{{Query: "q", Reason: planner.ReasonPrimaryOnly}}))
	})

	It("checks runonserver against the server version", func() {
		defs := []queries.Definition{
			def("new", func(d *queries.Definition) { d.RunOnServer = constraint(">=17.0.0") }),
			def("old", func(d *queries.Definition) { d.RunOnServer = constraint("<17.0.0") }),
			def("any"),
		}
		p := planner.Build(defs, baseSettings(), facts())
		Expect(jobDBs(p)).To(Equal([]string{"any@postgres", "new@postgres"}))
		Expect(p.Skips).To(Equal([]planner.Skip{{Query: "old", Reason: "runonserver"}}))
	})

	It("targets the default database when target_databases is empty", func() {
		p := planner.Build([]queries.Definition{def("q")}, baseSettings(), facts("app"))
		Expect(jobDBs(p)).To(Equal([]string{"q@postgres"}))
	})

	DescribeTable("expands globs over the facts and keeps literal names",
		func(targets []string, want []string) {
			defs := []queries.Definition{def("q", func(d *queries.Definition) { d.TargetDatabases = targets })}
			p := planner.Build(defs, baseSettings(), facts("app", "apple", "bpp", "postgres"))
			Expect(jobDBs(p)).To(Equal(want))
		},
		Entry("star", []string{"*"}, []string{"q@app", "q@apple", "q@bpp", "q@postgres"}),
		Entry("prefix", []string{"app*"}, []string{"q@app", "q@apple"}),
		Entry("class", []string{"[ab]pp"}, []string{"q@app", "q@bpp"}),
		Entry("literal absent from facts", []string{"ghost"}, []string{"q@ghost"}),
		Entry("literal and glob without duplicates", []string{"app", "app*"}, []string{"q@app", "q@apple"}),
	)

	It("skips a query whose glob matched nothing", func() {
		defs := []queries.Definition{def("q", func(d *queries.Definition) { d.TargetDatabases = []string{"zz*"} })}
		p := planner.Build(defs, baseSettings(), facts("app"))
		Expect(p.Jobs).To(BeEmpty())
		Expect(p.Skips).To(Equal([]planner.Skip{{Query: "q", Reason: "no matching database"}}))
	})

	It("drops excluded databases and caps a query at MaxDatabases", func() {
		s := baseSettings()
		s.Exclude.Databases = []string{"bpp"}
		s.Limits.MaxDatabases = 2
		defs := []queries.Definition{def("q", func(d *queries.Definition) { d.TargetDatabases = []string{"*"} })}
		p := planner.Build(defs, s, facts("app", "apple", "bpp", "postgres"))
		Expect(jobDBs(p)).To(Equal([]string{"q@app", "q@apple"}))
		Expect(p.Skips).To(Equal([]planner.Skip{
			{Query: "q", Database: "bpp", Reason: "excluded database"},
			{Query: "q", Database: "postgres", Reason: "maxDatabases"},
		}))
	})

	It("skips an excluded literal database", func() {
		s := baseSettings()
		s.Exclude.Databases = []string{"ghost"}
		defs := []queries.Definition{def("q", func(d *queries.Definition) { d.TargetDatabases = []string{"ghost", "app"} })}
		p := planner.Build(defs, s, facts("app"))
		Expect(jobDBs(p)).To(Equal([]string{"q@app"}))
		Expect(p.Skips).To(Equal([]planner.Skip{{Query: "q", Database: "ghost", Reason: planner.ReasonExcludedDatabase}}))
	})

	It("doesn't count excluded databases against MaxDatabases", func() {
		s := baseSettings()
		s.Exclude.Databases = []string{"bpp"}
		s.Limits.MaxDatabases = 3
		defs := []queries.Definition{def("q", func(d *queries.Definition) { d.TargetDatabases = []string{"*"} })}
		p := planner.Build(defs, s, facts("app", "apple", "bpp", "postgres"))
		Expect(jobDBs(p)).To(Equal([]string{"q@app", "q@apple", "q@postgres"}))
		Expect(p.Skips).To(Equal([]planner.Skip{{Query: "q", Database: "bpp", Reason: planner.ReasonExcludedDatabase}}))
	})

	It("counts a literal database absent from the facts against MaxDatabases, in sorted order", func() {
		s := baseSettings()
		s.Limits.MaxDatabases = 1
		defs := []queries.Definition{def("q", func(d *queries.Definition) { d.TargetDatabases = []string{"zz-ghost", "app"} })}
		p := planner.Build(defs, s, facts("app"))
		Expect(jobDBs(p)).To(Equal([]string{"q@app"}))
		Expect(p.Skips).To(Equal([]planner.Skip{{Query: "q", Database: "zz-ghost", Reason: planner.ReasonMaxDatabases}}))
	})

	It("skips excluded queries and disabled definitions", func() {
		s := baseSettings()
		s.Exclude.Queries = []string{"x*"}
		defs := []queries.Definition{
			def("xa"),
			def("b", func(d *queries.Definition) { d.Disabled = "query is empty" }),
		}
		p := planner.Build(defs, s, facts())
		Expect(p.Jobs).To(BeEmpty())
		Expect(p.Skips).To(Equal([]planner.Skip{
			{Query: "b", Reason: "disabled: query is empty"},
			{Query: "xa", Reason: "excluded query"},
		}))
	})

	Describe("metric exclusion", func() {
		twoValues := func(d *queries.Definition) {
			d.Columns["other"] = queries.Column{Name: "other", Role: queries.RoleValue, Metric: "q_other", Kind: queries.KindGauge}
		}

		It("discards the excluded value columns in a copy of the definition", func() {
			s := baseSettings()
			s.Exclude.Metrics = []string{"q_other"}
			defs := []queries.Definition{def("q", twoValues)}
			p := planner.Build(defs, s, facts())
			Expect(p.Jobs).To(HaveLen(1))
			got := p.Jobs[0].Def
			Expect(got.Columns).To(HaveLen(3))
			Expect(got.Columns["other"].Role).To(Equal(queries.RoleDiscard))
			Expect(got.Columns["value"].Role).To(Equal(queries.RoleValue))
			Expect(defs[0].Columns["other"].Role).To(Equal(queries.RoleValue), "the input is left alone")
		})

		It("changes the fingerprint only of the query with the exclusion", func() {
			defs := []queries.Definition{def("q", twoValues), def("r")}
			before := planner.Build(defs, baseSettings(), facts())

			s := baseSettings()
			s.Exclude.Metrics = []string{"q_other"}
			after := planner.Build(defs, s, facts())

			Expect(after.Jobs[0].Fingerprint).NotTo(Equal(before.Jobs[0].Fingerprint))
			Expect(after.Jobs[1].Fingerprint).To(Equal(before.Jobs[1].Fingerprint))
			Expect(before.Jobs[0].Fingerprint).To(MatchRegexp(`^[0-9a-f]{64}$`))
		})

		It("skips a query whose every metric is excluded", func() {
			s := baseSettings()
			s.Exclude.Metrics = []string{"q_*"}
			p := planner.Build([]queries.Definition{def("q", twoValues)}, s, facts())
			Expect(p.Jobs).To(BeEmpty())
			Expect(p.Skips).To(Equal([]planner.Skip{{Query: "q", Reason: "all metrics excluded"}}))
		})
	})

	It("sets the interval to the larger of the group interval and cache_seconds", func() {
		s := baseSettings()
		s.Groups = []settings.Group{{Name: "slow", Interval: time.Minute, Queries: []string{"s*"}}}
		defs := []queries.Definition{
			def("cached", func(d *queries.Definition) { d.CacheSeconds = 120 }),
			def("quick", func(d *queries.Definition) { d.CacheSeconds = 10 }),
			def("slowcached", func(d *queries.Definition) { d.CacheSeconds = 300 }),
			def("slowplain"),
		}
		p := planner.Build(defs, s, facts())
		got := map[string]time.Duration{}
		for _, j := range p.Jobs {
			got[j.Query] = j.Interval
		}
		Expect(got).To(Equal(map[string]time.Duration{
			"cached":     120 * time.Second,
			"quick":      30 * time.Second,
			"slowcached": 300 * time.Second,
			"slowplain":  time.Minute,
		}))
	})

	It("puts a query in the first matching group, else the default interval", func() {
		s := baseSettings()
		s.Groups = []settings.Group{
			{Name: "a", Interval: time.Minute, Queries: []string{"pg_*"}},
			{Name: "b", Interval: time.Hour, Queries: []string{"pg_stat"}},
		}
		defs := []queries.Definition{def("pg_stat"), def("other")}
		p := planner.Build(defs, s, facts())
		Expect(p.Jobs).To(HaveLen(2))
		Expect(p.Jobs[0].Query).To(Equal("other"))
		Expect(p.Jobs[0].Group).To(Equal(""))
		Expect(p.Jobs[0].Interval).To(Equal(30 * time.Second))
		Expect(p.Jobs[1].Query).To(Equal("pg_stat"))
		Expect(p.Jobs[1].Group).To(Equal("a"))
		Expect(p.Jobs[1].Interval).To(Equal(time.Minute))
	})

	It("sorts jobs by database, then query", func() {
		defs := []queries.Definition{
			def("b", func(d *queries.Definition) { d.TargetDatabases = []string{"app", "postgres"} }),
			def("a", func(d *queries.Definition) { d.TargetDatabases = []string{"postgres"} }),
		}
		p := planner.Build(defs, baseSettings(), facts())
		Expect(jobDBs(p)).To(Equal([]string{"b@app", "a@postgres", "b@postgres"}))
		Expect(p.Jobs[0].Def.Key).To(Equal("b"))
	})
})

var _ = Describe("EffectiveInterval", func() {
	s := baseSettings()
	s.Groups = []settings.Group{{Name: "slow", Interval: time.Minute, Queries: []string{"slow_*"}}}

	It("uses the default interval and no group when none matches", func() {
		d := def("fast")
		g, i := planner.EffectiveInterval(&d, s)
		Expect(g).To(BeEmpty())
		Expect(i).To(Equal(30 * time.Second))
	})

	It("uses the group's interval", func() {
		d := def("slow_one")
		g, i := planner.EffectiveInterval(&d, s)
		Expect(g).To(Equal("slow"))
		Expect(i).To(Equal(time.Minute))
	})

	It("raises the interval to cache_seconds", func() {
		d := def("cached", func(d *queries.Definition) { d.CacheSeconds = 300 })
		_, i := planner.EffectiveInterval(&d, s)
		Expect(i).To(Equal(5 * time.Minute))
	})
})

var _ = Describe("Build with excluded metrics", func() {
	skips := func(d queries.Definition, s settings.Settings) []planner.Skip {
		return planner.Build([]queries.Definition{d}, s, facts("app")).Skips
	}

	It("skips a query only when every value metric is excluded", func() {
		d := def("probe")
		s := baseSettings()
		Expect(skips(d, s)).To(BeEmpty())
		s.Exclude.Metrics = []string{"probe_value"}
		Expect(skips(d, s)).To(Equal([]planner.Skip{{Query: "probe", Reason: planner.ReasonAllMetrics}}))
	})

	It("ignores a value column without a metric", func() {
		d := def("probe", func(d *queries.Definition) {
			d.Columns["bare"] = queries.Column{Name: "bare", Role: queries.RoleValue}
		})
		s := baseSettings()
		s.Exclude.Metrics = []string{"probe_value"}
		Expect(skips(d, s)).To(Equal([]planner.Skip{{Query: "probe", Reason: planner.ReasonAllMetrics}}))
	})

	It("does not skip a query without value columns", func() {
		d := def("labels", func(d *queries.Definition) { delete(d.Columns, "value") })
		s := baseSettings()
		s.Exclude.Metrics = []string{"*"}
		Expect(skips(d, s)).To(BeEmpty())
	})
})

var _ = Describe("BuildEvents", func() {
	event := func(q sources.EventQuery) events.Definition {
		q.Query, q.TimestampColumn, q.Interval, q.Tolerance = "SELECT now() AS ts", "ts", time.Minute, time.Second
		return events.Define("ev", q, queries.Options{})
	}
	metric := func(q sources.EventQuery) queries.Definition {
		return queries.Define("ev", queries.UserQuery{
			Query: "SELECT 1", PredicateQuery: q.PredicateQuery, Primary: q.Instances != "all",
			RunOnServer: q.RunOnServer, TargetDatabases: q.TargetDatabases,
		}, queries.Options{})
	}

	It("event instances", func() {
		for _, instances := range []string{"", "primary"} {
			d := []events.Definition{event(sources.EventQuery{Instances: instances})}
			Expect(jobDBs(planner.BuildEvents(d, baseSettings(), facts()))).To(Equal([]string{"ev@postgres"}))
			replica := facts()
			replica.InRecovery = true
			p := planner.BuildEvents(d, baseSettings(), replica)
			Expect(p.Jobs).To(BeEmpty())
			Expect(p.Skips).To(Equal([]planner.Skip{{Query: "ev", Reason: planner.ReasonPrimaryOnly}}))
		}

		d := []events.Definition{event(sources.EventQuery{Instances: "all"})}
		Expect(jobDBs(planner.BuildEvents(d, baseSettings(), facts()))).To(Equal([]string{"ev@postgres"}))
		replica := facts()
		replica.InRecovery = true
		Expect(jobDBs(planner.BuildEvents(d, baseSettings(), replica))).To(Equal([]string{"ev@postgres"}))
	})

	DescribeTable("event instances: plans target_databases, runonserver and predicate_query as for a metric query",
		func(q sources.EventQuery, s settings.Settings, want []string, wantSkips []planner.Skip) {
			f := facts("app", "apple", "bpp", "postgres")
			ev := event(q)
			got := planner.BuildEvents([]events.Definition{ev}, s, f)
			m := planner.Build([]queries.Definition{metric(q)}, s, f)
			Expect(jobDBs(got)).To(Equal(want))
			Expect(jobDBs(m)).To(Equal(want))
			Expect(got.Skips).To(Equal(wantSkips))
			Expect(m.Skips).To(Equal(wantSkips))
			for _, j := range got.Jobs {
				Expect(j.Event).To(Equal(&ev))
				Expect(j.Def.Predicate).To(Equal(q.PredicateQuery))
				Expect(j.Interval).To(Equal(time.Minute))
				Expect(j.Fingerprint).To(Equal(ev.Fingerprint))
			}
		},
		Entry("default database", sources.EventQuery{}, baseSettings(), []string{"ev@postgres"}, []planner.Skip(nil)),
		Entry("star", sources.EventQuery{TargetDatabases: []string{"*"}}, baseSettings(),
			[]string{"ev@app", "ev@apple", "ev@bpp", "ev@postgres"}, []planner.Skip(nil)),
		Entry("prefix", sources.EventQuery{TargetDatabases: []string{"app*"}}, baseSettings(), []string{"ev@app", "ev@apple"}, []planner.Skip(nil)),
		Entry("class", sources.EventQuery{TargetDatabases: []string{"[ab]pp"}}, baseSettings(), []string{"ev@app", "ev@bpp"}, []planner.Skip(nil)),
		Entry("literal absent from facts", sources.EventQuery{TargetDatabases: []string{"ghost"}}, baseSettings(), []string{"ev@ghost"}, []planner.Skip(nil)),
		Entry("literal and glob without duplicates", sources.EventQuery{TargetDatabases: []string{"app", "app*"}}, baseSettings(),
			[]string{"ev@app", "ev@apple"}, []planner.Skip(nil)),
		Entry("glob matching nothing", sources.EventQuery{TargetDatabases: []string{"zz*"}}, baseSettings(),
			[]string(nil), []planner.Skip{{Query: "ev", Reason: planner.ReasonNoDatabase}}),
		Entry("excluded databases and maxDatabases", sources.EventQuery{TargetDatabases: []string{"*"}},
			func() settings.Settings {
				s := baseSettings()
				s.Exclude.Databases = []string{"bpp"}
				s.Limits.MaxDatabases = 2
				return s
			}(),
			[]string{"ev@app", "ev@apple"}, []planner.Skip{
				{Query: "ev", Database: "bpp", Reason: planner.ReasonExcludedDatabase},
				{Query: "ev", Database: "postgres", Reason: planner.ReasonMaxDatabases},
			}),
		Entry("runonserver matching", sources.EventQuery{RunOnServer: ">=17.0.0"}, baseSettings(), []string{"ev@postgres"}, []planner.Skip(nil)),
		Entry("runonserver not matching", sources.EventQuery{RunOnServer: "<17.0.0"}, baseSettings(),
			[]string(nil), []planner.Skip{{Query: "ev", Reason: planner.ReasonRunOnServer}}),
		Entry("runonserver invalid", sources.EventQuery{RunOnServer: "nope"}, baseSettings(),
			[]string(nil), []planner.Skip{{Query: "ev", Reason: planner.ReasonDisabled + `invalid runonserver "nope": improper constraint: "nope"`}}),
		Entry("predicate_query", sources.EventQuery{PredicateQuery: "SELECT true"}, baseSettings(), []string{"ev@postgres"}, []planner.Skip(nil)),
	)
})
