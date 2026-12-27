//go:build integration

package pg_test

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/gabrosys/pgotlp/internal/pg"
	"github.com/gabrosys/pgotlp/planner"
	"github.com/gabrosys/pgotlp/test/pgtest"
)

var _ = Describe("Pool sessions", func() {
	var (
		cfg  pg.Config
		pool *pg.Pool
	)

	newPool := func(maxConns int) {
		pool = pg.NewPool(cfg, maxConns, nil, 0)
		pool.SetMaxIdle(time.Minute)
		DeferCleanup(pool.Close)
	}

	createRole := func(ctx SpecContext, role, options string) {
		GinkgoHelper()
		DeferCleanup(func(ctx SpecContext) { Expect(server.Exec(ctx, "DROP ROLE IF EXISTS "+role)).To(Succeed()) })
		Expect(server.Exec(ctx, "CREATE ROLE "+role+" LOGIN "+options+" PASSWORD '"+pgtest.MonitorPassword+"'")).To(Succeed())
		cfg.User = role
	}

	expectLimits := func(ctx context.Context, conn *pgx.Conn) {
		GinkgoHelper()
		for name, want := range map[string]string{
			"statement_timeout": "3s", "lock_timeout": "1s", "idle_in_transaction_session_timeout": "6s",
			"jit": "off", "max_parallel_workers_per_gather": "0",
		} {
			Expect(showSetting(ctx, conn, name)).To(Equal(want), name)
		}
	}

	BeforeEach(func() {
		cfg = server.MonitorConfig(GinkgoT().TempDir())
		cfg.QueryTimeout = 3 * time.Second
		cfg.LockTimeout = time.Second
	})

	Describe("limits at connect", func() {
		It("hold outside a transaction, and again after a query changed them", func(ctx SpecContext) {
			newPool(1)
			lane := pg.Lane{Database: "app"}
			conn, release, err := pool.AcquireShared(ctx, lane, 0)
			Expect(err).NotTo(HaveOccurred())
			pid := backendPID(ctx, conn)
			expectLimits(ctx, conn)
			for name, value := range map[string]string{
				"statement_timeout": "0", "lock_timeout": "0", "idle_in_transaction_session_timeout": "0",
				"jit": "on", "max_parallel_workers_per_gather": "2",
			} {
				_, err := conn.Exec(ctx, "SELECT set_config($1, $2, false)", name, value)
				Expect(err).NotTo(HaveOccurred())
			}
			release(true)

			conn, release, err = pool.AcquireShared(ctx, lane, 0)
			Expect(err).NotTo(HaveOccurred())
			defer release(false)
			Expect(backendPID(ctx, conn)).To(Equal(pid))
			expectLimits(ctx, conn)
		})

		It("win over the settings of the role", func(ctx SpecContext) {
			createRole(ctx, "pgotlp_limits_role", "")
			Expect(server.Exec(ctx, "ALTER ROLE pgotlp_limits_role SET statement_timeout = '7s'")).To(Succeed())
			newPool(1)
			conn, release, err := pool.AcquireNow(ctx, "app")
			Expect(err).NotTo(HaveOccurred())
			defer release()
			expectLimits(ctx, conn)
		})
	})

	Describe("without the limits", func() {
		It("show the server's values and those of the role, and are closed by the release", func(ctx SpecContext) {
			createRole(ctx, "pgotlp_limits_role", "")
			Expect(server.Exec(ctx, "ALTER ROLE pgotlp_limits_role SET statement_timeout = '7s'")).To(Succeed())
			newPool(3)
			lane := pg.Lane{Database: "app"}
			conn, release, err := pool.AcquireShared(ctx, lane, 0)
			Expect(err).NotTo(HaveOccurred())
			pid := backendPID(ctx, conn)
			release(true)

			own, releaseOwn, err := pool.AcquireUnlimited(ctx, lane, 0)
			Expect(err).NotTo(HaveOccurred())
			Expect(backendPID(ctx, own)).NotTo(Equal(pid))
			plain := plainConn(ctx)
			for _, name := range serverSettings[1:] {
				Expect(showSetting(ctx, own, name)).To(Equal(showSetting(ctx, plain, name)), name)
			}
			Expect(serverSettings[0]).To(Equal("statement_timeout"))
			Expect(showSetting(ctx, own, "statement_timeout")).To(Equal("7s"))
			Expect(showSetting(ctx, own, "search_path")).To(Equal("pg_catalog, public, pg_temp"))
			Expect(showSetting(ctx, own, "application_name")).To(Equal("pgotlp"))
			releaseOwn()
			Expect(own.IsClosed()).To(BeTrue())

			conn, release, err = pool.AcquireShared(ctx, lane, 0)
			Expect(err).NotTo(HaveOccurred())
			Expect(backendPID(ctx, conn)).To(Equal(pid))
			release(false)
			Expect(pool.FreeSlots()).To(Equal(3))
		})

		It("count for the slow lanes", func(ctx SpecContext) {
			newPool(3)
			_, releaseApp, err := pool.AcquireUnlimited(ctx, pg.Lane{Database: "app", Slow: true}, 0)
			Expect(err).NotTo(HaveOccurred())
			_, releasePostgres, err := pool.AcquireShared(ctx, pg.Lane{Database: "postgres", Slow: true}, 0)
			Expect(err).NotTo(HaveOccurred())
			defer releasePostgres(false)
			_, _, err = pool.AcquireUnlimited(ctx, pg.Lane{Database: "app", Slow: true}, 200*time.Millisecond)
			Expect(err).To(MatchError(pg.ErrNoSlot))

			releaseApp()
			releaseApp()
			_, releaseApp, err = pool.AcquireUnlimited(ctx, pg.Lane{Database: "app", Slow: true}, 200*time.Millisecond)
			Expect(err).NotTo(HaveOccurred())
			defer releaseApp()
			_, _, err = pool.AcquireUnlimited(ctx, pg.Lane{Database: "app", Slow: true}, 200*time.Millisecond)
			Expect(err).To(MatchError(pg.ErrNoSlot), "a second release must not count twice")
		})

		DescribeTable("take the idle connection of another lane at the cap, not the one of their own",
			func(ctx SpecContext, own pg.Lane, others ...pg.Lane) {
				// The pool walks a map, so one round can pass by chance; the first one stored comes first most often.
				for i := range 10 {
					newPool(len(others) + 1)
					var first uint32
					for n, l := range append([]pg.Lane{own}, others...) {
						conn, release, err := pool.AcquireShared(ctx, l, time.Second)
						Expect(err).NotTo(HaveOccurred())
						if n == 0 {
							first = backendPID(ctx, conn)
						}
						release(true)
					}
					_, releaseOwn, err := pool.AcquireUnlimited(ctx, own, time.Second)
					Expect(err).NotTo(HaveOccurred())
					releaseOwn()

					conn, release, err := pool.AcquireShared(ctx, own, time.Second)
					Expect(err).NotTo(HaveOccurred())
					Expect(backendPID(ctx, conn)).To(Equal(first), "round %d", i)
					release(false)
					pool.Close()
				}
			},
			Entry("another database's", pg.Lane{Database: "app"}, pg.Lane{Database: "postgres"}),
			Entry("the slow lane's of the same database", pg.Lane{Database: "app"}, pg.Lane{Database: "app", Slow: true}),
			Entry("a normal lane's, from a slow one", pg.Lane{Database: "app", Slow: true},
				pg.Lane{Database: "app"}, pg.Lane{Database: "postgres"}),
		)

		It("take the idle connection of their own lane when it is the only one", func(ctx SpecContext) {
			newPool(1)
			lane := pg.Lane{Database: "app"}
			conn, release, err := pool.AcquireShared(ctx, lane, time.Second)
			Expect(err).NotTo(HaveOccurred())
			release(true)
			_, releaseOwn, err := pool.AcquireUnlimited(ctx, lane, time.Second)
			Expect(err).NotTo(HaveOccurred())
			Expect(conn.IsClosed()).To(BeTrue())
			releaseOwn()
			Expect(pool.FreeSlots()).To(Equal(1))
		})
	})

	DescribeTable("superuser check at connect refuses every connection, and none once the role is no superuser",
		func(ctx SpecContext, setRole string) {
			const role = "pgotlp_connect_super"
			createRole(ctx, role, "SUPERUSER")
			if setRole != "" {
				Expect(server.Exec(ctx, "ALTER ROLE "+role+" SET role = '"+setRole+"'")).To(Succeed())
				Expect(server.Exec(ctx, "GRANT "+setRole+" TO "+role)).To(Succeed())
			}
			newPool(2)
			plain := plainConn(ctx)
			lane := pg.Lane{Database: "app", Slow: true}
			acquires := map[string]func() (func(), error){
				"AcquireShared": func() (func(), error) {
					_, release, err := pool.AcquireShared(ctx, lane, time.Second)
					return func() { release(false) }, err
				},
				"AcquireUnlimited": func() (func(), error) {
					_, release, err := pool.AcquireUnlimited(ctx, lane, time.Second)
					return release, err
				},
				"AcquireNow": func() (func(), error) {
					_, release, err := pool.AcquireNow(ctx, "app")
					return release, err
				},
			}
			for name, acquire := range acquires {
				_, err := acquire()
				Expect(err).To(MatchError(planner.ErrSuperuser), name)
				Expect(err).NotTo(MatchError(pg.ErrConnect), name)
				Expect(pool.FreeSlots()).To(Equal(2), name)
				var open int
				Expect(plain.QueryRow(ctx, "SELECT count(*) FROM pg_stat_activity WHERE usename = $1", role).Scan(&open)).To(Succeed())
				Expect(open).To(BeZero(), name)
			}

			Expect(server.Exec(ctx, "ALTER ROLE "+role+" NOSUPERUSER")).To(Succeed())
			for name, acquire := range acquires {
				release, err := acquire()
				Expect(err).NotTo(HaveOccurred(), name)
				release()
			}
		},
		Entry("of a superuser", ""),
		Entry("of a superuser whose settings switch to another role", pgtest.MonitorUser),
	)
})
