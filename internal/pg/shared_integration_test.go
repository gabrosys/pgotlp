//go:build integration

package pg_test

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/gabrosys/pgotlp/internal/pg"
	"github.com/gabrosys/pgotlp/test/pgtest"
)

// signalBackend sends a signal to a backend from the server's own host.
func signalBackend(ctx context.Context, signal string, pid uint32) {
	GinkgoHelper()
	Expect(server.Exec(ctx, fmt.Sprintf("COPY (SELECT 1) TO PROGRAM 'cat >/dev/null; kill -%s %d'", signal, pid))).To(Succeed())
}

var _ = Describe("Pool with a shared connection", func() {
	var pool *pg.Pool

	newPool := func(maxConns int) {
		GinkgoHelper()
		cfg := server.MonitorConfig(GinkgoT().TempDir())
		cfg.QueryTimeout, cfg.LockTimeout = 3*time.Second, time.Second
		pool = pg.NewPool(cfg, maxConns, nil, 0)
		pool.SetMaxIdle(time.Minute) // the specs of the other rules must not race with it
		DeferCleanup(pool.Close)
	}

	shared := func(ctx context.Context, database string) (*pgx.Conn, func(bool), uint32) {
		GinkgoHelper()
		conn, release, err := pool.AcquireShared(ctx, database, 10*time.Second)
		Expect(err).NotTo(HaveOccurred())
		return conn, release, backendPID(ctx, conn)
	}

	Describe("shared connection reuse", func() {
		It("returns the kept connection of the database without the settings, the role and the locks left on it", func(ctx SpecContext) {
			newPool(2)
			conn, release, pid := shared(ctx, "app")
			workMem := showSetting(ctx, conn, "work_mem")
			_, err := conn.Exec(ctx, "SELECT set_config('work_mem', '77MB', false), set_config('search_path', 'nowhere', false), "+
				"set_config('role', 'pg_monitor', false), pg_advisory_lock(42)")
			Expect(err).NotTo(HaveOccurred())
			Expect(showSetting(ctx, conn, "role")).To(Equal("pg_monitor"))
			release(true)

			conn, release, again := shared(ctx, "app")
			defer release(false)
			Expect(again).To(Equal(pid))
			Expect(showSetting(ctx, conn, "work_mem")).To(Equal(workMem))
			Expect(showSetting(ctx, conn, "search_path")).To(Equal("pg_catalog, public, pg_temp"))
			Expect(showSetting(ctx, conn, "application_name")).To(Equal("pgotlp"))
			var user string
			var locks int
			Expect(conn.QueryRow(ctx, "SELECT current_user, (SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND pid = pg_backend_pid())").
				Scan(&user, &locks)).To(Succeed())
			Expect(user).To(Equal(pgtest.MonitorUser))
			Expect(locks).To(BeZero())
		})

		It("gives neither another database nor AcquireWithin the kept connection", func(ctx SpecContext) {
			newPool(3)
			_, release, pid := shared(ctx, "app")
			release(true)

			_, releaseOther, other := shared(ctx, "postgres")
			defer releaseOther(false)
			Expect(other).NotTo(Equal(pid))
			conn, releaseOwn, err := pool.AcquireWithin(ctx, "app", 0)
			Expect(err).NotTo(HaveOccurred())
			defer releaseOwn()
			Expect(backendPID(ctx, conn)).NotTo(Equal(pid))
		})
	})

	Describe("shared connection closing", func() {
		It("closes a connection released without keep, and one released inside a transaction", func(ctx SpecContext) {
			newPool(1)
			conn, release, _ := shared(ctx, "app")
			release(false)
			Expect(conn.IsClosed()).To(BeTrue())

			conn, release, _ = shared(ctx, "app")
			_, err := conn.Exec(ctx, "BEGIN")
			Expect(err).NotTo(HaveOccurred())
			release(true)
			Expect(conn.IsClosed()).To(BeTrue())
			Expect(pool.FreeSlots()).To(Equal(1))
		})

		It("closes a connection that has been open for 3 s, also after reuse", func(ctx SpecContext) {
			newPool(1)
			conn, release, pid := shared(ctx, "app")
			time.Sleep(1500 * time.Millisecond)
			release(true)
			Expect(conn.IsClosed()).To(BeFalse())

			conn, release, again := shared(ctx, "app")
			Expect(again).To(Equal(pid))
			time.Sleep(1600 * time.Millisecond)
			release(true)
			Expect(conn.IsClosed()).To(BeTrue())
			Expect(pool.FreeSlots()).To(Equal(1))
		})

		DescribeTable("closes the connection when a caller waits for its slot",
			func(ctx SpecContext, acquire func(context.Context) (*pgx.Conn, func(), error)) {
				newPool(1)
				conn, release, _ := shared(ctx, "app")
				done := make(chan error, 1)
				go func() {
					defer GinkgoRecover()
					_, releaseWaiter, err := acquire(ctx)
					if err == nil {
						releaseWaiter()
					}
					done <- err
				}()
				Consistently(done, 300*time.Millisecond).ShouldNot(Receive())
				release(true)
				Expect(conn.IsClosed()).To(BeTrue())
				Eventually(done, 5*time.Second).Should(Receive(BeNil()))
			},
			Entry("in AcquireShared", func(ctx context.Context) (*pgx.Conn, func(), error) {
				conn, release, err := pool.AcquireShared(ctx, "postgres", 0)
				return conn, func() { release(false) }, err
			}),
			Entry("in AcquireNow", func(ctx context.Context) (*pgx.Conn, func(), error) { return pool.AcquireNow(ctx, "app") }),
		)

		It("closes the connection when the pool was closed in between", func(ctx SpecContext) {
			newPool(1)
			conn, release, _ := shared(ctx, "app")
			pool.Close()
			release(true)
			Expect(conn.IsClosed()).To(BeTrue())
		})

		It("closes an idle connection in CloseIdle and in Close, and frees its slot", func(ctx SpecContext) {
			newPool(2)
			app, releaseApp, _ := shared(ctx, "app")
			releaseApp(true)
			postgres, releasePostgres, _ := shared(ctx, "postgres")
			releasePostgres(true)
			Expect(pool.FreeSlots()).To(BeZero())

			pool.CloseIdle(ctx, "app")
			Expect(app.IsClosed()).To(BeTrue())
			Expect(postgres.IsClosed()).To(BeFalse())
			Expect(pool.FreeSlots()).To(Equal(1))
			pool.CloseIdle(ctx, "app") // nothing is idle there

			pool.Close()
			Expect(postgres.IsClosed()).To(BeTrue())
			Expect(pool.FreeSlots()).To(Equal(2))
		})

		It("closes an idle connection by itself once it has been idle for 100 ms", func(ctx SpecContext) {
			newPool(1)
			pool.SetMaxIdle(100 * time.Millisecond)
			_, release, pid := shared(ctx, "app")
			release(true)
			// 2 s covers the end of the backend on a loaded machine.
			Eventually(pool.FreeSlots).WithTimeout(2 * time.Second).WithPolling(10 * time.Millisecond).Should(Equal(1))
			var n int
			Expect(plainConn(ctx).QueryRow(ctx, "SELECT count(*) FROM pg_stat_activity WHERE pid = $1", pid).Scan(&n)).To(Succeed())
			Expect(n).To(BeZero())
		})

		DescribeTable("returns from Close only once the idle connections are closed, also those whose idle time has ended",
			func(ctx SpecContext, pause time.Duration, databases ...string) {
				newPool(len(databases))
				pool.SetMaxIdle(100 * time.Millisecond)
				var releases []func(bool)
				for _, database := range databases {
					_, release, pid := shared(ctx, database)
					// A stopped backend never closes its socket, so the close lasts its full timeout.
					signalBackend(ctx, "STOP", pid)
					DeferCleanup(func(ctx SpecContext) { signalBackend(ctx, "CONT", pid) })
					releases = append(releases, release)
				}
				for _, release := range releases {
					release(true)
				}
				time.Sleep(pause)

				pool.Close()
				Expect(pool.FreeSlots()).To(Equal(len(databases)))
			},
			Entry("at once", time.Duration(0), "app"),
			Entry("500 ms later", 500*time.Millisecond, "app"),
			Entry("1 s later, two databases", time.Second, "app", "postgres"),
		)

		It("gives a caller at the cap the slot of another database's idle connection", func(ctx SpecContext) {
			newPool(1)
			conn, release, _ := shared(ctx, "app")
			release(true)

			start := time.Now()
			_, releaseOther, _ := shared(ctx, "postgres")
			Expect(time.Since(start)).To(BeNumerically("<", time.Second))
			Expect(conn.IsClosed()).To(BeTrue())
			releaseOther(false)
			Expect(pool.FreeSlots()).To(Equal(1))
		})
	})

	Describe("shared connection failed reset", func() {
		It("opens a new connection when the idle one's backend was terminated", func(ctx SpecContext) {
			newPool(2)
			_, release, pid := shared(ctx, "app")
			release(true)
			Expect(server.Exec(ctx, fmt.Sprintf("SELECT pg_terminate_backend(%d, 5000)", pid))).To(Succeed())

			_, release, next := shared(ctx, "app")
			defer release(false)
			Expect(next).NotTo(Equal(pid))
			Expect(pool.FreeSlots()).To(Equal(1))
		})

		It("opens a new connection when the idle one's backend doesn't answer", func(ctx SpecContext) {
			newPool(2)
			_, release, pid := shared(ctx, "app")
			release(true)
			signalBackend(ctx, "STOP", pid)
			DeferCleanup(func(ctx SpecContext) { signalBackend(ctx, "CONT", pid) })

			start := time.Now()
			_, release, next := shared(ctx, "app")
			defer release(false)
			// 2 s for the reset and 2 s until the cancelled statement's socket is closed.
			Expect(time.Since(start)).To(BeNumerically("<", 6*time.Second))
			Expect(next).NotTo(Equal(pid))
			Expect(pool.FreeSlots()).To(Equal(1))
		})
	})
})
