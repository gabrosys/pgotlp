//go:build integration

package pg_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/gabrosys/pgotlp/internal/logtest"
	"github.com/gabrosys/pgotlp/internal/pg"
	"github.com/gabrosys/pgotlp/planner"
	"github.com/gabrosys/pgotlp/test/pgtest"
)

const (
	watchFailed    = "the watch of the kept connections failed"
	watchRecovered = "the watch of the kept connections recovered"
	// ownerRole owns the databases it drops and is no superuser.
	ownerRole = "database_owner"
)

var _ = Describe("Pool with a watch", func() {
	var (
		pool  *pg.Pool
		logs  *logtest.Recorder
		plain *pgx.Conn
	)

	newPool := func(ctx context.Context, change func(*pg.Config)) {
		GinkgoHelper()
		cfg := server.MonitorConfig(GinkgoT().TempDir())
		cfg.QueryTimeout, cfg.LockTimeout = 10*time.Second, time.Second
		cfg.WatchDatabase = "postgres"
		if change != nil {
			change(&cfg)
		}
		var logger *slog.Logger
		logs, logger = logtest.NewAt(slog.LevelInfo)
		pool = pg.NewPool(cfg, 3, logger, 2*time.Second)
		DeferCleanup(pool.Close)
		plain = plainConn(ctx)
	}
	logged := func(message string) int {
		return len(slices.DeleteFunc(logs.Lines(), func(l string) bool { return !strings.Contains(l, message) }))
	}
	// sessions counts the sessions of the pool on the server.
	sessions := func(ctx context.Context) (n int) {
		GinkgoHelper()
		Expect(plain.QueryRow(ctx, "SELECT count(*) FROM pg_stat_activity WHERE application_name = 'pgotlp'").Scan(&n)).To(Succeed())
		return n
	}
	// watchPID returns the backend of the watch once it is open and has read.
	watchPID := func(ctx context.Context) (pid uint32) {
		GinkgoHelper()
		Eventually(func(g Gomega) {
			g.Expect(plain.QueryRow(ctx, `SELECT pid FROM pg_stat_activity WHERE application_name = 'pgotlp'
				AND state = 'idle' AND query = 'rollback'`).Scan(&pid)).To(Succeed())
		}).WithTimeout(10 * time.Second).WithPolling(50 * time.Millisecond).Should(Succeed())
		return pid
	}
	// run runs one query on the lane of database, keeps the connection and returns its backend.
	run := func(ctx context.Context, database string) uint32 {
		GinkgoHelper()
		conn, release, err := pool.AcquireShared(ctx, pg.Lane{Database: database}, 10*time.Second)
		Expect(err).NotTo(HaveOccurred())
		defer release(true)
		return backendPID(ctx, conn)
	}
	// owned creates the database wanted for ownerRole and returns a session of that role.
	owned := func(ctx context.Context) *pgx.Conn {
		GinkgoHelper()
		for _, sql := range []string{
			"CREATE ROLE " + ownerRole + " LOGIN CREATEDB PASSWORD '" + pgtest.MonitorPassword + "'",
			"CREATE DATABASE wanted OWNER " + ownerRole,
		} {
			Expect(server.Exec(ctx, sql)).To(Succeed())
		}
		DeferCleanup(func(ctx SpecContext) {
			for _, name := range []string{"wanted", "wanted_new"} {
				Expect(server.Exec(ctx, "DROP DATABASE IF EXISTS "+name+" WITH (FORCE)")).To(Succeed())
			}
			Expect(server.Exec(ctx, "DROP OWNED BY "+ownerRole)).To(Succeed())
			Expect(server.Exec(ctx, "DROP ROLE "+ownerRole)).To(Succeed())
		})
		cc := plain.Config()
		cc.User, cc.Password, cc.Database = ownerRole, pgtest.MonitorPassword, "app"
		conn, err := pgx.ConnectConfig(ctx, cc)
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(conn.Close, context.WithoutCancel(ctx))
		return conn
	}

	Describe("kept connection of a lane", func() {
		It("stays open after CloseIdle and for more than 3 s, and is replaced when its backend was terminated", func(ctx SpecContext) {
			newPool(ctx, nil)
			pid := run(ctx, "app")
			pool.CloseIdle(ctx, pg.Lane{Database: "app"})
			time.Sleep(4 * time.Second)
			Expect(run(ctx, "app")).To(Equal(pid))

			Expect(server.Exec(ctx, fmt.Sprintf("SELECT pg_terminate_backend(%d, 5000)", pid))).To(Succeed())
			Expect(run(ctx, "app")).NotTo(Equal(pid))
		}, SpecTimeout(30*time.Second))

		It("closes after its idle limit, and at the release after its age limit", func(ctx SpecContext) {
			newPool(ctx, nil)
			Expect(pool.Kept()).To(Equal([2]time.Duration{10 * time.Minute, time.Minute}))
			pool.SetKept(2*time.Second, time.Hour)
			pid := run(ctx, "app")
			time.Sleep(2 * time.Second)
			Expect(run(ctx, "app")).To(Equal(pid), "an idle connection past its age still serves one run")
			Expect(pool.FreeSlots()).To(Equal(2))

			pool.SetKept(time.Hour, 500*time.Millisecond)
			run(ctx, "app")
			Expect(pool.FreeSlots()).To(Equal(1))
			Eventually(pool.FreeSlots).WithTimeout(3 * time.Second).WithPolling(20 * time.Millisecond).Should(Equal(2))
		}, SpecTimeout(30*time.Second))
	})

	Describe("kept connection in the way", func() {
		DescribeTable("of the owner's statement leaves the database",
			func(ctx SpecContext, sql string) {
				newPool(ctx, nil)
				owner := owned(ctx)
				Expect(server.Exec(ctx, `COPY (SELECT 1) TO PROGRAM 'cat >/dev/null; mkdir -p /tmp/other_space'`)).To(Succeed())
				Expect(server.Exec(ctx, "CREATE TABLESPACE other_space OWNER "+ownerRole+" LOCATION '/tmp/other_space'")).To(Succeed())
				DeferCleanup(func(ctx SpecContext) {
					Expect(server.Exec(ctx, "ALTER DATABASE wanted SET TABLESPACE pg_default")).To(Or(Succeed(), MatchError(ContainSubstring("does not exist"))))
					Expect(server.Exec(ctx, "DROP TABLESPACE other_space")).To(Succeed())
				})
				run(ctx, "wanted")
				other := run(ctx, "app")
				_, err := owner.Exec(ctx, sql)
				Expect(err).NotTo(HaveOccurred())
				Expect(run(ctx, "app")).To(Equal(other), "the connection to another database stays")
			},
			Entry("DROP DATABASE", "DROP DATABASE wanted", SpecTimeout(time.Minute)),
			Entry("a rename", "ALTER DATABASE wanted RENAME TO wanted_new", SpecTimeout(time.Minute)),
			Entry("a move to another tablespace", "ALTER DATABASE wanted SET TABLESPACE other_space", SpecTimeout(time.Minute)),
			Entry("a copy", "CREATE DATABASE wanted_new TEMPLATE wanted", SpecTimeout(time.Minute)),
		)

		It("leaves it also while runs follow each other without a pause", func(ctx SpecContext) {
			newPool(ctx, nil)
			owner := owned(ctx)
			pid := run(ctx, "wanted")
			var runs, moved atomic.Int32
			ended := make(chan error, 1)
			go func() {
				for {
					conn, release, err := pool.AcquireShared(ctx, pg.Lane{Database: "wanted"}, time.Second)
					if err != nil {
						ended <- err
						return
					}
					if conn.PgConn().PID() != pid {
						moved.Add(1)
					}
					_, err = conn.Exec(ctx, "SELECT pg_sleep(0.05)")
					release(err == nil)
					runs.Add(1)
				}
			}()
			Eventually(runs.Load).WithTimeout(5 * time.Second).Should(BeNumerically(">", 5))
			Expect(moved.Load()).To(BeZero())
			_, err := owner.Exec(ctx, "DROP DATABASE wanted")
			Expect(err).NotTo(HaveOccurred())
			Eventually(ended).WithTimeout(10 * time.Second).Should(Receive(MatchError(pg.ErrConnect)))
		}, SpecTimeout(time.Minute))

		It("keeps the only connection of the pool again after the statement", func(ctx SpecContext) {
			newPool(ctx, nil)
			owner := owned(ctx)
			run(ctx, "wanted")
			_, err := owner.Exec(ctx, "CREATE DATABASE wanted_new TEMPLATE wanted")
			Expect(err).NotTo(HaveOccurred())
			Eventually(func() bool {
				pid := run(ctx, "wanted")
				time.Sleep(200 * time.Millisecond)
				return run(ctx, "wanted") == pid
			}).WithTimeout(5 * time.Second).WithPolling(time.Second).Should(BeTrue())
		}, SpecTimeout(time.Minute))

		It("leaves it when the watch is connected to that database too", func(ctx SpecContext) {
			newPool(ctx, func(c *pg.Config) { c.WatchDatabase = "wanted" })
			owner := owned(ctx)
			run(ctx, "wanted")
			watchPID(ctx)
			_, err := owner.Exec(ctx, "DROP DATABASE wanted")
			Expect(err).NotTo(HaveOccurred())
		}, SpecTimeout(time.Minute))

		It("leaves it when the watch's backend ends just before", func(ctx SpecContext) {
			newPool(ctx, nil)
			owner := owned(ctx)
			run(ctx, "wanted")
			Expect(server.Exec(ctx, fmt.Sprintf("SELECT pg_terminate_backend(%d, 5000)", watchPID(ctx)))).To(Succeed())
			_, err := owner.Exec(ctx, "DROP DATABASE wanted")
			Expect(err).NotTo(HaveOccurred())
		}, SpecTimeout(time.Minute))
	})

	It("closes the kept connection of a superuser, and the next run is refused", func(ctx SpecContext) {
		newPool(ctx, nil)
		run(ctx, "app")
		watchPID(ctx)
		DeferCleanup(func(ctx SpecContext) {
			Expect(server.Exec(ctx, "ALTER ROLE "+pgtest.MonitorUser+" NOSUPERUSER")).To(Succeed())
		})
		Expect(server.Exec(ctx, "ALTER ROLE "+pgtest.MonitorUser+" SUPERUSER")).To(Succeed())
		Eventually(pool.FreeSlots).WithTimeout(4 * time.Second).WithPolling(20 * time.Millisecond).Should(Equal(2))
		_, _, err := pool.AcquireShared(ctx, pg.Lane{Database: "app"}, time.Second)
		Expect(err).To(MatchError(planner.ErrSuperuser))
	}, SpecTimeout(time.Minute))

	It("closes a connection in use when the watch fails after its run, so no run reuses that of a superuser", func(ctx SpecContext) {
		newPool(ctx, nil)
		lane := pg.Lane{Database: "app"}
		conn, release, err := pool.AcquireShared(ctx, lane, time.Second)
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func(ctx SpecContext) {
			Expect(server.Exec(ctx, "ALTER ROLE "+pgtest.MonitorUser+" NOSUPERUSER")).To(Succeed())
		})
		Expect(server.Exec(ctx, "ALTER ROLE "+pgtest.MonitorUser+" SUPERUSER")).To(Succeed())
		// Within the 3 s in which a pool without a watch would keep it.
		Eventually(pool.Unwatched).WithTimeout(2500 * time.Millisecond).WithPolling(20 * time.Millisecond).Should(BeTrue())
		release(true)
		Expect(conn.IsClosed()).To(BeTrue())
		_, _, err = pool.AcquireShared(ctx, lane, time.Second)
		Expect(err).To(MatchError(planner.ErrSuperuser))
	}, SpecTimeout(time.Minute))

	It("reads the locks without the operators another role made in public, in a read-only transaction", func(ctx SpecContext) {
		DeferCleanup(func(ctx SpecContext) {
			Expect(server.Exec(ctx, "DROP OWNED BY other_role CASCADE")).To(Succeed())
			Expect(server.Exec(ctx, "DROP ROLE other_role")).To(Succeed())
		})
		for _, sql := range []string{
			"CREATE ROLE other_role",
			"GRANT CREATE ON SCHEMA public TO other_role",
			`SET ROLE other_role;
			CREATE SEQUENCE public.calls;
			GRANT ALL ON public.calls TO PUBLIC;
			CREATE FUNCTION public.note_eq(oid, regclass) RETURNS boolean LANGUAGE plpgsql COST 0.0000001
				AS 'BEGIN PERFORM nextval(''public.calls''); RETURN oideq($1, $2); END';
			CREATE OPERATOR public.= (LEFTARG = oid, RIGHTARG = regclass, FUNCTION = public.note_eq)`,
		} {
			Expect(server.Exec(ctx, sql)).To(Succeed())
		}
		newPool(ctx, nil)
		run(ctx, "app")
		watchPID(ctx)
		time.Sleep(2 * time.Second)
		Expect(logged(watchFailed)).To(BeZero(), "a call would fail in the read-only transaction")
		conn, err := server.PlainConn(ctx, "postgres")
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(conn.Close, context.WithoutCancel(ctx))
		var called bool
		Expect(conn.QueryRow(ctx, "SELECT is_called FROM public.calls").Scan(&called)).To(Succeed())
		Expect(called).To(BeFalse())
	}, SpecTimeout(time.Minute))

	It("survives a log handler that panics at every record", func(ctx SpecContext) {
		cfg := server.MonitorConfig(GinkgoT().TempDir())
		cfg.WatchDatabase = "watched_later"
		DeferCleanup(func(ctx SpecContext) {
			Expect(server.Exec(ctx, "DROP DATABASE IF EXISTS watched_later WITH (FORCE)")).To(Succeed())
		})
		handler := &panicHandler{}
		pool = pg.NewPool(cfg, 3, slog.New(handler), 2*time.Second)
		DeferCleanup(pool.Close)
		_, release, err := pool.AcquireShared(ctx, pg.Lane{Database: "app"}, time.Second)
		Expect(err).NotTo(HaveOccurred())
		defer release(false)
		Eventually(pool.Unwatched).WithTimeout(5 * time.Second).Should(BeTrue())
		Expect(server.Exec(ctx, "CREATE DATABASE watched_later")).To(Succeed())
		Eventually(pool.Unwatched).WithTimeout(10 * time.Second).Should(BeFalse())
		Eventually(handler.seen.Load).WithTimeout(time.Second).Should(BeNumerically(">=", 2), "the warning and the recovery")
	}, SpecTimeout(time.Minute))

	Describe("failed watch", func() {
		DescribeTable("closes the idle connections, warns once, and keeps connections again once the cause is gone",
			func(ctx SpecContext, within time.Duration, breakWatch func(ctx context.Context, watch uint32) (repair func())) {
				newPool(ctx, func(c *pg.Config) {
					read := c.ReadFile
					if read == nil {
						read = os.ReadFile
					}
					c.ReadFile = func(name string) ([]byte, error) {
						if f := passwordFile.Load(); f != nil {
							return (*f)()
						}
						return read(name)
					}
				})
				DeferCleanup(func() { passwordFile.Store(nil) })
				pool.SetMaxIdle(100 * time.Millisecond)
				run(ctx, "app")
				repair := breakWatch(ctx, watchPID(ctx))
				Eventually(pool.FreeSlots).WithTimeout(within).WithPolling(20 * time.Millisecond).Should(Equal(2))
				Expect(logged(watchFailed)).To(Equal(1))

				repair()
				Eventually(func() int { return logged(watchRecovered) }).
					WithTimeout(10 * time.Second).WithPolling(20 * time.Millisecond).Should(Equal(1))
				pid := run(ctx, "app")
				time.Sleep(time.Second)
				Expect(run(ctx, "app")).To(Equal(pid))
				Expect(logged(watchFailed)).To(Equal(1))
			},
			Entry("after its backend was terminated", 8*time.Second, func(ctx context.Context, watch uint32) func() {
				Expect(server.Exec(ctx, fmt.Sprintf("SELECT pg_terminate_backend(%d, 5000)", watch))).To(Succeed())
				return func() {}
			}, SpecTimeout(time.Minute)),
			Entry("when its backend stops answering", 8*time.Second, func(ctx context.Context, watch uint32) func() {
				signalBackend(ctx, "STOP", watch)
				DeferCleanup(func(ctx SpecContext) { signalBackend(ctx, "CONT", watch) })
				return func() {}
			}, SpecTimeout(time.Minute)),
			// The watch reads the file only when it connects anew, after 10 s.
			Entry("when its password file can't be read", 16*time.Second, func(context.Context, uint32) func() {
				f := func() ([]byte, error) { return nil, errors.New("no such file") }
				passwordFile.Store(&f)
				return func() { passwordFile.Store(nil) }
			}, SpecTimeout(time.Minute)),
			Entry("when reading its password file panics", 16*time.Second, func(context.Context, uint32) func() {
				f := func() ([]byte, error) { panic("the reader broke") }
				passwordFile.Store(&f)
				return func() { passwordFile.Store(nil) }
			}, SpecTimeout(time.Minute)),
		)

		It("closes connections after their runs, as without a watch", func(ctx SpecContext) {
			newPool(ctx, func(c *pg.Config) { c.WatchDatabase = "no_such_database" })
			pool.SetMaxIdle(100 * time.Millisecond)
			run(ctx, "app")
			Eventually(pool.Unwatched).WithTimeout(5 * time.Second).WithPolling(20 * time.Millisecond).Should(BeTrue())
			pid := run(ctx, "app")
			Eventually(pool.FreeSlots).WithTimeout(2 * time.Second).WithPolling(20 * time.Millisecond).Should(Equal(2))
			Expect(run(ctx, "app")).NotTo(Equal(pid))
		}, SpecTimeout(time.Minute))

		It("lets a smart shutdown end within 20 s, and keeps connections again after the start", func(ctx SpecContext) {
			newPool(ctx, nil)
			run(ctx, "app")
			watchPID(ctx)
			Expect(plain.Close(ctx)).To(Succeed())
			DeferCleanup(server.StartServer)
			Expect(server.Exec(ctx, "CHECKPOINT")).To(Succeed())
			Expect(server.StopServerSmart(ctx)).To(Succeed())
			Eventually(func() bool { return server.Running(ctx) }).
				WithTimeout(20 * time.Second).WithPolling(250 * time.Millisecond).Should(BeFalse())
			Expect(server.StartServer(ctx)).To(Succeed())
			Eventually(func() int { return logged(watchRecovered) }).
				WithTimeout(10 * time.Second).WithPolling(20 * time.Millisecond).Should(Equal(1))
			pid := run(ctx, "app")
			time.Sleep(time.Second)
			Expect(run(ctx, "app")).To(Equal(pid))
		}, SpecTimeout(2*time.Minute))
	})

	It("counts the watch in the connection cap", func(ctx SpecContext) {
		Expect(server.Exec(ctx, "ALTER ROLE "+pgtest.MonitorUser+" CONNECTION LIMIT 4")).To(Succeed()) // plain has the fourth
		DeferCleanup(func(ctx SpecContext) {
			Expect(server.Exec(ctx, "ALTER ROLE "+pgtest.MonitorUser+" CONNECTION LIMIT -1")).To(Succeed())
		})
		newPool(ctx, nil)
		_, releaseSlow, err := pool.AcquireShared(ctx, pg.Lane{Database: "app", Slow: true}, time.Second)
		Expect(err).NotTo(HaveOccurred())
		_, _, err = pool.AcquireShared(ctx, pg.Lane{Database: "postgres", Slow: true}, 200*time.Millisecond)
		Expect(err).To(MatchError(pg.ErrNoSlot), "slow lanes hold one of the two")
		_, release, err := pool.AcquireShared(ctx, pg.Lane{Database: "app"}, time.Second)
		Expect(err).NotTo(HaveOccurred())
		watchPID(ctx)
		Expect(sessions(ctx)).To(Equal(3))
		_, _, err = pool.AcquireShared(ctx, pg.Lane{Database: "postgres"}, 200*time.Millisecond)
		Expect(err).To(MatchError(pg.ErrNoSlot))
		Expect(logged(watchFailed)).To(BeZero())

		releaseSlow(true)
		release(true)
		pool.Close()
		Expect(sessions(ctx)).To(BeZero())
	}, SpecTimeout(time.Minute))
})

// panicHandler is a log handler that panics at every record.
type panicHandler struct{ seen atomic.Int32 }

func (*panicHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h *panicHandler) Handle(context.Context, slog.Record) error {
	h.seen.Add(1)
	panic("the log handler broke")
}
func (h *panicHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *panicHandler) WithGroup(string) slog.Handler      { return h }

// passwordFile replaces the reader of the password file while it is set.
var passwordFile atomic.Pointer[func() ([]byte, error)]
