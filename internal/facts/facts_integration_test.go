//go:build integration

package facts_test

import (
	"context"
	"errors"
	"os"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/gabrosys/pgotlp/internal/facts"
	"github.com/gabrosys/pgotlp/internal/pg"
	"github.com/gabrosys/pgotlp/planner"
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

// serverVersion returns the first field of the server's server_version, such as 18.7.
func serverVersion(ctx context.Context) string {
	GinkgoHelper()
	conn, err := server.PlainConn(ctx, "postgres")
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(conn.Close)
	var version string
	Expect(conn.QueryRow(ctx, "SHOW server_version").Scan(&version)).To(Succeed())
	return strings.Fields(version)[0]
}

var _ = Describe("Gather", func() {
	It("reads the version, the recovery state and the connectable databases", func(ctx SpecContext) {
		pool := pg.NewPool(server.MonitorConfig(GinkgoT().TempDir()), 1, nil, 0)
		DeferCleanup(pool.Close)
		conn, release, err := pool.AcquireWithin(ctx, "postgres", 0)
		Expect(err).NotTo(HaveOccurred())
		defer release()

		f, err := facts.Gather(ctx, conn)
		Expect(err).NotTo(HaveOccurred())
		major, minor, ok := strings.Cut(serverVersion(ctx), ".")
		Expect(ok).To(BeTrue())
		Expect(f.Version.String()).To(Equal(major + ".0." + minor))
		Expect(f.InRecovery).To(BeFalse())
		Expect(f.Databases).To(Equal([]string{"app", "postgres"}))
		Expect(f.WALSegmentSize).To(Equal(16777216.0))
	})

	gather := func(ctx SpecContext) planner.Facts {
		GinkgoHelper()
		pool := pg.NewPool(server.MonitorConfig(GinkgoT().TempDir()), 1, nil, 0)
		DeferCleanup(pool.Close)
		conn, release, err := pool.AcquireWithin(ctx, "postgres", 0)
		Expect(err).NotTo(HaveOccurred())
		defer release()
		f, err := facts.Gather(ctx, conn)
		Expect(err).NotTo(HaveOccurred())
		return f
	}

	It("gathers the five checks as the monitoring role", func(ctx SpecContext) {
		Expect(gather(ctx).Checks).To(Equal(map[string]bool{
			"pg_monitor":          true,
			"read_only":           true,
			"track_io_timing":     false,
			"track_wal_io_timing": false,
			"track_functions":     false,
			"superuser":           false,
		}))
	})

	It("checks read_only on the engine's transactions while the server's default_transaction_read_only is off", func(ctx SpecContext) {
		plain, err := server.PlainConn(ctx, "postgres")
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func(ctx SpecContext) { Expect(plain.Close(ctx)).To(Succeed()) })
		var serverValue string
		Expect(plain.QueryRow(ctx, "SHOW default_transaction_read_only").Scan(&serverValue)).To(Succeed())
		Expect(serverValue).To(Equal("off"))

		Expect(gather(ctx).Checks).To(HaveKeyWithValue("read_only", true))
	})

	It("reports the settings that are on", func(ctx SpecContext) {
		role := pgtest.MonitorUser
		Expect(server.Exec(ctx, "ALTER ROLE "+role+" SET track_io_timing = on")).To(Succeed())
		Expect(server.Exec(ctx, "ALTER ROLE "+role+" SET track_wal_io_timing = on")).To(Succeed())
		Expect(server.Exec(ctx, "ALTER ROLE "+role+" SET track_functions = 'pl'")).To(Succeed())
		DeferCleanup(func(ctx SpecContext) {
			Expect(server.Exec(ctx, "ALTER ROLE "+role+" RESET ALL")).To(Succeed())
		})

		Expect(gather(ctx).Checks).To(Equal(map[string]bool{
			"pg_monitor":          true,
			"read_only":           true,
			"track_io_timing":     true,
			"track_wal_io_timing": true,
			"track_functions":     true,
			"superuser":           false,
		}))
	})

	It("omits only the check whose setting does not exist and still gathers the facts", func(ctx SpecContext) {
		pool := pg.NewPool(server.MonitorConfig(GinkgoT().TempDir()), 1, nil, 0)
		DeferCleanup(pool.Close)
		conn, release, err := pool.AcquireWithin(ctx, "postgres", 0)
		Expect(err).NotTo(HaveOccurred())
		defer release()

		f, err := facts.GatherWith(ctx, conn, map[string]string{
			"track_io_timing":     "track_io_timing",
			"track_wal_io_timing": "no_such_setting",
		})
		Expect(err).NotTo(HaveOccurred())
		Expect(f.Checks).To(HaveKeyWithValue("track_io_timing", false))
		Expect(f.Checks).NotTo(HaveKey("track_wal_io_timing"))
		Expect(f.Checks).To(HaveKey("pg_monitor"))
		Expect(f.Databases).To(Equal([]string{"app", "postgres"}))
	})

	It("returns a wrapped error when the context is cancelled", func(ctx SpecContext) {
		pool := pg.NewPool(server.MonitorConfig(GinkgoT().TempDir()), 1, nil, 0)
		DeferCleanup(pool.Close)
		conn, release, err := pool.AcquireWithin(ctx, "postgres", 0)
		Expect(err).NotTo(HaveOccurred())
		defer release()

		cancelled, cancel := context.WithCancel(ctx)
		cancel()
		_, err = facts.Gather(cancelled, conn)
		Expect(err).To(MatchError(context.Canceled))
	})

	// renameBad renames a database from a SQL_ASCII database, whose sessions pass bytes above 127 unchecked
	// (PostgreSQL 18, "Character Set Support"); the docker exec API cannot carry such a byte in an argument.
	// from and to are SQL expressions.
	renameBad := func(from, to string) string {
		return "SET client_encoding = 'SQL_ASCII'; DO $$ BEGIN EXECUTE format('ALTER DATABASE %I RENAME TO %I', " +
			from + ", " + to + "); END $$"
	}

	It("skips connectable databases whose names are not valid UTF-8", func(ctx SpecContext) {
		const (
			plain   = "'bad' || chr(255) || 'name'"
			control = "'bad' || chr(9) || '\"name' || chr(255)"
		)
		Expect(server.Exec(ctx, "CREATE DATABASE sqlascii TEMPLATE template0 ENCODING 'SQL_ASCII' LOCALE_PROVIDER libc LOCALE 'C'")).To(Succeed())
		Expect(server.Exec(ctx, "CREATE DATABASE badname")).To(Succeed())
		Expect(server.Exec(ctx, "CREATE DATABASE badname2")).To(Succeed())
		renamed := false
		DeferCleanup(func(ctx SpecContext) {
			var errs error
			if renamed {
				errs = errors.Join(
					server.ExecIn(ctx, "sqlascii", renameBad(plain, "'badname'")),
					server.ExecIn(ctx, "sqlascii", renameBad(control, "'badname2'")))
			}
			errs = errors.Join(errs,
				server.Exec(ctx, "DROP DATABASE IF EXISTS badname"),
				server.Exec(ctx, "DROP DATABASE IF EXISTS badname2"),
				server.Exec(ctx, "DROP DATABASE sqlascii"))
			Expect(errs).NotTo(HaveOccurred())
		})
		Expect(server.ExecIn(ctx, "sqlascii", renameBad("'badname'", plain))).To(Succeed())
		Expect(server.ExecIn(ctx, "sqlascii", renameBad("'badname2'", control))).To(Succeed())
		renamed = true

		f := gather(ctx)
		Expect(f.Databases).To(Equal([]string{"app", "postgres", "sqlascii"}))
		Expect(f.SkippedDatabases).To(Equal([]string{`"bad\t\"name\xff"`, `"bad\xffname"`}))
	})
})
