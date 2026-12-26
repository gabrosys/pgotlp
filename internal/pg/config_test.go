package pg_test

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/gabrosys/pgotlp/internal/pg"
	"github.com/gabrosys/pgotlp/settings"
)

var _ = Describe("GuardSQL", func() {
	It("sets the five limits for the current transaction only", func() {
		sql := pg.GuardSQL(pg.Config{QueryTimeout: 3 * time.Second, LockTimeout: time.Second})

		Expect(sql).To(HavePrefix("SELECT "))
		for _, call := range []string{
			"pg_catalog.set_config('statement_timeout', '3000', true)",
			"pg_catalog.set_config('lock_timeout', '1000', true)",
			"pg_catalog.set_config('idle_in_transaction_session_timeout', '6000', true)",
			"pg_catalog.set_config('jit', 'off', true)",
			"pg_catalog.set_config('max_parallel_workers_per_gather', '0', true)",
		} {
			Expect(sql).To(ContainSubstring(call))
		}
		Expect(strings.Count(sql, "set_config(")).To(Equal(5))
	})

	It("also reads rolsuper of the session role in the same SELECT", func() {
		sql := pg.GuardSQL(pg.Config{QueryTimeout: 3 * time.Second, LockTimeout: time.Second})

		Expect(strings.Count(sql, "SELECT ")).To(Equal(2))
		Expect(sql).To(HaveSuffix("(" + pg.SuperuserSQL + ")"))
		Expect(pg.SuperuserSQL).To(Equal("SELECT rolsuper FROM pg_catalog.pg_roles WHERE rolname = session_user"))
	})
})

var _ = Describe("FromSettings", func() {
	It("maps the connection settings, the timeouts and the read function", func() {
		c := pg.FromSettings(settings.Settings{
			Postgres: settings.Postgres{Host: "/run", Port: 5433, User: "u", PasswordFile: "/pw", SSLMode: "require"},
			Limits:   settings.Limits{QueryTimeout: 3 * time.Second, LockTimeout: time.Second},
		}, func(name string) ([]byte, error) { return []byte("read " + name), nil })
		read, err := c.ReadFile("/pw")
		Expect(err).NotTo(HaveOccurred())
		Expect(string(read)).To(Equal("read /pw"))
		c.ReadFile = nil
		Expect(c).To(Equal(pg.Config{
			Host: "/run", Port: 5433, User: "u", PasswordFile: "/pw", SSLMode: "require",
			QueryTimeout: 3 * time.Second, LockTimeout: time.Second, ConnectTimeout: 5 * time.Second,
		}))
	})
})

var _ = Describe("ConnConfig", func() {
	var (
		dir string
		cfg pg.Config
	)

	BeforeEach(func() {
		dir = GinkgoT().TempDir()
		cfg = pg.Config{
			Host:           "db.example.com",
			Port:           5433,
			User:           "monitor",
			QueryTimeout:   30 * time.Second,
			LockTimeout:    2 * time.Second,
			ConnectTimeout: 5 * time.Second,
		}
	})

	It("sets every connection key explicitly", func() {
		cc, err := pg.ConnConfig(cfg, "app")
		Expect(err).NotTo(HaveOccurred())

		Expect(cc.Host).To(Equal("db.example.com"))
		Expect(cc.Port).To(BeEquivalentTo(5433))
		Expect(cc.User).To(Equal("monitor"))
		Expect(cc.Database).To(Equal("app"))
		Expect(cc.Password).To(BeEmpty())
		Expect(cc.TLSConfig).To(BeNil())
		Expect(cc.Fallbacks).To(BeEmpty())
		Expect(cc.ConnectTimeout).To(Equal(5 * time.Second))
		Expect(cc.ValidateConnect).To(BeNil())
		Expect(cc.RuntimeParams).NotTo(HaveKey("options"))
		Expect(cc.RuntimeParams).To(HaveKeyWithValue("application_name", "pgotlp"))
		Expect(cc.RuntimeParams).NotTo(HaveKey("timezone"))
	})

	It("uses DefaultConnectTimeout when ConnectTimeout is zero", func() {
		cfg.ConnectTimeout = 0
		cc, err := pg.ConnConfig(cfg, "app")
		Expect(err).NotTo(HaveOccurred())
		Expect(pg.DefaultConnectTimeout).To(Equal(5 * time.Second))
		Expect(cc.ConnectTimeout).To(Equal(pg.DefaultConnectTimeout))
	})

	It("sends only the connection's own settings in the startup packet", func() {
		cc, err := pg.ConnConfig(cfg, "app")
		Expect(err).NotTo(HaveOccurred())

		Expect(cc.RuntimeParams).To(Equal(map[string]string{
			"application_name":            "pgotlp",
			"search_path":                 "pg_catalog, public, pg_temp",
			"standard_conforming_strings": "on",
		}))
	})

	It("cancels a statement on the server when its context ends", func() {
		cc, err := pg.ConnConfig(cfg, "app")
		Expect(err).NotTo(HaveOccurred())
		Expect(cc.BuildContextWatcherHandler).NotTo(BeNil())

		handler := cc.BuildContextWatcherHandler(&pgconn.PgConn{})
		Expect(handler).To(BeAssignableToTypeOf(&pgconn.CancelRequestContextWatcherHandler{}))
		cancel, ok := handler.(*pgconn.CancelRequestContextWatcherHandler)
		Expect(ok).To(BeTrue())
		Expect(cancel.CancelRequestDelay).To(BeZero())
		Expect(cancel.DeadlineDelay).To(Equal(2 * time.Second))
	})

	It("reads the password file at every call, trimming one trailing newline", func() {
		file := filepath.Join(dir, "password")
		cfg.PasswordFile = file

		Expect(os.WriteFile(file, []byte("first\n"), 0o600)).To(Succeed())
		cc, err := pg.ConnConfig(cfg, "app")
		Expect(err).NotTo(HaveOccurred())
		Expect(cc.Password).To(Equal("first"))

		Expect(os.WriteFile(file, []byte("second\n\n"), 0o600)).To(Succeed())
		cc, err = pg.ConnConfig(cfg, "app")
		Expect(err).NotTo(HaveOccurred())
		Expect(cc.Password).To(Equal("second\n"))
	})

	It("fails when the password file cannot be read", func() {
		cfg.PasswordFile = filepath.Join(dir, "missing")
		_, err := pg.ConnConfig(cfg, "app")
		Expect(err).To(MatchError(os.ErrNotExist))
	})

	It("quotes values with spaces, quotes and backslashes", func() {
		file := filepath.Join(dir, "password")
		Expect(os.WriteFile(file, []byte(`pa ss'wo\rd`+"\n"), 0o600)).To(Succeed())
		cfg.PasswordFile = file
		cfg.User = `mon itor'x\`

		cc, err := pg.ConnConfig(cfg, `my db'\ name`)
		Expect(err).NotTo(HaveOccurred())
		Expect(cc.Password).To(Equal(`pa ss'wo\rd`))
		Expect(cc.User).To(Equal(`mon itor'x\`))
		Expect(cc.Database).To(Equal(`my db'\ name`))
		Expect(cc.RuntimeParams).To(HaveKeyWithValue("application_name", "pgotlp"))
	})

	It("refuses an empty host or user", func() {
		noHost := cfg
		noHost.Host = ""
		_, err := pg.ConnConfig(noHost, "app")
		Expect(err).To(MatchError(pg.ErrInvalidConfig))

		noUser := cfg
		noUser.User = ""
		_, err = pg.ConnConfig(noUser, "app")
		Expect(err).To(MatchError(pg.ErrInvalidConfig))
	})

	DescribeTable("refuses a timeout below one millisecond, which PostgreSQL reads as disabled",
		func(query, lock time.Duration) {
			cfg.QueryTimeout, cfg.LockTimeout = query, lock
			_, err := pg.ConnConfig(cfg, "app")
			Expect(err).To(MatchError(pg.ErrInvalidConfig))
		},
		Entry("zero query timeout", time.Duration(0), time.Second),
		Entry("sub-millisecond query timeout", 999*time.Microsecond, time.Second),
		Entry("zero lock timeout", time.Second, time.Duration(0)),
		Entry("sub-millisecond lock timeout", time.Second, 999*time.Microsecond),
	)

	It("keeps the configured target and settings while PG* variables are set", func() {
		for name, value := range map[string]string{
			"PGHOST": "elsewhere", "PGPORT": "1", "PGDATABASE": "other", "PGUSER": "intruder", "PGPASSWORD": "pw",
			"PGAPPNAME": "x", "PGSSLMODE": "require", "PGTZ": "Asia/Tokyo", "PGOPTIONS": "-c work_mem=1GB",
			"PGTARGETSESSIONATTRS": "standby", "PGCONNECT_TIMEOUT": "60",
		} {
			GinkgoT().Setenv(name, value)
		}

		cc, err := pg.ConnConfig(cfg, "app")
		Expect(err).NotTo(HaveOccurred())
		Expect(cc.Host).To(Equal("db.example.com"))
		Expect(cc.Port).To(BeEquivalentTo(5433))
		Expect(cc.Database).To(Equal("app"))
		Expect(cc.User).To(Equal("monitor"))
		Expect(cc.Password).To(BeEmpty())
		Expect(cc.TLSConfig).To(BeNil())
		Expect(cc.ValidateConnect).To(BeNil())
		Expect(cc.ConnectTimeout).To(Equal(5 * time.Second))
		Expect(cc.RuntimeParams).To(Equal(map[string]string{
			"application_name":            "pgotlp",
			"search_path":                 "pg_catalog, public, pg_temp",
			"standard_conforming_strings": "on",
		}))
	})

	It("builds the same config whatever the 25 PG* variables pgx reads hold", func() {
		type view struct {
			Host, Database, User, Password, KerberosSrvName, KerberosSpn         string
			SSLNegotiation, SSLCertMode, MinProtocol, MaxProtocol, Binding, Auth string
			Port                                                                 uint16
			TLS, Validate                                                        bool
			Fallbacks                                                            int
			ConnectTimeout                                                       time.Duration
			RuntimeParams                                                        map[string]string
		}
		project := func(cc *pgx.ConnConfig) view {
			return view{
				Host: cc.Host, Database: cc.Database, User: cc.User, Password: cc.Password,
				KerberosSrvName: cc.KerberosSrvName, KerberosSpn: cc.KerberosSpn,
				SSLNegotiation: cc.SSLNegotiation, SSLCertMode: cc.SSLCertMode,
				MinProtocol: cc.MinProtocolVersion, MaxProtocol: cc.MaxProtocolVersion,
				Binding: cc.ChannelBinding, Auth: cc.RequireAuth, Port: cc.Port,
				TLS: cc.TLSConfig != nil, Validate: cc.ValidateConnect != nil, Fallbacks: len(cc.Fallbacks),
				ConnectTimeout: cc.ConnectTimeout, RuntimeParams: cc.RuntimeParams,
			}
		}
		before, err := pg.ConnConfig(cfg, "app")
		Expect(err).NotTo(HaveOccurred())

		junk := filepath.Join(dir, "junk")
		Expect(os.WriteFile(junk, []byte("junk"), 0o600)).To(Succeed())
		services := filepath.Join(dir, "services")
		Expect(os.WriteFile(services, []byte(
			"[monitor]\nhost=elsewhere\nport=1\nsslmode=require\nkrbsrvname=k\nsearch_path=evil\n"), 0o600)).To(Succeed())
		env := map[string]string{
			"PGHOST": "elsewhere", "PGPORT": "1", "PGDATABASE": "other", "PGUSER": "intruder", "PGPASSWORD": "pw",
			"PGPASSFILE": junk, "PGAPPNAME": "x", "PGCONNECT_TIMEOUT": "60", "PGSSLMODE": "require",
			"PGSSLKEY": junk, "PGSSLCERT": junk, "PGSSLCERTMODE": "require", "PGSSLSNI": "0", "PGSSLROOTCERT": junk,
			"PGSSLPASSWORD": "pw", "PGSSLNEGOTIATION": "direct", "PGTARGETSESSIONATTRS": "standby",
			"PGSERVICE": "monitor", "PGSERVICEFILE": services, "PGTZ": "Asia/Tokyo", "PGOPTIONS": "-c work_mem=1GB",
			"PGMINPROTOCOLVERSION": "3.2", "PGMAXPROTOCOLVERSION": "3.2", "PGCHANNELBINDING": "require",
			"PGREQUIREAUTH": "scram-sha-256",
		}
		Expect(env).To(HaveLen(25))
		for name, value := range env {
			GinkgoT().Setenv(name, value)
		}

		after, err := pg.ConnConfig(cfg, "app")
		Expect(err).NotTo(HaveOccurred())
		Expect(project(after)).To(Equal(project(before)))
	})

	It("names PGSERVICE when the service it names cannot be read", func() {
		GinkgoT().Setenv("PGSERVICEFILE", filepath.Join(dir, "missing"))
		GinkgoT().Setenv("PGSERVICE", "monitor")

		_, err := pg.ConnConfig(cfg, "app")
		Expect(err).To(MatchError(pg.ErrInvalidConfig))
		Expect(err).To(MatchError(ContainSubstring("PGSERVICE")))
	})

	It("uses sslmode disable when SSLMode is empty", func() {
		cc, err := pg.ConnConfig(cfg, "app")
		Expect(err).NotTo(HaveOccurred())
		Expect(cc.TLSConfig).To(BeNil())
		Expect(cc.Fallbacks).To(BeEmpty())
	})

	It("passes SSLMode to pgx", func() {
		cfg.SSLMode = "require"
		cc, err := pg.ConnConfig(cfg, "app")
		Expect(err).NotTo(HaveOccurred())
		Expect(cc.TLSConfig).NotTo(BeNil())
		Expect(cc.TLSConfig.InsecureSkipVerify).To(BeTrue())
		Expect(cc.Fallbacks).To(BeEmpty())
	})

	It("ignores ~/.pgpass, ~/.pg_service.conf and ~/.postgresql/root.crt", func() {
		home := GinkgoT().TempDir()
		GinkgoT().Setenv("HOME", home)
		Expect(os.MkdirAll(filepath.Join(home, ".postgresql"), 0o700)).To(Succeed())
		Expect(os.WriteFile(filepath.Join(home, ".pgpass"), []byte("*:*:*:*:from-pgpass\n"), 0o600)).To(Succeed())
		Expect(os.WriteFile(filepath.Join(home, ".pg_service.conf"),
			[]byte("[monitor]\nhost=elsewhere\nport=1\n"), 0o600)).To(Succeed())
		Expect(os.WriteFile(filepath.Join(home, ".postgresql", "root.crt"), []byte("junk"), 0o600)).To(Succeed())
		Expect(os.WriteFile(filepath.Join(home, ".postgresql", "postgresql.crt"), []byte("junk"), 0o600)).To(Succeed())
		Expect(os.WriteFile(filepath.Join(home, ".postgresql", "postgresql.key"), []byte("junk"), 0o600)).To(Succeed())

		cc, err := pg.ConnConfig(cfg, "app")
		Expect(err).NotTo(HaveOccurred())
		Expect(cc.Password).To(BeEmpty())
		Expect(cc.Host).To(Equal("db.example.com"))
		Expect(cc.TLSConfig).To(BeNil())
	})

	It("returns ErrInvalidConfig without any part of the connection string", func() {
		file := filepath.Join(dir, "password")
		Expect(os.WriteFile(file, []byte("hunter2-secret\n"), 0o600)).To(Succeed())
		cfg.PasswordFile = file
		cfg.Host = "leaky-host\x00"

		_, err := pg.ConnConfig(cfg, "app")
		Expect(err).To(MatchError(pg.ErrInvalidConfig))
		Expect(err.Error()).NotTo(ContainSubstring("hunter2-secret"))
		Expect(err.Error()).NotTo(ContainSubstring("leaky-host"))
		Expect(err.Error()).NotTo(ContainSubstring("monitor"))

		var parseErr *pgconn.ParseConfigError
		Expect(errors.As(err, &parseErr)).To(BeFalse())
	})
})
