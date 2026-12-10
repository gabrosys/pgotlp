//go:build integration

package serverlog_test

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"

	"github.com/gabrosys/pgotlp/engine"
	"github.com/gabrosys/pgotlp/internal/serverlog"
	"github.com/gabrosys/pgotlp/settings"
	"github.com/gabrosys/pgotlp/test/otlptest"
	"github.com/gabrosys/pgotlp/test/pgtest"
)

var (
	server *pgtest.Postgres
	logDir string // the server's log_directory on the host
)

var _ = BeforeSuite(func(ctx SpecContext) {
	image := os.Getenv("POSTGRES_IMAGE")
	Expect(image).NotTo(BeEmpty(), "POSTGRES_IMAGE must name the PostgreSQL image (make test-integration sets it)")
	var err error
	logDir, err = pgtest.LogDir()
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(os.RemoveAll, logDir)

	server, err = pgtest.Start(ctx, image, pgtest.WithJSONLog(logDir, "log_statement=all", "log_checkpoints=on"))
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(func(ctx SpecContext) {
		Expect(server.Terminate(ctx)).To(Succeed())
	})
	Expect(server.Exec(ctx, "CREATE ROLE r")).To(Succeed())
}, NodeTimeout(5*time.Minute))

// memConfig is the settings document the engine runs on.
type memConfig string

func (memConfig) Name() string { return "it" }

func (c memConfig) Settings() (settings.Settings, []byte, error) {
	s, err := settings.Parse([]byte(c), "/")
	return s, []byte(c), err
}

func (memConfig) ReadFile(name string) ([]byte, error) { return os.ReadFile(filepath.Clean(name)) }

func (memConfig) Watch(ctx context.Context, _ func() []string, notify func()) error {
	notify()
	<-ctx.Done()
	return nil
}

func (memConfig) Sensitive(string) bool { return false }

// runEngine runs the engine on the server's log with the include rules in YAML, PostgreSQL unreachable, until
// cleanup, and returns its collector once the reader has polled.
func runEngine(include string) *otlptest.Server {
	GinkgoHelper()
	srv := otlptest.NewHTTP(nil)
	DeferCleanup(srv.Close)
	password := filepath.Join(GinkgoT().TempDir(), "password")
	Expect(os.WriteFile(password, []byte("x\n"), 0o600)).To(Succeed())
	doc := fmt.Sprintf(`postgres:
  host: 127.0.0.1
  port: 1
  user: monitor
  passwordFile: %[1]s
exporter:
  endpoint: %[2]s/v1/metrics
  interval: 1s
logs:
  directory: %[3]s
  endpoint: %[2]s/v1/logs
  pollInterval: 100ms
  exportInterval: 1s
  include:
%[4]s`, password, srv.URL, logDir, include)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- engine.Run(ctx, engine.Options{
			Config: memConfig(doc), Logger: slog.New(slog.NewTextHandler(GinkgoWriter, nil)),
		})
	}()
	DeferCleanup(func() {
		cancel()
		Expect(<-done).To(Succeed())
	})
	Eventually(func() bool { return polled(srv) }).WithTimeout(10 * time.Second).Should(BeTrue())
	return srv
}

// polled reports whether srv received a pgotlp_log_files point above 0.
func polled(srv *otlptest.Server) bool {
	for _, req := range srv.Requests() {
		for _, rm := range req.Metrics.GetResourceMetrics() {
			for _, sm := range rm.GetScopeMetrics() {
				for _, m := range sm.GetMetrics() {
					for _, p := range m.GetGauge().GetDataPoints() {
						if m.GetName() == "pgotlp_log_files" && (p.GetAsInt() > 0 || p.GetAsDouble() > 0) {
							return true
						}
					}
				}
			}
		}
	}
	return false
}

// records returns the log records srv received, in order.
func records(srv *otlptest.Server) []*logspb.LogRecord {
	var out []*logspb.LogRecord
	for _, req := range srv.Requests() {
		for _, rl := range req.Logs.GetResourceLogs() {
			for _, sl := range rl.GetScopeLogs() {
				out = append(out, sl.GetLogRecords()...)
			}
		}
	}
	return out
}

func bodies(srv *otlptest.Server) []string {
	var out []string
	for _, r := range records(srv) {
		out = append(out, r.GetBody().GetStringValue())
	}
	return out
}

// receives waits until srv received a record with body.
func receives(srv *otlptest.Server, body string) {
	GinkgoHelper()
	Eventually(func() []string { return bodies(srv) }).WithTimeout(10 * time.Second).Should(ContainElement(body))
}

func attr(r *logspb.LogRecord, key string) *commonpb.AnyValue {
	for _, kv := range r.GetAttributes() {
		if kv.GetKey() == key {
			return kv.GetValue()
		}
	}
	return nil
}

// warn makes database log a WARNING with message as role postgres.
func warn(ctx context.Context, database, message string) {
	GinkgoHelper()
	Expect(server.ExecIn(ctx, database, "DO $$BEGIN RAISE WARNING '"+message+"'; END$$")).To(Succeed())
}

// monitorConn connects as the monitoring role, closed at cleanup.
func monitorConn(ctx context.Context) *pgx.Conn {
	GinkgoHelper()
	conn, err := server.PlainConn(ctx, "postgres")
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(conn.Close) // Ginkgo passes a SpecContext and fails on an error
	return conn
}

// badPassword fails a login with a wrong password, which logs a FATAL 28P01.
func badPassword(ctx context.Context) {
	GinkgoHelper()
	cc, err := pgx.ParseConfig("sslmode=disable")
	Expect(err).NotTo(HaveOccurred())
	cc.Host, cc.Port, cc.User, cc.Password, cc.Database = server.Host, server.Port, pgtest.MonitorUser, "wrong", "postgres"
	conn, err := pgx.ConnectConfig(ctx, cc)
	if err == nil {
		Expect(conn.Close(ctx)).To(Succeed())
	}
	var pgErr *pgconn.PgError
	Expect(errors.As(err, &pgErr)).To(BeTrue(), "connect error: %v", err)
	Expect(pgErr.Code).To(Equal("28P01"))
}

const (
	divisionByZero = "division by zero"
	authFailed     = `password authentication failed for user "` + pgtest.MonitorUser + `"`
)

// Each spec writes the entry its rule filters out before the one it selects, so once the selected one
// arrives the reader has passed the other.
var _ = Describe("The server log of PostgreSQL", func() {
	It("selects by minSeverity", func(ctx SpecContext) {
		srv := runEngine("    - minSeverity: FATAL\n")
		Expect(server.Exec(ctx, "SELECT 1/0")).NotTo(Succeed())
		badPassword(ctx)
		receives(srv, authFailed)
		Expect(bodies(srv)).NotTo(ContainElement(divisionByZero))
		for _, r := range records(srv) {
			Expect(r.GetSeverityText()).To(BeElementOf("FATAL", "PANIC"))
		}
	})

	It("selects by backendTypes", func(ctx SpecContext) {
		srv := runEngine("    - backendTypes: [checkpointer]\n")
		Expect(server.Exec(ctx, "SELECT 1/0")).NotTo(Succeed())
		Expect(server.Exec(ctx, "CHECKPOINT")).To(Succeed())
		Eventually(func() []string { return bodies(srv) }).WithTimeout(10 * time.Second).
			Should(ContainElement(HavePrefix("checkpoint complete:")))
		Expect(bodies(srv)).NotTo(ContainElement(divisionByZero))
		for _, r := range records(srv) {
			Expect(attr(r, "postgresql.backend_type").GetStringValue()).To(Equal("checkpointer"))
		}
	})

	It("selects by databases", func(ctx SpecContext) {
		srv := runEngine("    - databases: [app]\n")
		warn(ctx, "postgres", "db-postgres")
		warn(ctx, "app", "db-app")
		receives(srv, "db-app")
		Expect(bodies(srv)).NotTo(ContainElement("db-postgres"))
	})

	It("selects by users", func(ctx SpecContext) {
		srv := runEngine("    - users: [" + pgtest.MonitorUser + "]\n")
		warn(ctx, "postgres", "user-postgres")
		_, err := monitorConn(ctx).Exec(ctx, "DO $$BEGIN RAISE WARNING 'user-monitor'; END$$")
		Expect(err).NotTo(HaveOccurred())
		receives(srv, "user-monitor")
		Expect(bodies(srv)).NotTo(ContainElement("user-postgres"))
	})

	It("selects by applicationNames", func(ctx SpecContext) {
		srv := runEngine("    - applicationNames: [pgotlp-it]\n")
		warn(ctx, "postgres", "app-psql")
		conn := monitorConn(ctx)
		_, err := conn.Exec(ctx, "SET application_name = 'pgotlp-it'")
		Expect(err).NotTo(HaveOccurred())
		_, err = conn.Exec(ctx, "DO $$BEGIN RAISE WARNING 'app-it'; END$$")
		Expect(err).NotTo(HaveOccurred())
		receives(srv, "app-it")
		Expect(bodies(srv)).NotTo(ContainElement("app-psql"))
	})

	It("selects by sqlstates", func(ctx SpecContext) {
		srv := runEngine("    - sqlstates: [28P01]\n")
		Expect(server.Exec(ctx, "SELECT 1/0")).NotTo(Succeed())
		badPassword(ctx)
		receives(srv, authFailed)
		Expect(bodies(srv)).NotTo(ContainElement(divisionByZero))
	})

	It("selects by message", func(ctx SpecContext) {
		srv := runEngine("    - message: ^msg-match$\n")
		warn(ctx, "postgres", "msg-other")
		warn(ctx, "postgres", "msg-match")
		receives(srv, "msg-match")
		Expect(bodies(srv)).To(Equal([]string{"msg-match"}))
	})

	It("password redacted", func(ctx SpecContext) {
		srv := runEngine("    - message: \"^statement: ALTER ROLE\"\n")
		Expect(server.Exec(ctx, "ALTER ROLE r PASSWORD 'Secr3t'")).To(Succeed())
		receives(srv, "statement: ALTER ROLE r PASSWORD xxxxx")
		for _, r := range records(srv) {
			Expect(r.GetBody().GetStringValue()).NotTo(ContainSubstring("Secr3t"))
			for _, kv := range r.GetAttributes() {
				Expect(kv.GetValue().String()).NotTo(ContainSubstring("Secr3t"), kv.GetKey())
			}
		}
	})

	It("rotation", func(ctx SpecContext) {
		srv := runEngine("    - message: ^rot-[0-9]+$\n")
		raise := func(from int) {
			GinkgoHelper()
			Expect(server.Exec(ctx, fmt.Sprintf(
				"DO $$BEGIN FOR i IN %d..%d LOOP RAISE WARNING 'rot-%%', i; END LOOP; END$$", from, from+99))).To(Succeed())
		}
		files := func() []string {
			names, err := filepath.Glob(filepath.Join(logDir, "*.json"))
			Expect(err).NotTo(HaveOccurred())
			return names
		}
		before := len(files())
		raise(1)
		// log_filename has seconds: a rotation in a later second opens a new file.
		time.Sleep(1100 * time.Millisecond)
		Expect(server.Exec(ctx, "SELECT pg_rotate_logfile()")).To(Succeed())
		Eventually(files).WithTimeout(10 * time.Second).Should(HaveLen(before + 1))
		raise(101)

		want := make([]string, 0, 200)
		for i := 1; i <= 200; i++ {
			want = append(want, fmt.Sprintf("rot-%d", i))
		}
		Eventually(func() []string { return bodies(srv) }).WithTimeout(10 * time.Second).Should(HaveLen(200))
		Consistently(func() []string { return bodies(srv) }).WithTimeout(2 * time.Second).Should(Equal(want))
	})

	It("record shape", func(ctx SpecContext) {
		srv := runEngine("    - sqlstates: [\"22012\"]\n")
		Expect(server.ExecIn(ctx, "app", "SELECT 1/0 AS shape")).NotTo(Succeed())
		receives(srv, divisionByZero)
		var rec *logspb.LogRecord
		for _, r := range records(srv) {
			if attr(r, "db.query.text").GetStringValue() == "SELECT 1/0 AS shape" {
				rec = r
			}
		}
		Expect(rec).NotTo(BeNil())

		entry := logEntry("SELECT 1/0 AS shape")
		ts, ok := entry["timestamp"].(string)
		Expect(ok).To(BeTrue())
		Expect(ts).To(HaveSuffix(" UTC"))
		at, err := time.Parse("2006-01-02 15:04:05.000 MST", ts)
		Expect(err).NotTo(HaveOccurred())
		Expect(rec.GetTimeUnixNano()).To(Equal(uint64(at.UnixNano())))
		Expect(rec.GetSeverityNumber()).To(BeEquivalentTo(17))
		Expect(attr(rec, "db.namespace").GetStringValue()).To(Equal("app"))
		Expect(attr(rec, "db.response.status_code").GetStringValue()).To(Equal("22012"))
		pid, isInt := attr(rec, "process.pid").GetValue().(*commonpb.AnyValue_IntValue)
		Expect(isInt).To(BeTrue(), "process.pid: %v", attr(rec, "process.pid"))
		Expect(pid.IntValue).To(Equal(entry["pid"]))
	})
})

// logEntry returns the entry of the server log files whose statement is statement.
func logEntry(statement string) serverlog.Entry {
	GinkgoHelper()
	names, err := filepath.Glob(filepath.Join(logDir, "*.json"))
	Expect(err).NotTo(HaveOccurred())
	for _, name := range names {
		f, err := os.Open(filepath.Clean(name))
		Expect(err).NotTo(HaveOccurred())
		sc := bufio.NewScanner(f)
		sc.Buffer(nil, 1<<20)
		for sc.Scan() {
			if !strings.Contains(sc.Text(), statement) {
				continue
			}
			e, err := serverlog.Parse(sc.Bytes())
			Expect(err).NotTo(HaveOccurred())
			if e["statement"] == statement {
				Expect(f.Close()).To(Succeed())
				return e
			}
		}
		Expect(errors.Join(sc.Err(), f.Close())).To(Succeed())
	}
	Fail("no entry with statement " + statement)
	return nil
}
