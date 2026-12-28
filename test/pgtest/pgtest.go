// Package pgtest runs PostgreSQL in a container for integration and e2e tests.
package pgtest

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/moby/moby/api/types/container"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/gabrosys/pgotlp/internal/pg"
)

const (
	// MonitorUser is the role MonitorConfig connects as; it only has pg_monitor.
	MonitorUser = "pgotlp_monitor"
	// MonitorPassword is the password of MonitorUser.
	MonitorPassword = "monitor-password"

	// volume, the image's VOLUME, is a tmpfs that every user can write, so the data never reaches the disk.
	volume     = "/var/lib/postgresql"
	dataDir    = volume + "/data"
	holdFile   = "/tmp/pg-hold"
	socketDir  = "/var/run/postgresql"
	logDir     = "/tmp/pglog"
	readyTries = 300
)

//go:embed server.sh
var serverScript string

// Postgres is a PostgreSQL server in a container.
type Postgres struct {
	Host string
	Port uint16

	container *testcontainers.DockerContainer
}

// Start runs PostgreSQL from image (POSTGRES_IMAGE) with initdb and postgres under a shell
// that can stop and start the server without stopping the container, so the host port stays.
// Options such as WithJSONLog apply after Start's own.
func Start(ctx context.Context, image string, opts ...testcontainers.ContainerCustomizer) (*Postgres, error) {
	c, err := testcontainers.Run(ctx, image, append([]testcontainers.ContainerCustomizer{
		testcontainers.WithConfigModifier(func(c *container.Config) { c.User = "postgres" }), // initdb refuses root
		testcontainers.WithCmd("bash", "-c", serverScript, "server.sh"),
		testcontainers.WithEnv(map[string]string{"PGDATA": dataDir, "HOLD": holdFile}),
		testcontainers.WithTmpfs(map[string]string{volume: "mode=1777"}),
		testcontainers.WithExposedPorts("5432/tcp"),
		testcontainers.WithWaitStrategy(wait.ForLog("database system is ready to accept connections")),
	}, opts...)...)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("start container: %w", err), Terminate(ctx, c))
	}

	host, err := c.Host(ctx)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("get container host: %w", err), Terminate(ctx, c))
	}
	port, err := c.MappedPort(ctx, "5432/tcp")
	if err != nil {
		return nil, errors.Join(fmt.Errorf("get mapped port: %w", err), Terminate(ctx, c))
	}

	p := &Postgres{Host: host, Port: port.Num(), container: c}
	for _, stmt := range []string{
		"CREATE ROLE " + MonitorUser + " LOGIN PASSWORD '" + MonitorPassword + "'",
		"GRANT pg_monitor TO " + MonitorUser,
		"CREATE DATABASE app",
		"CREATE DATABASE noconnect",
		"REVOKE CONNECT ON DATABASE noconnect FROM PUBLIC",
	} {
		if err := p.Exec(ctx, stmt); err != nil {
			return nil, errors.Join(fmt.Errorf("bootstrap: %w", err), Terminate(ctx, c))
		}
	}
	return p, nil
}

// StartFromEnv is Start with the image that POSTGRES_IMAGE names. It fails, starting nothing, when POSTGRES_IMAGE is
// empty.
func StartFromEnv(ctx context.Context, opts ...testcontainers.ContainerCustomizer) (*Postgres, error) {
	image := os.Getenv("POSTGRES_IMAGE")
	if image == "" {
		return nil, errors.New("POSTGRES_IMAGE must name the PostgreSQL image (make test-integration sets it)")
	}
	return Start(ctx, image, opts...)
}

// LogDir creates a directory for WithJSONLog that the container's postgres user can write. It is under
// the user's cache directory because Docker in a VM, such as Colima, shares only the home directory.
func LogDir() (string, error) {
	cache, err := os.UserCacheDir()
	if err != nil {
		return "", fmt.Errorf("find the cache directory: %w", err)
	}
	parent := filepath.Join(cache, "pgotlp-test")
	if err := os.MkdirAll(parent, 0o700); err != nil {
		return "", fmt.Errorf("create %s: %w", parent, err)
	}
	dir, err := os.MkdirTemp(parent, "pglog-")
	if err != nil {
		return "", fmt.Errorf("create the log directory: %w", err)
	}
	if err := os.Chmod(dir, 0o777); err != nil { //nolint:gosec // the container's postgres user, another uid, writes it
		return "", errors.Join(fmt.Errorf("open up %s: %w", dir, err), os.Remove(dir))
	}
	return dir, nil
}

// WithJSONLog makes the server write its log as jsonlog files, readable by everyone and timestamped in UTC,
// into dir on the host, never rotated by age, and passes each of settings, such as "log_statement=all", as a -c
// option. Start then waits for pg_isready, since the server's own log no longer reaches the container's output.
func WithJSONLog(dir string, settings ...string) testcontainers.CustomizeRequestOption {
	args := []string{
		"-c", "logging_collector=on", "-c", "log_destination=jsonlog", "-c", "log_directory=" + logDir,
		"-c", "log_file_mode=0644", "-c", "log_timezone=UTC", "-c", "log_rotation_age=0",
	}
	for _, s := range settings {
		args = append(args, "-c", s)
	}
	return func(req *testcontainers.GenericContainerRequest) error {
		req.Cmd = append(req.Cmd, args...)
		req.WaitingFor = wait.ForExec([]string{"pg_isready", "-h", socketDir, "-q"})
		return testcontainers.WithHostConfigModifier(func(hc *container.HostConfig) {
			hc.Binds = append(hc.Binds, dir+":"+logDir)
		})(req)
	}
}

// Terminate kills and removes the container, with its volumes, and wraps the error.
func Terminate(ctx context.Context, c *testcontainers.DockerContainer) error {
	if err := c.Terminate(ctx, testcontainers.StopTimeout(0)); err != nil { // a test server needs no clean shutdown
		return fmt.Errorf("terminate container: %w", err)
	}
	return nil
}

// Exec runs one SQL statement as postgres in database postgres over the container's socket.
func (p *Postgres) Exec(ctx context.Context, sql string) error {
	return p.ExecIn(ctx, "postgres", sql)
}

// ExecIn runs one SQL statement as postgres in database over the container's socket.
func (p *Postgres) ExecIn(ctx context.Context, database, sql string) error {
	return p.run(ctx, "psql", "-X", "-q", "-v", "ON_ERROR_STOP=1", "-h", socketDir, "-U", "postgres", "-d", database, "-c", sql)
}

// MonitorConfig returns the settings of the monitoring role, its password in a file under dir.
// It panics when the password file cannot be written.
func (p *Postgres) MonitorConfig(dir string) pg.Config {
	file := filepath.Join(dir, "password")
	if err := os.WriteFile(file, []byte(MonitorPassword+"\n"), 0o600); err != nil {
		panic(fmt.Sprintf("write password file: %v", err))
	}
	return pg.Config{
		Host:           p.Host,
		Port:           p.Port,
		User:           MonitorUser,
		PasswordFile:   file,
		QueryTimeout:   10 * time.Second,
		LockTimeout:    5 * time.Second,
		ConnectTimeout: 5 * time.Second,
	}
}

// PlainConn connects to database as the monitoring role with pgx's defaults and no runtime parameter of
// its own, so its settings are the server's.
func (p *Postgres) PlainConn(ctx context.Context, database string) (*pgx.Conn, error) {
	cc, err := pgx.ParseConfig("sslmode=disable")
	if err != nil {
		return nil, fmt.Errorf("parse config: %w", err)
	}
	cc.Host, cc.Port, cc.User, cc.Password, cc.Database = p.Host, p.Port, MonitorUser, MonitorPassword, database
	conn, err := pgx.ConnectConfig(ctx, cc)
	if err != nil {
		return nil, fmt.Errorf("connect: %w", err)
	}
	return conn, nil
}

// StopServer stops PostgreSQL and keeps it stopped, the container keeps running.
func (p *Postgres) StopServer(ctx context.Context) error {
	if err := p.run(ctx, "touch", holdFile); err != nil {
		return err
	}
	return p.run(ctx, "pg_ctl", "-D", dataDir, "stop", "-m", "fast")
}

// StopServerSmart starts a smart shutdown and keeps the server stopped once it is down: the postmaster
// waits for the open sessions to end, and the call returns without waiting.
func (p *Postgres) StopServerSmart(ctx context.Context) error {
	if err := p.run(ctx, "touch", holdFile); err != nil {
		return err
	}
	return p.run(ctx, "pg_ctl", "-D", dataDir, "stop", "-m", "smart", "-W")
}

// Running reports whether the postmaster is alive, also while it only waits to shut down.
func (p *Postgres) Running(ctx context.Context) bool {
	return p.run(ctx, "pg_ctl", "-D", dataDir, "status") == nil
}

// StartServer starts PostgreSQL again and returns once it accepts connections on the same port.
func (p *Postgres) StartServer(ctx context.Context) error {
	if err := p.run(ctx, "rm", "-f", holdFile); err != nil {
		return err
	}
	for range readyTries {
		if err := p.run(ctx, "pg_isready", "-h", socketDir, "-q"); err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("wait for the server: %w", ctx.Err())
		case <-time.After(200 * time.Millisecond):
		}
	}
	return errors.New("the server did not accept connections after restart")
}

// Terminate removes the container.
func (p *Postgres) Terminate(ctx context.Context) error {
	return Terminate(ctx, p.container)
}

func (p *Postgres) run(ctx context.Context, cmd ...string) error {
	code, out, err := p.container.Exec(ctx, cmd, tcexec.Multiplexed())
	if err != nil {
		return fmt.Errorf("exec %s: %w", cmd[0], err)
	}
	if code != 0 {
		output, readErr := io.ReadAll(out)
		if readErr != nil {
			return fmt.Errorf("exec %s: exit code %d (read output: %w)", cmd[0], code, readErr)
		}
		return fmt.Errorf("exec %s: exit code %d: %s", cmd[0], code, strings.TrimSpace(string(output)))
	}
	return nil
}
