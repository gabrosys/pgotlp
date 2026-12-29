package pg

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"slices"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/gabrosys/pgotlp/internal/clock"
	"github.com/gabrosys/pgotlp/internal/logctx"
	"github.com/gabrosys/pgotlp/planner"
	"github.com/gabrosys/pgotlp/safe"
)

const (
	initialBackoff    = time.Second
	defaultMaxBackoff = 30 * time.Second
	closeTimeout      = 2 * time.Second
	// maxSharedAge is the age at which a release closes a shared connection. PostgreSQL's DROP DATABASE waits about 5 s
	// for the other sessions.
	maxSharedAge = 3 * time.Second
	// maxSharedIdle is how long a kept connection stays idle; the scheduler reports a database idle by the same time.
	maxSharedIdle = 100 * time.Millisecond
	resetTimeout  = 2 * time.Second
	// resetSQL clears what a query can leave on a session. RESET ALL keeps the role, and RESET SESSION AUTHORIZATION resets it.
	resetSQL = "RESET SESSION AUTHORIZATION; RESET ALL; SELECT pg_catalog.pg_advisory_unlock_all()"
	// superuserSQL asks for session_user, since the settings of a superuser can switch current_user to another role.
	superuserSQL = "SELECT rolsuper FROM pg_catalog.pg_roles WHERE rolname = session_user"
)

// ErrPoolClosed is returned by every acquire once the pool is closed.
var ErrPoolClosed = errors.New("connection pool is closed")

// ErrConnect is what every failed connect wraps, and ErrBackoff after one. A connection whose superuser check fails is
// a failed connect; one of a superuser gives planner.ErrSuperuser instead.
var ErrConnect = errors.New("cannot connect")

// ErrNoSlot is returned by every acquire with a maxWait when no slot came free within maxWait.
var ErrNoSlot = errors.New("no connection slot")

// Pool hands out connections to databases of one server, with at most maxConns open in total. A release closes the
// connection, except that AcquireShared's can keep one idle per lane for up to 100 ms, or with Config.WatchDatabase
// for up to 60 s. The watch is then one of the maxConns connections, and Close must end it.
type Pool struct {
	cfg        Config
	maxConns   int
	maxBackoff time.Duration
	maxIdle    time.Duration // maxSharedIdle outside tests
	keptAge    time.Duration // maxKeptAge outside tests
	keptIdle   time.Duration // maxKeptIdle outside tests
	log        *slog.Logger
	stopWatch  context.CancelFunc
	// closing counts the watch and the idle connections that are being closed. Add only under mu.
	closing sync.WaitGroup

	// mu guards every field below.
	mu sync.Mutex
	// total counts open connections, idle ones included, and dials in flight.
	total int
	// waiting counts the callers that wait for a slot.
	waiting int
	// slow counts the AcquireShared callers of a slow lane that have a connection or wait for a slot.
	slow int
	// slowWaiting counts the ones that wait until slow is below its limit.
	slowWaiting int
	// idle holds the kept connection of a lane.
	idle   map[Lane]session
	failed map[string]*backoff
	closed bool
	// unwatched is set while the watch fails: connections close as without a WatchDatabase.
	unwatched bool
	// watchAge is the age at which the watch connects anew: the watchAge constant outside tests.
	watchAge time.Duration
	// failedAt is when the watch last began to fail: a connection opened before closes after its run.
	failedAt time.Time
	// locked names the databases a statement such as DROP DATABASE waits for: no connection there stays open.
	locked []string
	// changed is closed and replaced whenever a slot becomes available.
	changed chan struct{}
}

// Lane names the runs of one database that share a connection.
type Lane struct {
	Database string
	Slow     bool // at most maxConns - 1 connections, or the only one, are in use by slow lanes
}

// session is an open connection.
type session struct {
	conn   *pgx.Conn
	opened time.Time
	close  func()      // closes conn and frees its slot, once
	expiry *time.Timer // closes conn while it is idle
}

type backoff struct {
	failures int
	retryAt  time.Time
	last     error // the connect error that started the wait, without the connection string
}

// NewPool returns a pool that opens no connection until the first acquire. log receives the
// errors that have no caller to return to; nil discards them. maxBackoff caps the wait before
// reconnecting to a failing database; maxBackoff <= 0 keeps the default 30s.
func NewPool(c Config, maxConns int, log *slog.Logger, maxBackoff time.Duration) *Pool {
	p := &Pool{
		cfg:        c,
		maxConns:   max(1, maxConns),
		maxBackoff: defaultMaxBackoff,
		maxIdle:    maxSharedIdle,
		keptAge:    maxKeptAge,
		keptIdle:   maxKeptIdle,
		watchAge:   watchAge,
		stopWatch:  func() {},
		failed:     make(map[string]*backoff),
		idle:       make(map[Lane]session),
		changed:    make(chan struct{}),
		log:        logctx.OrDiscard(log),
	}
	if maxBackoff > 0 {
		p.maxBackoff = maxBackoff
	}
	if c.WatchDatabase != "" {
		p.maxConns = max(1, maxConns-1) // the watch has the other one
		var ctx context.Context
		ctx, p.stopWatch = context.WithCancel(context.Background())
		p.closing.Go(func() { p.watch(ctx) })
	}
	return p
}

// SetMaxIdle replaces the 100 ms a kept connection stays idle, for tests that a slow machine must not disturb. Call it
// before the first acquire.
func (p *Pool) SetMaxIdle(d time.Duration) { p.maxIdle = d }

// AcquireWithin dials a connection to database. At the cap it waits at most maxWait for a slot (0 or less:
// no limit) and then returns ErrNoSlot. After a failed connect it returns ErrBackoff until 1s, 2s, 4s ... up
// to the maximum backoff have passed for that database. maxWait does not bound the connect, which keeps ctx
// and the connect timeout.
func (p *Pool) AcquireWithin(ctx context.Context, database string, maxWait time.Duration) (*pgx.Conn, func(), error) {
	s, err := p.acquire(ctx, database, acquireOptions{backoff: true, maxWait: maxWait})
	if err != nil {
		return nil, nil, err
	}
	return s.conn, s.close, nil
}

// AcquireShared is AcquireWithin, except that it returns the idle connection of l when there is one, after it
// has reset the session's role, settings and advisory locks. When the reset fails or takes longer than 2s it closes
// that connection and dials. release(true) keeps the connection for an AcquireShared of the next 100ms, unless it is in
// a transaction, has been open for 3s, a caller waits for a slot or the pool is closed; then, and with release(false),
// it is closed. An idle connection holds its slot until a caller at the cap takes it. Call CloseIdle when no
// AcquireShared follows within 100ms. A slow lane also waits, within the same maxWait, while the slow lanes use as many
// connections as they may. With a WatchDatabase the 100ms are 60s and the 3s are 10min, unless a statement waits for the
// database or the watch fails.
func (p *Pool) AcquireShared(ctx context.Context, l Lane, maxWait time.Duration) (conn *pgx.Conn, release func(keep bool), err error) {
	s, err := p.acquire(ctx, l.Database, acquireOptions{shared: true, slow: l.Slow, backoff: true, maxWait: maxWait})
	if err != nil {
		return nil, nil, err
	}
	var once sync.Once
	return s.conn, func(keep bool) {
		once.Do(func() {
			if l.Slow {
				defer p.freeSlow()
			}
			if !keep || !p.keep(s, l) {
				s.close()
			}
		})
	}, nil
}

// AcquireUnlimited is AcquireShared, except that it always dials, without the limits of the Config, so that pg_settings
// shows the server's values. release closes the connection.
func (p *Pool) AcquireUnlimited(ctx context.Context, l Lane, maxWait time.Duration) (conn *pgx.Conn, release func(), err error) {
	s, err := p.acquire(ctx, l.Database, acquireOptions{unlimited: true, slow: l.Slow, backoff: true, maxWait: maxWait})
	if err != nil {
		return nil, nil, err
	}
	var once sync.Once
	return s.conn, func() {
		once.Do(func() {
			if l.Slow {
				defer p.freeSlow()
			}
			s.close()
		})
	}, nil
}

// CloseIdle closes the idle connection of l, if there is one, and frees its slot. It leaves a watched one open.
func (p *Pool) CloseIdle(ctx context.Context, l Lane) {
	p.mu.Lock()
	if p.watchedLocked() {
		p.mu.Unlock()
		return
	}
	s, ok := p.takeIdleLocked(l)
	p.mu.Unlock()
	if ok {
		p.release(ctx, s.conn, l.Database)
	}
}

// AcquireNow is AcquireWithin without the backoff or the wait limit: it connects even while database waits before
// reconnecting, and a successful connect ends that wait.
func (p *Pool) AcquireNow(ctx context.Context, database string) (*pgx.Conn, func(), error) {
	s, err := p.acquire(ctx, database, acquireOptions{})
	if err != nil {
		return nil, nil, err
	}
	return s.conn, s.close, nil
}

type acquireOptions struct {
	shared    bool          // take the lane's idle connection
	unlimited bool          // connect without the limits
	slow      bool          // count as a slow lane
	backoff   bool          // fail while the database waits before the next connect
	maxWait   time.Duration // for a slot; 0 or less: no limit
}

func (p *Pool) acquire(ctx context.Context, database string, o acquireOptions) (s session, err error) {
	var giveUp <-chan time.Time // nil blocks forever: no limit
	if o.maxWait > 0 {
		timer := time.NewTimer(o.maxWait)
		defer timer.Stop()
		giveUp = timer.C
	}
	if o.slow {
		if err := p.takeSlow(ctx, giveUp); err != nil {
			return session{}, err
		}
		defer func() {
			if s.conn == nil { // also after a panic of the caller's ReadFile
				p.freeSlow()
			}
		}()
	}
	for {
		p.mu.Lock()
		if p.closed {
			p.mu.Unlock()
			return session{}, ErrPoolClosed
		}

		if o.shared {
			if s, ok := p.takeIdleLocked(Lane{database, o.slow}); ok {
				p.mu.Unlock()
				if err := reset(ctx, s.conn); err != nil {
					p.log.Debug("reset connection", "database", database, "error", err.Error())
					p.closeConn(ctx, s.conn, database)
					return p.dial(ctx, database, o.unlimited)
				}
				return s, nil
			}
		}

		if b := p.failed[database]; o.backoff && b != nil && clock.Now().Before(b.retryAt) {
			last := b.last
			p.mu.Unlock()
			return session{}, fmt.Errorf("%w: %w", ErrBackoff, last)
		}

		if p.total < p.maxConns {
			p.total++
			p.mu.Unlock()
			return p.dial(ctx, database, o.unlimited)
		}
		for other := range p.idle {
			if other == (Lane{database, o.slow}) && len(p.idle) > 1 { // the lane's next run needs it
				continue
			}
			s, _ := p.takeIdleLocked(other)
			p.mu.Unlock()
			p.closeConn(ctx, s.conn, other.Database)
			return p.dial(ctx, database, o.unlimited)
		}
		if err := p.waitLocked(ctx, &p.waiting, giveUp); err != nil {
			return session{}, err
		}
	}
}

// takeSlow counts the caller in slow, once that is below its limit.
func (p *Pool) takeSlow(ctx context.Context, giveUp <-chan time.Time) error {
	for {
		p.mu.Lock()
		if p.closed {
			p.mu.Unlock()
			return ErrPoolClosed
		}
		if p.slow < max(1, p.maxConns-1) {
			p.slow++
			p.mu.Unlock()
			return nil
		}
		if err := p.waitLocked(ctx, &p.slowWaiting, giveUp); err != nil {
			return err
		}
	}
}

func (p *Pool) freeSlow() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.slow--
	p.notifyLocked()
}

// waitLocked waits for the next change of a slot, counted in waiters meanwhile. Call it with mu held; it returns
// without it.
func (p *Pool) waitLocked(ctx context.Context, waiters *int, giveUp <-chan time.Time) error {
	changed := p.changed
	*waiters++
	p.mu.Unlock()
	err := waitForSlot(ctx, changed, giveUp)
	p.mu.Lock()
	*waiters--
	p.mu.Unlock()
	return err
}

// waitForSlot waits until changed is closed. It returns ErrNoSlot when giveUp fires first.
func waitForSlot(ctx context.Context, changed <-chan struct{}, giveUp <-chan time.Time) error {
	select {
	case <-changed:
		return nil
	case <-giveUp:
		// select picks at random when the context ended as well.
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("wait for a connection slot: %w", err)
		}
		return fmt.Errorf("wait for a connection slot: %w", ErrNoSlot)
	case <-ctx.Done():
		return fmt.Errorf("wait for a connection slot: %w", ctx.Err())
	}
}

// reset clears what the queries before left on the session, within resetTimeout.
func reset(ctx context.Context, conn *pgx.Conn) error {
	ctx, cancel := context.WithTimeout(ctx, resetTimeout)
	defer cancel()
	if _, err := conn.PgConn().Exec(ctx, resetSQL).ReadAll(); err != nil {
		return fmt.Errorf("reset the session: %w", err)
	}
	return nil
}

// keep makes s the idle connection of l and reports whether it did.
func (p *Pool) keep(s session, l Lane) bool {
	if s.conn.IsClosed() || s.conn.PgConn().TxStatus() != 'I' {
		return false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	maxAge, maxIdle := maxSharedAge, p.maxIdle
	if p.watchedLocked() {
		maxAge, maxIdle = p.keptAge, p.keptIdle
	}
	if clock.Since(s.opened) >= maxAge || s.opened.Before(p.failedAt) || slices.Contains(p.locked, l.Database) {
		return false
	}
	if _, taken := p.idle[l]; taken || p.closed || p.waiting > 0 || l.Slow && p.slowWaiting > 0 {
		return false
	}
	conn := s.conn
	s.expiry = time.AfterFunc(maxIdle, func() { p.expire(conn, l) })
	p.idle[l] = s
	return true
}

// expire closes conn if it is still the idle connection of l.
func (p *Pool) expire(conn *pgx.Conn, l Lane) {
	p.mu.Lock()
	if p.idle[l].conn != conn {
		p.mu.Unlock()
		return
	}
	s, _ := p.takeIdleLocked(l)
	p.closing.Add(1)
	p.mu.Unlock()
	defer p.closing.Done()
	safe.Call(p.log, "close the idle connection to "+l.Database, s.close)
}

// takeIdleLocked removes the idle connection of l from the pool and returns it.
func (p *Pool) takeIdleLocked(l Lane) (session, bool) {
	s, ok := p.idle[l]
	if ok {
		s.expiry.Stop()
		delete(p.idle, l)
	}
	return s, ok
}

// dial opens a connection in a slot acquire has taken.
func (p *Pool) dial(ctx context.Context, database string, unlimited bool) (session, error) {
	returned := false
	defer func() {
		if !returned { // the caller's ReadFile panicked
			p.mu.Lock()
			p.total--
			p.notifyLocked()
			p.mu.Unlock()
		}
	}()
	conn, superuser, err := p.connect(ctx, database, unlimited)
	returned = true
	if err != nil {
		err = p.connectError(database, err)
	}

	p.mu.Lock()
	if err != nil {
		p.total--
		p.notifyLocked()
		if ctx.Err() == nil {
			b := p.failed[database]
			if b == nil {
				b = &backoff{}
				p.failed[database] = b
			}
			// The delay counts only the earlier failures, so the first one waits 1s and each next one doubles it.
			b.retryAt = clock.Now().Add(BackoffDelay(b.failures, p.maxBackoff))
			b.failures++
			b.last = err
		}
		p.mu.Unlock()
		return session{}, err
	}
	delete(p.failed, database)
	closed := p.closed
	p.mu.Unlock()

	if closed {
		p.release(ctx, conn, database)
		return session{}, ErrPoolClosed
	}
	if superuser {
		p.release(ctx, conn, database)
		return session{}, planner.ErrSuperuser
	}
	return session{conn: conn, opened: clock.Now(), close: p.closer(ctx, conn, database)}, nil
}

// connectError wraps the cause of err, a failed connect, without pgx's error: its Config holds the password.
func (p *Pool) connectError(database string, err error) error {
	var ce *pgconn.ConnectError
	if errors.As(err, &ce) {
		err = ce.Unwrap()
	}
	return fmt.Errorf("%w to database %s as %s: %w", ErrConnect, database, p.cfg.User, err)
}

// connect opens a connection and reports whether its session role is a superuser.
func (p *Pool) connect(ctx context.Context, database string, unlimited bool) (conn *pgx.Conn, superuser bool, err error) {
	cc, err := ConnConfig(p.cfg, database)
	if err != nil {
		return nil, false, err
	}
	if unlimited {
		for name := range limitParams(p.cfg) {
			delete(cc.RuntimeParams, name)
		}
	}
	conn, err = pgx.ConnectConfig(ctx, cc)
	if err != nil {
		return nil, false, fmt.Errorf("dial: %w", err)
	}
	// pgx's connect timeout is over by now.
	checkCtx, cancel := context.WithTimeout(ctx, cc.ConnectTimeout)
	defer cancel()
	if err := conn.QueryRow(checkCtx, superuserSQL, pgx.QueryExecModeExec).Scan(&superuser); err != nil {
		p.closeConn(ctx, conn, database)
		return nil, false, fmt.Errorf("read rolsuper of the session role: %w", err)
	}
	return conn, superuser, nil
}

// BackoffDelay is 1s doubled once per failure before the current one, capped at maxBackoff.
func BackoffDelay(failures int, maxBackoff time.Duration) time.Duration {
	delay := initialBackoff
	for range failures {
		if delay >= maxBackoff {
			break
		}
		delay *= 2
	}
	return min(delay, maxBackoff)
}

// closer returns the function that closes conn and frees its slot; only its first call has an effect.
// ctx is accepted for contextcheck and reaches closeConn.
func (p *Pool) closer(ctx context.Context, conn *pgx.Conn, database string) func() {
	var once sync.Once
	return func() {
		once.Do(func() { p.release(ctx, conn, database) })
	}
}

// release closes the connection, then frees the slot. For a connection that is still open and idle, release
// returns once the backend has exited or closeTimeout has passed. For one that pgx already closed after an
// error, or one released mid-statement, the slot is freed while the backend may still count against the
// role's limit.
func (p *Pool) release(ctx context.Context, conn *pgx.Conn, database string) {
	p.closeConn(ctx, conn, database)
	p.mu.Lock()
	p.total--
	p.notifyLocked()
	p.mu.Unlock()
}

// Close makes every acquire fail with ErrPoolClosed, waiting ones included, and returns once the idle connections and the
// watch are closed.
// Connections in use are closed when they are released.
func (p *Pool) Close() {
	p.stopWatch()
	p.mu.Lock()
	p.closed = true
	p.closeIdleLocked(func(Lane) bool { return true })
	p.notifyLocked()
	p.mu.Unlock()
	p.closing.Wait()
}

// closeIdleLocked starts to close the idle connections of the lanes that match.
func (p *Pool) closeIdleLocked(match func(Lane) bool) {
	for l := range p.idle {
		if match(l) {
			s, _ := p.takeIdleLocked(l)
			p.closing.Go(func() { safe.Call(p.log, "close the idle connection to "+l.Database, s.close) })
		}
	}
}

func (p *Pool) notifyLocked() {
	close(p.changed)
	p.changed = make(chan struct{})
}

// closeConn ends the session within closeTimeout on WithoutCancel(ctx), so a cancelled ctx does not cut the
// goodbye short. It sends Terminate and reads until the server closes the socket, which PostgreSQL does only
// once the backend has exited, so when closeConn returns the backend has exited or closeTimeout has passed.
// A ping SyncConn sends can run up to cancelDeadlineDelay past closeTimeout. A connection pgx has already
// closed is left to pgx, which closes the socket in the background. The socket is closed whatever fails, so
// errors are only logged.
func (p *Pool) closeConn(ctx context.Context, conn *pgx.Conn, database string) {
	if conn.IsClosed() {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), closeTimeout)
	defer cancel()
	if err := syncClose(ctx, conn.PgConn()); err != nil {
		p.log.Debug("close connection", "database", database, "error", err.Error())
	}
}

// syncClose takes the socket over from pc, sends Terminate and waits until the server closes the socket or
// ctx's deadline passes, then closes the socket. When pc cannot hand the socket over, pc.Close closes it without waiting.
func syncClose(ctx context.Context, pc *pgconn.PgConn) error {
	if err := pc.SyncConn(ctx); err != nil {
		return errors.Join(fmt.Errorf("sync the connection: %w", err), pc.Close(ctx))
	}
	hc, err := pc.Hijack()
	if err != nil {
		return errors.Join(fmt.Errorf("take over the connection: %w", err), pc.Close(ctx))
	}
	err = awaitServerClose(ctx, hc)
	if cerr := hc.Conn.Close(); cerr != nil && !errors.Is(cerr, net.ErrClosed) {
		err = errors.Join(err, fmt.Errorf("close the socket: %w", cerr))
	}
	return err
}

// awaitServerClose sends Terminate on hc and reads until the server closes the socket or ctx's deadline
// passes.
func awaitServerClose(ctx context.Context, hc *pgconn.HijackedConn) error {
	if deadline, ok := ctx.Deadline(); ok {
		if err := hc.Conn.SetDeadline(deadline); err != nil {
			return fmt.Errorf("set the close deadline: %w", err)
		}
	}
	hc.Frontend.Send(&pgproto3.Terminate{})
	if err := hc.Frontend.Flush(); err != nil {
		return fmt.Errorf("send terminate: %w", err)
	}
	if _, err := io.Copy(io.Discard, hc.Conn); err != nil {
		return fmt.Errorf("wait for the server to close the connection: %w", err)
	}
	return nil
}
