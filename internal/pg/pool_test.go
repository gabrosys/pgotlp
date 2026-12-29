package pg_test

import (
	"context"
	"io"
	"net"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/gabrosys/pgotlp/internal/pg"
)

var _ = Describe("Pool.Close", func() {
	It("ends a wait for a slot at once with ErrPoolClosed", func(ctx SpecContext) {
		pool := pg.NewPool(pg.Config{Host: "localhost", User: "monitor"}, 1, nil, 0)
		pool.TakeSlot()

		done := make(chan error, 1)
		go func() {
			defer GinkgoRecover()
			_, _, err := pool.AcquireWithin(ctx, "app", time.Minute)
			done <- err
		}()
		Consistently(done, 200*time.Millisecond).ShouldNot(Receive())

		pool.Close()
		var err error
		Eventually(done, 2*time.Second).Should(Receive(&err))
		Expect(err).To(MatchError(pg.ErrPoolClosed))
	})
})

// refusedConfig points at a TCP port that refuses connections at once.
func refusedConfig() pg.Config {
	return pg.Config{Host: "127.0.0.1", Port: 1, User: "monitor", QueryTimeout: time.Second, LockTimeout: time.Second}
}

// checkBackoff fails a connect, then expects ErrBackoff just before each delay ends and a dial once it has.
func checkBackoff(t *testing.T, maxBackoff time.Duration, delays []time.Duration) {
	synctest.Test(t, func(t *testing.T) {
		g := NewWithT(t)
		pool := pg.NewPool(refusedConfig(), 2, nil, maxBackoff)
		defer pool.Close()
		ctx := t.Context()

		for _, delay := range delays {
			_, _, err := pool.AcquireWithin(ctx, "app", 0)
			g.Expect(err).To(HaveOccurred())
			g.Expect(err).NotTo(MatchError(pg.ErrBackoff))

			time.Sleep(delay - time.Millisecond)
			_, _, err = pool.AcquireWithin(ctx, "app", 0)
			g.Expect(err).To(MatchError(pg.ErrBackoff), "delay %s", delay)
			time.Sleep(time.Millisecond)
		}
	})
}

func TestPoolBackoffDoubles(t *testing.T) {
	checkBackoff(t, 0, []time.Duration{
		time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second, 30 * time.Second, 30 * time.Second,
	})
}

func TestPoolBackoffCapped(t *testing.T) {
	checkBackoff(t, 5*time.Second, []time.Duration{
		time.Second, 2 * time.Second, 4 * time.Second, 5 * time.Second, 5 * time.Second,
	})
}

var _ = Describe("Pool", func() {
	It("ends an unanswered superuser check at the connect timeout and backs off", func(ctx SpecContext) {
		port := silentServer(ctx)
		pool := pg.NewPool(pg.Config{
			Host: "127.0.0.1", Port: port, User: "monitor",
			QueryTimeout: time.Minute, LockTimeout: time.Second, ConnectTimeout: time.Second,
		}, 2, nil, 0)
		DeferCleanup(pool.Close)

		start := time.Now()
		_, _, err := pool.AcquireShared(ctx, pg.Lane{Database: "app"}, time.Minute)
		Expect(err).To(MatchError(pg.ErrConnect))
		Expect(err).NotTo(MatchError(pg.ErrBackoff))
		Expect(time.Since(start)).To(BeNumerically("<", 6*time.Second))
		Expect(pool.FreeSlots()).To(Equal(2))

		_, _, err = pool.AcquireShared(ctx, pg.Lane{Database: "app"}, time.Minute)
		Expect(err).To(MatchError(pg.ErrBackoff))
	}, SpecTimeout(20*time.Second))

	It("connects its watch anew every 10 s", func() {
		Expect(pg.NewPool(pg.Config{}, 1, nil, 0).WatchAge()).To(Equal(10 * time.Second))
	})
})

// silentServer accepts sessions and never answers what they send after the startup.
func silentServer(ctx context.Context) uint16 {
	GinkgoHelper()
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", "127.0.0.1:0")
	Expect(err).NotTo(HaveOccurred())
	sessions, end := context.WithCancel(context.WithoutCancel(ctx))
	var wg sync.WaitGroup
	wg.Go(func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			wg.Go(func() {
				defer func() { _ = conn.Close() }()
				defer context.AfterFunc(sessions, func() { _ = conn.Close() })()
				b := pgproto3.NewBackend(conn, conn)
				msg, err := b.ReceiveStartupMessage()
				if _, isStartup := msg.(*pgproto3.StartupMessage); err != nil || !isStartup { // a cancel request ends here
					return
				}
				b.Send(&pgproto3.AuthenticationOk{})
				b.Send(&pgproto3.BackendKeyData{ProcessID: 1, SecretKey: []byte{0, 0, 0, 1}})
				b.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
				if b.Flush() == nil {
					_, _ = io.Copy(io.Discard, conn)
				}
			})
		}
	})
	DeferCleanup(func() {
		Expect(ln.Close()).To(Succeed())
		end()
		wg.Wait()
	})
	addr, ok := ln.Addr().(*net.TCPAddr)
	Expect(ok).To(BeTrue())
	return addr.AddrPort().Port()
}
