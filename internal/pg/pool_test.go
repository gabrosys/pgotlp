package pg_test

import (
	"testing"
	"testing/synctest"
	"time"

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
