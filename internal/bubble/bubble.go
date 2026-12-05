// Package bubble runs Ginkgo spec bodies in a testing/synctest bubble, where time is fake.
package bubble

import (
	"testing"
	"testing/synctest"

	"github.com/onsi/ginkgo/v2"
)

// suite is the *testing.T of the running Ginkgo suite.
var suite *testing.T

// Register records t, the *testing.T that runs the suite; call it before RunSpecs.
func Register(t *testing.T) { suite = t }

// Run runs body in a new bubble and returns once every goroutine of the bubble has exited. Every channel,
// timer and goroutine body uses must be created inside it; a Gomega failure in body fails the spec.
func Run(body func()) {
	synctest.Test(suite, func(*testing.T) {
		defer ginkgo.GinkgoRecover()
		body()
	})
}

// It is ginkgo.It with body run in a bubble.
func It(text string, body func(), args ...any) bool {
	return ginkgo.It(text, append(args, func() { Run(body) })...)
}
