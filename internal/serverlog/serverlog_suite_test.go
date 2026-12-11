package serverlog_test

import (
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

func TestServerlog(t *testing.T) {
	RegisterFailHandler(Fail)
	// The reader polls on the real clock; a loaded machine can take more than a second for a few polls.
	SetDefaultEventuallyTimeout(10 * time.Second)
	RunSpecs(t, "Serverlog Suite")
}
