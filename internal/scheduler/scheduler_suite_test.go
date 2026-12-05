package scheduler_test

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/gabrosys/pgotlp/internal/bubble"
	"github.com/gabrosys/pgotlp/safe"
)

func TestScheduler(t *testing.T) {
	bubble.Register(t)
	RegisterFailHandler(Fail)
	RunSpecs(t, "Scheduler Suite")
}

var _ = BeforeEach(safe.Reset)
