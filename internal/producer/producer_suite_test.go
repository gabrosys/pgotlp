package producer_test

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/gabrosys/pgotlp/internal/bubble"
)

func TestProducer(t *testing.T) {
	bubble.Register(t)
	RegisterFailHandler(Fail)
	RunSpecs(t, "Producer Suite")
}
