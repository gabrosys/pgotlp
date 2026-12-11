package otlptest

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

func TestOtlptest(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Otlptest Suite")
}
