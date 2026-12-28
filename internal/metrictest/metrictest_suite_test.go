package metrictest_test

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

func TestMetrictest(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Metrictest Suite")
}
