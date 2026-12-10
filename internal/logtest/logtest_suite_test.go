package logtest_test

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

func TestLogtest(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Logtest Suite")
}
