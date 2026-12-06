package serverlog_test

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

func TestServerlog(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Serverlog Suite")
}
