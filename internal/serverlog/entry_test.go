package serverlog_test

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/gabrosys/pgotlp/internal/serverlog"
)

var _ = Describe("Parse", func() {
	DescribeTable("invalid lines",
		func(line string) {
			_, err := serverlog.Parse([]byte(line))
			Expect(err).To(MatchError(serverlog.ErrInvalid))
		},
		Entry("array", `[]`),
		Entry("string", `"x"`),
		Entry("unterminated object", `{`),
		Entry("empty line", ``),
		Entry("null", `null`),
		Entry("trailing data", `{} {}`),
	)

	It("parses an empty object", func() {
		e, err := serverlog.Parse([]byte(`{}`))
		Expect(err).NotTo(HaveOccurred())
		Expect(e).To(BeEmpty())
	})

	It("keeps JSON integers as int64 and the rest as strings", func() {
		e, err := serverlog.Parse([]byte(`{"pid":42,"message":"m","f":1.5,"b":true}`))
		Expect(err).NotTo(HaveOccurred())
		Expect(e).To(Equal(serverlog.Entry{"pid": int64(42), "message": "m", "f": "1.5", "b": "true"}))
	})

	It("invalid UTF-8", func() {
		e, err := serverlog.Parse([]byte("{\"message\":\"a\xffb\"}"))
		Expect(err).NotTo(HaveOccurred())
		rec, err := serverlog.NewRecord(e, time.Unix(0, 0))
		Expect(err).NotTo(HaveOccurred())
		Expect(rec.Record.Body().AsString()).To(Equal("a�b"))
	})
})
