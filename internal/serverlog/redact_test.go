package serverlog_test

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/gabrosys/pgotlp/internal/serverlog"
)

var _ = Describe("Redaction", func() {
	cases := []struct{ in, out string }{
		{`ALTER ROLE r PASSWORD 'Secr3t'`, `ALTER ROLE r PASSWORD xxxxx`},
		{`ALTER ROLE r PASSWORD 'a''b' VALID UNTIL 'x'`, `ALTER ROLE r PASSWORD xxxxx VALID UNTIL 'x'`},
		{`create role r password E'a\'b' login`, `create role r password xxxxx login`},
		{`ALTER ROLE r Password $$x$$;`, `ALTER ROLE r Password xxxxx;`},
		{`ALTER ROLE r PASSWORD $t$x$$y$t$;`, `ALTER ROLE r PASSWORD xxxxx;`},
		{`connect: host=h password=p user=u`, `connect: host=h password=xxxxx user=u`},
		{`dbname=d password='p q' host=h`, `dbname=d password=xxxxx host=h`},
		{`password='p\' q'`, `password=xxxxx`},
		{`ALTER ROLE r PASSWORD 'unterminated`, `ALTER ROLE r PASSWORD xxxxx`},
		{`a PASSWORD 'x' b password 'y'`, `a PASSWORD xxxxx b password xxxxx`},
		{`passwords are bad`, `passwords are bad`},
		{`password authentication failed for user "u"`, `password authentication failed for user "u"`},
		{`ALTER ROLE r PASSWORD NULL`, `ALTER ROLE r PASSWORD NULL`},
		{`mypassword 'x'`, `mypassword 'x'`},
	}

	// Each case in every field the spec names, and in a field that becomes postgresql.<key>.
	fields := map[string]string{
		"message":        "",
		"statement":      "db.query.text",
		"detail":         "postgresql.detail",
		"context":        "postgresql.context",
		"internal_query": "postgresql.internal_query",
		"hint":           "postgresql.hint",
	}

	for _, c := range cases {
		for key, attr := range fields {
			It("redacts "+c.in+" in "+key, func() {
				rec, err := serverlog.NewRecord(serverlog.Entry{key: c.in}, time.Unix(0, 0))
				Expect(err).NotTo(HaveOccurred())
				if key == "message" {
					Expect(rec.Record.Body().AsString()).To(Equal(c.out))
					return
				}
				Expect(attributes(rec)).To(HaveKeyWithValue(attr, c.out))
			})
		}
	}
})
