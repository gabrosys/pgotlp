package serverlog_test

import (
	"strings"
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
		{`ALTER ROLE r PASSWORD U&'s3cret'`, `ALTER ROLE r PASSWORD xxxxx`},
		{`ALTER ROLE r PASSWORD u&'a''b' LOGIN`, `ALTER ROLE r PASSWORD xxxxx LOGIN`},
		{`ALTER ROLE r PASSWORD /* c */ 's3cret'`, `ALTER ROLE r PASSWORD xxxxx`},
		{`ALTER ROLE r PASSWORD /* a /* b */ c */ 's3cret'`, `ALTER ROLE r PASSWORD xxxxx`},
		{"ALTER ROLE r PASSWORD -- c\n 's3cret'", "ALTER ROLE r PASSWORD xxxxx"},
		{`ALTER ROLE r PASSWORD /* c */ password 's3cret'`, `ALTER ROLE r PASSWORD /* c */ password xxxxx`},
		{`ALTER ROLE r PASSWORD /* 'old' */ 's3cret' LOGIN`, `ALTER ROLE r PASSWORD xxxxx LOGIN`},
		{"ALTER ROLE r PASSWORD -- password 'old'\n's3cret'", "ALTER ROLE r PASSWORD xxxxx"},
		{`ALTER ROLE r PASSWORD /* 'old' */ NULL`, `ALTER ROLE r PASSWORD /* 'old' */ NULL`},
		{
			`CREATE SUBSCRIPTION s CONNECTION 'dbname=d password=''my secret''' PUBLICATION p`,
			`CREATE SUBSCRIPTION s CONNECTION 'dbname=d password=xxxxx' PUBLICATION p`,
		},
		{`SELECT dblink_connect('host=h password=pw')`, `SELECT dblink_connect('host=h password=xxxxx')`},
		{`SELECT dblink_connect('password=p\''q host=h')`, `SELECT dblink_connect('password=xxxxx host=h')`},
		{`password='' host=h`, `password=xxxxx host=h`},
		{
			`CREATE SUBSCRIPTION s CONNECTION 'host=h password='' lead space'' dbname=d'`,
			`CREATE SUBSCRIPTION s CONNECTION 'host=h password=xxxxx dbname=d'`,
		},
		{
			`CREATE SUBSCRIPTION s CONNECTION 'host=h password=''' PUBLICATION p`,
			`CREATE SUBSCRIPTION s CONNECTION 'host=h password=xxxxx' PUBLICATION p`,
		},
		{`connection "host=h password=''" failed; user "bob"`, `connection "host=h password=xxxxx" failed; user "bob"`},
		{`unterminated quoted string at or near "'password=''my secret"`, `unterminated quoted string at or near "'password=xxxxx`},
		{`ALTER ROLE r PASSWORD 'a\'b c' LOGIN`, `ALTER ROLE r PASSWORD xxxxx LOGIN`},
		{
			`CREATE SUBSCRIPTION s CONNECTION 'host=h password=ab''cd dbname=d' PUBLICATION p`,
			`CREATE SUBSCRIPTION s CONNECTION 'host=h password=xxxxx dbname=d' PUBLICATION p`,
		},
		{
			`parameter "primary_conninfo" changed to "host=h password=ab'cd user=u"`,
			`parameter "primary_conninfo" changed to "host=h password=xxxxx user=u"`,
		},
	}

	It("runs in linear time", func() {
		for _, unit := range []string{"password\n-- ", "password /* ", "password = '", "password=''x"} {
			in := strings.Repeat(unit, (1<<20)/len(unit))
			start := time.Now()
			_, err := serverlog.NewRecord(serverlog.Entry{"message": in}, time.Unix(0, 0))
			Expect(err).NotTo(HaveOccurred())
			Expect(time.Since(start)).To(BeNumerically("<", time.Second), unit)
		}
	})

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
