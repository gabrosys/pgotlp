package serverlog_test

import (
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/gabrosys/pgotlp/internal/serverlog"
)

// fastest returns the shortest of three timed calls of f, so one stall of the process does not count.
func fastest(f func()) time.Duration {
	best := time.Duration(1<<63 - 1)
	for range 3 {
		start := time.Now()
		f()
		best = min(best, time.Since(start))
	}
	return best
}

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
		{
			`CREATE SUBSCRIPTION s CONNECTION 'host=h sslpassword=k3y password=pw' PUBLICATION p`,
			`CREATE SUBSCRIPTION s CONNECTION 'host=h sslpassword=xxxxx password=xxxxx' PUBLICATION p`,
		},
		{`SELECT dblink_connect('SSLPassword=''k 3y'' host=h')`, `SELECT dblink_connect('SSLPassword=xxxxx host=h')`},
		{
			`CREATE USER MAPPING FOR u SERVER s OPTIONS (user 'u', password 'pw', sslpassword 'k3y')`,
			`CREATE USER MAPPING FOR u SERVER s OPTIONS (user 'u', password xxxxx, sslpassword xxxxx)`,
		},
		{`ALTER USER MAPPING FOR u SERVER s OPTIONS (SET password 'pw')`, `ALTER USER MAPPING FOR u SERVER s OPTIONS (SET password xxxxx)`},
		{`mysslpassword 'x' xsslpassword=y`, `mysslpassword 'x' xsslpassword=y`},
		{
			`CREATE SUBSCRIPTION s CONNECTION 'postgresql://u:s3cret@h:5432/d' PUBLICATION p`,
			`CREATE SUBSCRIPTION s CONNECTION 'postgresql://u:xxxxx@h:5432/d' PUBLICATION p`,
		},
		{`SELECT dblink_connect('postgres://u:s3cret@h/d?sslmode=require')`, `SELECT dblink_connect('postgres://u:xxxxx@h/d?sslmode=require')`},
		{`changed to "POSTGRESQL://u:s3cret@h1,h2/d"`, `changed to "POSTGRESQL://u:xxxxx@h1,h2/d"`},
		{`CONNECTION 'postgresql://u:it''s me@h/d'`, `CONNECTION 'postgresql://u:xxxxx@h/d'`},
		{`postgresql://u:p?#"@h`, `postgresql://u:xxxxx@h`},
		{`changed to "postgresql://u:a'@h"`, `changed to "postgresql://u:xxxxx@h"`},
		{`postgresql://u@h/d postgresql://h:5432/d postgresql://u:@h`, `postgresql://u@h/d postgresql://h:5432/d postgresql://u:@h`},
		{`CONNECTION 'postgresql://h:5432' PUBLICATION p, 'a@b'`, `CONNECTION 'postgresql://h:5432' PUBLICATION p, 'a@b'`},
		{`postgresql://h:5432 password=pw`, `postgresql://h:5432 password=xxxxx`},
		{`postgresql://h postgresql://u:pw@h/d`, `postgresql://h postgresql://u:xxxxx@h/d`},
		{
			"-- was postgresql://old\nALTER SUBSCRIPTION s CONNECTION 'postgresql://u:pw@new/d'",
			"-- was postgresql://old\nALTER SUBSCRIPTION s CONNECTION 'postgresql://u:xxxxx@new/d'",
		},
		{`password /* postgresql://u:pw@h/d */ x`, `password /* postgresql://u:xxxxx@h/d */ x`},
	}

	It("runs in linear time", func() {
		for _, unit := range []string{"password\n-- ", "password /* ", "password = '", "password=''x", "postgres://:", "password /* postgres://:"} {
			record := func(size int) time.Duration {
				in := strings.Repeat(unit, size/len(unit))
				return fastest(func() {
					_, err := serverlog.NewRecord(serverlog.Entry{"message": in}, time.Unix(0, 0))
					Expect(err).NotTo(HaveOccurred())
				})
			}
			small, large := record(1<<18), record(1<<20)

			// 4 times the input takes about 4 times as long in linear time, 16 times in quadratic time.
			Expect(large).To(BeNumerically("<", 10*small), "%q: 256 KiB took %s", unit, small)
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
