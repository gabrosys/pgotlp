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
		// SQL inside a string literal: its quotes are doubled once per level, or escaped.
		{`EXECUTE 'ALTER ROLE r PASSWORD ''s3cret'''`, `EXECUTE 'ALTER ROLE r PASSWORD xxxxx'`},
		{`SELECT dblink_exec('c', 'ALTER ROLE r PASSWORD ''s3cret'' LOGIN')`, `SELECT dblink_exec('c', 'ALTER ROLE r PASSWORD xxxxx LOGIN')`},
		{`EXECUTE 'ALTER ROLE r PASSWORD ''a b''''c'' LOGIN'`, `EXECUTE 'ALTER ROLE r PASSWORD xxxxx LOGIN'`},
		{`EXECUTE 'ALTER ROLE r PASSWORD ''''''a'''''''`, `EXECUTE 'ALTER ROLE r PASSWORD xxxxx'`},
		{`EXECUTE 'ALTER ROLE r PASSWORD '' lead space'' LOGIN'`, `EXECUTE 'ALTER ROLE r PASSWORD xxxxx LOGIN'`},
		{`EXECUTE 'ALTER ROLE r PASSWORD E''a\''b c'' LOGIN'`, `EXECUTE 'ALTER ROLE r PASSWORD xxxxx`},
		{`EXECUTE 'ALTER ROLE r PASSWORD ''a\''b c'' LOGIN'`, `EXECUTE 'ALTER ROLE r PASSWORD xxxxx`},
		{`EXECUTE 'ALTER ROLE r PASSWORD U&''s3cret'' LOGIN'`, `EXECUTE 'ALTER ROLE r PASSWORD xxxxx LOGIN'`},
		{
			`EXECUTE 'CREATE USER MAPPING FOR u SERVER s OPTIONS (password ''pw'')'`,
			`EXECUTE 'CREATE USER MAPPING FOR u SERVER s OPTIONS (password xxxxx)'`,
		},
		{
			`DO 'BEGIN EXECUTE ''ALTER ROLE r PASSWORD ''''s3 cret'''' LOGIN''; END'`,
			`DO 'BEGIN EXECUTE ''ALTER ROLE r PASSWORD xxxxx LOGIN''; END'`,
		},
		{`EXECUTE E'ALTER ROLE r PASSWORD \'s3 cret\' LOGIN'`, `EXECUTE E'ALTER ROLE r PASSWORD xxxxx LOGIN'`},
		{`EXECUTE E'ALTER ROLE r PASSWORD \'a\'\'b c\' LOGIN'`, `EXECUTE E'ALTER ROLE r PASSWORD xxxxx LOGIN'`},
		{`EXECUTE 'ALTER ROLE r PASSWORD ''s3 cret`, `EXECUTE 'ALTER ROLE r PASSWORD xxxxx`},
		{`EXECUTE 'ALTER ROLE r PASSWORD ''s3 cret' x`, `EXECUTE 'ALTER ROLE r PASSWORD xxxxx' x`},
		// Levels that mix doubled and escaped quotes: the end isn't clear, so the rest is hidden.
		{
			`DO E'BEGIN EXECUTE \'ALTER ROLE r PASSWORD \'\'s3 cret\'\' LOGIN\'; END'`,
			`DO E'BEGIN EXECUTE \'ALTER ROLE r PASSWORD xxxxx`,
		},
		{
			`DO 'BEGIN EXECUTE E''ALTER ROLE r PASSWORD \''s3 cret\''''; END'`,
			`DO 'BEGIN EXECUTE E''ALTER ROLE r PASSWORD xxxxx`,
		},
		{`EXECUTE E'EXECUTE E\'ALTER ROLE r PASSWORD \\\'s3 cret\\\'\''`, `EXECUTE E'EXECUTE E\'ALTER ROLE r PASSWORD xxxxx`},
		{
			`EXECUTE E'EXECUTE E\'ALTER ROLE r PASSWORD E\\\'s3\\\\\\\'cret\\\'\''`,
			`EXECUTE E'EXECUTE E\'ALTER ROLE r PASSWORD xxxxx`,
		},
		// Both quotes and backslashes doubled, as quote_literal writes them.
		{`EXECUTE E'ALTER ROLE r PASSWORD E''s3\\''cret'' LOGIN'`, `EXECUTE E'ALTER ROLE r PASSWORD xxxxx`},
		{`SELECT dblink_connect(E'password=''s3\\''cret'' host=h')`, `SELECT dblink_connect(E'password=xxxxx`},
		{`EXECUTE E'EXECUTE E\'ALTER ROLE r PASSWORD\\n\\\'s3cret\\\'\''`, `EXECUTE E'EXECUTE E\'ALTER ROLE r PASSWORD\\nxxxxx`},
		// Connection strings in such levels.
		{
			`DO 'BEGIN EXECUTE ''CREATE SUBSCRIPTION s CONNECTION ''''host=h password=''''''''s3 cret'''''''' '''' PUBLICATION p''; END'`,
			`DO 'BEGIN EXECUTE ''CREATE SUBSCRIPTION s CONNECTION ''''host=h password=xxxxx '''' PUBLICATION p''; END'`,
		},
		{`EXECUTE 'SELECT dblink_connect(''host=h password=''''s3 cret'''''')'`, `EXECUTE 'SELECT dblink_connect(''host=h password=xxxxx'')'`},
		{`SELECT dblink_connect(E'host=h password=\'s3 cret\'')`, `SELECT dblink_connect(E'host=h password=xxxxx')`},
		{`EXECUTE 'host=h password=''s3 cret' x`, `EXECUTE 'host=h password=xxxxx' x`},
		// Escaped whitespace next to the keyword.
		{`EXECUTE E'ALTER ROLE r\nPASSWORD \'s3 cret\''`, `EXECUTE E'ALTER ROLE r\nPASSWORD xxxxx'`},
		{`EXECUTE E'ALTER ROLE r PASSWORD\n\'s3 cret\''`, `EXECUTE E'ALTER ROLE r PASSWORD\nxxxxx'`},
		{`EXECUTE E'ALTER ROLE r PASSWORD\t\'s3 cret\''`, `EXECUTE E'ALTER ROLE r PASSWORD\txxxxx'`},
		{`EXECUTE E'ALTER ROLE r PASSWORD -- c\n\'s3 cret\''`, `EXECUTE E'ALTER ROLE r PASSWORD xxxxx'`},
		// Two quotes are an empty password or open one in a nested statement: where that isn't clear, more is hidden.
		{`EXECUTE 'ALTER ROLE r PASSWORD '' s3 cret`, `EXECUTE 'ALTER ROLE r PASSWORD xxxxx`},
		{`EXECUTE 'ALTER ROLE r PASSWORD '';s3 cret`, `EXECUTE 'ALTER ROLE r PASSWORD xxxxx`},
		{`EXECUTE 'ALTER ROLE r PASSWORD '' s3 cret' x`, `EXECUTE 'ALTER ROLE r PASSWORD xxxxx' x`},
		{`ALTER ROLE r PASSWORD '' VALID UNTIL 'x'`, `ALTER ROLE r PASSWORD xxxxx'x'`},
		{`ALTER ROLE r PASSWORD ''`, `ALTER ROLE r PASSWORD xxxxx`},
		{`ALTER ROLE r PASSWORD '''a b''' LOGIN`, `ALTER ROLE r PASSWORD xxxxx LOGIN`},
		{"ALTER ROLE r PASSWORD -- \\n/* c\n's3 cret'", "ALTER ROLE r PASSWORD xxxxx"},
		{`EXECUTE E'ALTER ROLE r PASSWORD -- c\n/* d */ \'s3 cret\''`, `EXECUTE E'ALTER ROLE r PASSWORD xxxxx'`},
		// A keyword in text that is hidden already still counts.
		{`ALTER ROLE a PASSWORD ''; ALTER ROLE b PASSWORD 's3 cret' x`, `ALTER ROLE a PASSWORD xxxxx x`},
		{`ALTER ROLE a PASSWORD ''; ALTER ROLE b PASSWORD '''s3 cret''' x`, `ALTER ROLE a PASSWORD xxxxx x`},
		{`ALTER ROLE a PASSWORD '''' ; ALTER ROLE b PASSWORD 's3 cret' x`, `ALTER ROLE a PASSWORD xxxxx x`},
		{`OPTIONS (password '', sslpassword 's3 cret')`, `OPTIONS (password xxxxx)`},
		{`EXECUTE 'x OPTIONS (password '''', sslpassword ''s3 cret'')'`, `EXECUTE 'x OPTIONS (password xxxxx)'`},
		{`EXECUTE E'x OPTIONS (password \'\', sslpassword \'s3 cret\')'`, `EXECUTE E'x OPTIONS (password xxxxx`},
		{`SELECT dblink_connect(E'password=\'\' sslpassword=\'s3 cret\'')`, `SELECT dblink_connect(E'password=xxxxx`},
		{`SELECT dblink_connect('password='''' sslpassword=''s3 cret''')`, `SELECT dblink_connect('password=xxxxx')`},
		{`ALTER ROLE a PASSWORD '' x 'postgresql://u:s3cret@h'`, `ALTER ROLE a PASSWORD xxxxx'postgresql://u:xxxxx@h'`},
		// An unquoted value that starts with an escaped quote.
		{`host=h password=\'s3'cret dbname=x`, `host=h password=xxxxx dbname=x`},
		{`host=h password=\\\'s3'cret dbname=x`, `host=h password=xxxxx`},
		{"EXECUTE E'ALTER ROLE r PASSWORD -- c\\n\\'s3 cret\\''\nEND", "EXECUTE E'ALTER ROLE r PASSWORD xxxxx'\nEND"},
		{"ALTER ROLE r PASSWORD -- a\\nb\n's3 cret'", "ALTER ROLE r PASSWORD xxxxx"},
		{`SELECT dblink_connect(E'host=h password=\n\'s3 cret\'')`, `SELECT dblink_connect(E'host=h password=xxxxx')`},
		{`SELECT dblink_connect(E'host=h password\n=\n\'s3 cret\'')`, `SELECT dblink_connect(E'host=h password\n=xxxxx')`},
	}

	It("runs in linear time", func() {
		units := []string{
			"password\n-- ", "password /* ", "password = '", "password=''x", "postgres://:", "password /* postgres://:",
			"password ''", "password '' ", "password ''''x '", `password \'x `, "password '''' ",
			"password=", `password=\'`, "password='' ", `password '\' `, "password /* password ", `password '; password E'\`, "password -- \\n",
		}
		for _, unit := range units {
			record := func(size int) time.Duration {
				in := strings.Repeat(unit, size/len(unit))
				return fastest(func() {
					_, err := serverlog.NewRecord(serverlog.Entry{"message": in}, time.Unix(0, 0))
					Expect(err).NotTo(HaveOccurred())
				})
			}
			small, large := record(1<<16), record(1<<18)

			// 4 times the input takes about 4 times as long in linear time, 16 times in quadratic time.
			Expect(large).To(BeNumerically("<", 10*small), "%q: 64 KiB took %s", unit, small)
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
		It("redacts "+c.in+" in every field", func() {
			for key, attr := range fields {
				rec, err := serverlog.NewRecord(serverlog.Entry{key: c.in}, time.Unix(0, 0))
				Expect(err).NotTo(HaveOccurred(), key)
				if key == "message" {
					Expect(rec.Record.Body().AsString()).To(Equal(c.out), key)
					continue
				}
				Expect(attributes(rec)).To(HaveKeyWithValue(attr, c.out), key)
			}
		})
	}
})
