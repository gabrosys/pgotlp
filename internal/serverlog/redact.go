package serverlog

import (
	"strings"
)

// mask replaces a redacted password.
const mask = "xxxxx"

// keyword is the word redaction looks for, in any case.
const keyword = "password"

// redact replaces the string literal after the keyword PASSWORD and the value of password= in a connection
// string with mask. It returns s itself when nothing matches, and runs in time linear in len(s).
func redact(s string) string {
	var b strings.Builder
	done := 0 // s[:done] is in b
	for i := 0; i+len(keyword) <= len(s); i++ {
		if !strings.EqualFold(s[i:i+len(keyword)], keyword) || i > 0 && isIdent(s[i-1]) {
			continue
		}
		j := i + len(keyword)
		if j < len(s) && isIdent(s[j]) {
			continue
		}
		j = skipSpace(s, j)
		var start, end int
		if j < len(s) && s[j] == '=' {
			start = skipSpace(s, j+1)
			end = connValueEnd(s, start)
		} else {
			start = j
			end = literalEnd(s, start)
		}
		if end == start {
			continue
		}
		b.WriteString(s[done:start])
		b.WriteString(mask)
		done = end
		i = end - 1
	}
	if done == 0 {
		return s
	}
	b.WriteString(s[done:])
	return b.String()
}

// literalEnd returns the end of the SQL string literal at s[i:]: '...', E'...' or a dollar-quoted string. It
// returns len(s) for an unterminated literal, and i when none starts at i.
func literalEnd(s string, i int) int {
	if i >= len(s) {
		return i
	}
	switch c := s[i]; {
	case c == '\'':
		return quotedEnd(s, i+1, false)
	case (c == 'E' || c == 'e') && i+1 < len(s) && s[i+1] == '\'':
		return quotedEnd(s, i+2, true)
	case c == '$':
		tagEnd := i + 1
		for tagEnd < len(s) && isIdent(s[tagEnd]) && (tagEnd > i+1 || !isDigit(s[tagEnd])) {
			tagEnd++
		}
		if tagEnd >= len(s) || s[tagEnd] != '$' {
			return i
		}
		tag := s[i : tagEnd+1]
		if k := strings.Index(s[tagEnd+1:], tag); k >= 0 {
			return tagEnd + 1 + k + len(tag)
		}
		return len(s)
	}
	return i
}

// quotedEnd returns the index after the quote that closes a literal whose text starts at s[i:]. A doubled quote
// is a quote, and so is a backslash-escaped one when backslash is set.
func quotedEnd(s string, i int, backslash bool) int {
	for i < len(s) {
		switch {
		case backslash && s[i] == '\\':
			i += 2
		case s[i] == '\'' && i+1 < len(s) && s[i+1] == '\'':
			i += 2
		case s[i] == '\'':
			return i + 1
		default:
			i++
		}
	}
	return len(s)
}

// connValueEnd returns the end of the connection string value at s[i:]: '...' with backslash escapes, or the
// bytes up to whitespace.
func connValueEnd(s string, i int) int {
	if i < len(s) && s[i] == '\'' {
		for j := i + 1; j < len(s); j++ {
			switch s[j] {
			case '\\':
				j++
			case '\'':
				return j + 1
			}
		}
		return len(s)
	}
	j := i
	for j < len(s) && !isSpace(s[j]) {
		j++
	}
	return j
}

func skipSpace(s string, i int) int {
	for i < len(s) && isSpace(s[i]) {
		i++
	}
	return i
}

func isSpace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f' || c == '\v'
}

func isDigit(c byte) bool { return c >= '0' && c <= '9' }

// isIdent reports whether c can be part of an SQL identifier; bytes of multibyte characters count.
func isIdent(c byte) bool {
	return c == '_' || isDigit(c) || c|0x20 >= 'a' && c|0x20 <= 'z' || c >= 0x80
}
