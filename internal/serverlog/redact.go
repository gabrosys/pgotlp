package serverlog

import (
	"strings"
)

// mask replaces a redacted password.
const mask = "xxxxx"

// keyword is the word redaction looks for, in any case, alone or after "ssl".
const keyword = "password"

// uriSchemes start the connection URIs libpq reads.
var uriSchemes = [...]string{"postgresql://", "postgres://"}

// redact replaces with mask the string literal after the keyword PASSWORD or SSLPASSWORD, with the comments
// before it, the value of password= or sslpassword= in a connection string, and the password of a postgresql://
// or postgres:// URI. It returns s itself when nothing matches, and runs in time linear in len(s).
func redact(s string) string {
	var b strings.Builder
	done := 0        // s[:done] is in b
	keywordStop := 0 // a keyword before keywordStop is in comments already skipped
	// A URI's search stops at the next '/', and every scheme holds one, so the searches never overlap.
	for i := 0; i < len(s); i++ {
		var start, end int
		switch n := uriScheme(s, i); {
		case n > 0:
			var ok bool
			if start, end, ok = uriPassword(s, i+n); !ok {
				continue
			}
		case i < keywordStop || !keywordAt(s, i):
			continue
		default:
			j := skipSpace(s, i+len(keyword))
			if j < len(s) && s[j] == '=' {
				start = skipSpace(s, j+1)
				end = connValueEnd(s, start)
			} else {
				lit := skipComments(s, j)
				start, end = j, literalEnd(s, lit)
				if end == lit {
					keywordStop = lit // a keyword in the comments skipped is not looked at again: the scan stays linear
					continue
				}
			}
			if end == start {
				continue
			}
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

// keywordAt reports whether the keyword, as a word of its own or after "ssl", is at s[i:].
func keywordAt(s string, i int) bool {
	j := i + len(keyword)
	if j > len(s) || !strings.EqualFold(s[i:j], keyword) || j < len(s) && isIdent(s[j]) {
		return false
	}
	if i >= 3 && strings.EqualFold(s[i-3:i], "ssl") {
		i -= 3
	}
	return i == 0 || !isIdent(s[i-1])
}

// uriScheme returns the length of the URI scheme at s[i:], in any case, or 0.
func uriScheme(s string, i int) int {
	for _, scheme := range uriSchemes {
		if len(s)-i >= len(scheme) && strings.EqualFold(s[i:i+len(scheme)], scheme) {
			return len(scheme)
		}
	}
	return 0
}

// uriPassword returns the password of the URI whose authority starts at s[i:]: the bytes between the first ':'
// and the '@' that ends the user info, the first '@' before a '/' as libpq reads it. The search also stops at a
// quote that can close an SQL literal. ok is false when the URI has no password.
func uriPassword(s string, i int) (start, end int, ok bool) {
	colon := -1
	for j := i; j < len(s); j++ {
		switch {
		case s[j] == '@':
			return colon + 1, j, colon >= 0 && colon+1 < j
		case strings.HasPrefix(s[j:], "''"):
			j++ // a quote doubled in an SQL literal
		case s[j] == '/' || s[j] == '\'' && closesLiteral(s, j+1):
			return j, j, false
		case s[j] == ':' && colon < 0:
			colon = j
		}
	}
	return len(s), len(s), false
}

// literalEnd returns the end of the SQL string literal at s[i:]: '...', E'...', U&'...' or a dollar-quoted
// string. It returns len(s) for an unterminated literal, and i when none starts at i.
func literalEnd(s string, i int) int {
	if i >= len(s) {
		return i
	}
	switch c := s[i]; {
	case c == '\'':
		// With standard_conforming_strings off a backslash escapes a quote: take the later end of both readings.
		return max(quotedEnd(s, i+1, false), quotedEnd(s, i+1, true))
	case (c == 'E' || c == 'e') && i+1 < len(s) && s[i+1] == '\'':
		return quotedEnd(s, i+2, true)
	case (c == 'U' || c == 'u') && strings.HasPrefix(s[i+1:], "&'"):
		return quotedEnd(s, i+3, false)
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

// connValueEnd returns the end of the connection string value at s[i:]: '...' with backslash escapes, the same
// with doubled quotes when the connection string is itself an SQL literal, or the bytes up to whitespace or a quote
// that can close an SQL literal: one followed by the end of s, whitespace, ')', ',' or ';'. A doubled quote inside
// such a value is part of it.
// A value that starts with two quotes is just those quotes, an empty value, when a lone quote comes before the
// closing pair, or when the end of s does and whitespace, a double quote or the end of s follows them.
func connValueEnd(s string, i int) int {
	quote := ""
	switch {
	case strings.HasPrefix(s[i:], "''"):
		quote = "''"
	case strings.HasPrefix(s[i:], "'"):
		quote = "'"
	}
	for j := i + len(quote); j < len(s); j++ {
		switch {
		case s[j] == '\\':
			j++
			if quote != "'" && strings.HasPrefix(s[j:], "''") {
				j++ // a quote doubled in an SQL literal
			}
		case quote != "" && strings.HasPrefix(s[j:], quote):
			return j + len(quote)
		case quote == "''" && s[j] == '\'':
			return i + 2 // the SQL literal ends first
		case quote == "" && strings.HasPrefix(s[j:], "''"):
			j++ // a quote doubled in an SQL literal
		case quote == "" && (isSpace(s[j]) || s[j] == '\'' && closesLiteral(s, j+1)):
			return j
		}
	}
	if quote == "''" && (i+2 == len(s) || isSpace(s[i+2]) || s[i+2] == '"') {
		return i + 2
	}
	return len(s) // unterminated
}

// closesLiteral reports whether s[i:] can follow the quote that closes an SQL literal.
func closesLiteral(s string, i int) bool {
	return i == len(s) || isSpace(s[i]) || strings.IndexByte("),;", s[i]) >= 0
}

// skipComments returns the index after the whitespace and SQL comments at s[i:].
func skipComments(s string, i int) int {
	for {
		i = skipSpace(s, i)
		switch {
		case strings.HasPrefix(s[i:], "--"):
			k := strings.IndexByte(s[i:], '\n')
			if k < 0 {
				return len(s)
			}
			i += k + 1
		case strings.HasPrefix(s[i:], "/*"):
			i = blockEnd(s, i+2)
		default:
			return i
		}
	}
}

// blockEnd returns the index after the */ that closes the block comment whose text starts at s[i:], or len(s);
// block comments nest.
func blockEnd(s string, i int) int {
	for depth := 1; i < len(s); {
		switch {
		case strings.HasPrefix(s[i:], "*/"):
			depth--
			i += 2
			if depth == 0 {
				return i
			}
		case strings.HasPrefix(s[i:], "/*"):
			depth++
			i += 2
		default:
			i++
		}
	}
	return len(s)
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
