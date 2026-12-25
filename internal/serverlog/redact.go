package serverlog

import "strings"

// mask replaces a redacted password.
const mask = "xxxxx"

// keyword is the word redaction looks for, in any case, alone or after "ssl".
const keyword = "password"

// uriSchemes start the connection URIs libpq reads.
var uriSchemes = [...]string{"postgresql://", "postgres://"}

// redact replaces with mask the string literal after the keyword PASSWORD or SSLPASSWORD, with the comments
// before it, the value of password= or sslpassword= in a connection string, and the password of a postgresql://
// or postgres:// URI. It returns s itself when nothing matches. Where the text allows several ends of a password it
// takes the latest, so a mask can cover another keyword: that one's password extends the mask.
func redact(s string) string {
	var b strings.Builder
	done := 0                    // s[:done] is in b
	maskStart, maskEnd := -1, -1 // the last mask, not in b yet
	var commentStop [2]int       // by reading of \n, the end of the comments already skipped: the scan stays linear
	plainStop := 0               // the end of the last unquoted value, which is also that of any that starts in it
	flush := func() {
		if maskStart >= 0 {
			b.WriteString(s[done:maskStart])
			b.WriteString(mask)
			done = maskEnd
		}
	}
	// A URI's search stops at the next '/', and every scheme holds one, so the searches never overlap.
	for i := 0; i < len(s) && maskEnd < len(s); i++ {
		var start, end int
		switch n := uriScheme(s, i); {
		case n > 0:
			var ok bool
			if start, end, ok = uriPassword(s, i+n); !ok {
				continue
			}
		case !keywordAt(s, i):
			continue
		default:
			start = skipSQLSpace(s, i+len(keyword))
			if i >= min(commentStop[0], commentStop[1]) && start < len(s) && s[start] == '=' {
				start = skipSpace(s, start+1)
				end = connValueEnd(s, start, &plainStop)
				if quote := skipSQLSpace(s, start); quote > start {
					end = max(end, connValueEnd(s, quote, &plainStop))
				}
			} else {
				for r, stop := range commentStop {
					if i >= stop {
						stop = skipComments(s, start, r == 1)
						commentStop[r] = stop
						if e := literalEnd(s, stop); e > stop {
							end = max(end, e)
						}
					}
				}
			}
			if end <= start {
				continue
			}
		}
		if start > maskEnd {
			flush()
			maskStart = start
		}
		maskEnd = max(maskEnd, end)
	}
	if maskStart < 0 {
		return s
	}
	flush()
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
	return i == 0 || !isIdent(s[i-1]) || escapedSpace(s, i-2) > 0
}

// escapedSpace returns the length of the whitespace at s[i:] as escape strings write it, or 0.
func escapedSpace(s string, i int) int {
	j := i
	for j >= 0 && j < len(s) && s[j] == '\\' {
		j++
	}
	if j == i || j == len(s) || strings.IndexByte("nrtf", s[j]) < 0 {
		return 0
	}
	return j + 1 - i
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
// string, also in a statement that is itself in a string literal. It returns i when none starts at i, and the later
// end when the text allows several.
func literalEnd(s string, i int) int {
	if i >= len(s) {
		return i
	}
	switch c := s[i]; {
	case opensLiteral(s, i):
		// With standard_conforming_strings off a backslash escapes a quote: take the later end of both readings.
		return max(quotedEnd(s, i, false), quotedEnd(s, i, true))
	case (c == 'E' || c == 'e') && opensLiteral(s, i+1):
		return quotedEnd(s, i+1, true)
	case (c == 'U' || c == 'u') && strings.HasPrefix(s[i+1:], "&") && opensLiteral(s, i+2):
		return quotedEnd(s, i+2, false)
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

// opensLiteral reports whether a quote is at s[i:], alone or after backslashes.
func opensLiteral(s string, i int) bool {
	for i < len(s) && s[i] == '\\' {
		i++
	}
	return i < len(s) && s[i] == '\''
}

// delimiterLen returns how many quotes delimit the literal at s[i:]: one, doubled for each literal around it. Quotes
// that start its text make the run an odd multiple of that.
func delimiterLen(s string, i int) int {
	n := len(s[i:]) - len(strings.TrimLeft(s[i:], "'"))
	return n & -n
}

// quotedEnd returns the index after the quote that closes the literal at s[i:], or len(s) when s ends first or the end
// isn't clear. A doubled quote is a quote, and so is one after a backslash when backslash is set.
func quotedEnd(s string, i int, backslash bool) int {
	if s[i] == '\\' {
		return escapedEnd(s, i)
	}
	delimiter := s[i : i+delimiterLen(s, i)]
	for i += len(delimiter); i < len(s); {
		switch {
		case s[i] == '\\' && len(delimiter) > 1 && opensLiteral(s, i):
			return len(s) // the literals around this one decide what the backslash means
		case s[i] == '\\' && backslash:
			i += 2
		case s[i] != '\'':
			i++
		case !strings.HasPrefix(s[i:], delimiter):
			return i // a literal around this one ends first
		case strings.HasPrefix(s[i+len(delimiter):], delimiter):
			i += 2 * len(delimiter)
		default:
			return i + len(delimiter)
		}
	}
	return len(s)
}

// escapedEnd is quotedEnd for a literal in an escape string, \'...\'. Its end is clear when each quote has one
// backslash and no quote is next to the first.
func escapedEnd(s string, i int) int {
	const quote = `\'`
	if !strings.HasPrefix(s[i:], quote) || opensLiteral(s, i+len(quote)) {
		return len(s)
	}
	for i += len(quote); i < len(s); {
		switch {
		case strings.HasPrefix(s[i:], quote+quote):
			i += 2 * len(quote)
		case strings.HasPrefix(s[i:], quote+"''"):
			return len(s)
		case strings.HasPrefix(s[i:], quote):
			return i + len(quote)
		case strings.HasPrefix(s[i:], "''") || s[i] == '\\' && opensLiteral(s, i):
			return len(s)
		case s[i] == '\'':
			return i // the escape string ends first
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
// A value that starts with two quotes is just those quotes, an empty value, when whitespace, a double quote or the
// end of the SQL literal or of s follows them, and no closing pair comes before the end of either.
// Deeper in SQL literals a quoted value ends like an SQL literal does. plainStop is the end of the last unquoted value.
func connValueEnd(s string, i int, plainStop *int) int {
	quoted := i
	if opensLiteral(s, i) && (s[i] == '\\' || delimiterLen(s, i) > 2) {
		quoted = quotedEnd(s, i, true)
	}
	if i >= *plainStop || strings.HasPrefix(s[i:], "'") {
		end := plainValueEnd(s, i)
		if !strings.HasPrefix(s[i:], "'") {
			*plainStop = end
		}
		return max(quoted, end)
	}
	return max(quoted, *plainStop)
}

// plainValueEnd is connValueEnd for a value in at most one SQL literal.
func plainValueEnd(s string, i int) int {
	quote := ""
	switch {
	case strings.HasPrefix(s[i:], "''"):
		quote = "''"
	case strings.HasPrefix(s[i:], "'"):
		quote = "'"
	}
	for j := i + len(quote); j < len(s); j++ {
		switch {
		case quote == "''" && strings.HasPrefix(s[j:], `\\''`):
			return len(s) // in an escape string the value goes on
		case s[j] == '\\':
			j++
			if quote != "'" && strings.HasPrefix(s[j:], "''") {
				j++ // a quote doubled in an SQL literal
			}
		case quote != "" && strings.HasPrefix(s[j:], quote):
			return j + len(quote)
		case quote == "''" && s[j] == '\'': // the SQL literal ends first
			if j == i+2 || isSpace(s[i+2]) || s[i+2] == '"' {
				return i + 2
			}
			return j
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

// skipComments returns the index after the whitespace and SQL comments at s[i:]. With escaped, \n ends a -- comment, as
// in an escape string.
func skipComments(s string, i int, escaped bool) int {
	for {
		i = skipSQLSpace(s, i)
		switch {
		case strings.HasPrefix(s[i:], "--"):
			for i < len(s) && s[i] != '\n' && (!escaped || !strings.HasPrefix(s[i:], `\n`)) {
				i++
			}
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

// skipSQLSpace returns the index after the whitespace at s[i:], some of it escaped.
func skipSQLSpace(s string, i int) int {
	for {
		i = skipSpace(s, i)
		n := escapedSpace(s, i)
		if n == 0 {
			return i
		}
		i += n
	}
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
