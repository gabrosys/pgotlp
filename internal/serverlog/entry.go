package serverlog

import (
	"bytes"
	"encoding/json"
	"errors"
	"strconv"
)

// ErrInvalid is the error of a line that is not a JSON object.
var ErrInvalid = errors.New("not a JSON object")

// Entry is one server log entry by jsonlog key: each value is an int64 for a JSON integer and a string otherwise.
type Entry map[string]any

// Parse parses one line, newline excluded. Invalid UTF-8 in a string becomes U+FFFD; a value that is neither a
// string nor an integer keeps its JSON text. The error is ErrInvalid and holds nothing of the line.
func Parse(line []byte) (Entry, error) {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(line, &raw); err != nil || raw == nil {
		return nil, ErrInvalid
	}
	e := make(Entry, len(raw))
	for k, v := range raw {
		switch {
		case len(v) > 0 && v[0] == '"':
			var s string
			if err := json.Unmarshal(v, &s); err != nil {
				return nil, ErrInvalid
			}
			e[k] = s
		default:
			if i, err := strconv.ParseInt(string(v), 10, 64); err == nil {
				e[k] = i
			} else {
				e[k] = string(bytes.ToValidUTF8(v, []byte("�")))
			}
		}
	}
	return e, nil
}

// str returns the value of key when it is a string.
func (e Entry) str(key string) (string, bool) {
	s, ok := e[key].(string)
	return s, ok
}
