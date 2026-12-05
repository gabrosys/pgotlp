package serverlog

import (
	"fmt"
	"path"
	"regexp"
	"slices"
	"strings"

	"github.com/gabrosys/pgotlp/settings"
)

// Severities are the error_severity values minSeverity ranks, in the order of log_min_messages.
var Severities = []string{"DEBUG", "INFO", "NOTICE", "WARNING", "ERROR", "LOG", "FATAL", "PANIC"}

// Rules selects entries and drops fields as a logs block sets.
type Rules struct {
	include, exclude []rule
	drop             []string
}

// rule is a compiled settings.LogRule; a zero field is unset.
type rule struct {
	minSeverity int // 1 + index in Severities
	patterns    []patternKey
	sqlstates   []string
	message     *regexp.Regexp
}

// patternKey holds the path.Match patterns of one entry key.
type patternKey struct {
	key      string
	patterns []string
}

// NewRules compiles the include and exclude rules and the dropFields of l.
func NewRules(l settings.Logs) (*Rules, error) {
	include, err := compileRules("logs.include", l.Include)
	if err != nil {
		return nil, err
	}
	exclude, err := compileRules("logs.exclude", l.Exclude)
	if err != nil {
		return nil, err
	}
	return &Rules{include: include, exclude: exclude, drop: slices.Clone(l.DropFields)}, nil
}

func compileRules(field string, rules []settings.LogRule) ([]rule, error) {
	out := make([]rule, len(rules))
	for i, r := range rules {
		key := fmt.Sprintf("%s[%d]", field, i)
		c := &out[i]
		if r.MinSeverity != "" {
			c.minSeverity = slices.Index(Severities, r.MinSeverity) + 1
			if c.minSeverity == 0 {
				return nil, fmt.Errorf("%s.minSeverity: unknown level %q", key, r.MinSeverity)
			}
		}
		for _, p := range []patternKey{
			{"backend_type", r.BackendTypes},
			{"dbname", r.Databases},
			{"user", r.Users},
			{"application_name", r.ApplicationNames},
		} {
			if p.patterns == nil {
				continue
			}
			for _, pattern := range p.patterns {
				if _, err := path.Match(pattern, ""); err != nil {
					return nil, fmt.Errorf("%s: pattern %q: %w", key, pattern, err)
				}
			}
			c.patterns = append(c.patterns, p)
		}
		c.sqlstates = r.Sqlstates
		if r.Message != "" {
			re, err := regexp.Compile(r.Message)
			if err != nil {
				return nil, fmt.Errorf("%s.message: %w", key, err)
			}
			c.message = re
		}
	}
	return out, nil
}

// Select reports whether e matches an include rule, or there is none, and no exclude rule.
func (r *Rules) Select(e Entry) bool {
	if len(r.include) > 0 && !slices.ContainsFunc(r.include, func(c rule) bool { return c.match(e) }) {
		return false
	}
	return !slices.ContainsFunc(r.exclude, func(c rule) bool { return c.match(e) })
}

// Drop deletes the dropFields keys from e.
func (r *Rules) Drop(e Entry) {
	for _, k := range r.drop {
		delete(e, k)
	}
}

// match reports whether e matches every key c sets; an absent or non-string entry field matches nothing.
func (c rule) match(e Entry) bool {
	if c.minSeverity > 0 {
		s, ok := e.str("error_severity")
		if !ok || slices.Index(Severities, s)+1 < c.minSeverity {
			return false
		}
	}
	for _, p := range c.patterns {
		v, ok := e.str(p.key)
		if !ok || !slices.ContainsFunc(p.patterns, func(pattern string) bool {
			matched, err := path.Match(pattern, v)
			return err == nil && matched
		}) {
			return false
		}
	}
	if c.sqlstates != nil {
		v, ok := e.str("state_code")
		if !ok || !slices.ContainsFunc(c.sqlstates, func(code string) bool {
			return len(code) == 2 && strings.HasPrefix(v, code) || v == code
		}) {
			return false
		}
	}
	if c.message != nil {
		v, ok := e.str("message")
		if !ok || !c.message.MatchString(v) {
			return false
		}
	}
	return true
}
