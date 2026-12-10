// Package sources loads queries files and event queries files in order, and watches them for changes.
package sources

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"

	"go.yaml.in/yaml/v4"

	"github.com/gabrosys/pgotlp/queries"
)

// Source names and load outcomes.
const (
	BuiltinSource  = "builtin"
	OutcomeOK      = "ok"
	OutcomeMissing = "missing"
	OutcomeInvalid = "invalid"
	// OutcomeDenied marks a source the reader was not allowed to read; like OutcomeInvalid, it keeps the last good version.
	OutcomeDenied = "denied"
)

// ErrDenied is what a ReadFile wraps when the store refuses the read.
var ErrDenied = errors.New("permission denied")

// ReadFile returns the content of the named file: an error wrapping fs.ErrNotExist when it is missing,
// one wrapping ErrDenied when the read is forbidden.
type ReadFile func(name string) ([]byte, error)

// EntryOf is one query after merging.
type EntryOf[Q any] struct {
	Key    string
	Source string // "builtin" or the file path
	Query  Q
}

// Entry is one metric query after merging.
type Entry = EntryOf[queries.UserQuery]

// Status is the outcome of loading one source.
type Status struct {
	Source        string
	Outcome       string // "ok", "missing", "invalid", "denied"
	Err           error
	UsingPrevious bool     // invalid or denied, so its last good version is in force
	Duplicates    []string // keys this source overwrote from an earlier source, sorted
}

// ResultOf is the merged view of all sources.
type ResultOf[Q any] struct {
	Entries []EntryOf[Q] // merged, later sources overwrite earlier keys; sorted by Key
	Status  []Status     // one per source, in load order
	Hash    string       // hex sha256 of the merged entries
}

// Result is the merged view of the metric query sources.
type Result = ResultOf[queries.UserQuery]

// EventResult is the merged view of the event query sources.
type EventResult = ResultOf[EventQuery]

// LoaderOf loads the built-in queries, if any, and the files, remembering each file's last good version.
type LoaderOf[Q any] struct {
	read      ReadFile
	files     []string
	sensitive func(name string) bool // nil: no source is sensitive
	parse     func([]byte) (map[string]Q, error)
	builtin   map[string]Q // loaded first as BuiltinSource unless nil

	mu       sync.Mutex // guards previous
	previous map[string]map[string]Q
}

// Loader loads the metric query sources.
type Loader = LoaderOf[queries.UserQuery]

// EventLoader loads the event query sources.
type EventLoader = LoaderOf[EventQuery]

// NewLoader returns a Loader that loads builtin, when not nil, as BuiltinSource and then reads files with
// read, in order. A parse error of a source for which sensitive returns true names the source and the line,
// and quotes none of its content; a nil sensitive marks none.
func NewLoader(read ReadFile, files []string, sensitive func(name string) bool, builtin queries.UserQueries) *Loader {
	parse := func(b []byte) (map[string]queries.UserQuery, error) { return queries.Parse(b) }
	return newLoader(read, files, sensitive, parse, builtin)
}

// NewEventLoader returns an EventLoader that reads files with read, in the order NewLoader uses; there
// are no built-in event queries.
func NewEventLoader(read ReadFile, files []string, sensitive func(name string) bool) *EventLoader {
	return newLoader(read, files, sensitive, parseEventQueries, nil)
}

func newLoader[Q any](
	read ReadFile, files []string, sensitive func(string) bool, parse func([]byte) (map[string]Q, error), builtin map[string]Q,
) *LoaderOf[Q] {
	return &LoaderOf[Q]{
		read: read, files: slices.Clone(files), sensitive: sensitive, parse: parse, builtin: builtin,
		previous: map[string]map[string]Q{},
	}
}

// SetFiles makes files the sources, in order after the built-in queries. A file that stays listed keeps its
// last good version; one that is dropped forgets it.
func (l *LoaderOf[Q]) SetFiles(files []string) {
	l.mu.Lock()
	defer l.mu.Unlock()

	l.files = slices.Clone(files)
	for file := range l.previous {
		if !slices.Contains(l.files, file) {
			delete(l.previous, file)
		}
	}
}

// Load reads the built-in queries, then each file in order. A later source overwrites an earlier key.
// A missing file, or one that has never parsed or been readable, is skipped; one that stops parsing or
// becomes unreadable keeps its last good version. A file that goes missing keeps its last good version
// too: it serves again if the file comes back invalid.
func (l *LoaderOf[Q]) Load() ResultOf[Q] {
	l.mu.Lock()
	defer l.mu.Unlock()

	merged := map[string]EntryOf[Q]{}
	statuses := make([]Status, 0, len(l.files)+1)

	merge := func(source string, qs map[string]Q, st Status) {
		for key, q := range qs {
			if _, found := merged[key]; found {
				st.Duplicates = append(st.Duplicates, key)
			}
			merged[key] = EntryOf[Q]{Key: key, Source: source, Query: q}
		}
		sort.Strings(st.Duplicates)
		statuses = append(statuses, st)
	}

	if l.builtin != nil {
		merge(BuiltinSource, l.builtin, Status{Source: BuiltinSource, Outcome: OutcomeOK})
	}

	for _, file := range l.files {
		st := Status{Source: file}

		content, err := l.read(file)
		if err != nil {
			st.Err = fmt.Errorf("read %s: %w", file, err)
			switch {
			case errors.Is(err, fs.ErrNotExist):
				st.Outcome = OutcomeMissing
			case errors.Is(err, ErrDenied):
				st.Outcome = OutcomeDenied
			default:
				st.Outcome = OutcomeInvalid
			}
			merge(file, l.previousFor(&st, file), st)

			continue
		}

		parsed, err := l.parse(content)
		if err != nil {
			st.Outcome = OutcomeInvalid
			if l.sensitive != nil && l.sensitive(file) {
				err = redactedParseError(err)
			}
			st.Err = fmt.Errorf("load %s: %w", file, err)
			merge(file, l.previousFor(&st, file), st)

			continue
		}

		st.Outcome = OutcomeOK
		l.previous[file] = parsed
		merge(file, parsed, st)
	}

	entries := make([]EntryOf[Q], 0, len(merged))
	for _, e := range merged {
		entries = append(entries, e)
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Key < entries[j].Key })

	return ResultOf[Q]{Entries: entries, Status: statuses, Hash: hashEntries(entries)}
}

// previousFor returns the last good queries of an invalid or denied file and flags the status.
func (l *LoaderOf[Q]) previousFor(st *Status, file string) map[string]Q {
	if st.Outcome != OutcomeInvalid && st.Outcome != OutcomeDenied {
		return nil
	}

	prev, ok := l.previous[file]
	if !ok {
		return nil
	}
	st.UsingPrevious = true

	return prev
}

// hashEntries hashes fmt's %#v form, which prints maps sorted by key and so is deterministic.
func hashEntries[Q any](entries []EntryOf[Q]) string {
	sum := sha256.Sum256(fmt.Appendf(nil, "%#v", entries))

	return hex.EncodeToString(sum[:])
}

// redactedParseError describes a YAML error by its line numbers only, and an event queries file out of bounds
// without its keys and values: the messages of both quote the content.
func redactedParseError(err error) error {
	if errors.Is(err, errEventBounds) {
		return errors.New("invalid event queries: a key or field is out of bounds")
	}
	var lines []string
	add := func(l int) {
		if l > 0 {
			lines = append(lines, strconv.Itoa(l))
		}
	}
	var many *yaml.LoadErrors
	var one *yaml.LoadError
	switch {
	case errors.As(err, &many):
		for _, e := range many.Errors {
			add(e.Mark.Line)
		}
	case errors.As(err, &one):
		add(one.Mark.Line)
	}
	if len(lines) == 0 {
		return errors.New("parse queries: invalid YAML")
	}

	return fmt.Errorf("parse queries: invalid YAML at line %s", strings.Join(lines, ", "))
}
