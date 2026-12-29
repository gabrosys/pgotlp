package serverlog

import (
	"bufio"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/gabrosys/pgotlp/internal/clock"
	"github.com/gabrosys/pgotlp/internal/latch"
	"github.com/gabrosys/pgotlp/internal/logctx"
	"github.com/gabrosys/pgotlp/safe"
	"github.com/gabrosys/pgotlp/settings"
)

// Outcome is what became of a line read.
type Outcome = string

// The outcomes of a line.
const (
	OutcomeQueued   Outcome = "queued"
	OutcomeFiltered Outcome = "filtered"
	OutcomeInvalid  Outcome = "invalid"
	OutcomeTooLarge Outcome = "too_large"
)

// outcomes lists the outcomes in the order of lineCounts.
var outcomes = [...]Outcome{OutcomeQueued, OutcomeFiltered, OutcomeInvalid, OutcomeTooLarge}

// Stats receives the reader's self-metrics.
type Stats interface {
	LogLines(o Outcome, n int) // n lines read with outcome o
	LogFiles(n int)            // files tracked
	LogLagBytes(n int64)       // bytes of tracked files not yet read, at the end of a poll
	LogReadError()             // a failed directory listing or file read
}

// stopWait bounds the wait at shutdown for a poll stuck in a file call; a variable only so that tests can shorten it.
var stopWait = 2 * time.Second

const (
	// listChunk is the number of directory entries read at once.
	listChunk = 256
	// dirKey is the latch key of the directory; any other key is a file name.
	dirKey = ""
)

// File is the part of *os.File the reader uses.
type File interface {
	io.ReaderAt
	Stat() (os.FileInfo, error)
	Close() error
}

// Reader polls the jsonlog files of a directory and passes the entries the rules select to a sink.
type Reader struct {
	dir      string
	pattern  string
	interval time.Duration
	limits   settings.LogLimits
	sink     func(Record) Outcome
	stats    Stats
	rules    atomic.Pointer[Rules]
	open     func(root *os.Root, name string) (File, error)
	buf      *bufio.Reader       // used by one poll at a time
	failing  latch.Latch[string] // read failures logged and not recovered: dirKey or a file name

	unsent func() int // the entries passed to the sink that are still queued; nil when Positions isn't needed

	mu       sync.Mutex      // guards the fields below and those of each tracked
	files    []*tracked      // newest first
	started  bool            // a poll ran: a file seen later starts at 0
	idle     <-chan struct{} // closed once the last poll, of r or of the reader r is after, returns
	stopped  bool            // Run returned: a poll left behind reports nothing
	queued   []queuedEntry   // the entries passed to the sink that may still be queued, oldest first
	saved    []Position      // the positions of an earlier process that no file has taken yet
	listed   source          // the directory files and saved come from; zero before the first listing
	savedDir string          // the directory saved comes from
	resumed  bool            // Resume was called and no poll has listed the directory since
}

// source is a directory and the pattern of the files read in it.
type source struct{ directory, pattern string }

// queuedEntry is where an entry passed to the sink begins.
type queuedEntry struct {
	file *tracked // nil once the file was truncated
	pos  int64
}

// tracked is a file the reader follows.
type tracked struct {
	name     string
	info     os.FileInfo // from the listing: the file's identity
	size     int64
	pos      int64
	skipping bool // pos is inside a line longer than maxLineBytes

	start     []byte // the first headBytes of the file, or what it had when it was read last; nil without unsent
	unmatched bool   // not compared with the saved positions yet
}

// NewReader returns a reader of l's directory and files that passes the records rules select to sink, which
// returns OutcomeQueued, OutcomeTooLarge for a record it can never take, or "" when it has no room now. Its first
// poll starts each file at its size.
func NewReader(l settings.Logs, rules *Rules, sink func(Record) Outcome, stats Stats) *Reader {
	r := &Reader{
		dir:      l.Directory,
		pattern:  l.Files,
		interval: l.PollInterval,
		limits:   l.Limits,
		sink:     sink,
		stats:    stats,
		open:     openFile,
		buf:      bufio.NewReaderSize(nil, l.Limits.MaxLineBytes+1),
	}
	idle := make(chan struct{})
	close(idle)
	r.idle = idle
	r.rules.Store(rules)
	return r
}

// openFile opens name in root without blocking on a FIFO.
func openFile(root *os.Root, name string) (File, error) {
	f, err := root.OpenFile(name, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, fmt.Errorf("open: %w", err)
	}
	return f, nil
}

// SetOpen replaces the way r opens a file in the directory. Call it before r.Run.
func (r *Reader) SetOpen(open func(root *os.Root, name string) (File, error)) { r.open = open }

// SetRules makes rules apply from the next line read.
func (r *Reader) SetRules(rules *Rules) { r.rules.Store(rules) }

// SetUnsent makes r keep what Positions needs: unsent returns how many of the entries passed to the sink are still
// queued, and the sink's queue sends in order. Call it before r.Run.
func (r *Reader) SetUnsent(unsent func() int) { r.unsent = unsent }

// Resume makes the files r finds that p knows start at their saved position, and with the directory and pattern of p
// the others at 0. Call it after SetUnsent and before r.Run.
func (r *Reader) Resume(p Positions) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.saved, r.savedDir = slices.Clone(p.Files), p.Directory
	r.listed = source{p.Directory, p.Pattern}
	r.started = r.listed == source{r.dir, r.pattern}
	r.resumed = true
}

// Positions returns how far each file was sent: up to its oldest entry still queued, or as far as it was read. It
// returns nil before the first listing.
func (r *Reader) Positions() *Positions {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.listed == (source{}) {
		return nil
	}
	r.trim()
	first := make(map[*tracked]int64, len(r.files))
	for _, q := range r.queued {
		if _, ok := first[q.file]; !ok {
			first[q.file] = q.pos
		}
	}
	p := &Positions{Directory: r.listed.directory, Pattern: r.listed.pattern, Files: []Position{}}
	for _, t := range r.files {
		if t.unmatched {
			continue // its saved position is still in r.saved
		}
		pos, skipping := t.pos, t.skipping
		if q, ok := first[t]; ok {
			pos, skipping = q, false
		}
		p.Files = append(p.Files, newPosition(t.name, t.start, pos, skipping))
	}
	p.Files = append(p.Files, r.unused(r.limits.MaxFiles-len(p.Files))...)
	return p
}

// unused returns the saved positions that no file has taken yet, at most room: first those with the name of a file that
// wasn't compared with them, since the others can belong to files that are gone. Call it with r.mu held.
func (r *Reader) unused(room int) []Position {
	if len(r.saved) <= room {
		return r.saved
	}
	waiting := make(map[string]bool, len(r.files))
	for _, t := range r.files {
		waiting[t.name] = t.unmatched
	}
	out := slices.Clone(r.saved)
	slices.SortStableFunc(out, func(a, b Position) int {
		switch {
		case waiting[a.Name] == waiting[b.Name]:
			return 0
		case waiting[a.Name]:
			return -1
		}
		return 1
	})
	return out[:max(room, 0)]
}

// trim forgets the entries that left the queue. Call it with r.mu held.
func (r *Reader) trim() {
	if n := len(r.queued) - r.unsent(); n >= len(r.queued) {
		r.queued = nil
	} else if n > 0 {
		r.queued = r.queued[n:]
	}
}

// TakeOver gives r the positions prev holds, so the files r's first poll finds among them keep their position,
// and makes r wait for prev's last poll as After does. With the same directory and pattern, a file r finds later
// starts at 0, as in prev. Call it before r.Run and after prev.Run returns.
func (r *Reader) TakeOver(prev *Reader) {
	prev.mu.Lock()
	files := make([]*tracked, len(prev.files))
	copies := make(map[*tracked]*tracked, len(prev.files))
	for i, t := range prev.files {
		c := *t
		files[i], copies[t] = &c, &c
	}
	queued := slices.Clone(prev.queued)
	for i := range queued {
		queued[i].file = copies[queued[i].file]
	}
	saved, savedDir, listed, resumed := slices.Clone(prev.saved), prev.savedDir, prev.listed, prev.resumed
	started := prev.started && prev.dir == r.dir && prev.pattern == r.pattern
	idle := prev.idle
	prev.mu.Unlock()
	r.mu.Lock()
	defer r.mu.Unlock()
	r.files, r.started, r.idle = files, started, idle
	r.queued, r.saved, r.savedDir, r.listed, r.resumed = queued, saved, savedDir, listed, resumed
}

// Idle returns a channel closed once no poll of r, or of the reader r waits for, runs.
func (r *Reader) Idle() <-chan struct{} {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.idle
}

// After makes r's first poll wait until idle, the Idle of a reader whose Run returned, is closed, so at most one
// poll is stuck in a file call at a time. Call it before r.Run.
func (r *Reader) After(idle <-chan struct{}) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.idle = idle
}

// Run polls once and then every poll interval until ctx ends, starting once Idle is closed. A poll stuck in a
// file call delays its return by at most stopWait after ctx ends; the poll is then left behind and reports
// nothing.
func (r *Reader) Run(ctx context.Context) {
	defer func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		r.stopped = true
	}()
	select {
	case <-r.Idle():
	case <-ctx.Done():
		return
	}
	for {
		start := clock.Now()
		done := make(chan struct{})
		r.mu.Lock()
		r.idle = done
		r.mu.Unlock()
		go func() {
			defer close(done)
			r.poll(ctx)
		}()
		select {
		case <-done:
		case <-ctx.Done():
			wait := clock.NewTimer(stopWait)
			select {
			case <-done:
			case <-wait.C():
			}
			wait.Stop()
			return
		}
		timer := clock.NewTimer(start.Add(r.interval).Sub(clock.Now()))
		select {
		case <-timer.C():
		case <-ctx.Done():
			timer.Stop()
			return
		}
	}
}

// poll reads what the tracked files gained since the last poll; a panic is logged and ends the poll.
func (r *Reader) poll(ctx context.Context) {
	logger := logctx.From(ctx)
	safe.Call(logger, "server log poll", func() { r.read(ctx, logger) })
}

// read lists the directory, then reads the files oldest first within the byte budget of a poll.
func (r *Reader) read(ctx context.Context, logger *slog.Logger) {
	var counts [len(outcomes)]int
	defer r.report(func() {
		r.started = r.started || !r.resumed // a resumed reader tells old files from new ones at its first listing
		var lag int64
		for _, t := range r.files {
			lag += max(t.size-t.pos, 0)
		}
		for i, n := range counts {
			if n > 0 {
				r.stats.LogLines(outcomes[i], n)
			}
		}
		r.stats.LogLagBytes(lag)
	})

	root, err := os.OpenRoot(r.dir)
	if err != nil {
		r.fail(dirKey, func() { logger.Warn("open the server log directory", "directory", r.dir, "error", err) })
		return
	}
	defer r.close(logger, root, dirKey)
	listed, err := r.list(ctx, logger, root)
	if ctx.Err() != nil {
		return
	}
	if err != nil {
		r.fail(dirKey, func() { logger.Warn("list the server log directory", "directory", r.dir, "error", err) })
		return
	}
	r.recovered(logger, dirKey)

	files := r.track(listed)
	defer func() {
		if ctx.Err() == nil {
			r.settle()
		}
	}()
	// A line may need maxLineBytes and its newline in one poll.
	budget := int64(max(r.limits.MaxBytesPerPoll, r.limits.MaxLineBytes+1))
	for _, t := range slices.Backward(files) {
		n, stop := r.readFile(ctx, logger, root, t, budget, &counts)
		budget -= n
		if stop || budget <= 0 || ctx.Err() != nil {
			return
		}
	}
}

// settle ends a poll that listed the directory: from now on Positions names it, and once every file was compared with
// the saved positions the ones left belong to files that are gone.
func (r *Reader) settle() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.listed, r.resumed = source{r.dir, r.pattern}, false
	if !slices.ContainsFunc(r.files, func(t *tracked) bool { return t.unmatched }) {
		r.saved = nil
	}
}

// list returns the maxFiles matching regular files of root with the newest modification times, newest first. It
// stops with an error once ctx ends.
func (r *Reader) list(ctx context.Context, logger *slog.Logger, root *os.Root) ([]os.FileInfo, error) {
	d, err := root.Open(".")
	if err != nil {
		return nil, fmt.Errorf("open: %w", err)
	}
	defer r.close(logger, d, dirKey)
	// Equal modification times fall back to the name, which sorts PostgreSQL's log files by age.
	newer := func(a, b os.FileInfo) int {
		return cmp.Or(b.ModTime().Compare(a.ModTime()), cmp.Compare(b.Name(), a.Name()))
	}
	keep := make([]os.FileInfo, 0, r.limits.MaxFiles+1)
	for {
		if err := ctx.Err(); err != nil {
			return nil, fmt.Errorf("list: %w", err)
		}
		entries, err := d.ReadDir(listChunk)
		for _, e := range entries {
			if err := ctx.Err(); err != nil {
				return nil, fmt.Errorf("list: %w", err)
			}
			if matched, merr := path.Match(r.pattern, e.Name()); merr != nil || !matched || !e.Type().IsRegular() {
				continue
			}
			info, err := root.Lstat(e.Name())
			if errors.Is(err, fs.ErrNotExist) {
				continue // removed since the listing
			}
			if err != nil {
				return nil, fmt.Errorf("lstat: %w", err)
			}
			if !info.Mode().IsRegular() {
				continue
			}
			i, _ := slices.BinarySearchFunc(keep, info, newer)
			keep = slices.Insert(keep, i, info)
			keep = keep[:min(len(keep), r.limits.MaxFiles)]
		}
		if errors.Is(err, io.EOF) {
			return keep, nil
		}
		if err != nil {
			return nil, fmt.Errorf("read: %w", err)
		}
	}
}

// track makes listed the tracked files, keeping the position of each file already tracked, and returns them.
func (r *Reader) track(listed []os.FileInfo) []*tracked {
	r.mu.Lock()
	defer r.mu.Unlock()
	next := make([]*tracked, 0, len(listed))
	names := make(map[string]bool, len(listed))
	for _, info := range listed {
		i := slices.IndexFunc(r.files, func(t *tracked) bool { return t != nil && os.SameFile(t.info, info) })
		t := &tracked{}
		if i >= 0 {
			t, r.files[i] = r.files[i], nil
		} else if !r.started {
			t.pos = info.Size()
		}
		if i < 0 {
			t.unmatched = len(r.saved) > 0
		}
		t.name, t.info, t.size = info.Name(), info, info.Size()
		next = append(next, t)
		names[t.name] = true
	}
	r.files = next
	r.failing.Retain(func(k string) bool { return k == dirKey || names[k] })
	if !r.stopped {
		r.stats.LogFiles(len(next))
	}
	return slices.Clone(next)
}

// readFile reads t's whole lines from its position, at most budget bytes, and returns the bytes read and whether
// the poll stops: the sink has no room or ctx ended. Once ctx ends it makes no further file call.
func (r *Reader) readFile(
	ctx context.Context, logger *slog.Logger, root *os.Root, t *tracked, budget int64, counts *[len(outcomes)]int,
) (int64, bool) {
	r.mu.Lock()
	name, pos, skipping := t.name, t.pos, t.skipping
	r.mu.Unlock()
	failed := func(what string, err error) (int64, bool) {
		r.fail(name, func() { logger.Warn(what, "file", name, "offset", pos, "error", err) })
		return 0, false
	}

	if ctx.Err() != nil {
		return 0, true
	}
	f, err := r.open(root, name)
	if errors.Is(err, fs.ErrNotExist) {
		return 0, false // renamed or removed since the listing
	}
	if err != nil {
		return failed("open a server log file", err)
	}
	defer r.close(logger, f, name)
	if ctx.Err() != nil {
		return 0, true
	}
	info, err := f.Stat()
	if err != nil {
		return failed("stat a server log file", err)
	}
	if !info.Mode().IsRegular() || !os.SameFile(info, t.info) {
		return 0, false // replaced since the listing
	}
	size := info.Size()
	if ctx.Err() != nil {
		return 0, true
	}
	if r.unsent != nil {
		if err := r.identify(f, t, size); err != nil {
			return failed("read a server log file", err)
		}
		r.mu.Lock()
		pos, skipping = t.pos, t.skipping
		r.mu.Unlock()
	}
	if size < pos {
		pos, skipping = 0, false // truncated
	}
	save := func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		t.size, t.pos, t.skipping = size, pos, skipping
	}
	save()

	n := min(size-pos, budget)
	r.buf.Reset(io.NewSectionReader(readerAtFunc(func(p []byte, off int64) (int, error) {
		if err := ctx.Err(); err != nil {
			return 0, fmt.Errorf("read: %w", err)
		}
		return f.ReadAt(p, off)
	}), pos, n))
	for {
		line, err := r.buf.ReadSlice('\n')
		switch {
		case err == nil && skipping:
			skipping = false // the end of a line too large
		case err == nil:
			o, ok := r.entry(ctx, logger, t, name, pos, line[:len(line)-1])
			if !ok {
				return n, true
			}
			counts[slices.Index(outcomes[:], o)]++
		case errors.Is(err, bufio.ErrBufferFull) || errors.Is(err, io.EOF) && len(line) > r.limits.MaxLineBytes:
			if !skipping {
				counts[slices.Index(outcomes[:], OutcomeTooLarge)]++
				skipping = true
			}
		case errors.Is(err, io.EOF):
			if skipping {
				pos += int64(len(line))
			}
			save()
			r.recovered(logger, name)
			return n, false // the rest of a partial line waits for the next poll
		case ctx.Err() != nil:
			return n, true
		default:
			save()
			return failed("read a server log file", err)
		}
		pos += int64(len(line))
		save()
	}
}

// identify reads the start of t's file f, of size bytes, when it is not known in full, and gives t the saved position of
// a file with the same start. A truncated file loses its start and its queued entries, which can't be read again.
func (r *Reader) identify(f File, t *tracked, size int64) error {
	r.mu.Lock()
	if size < t.pos && !t.unmatched {
		t.pos, t.skipping, t.start = 0, false, nil
		for i := range r.queued {
			if r.queued[i].file == t {
				r.queued[i].file = nil
			}
		}
	}
	known := len(t.start)
	unmatched := t.unmatched
	r.mu.Unlock()

	var start []byte
	if n := min(size, headBytes); n > int64(known) {
		start = make([]byte, n)
		read, err := f.ReadAt(start, 0)
		if err != nil && !errors.Is(err, io.EOF) {
			return fmt.Errorf("read the start: %w", err)
		}
		start = start[:read]
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(start) > known {
		t.start = start
	}
	if !unmatched {
		return nil
	}
	t.unmatched = false
	if i := find(r.saved, t.name, t.start, r.savedDir == r.dir); i >= 0 {
		t.pos, t.skipping = r.saved[i].Offset, r.saved[i].Skipping
		r.saved = slices.Delete(slices.Clone(r.saved), i, i+1)
	}
	return nil
}

// entry passes the entry of line, at offset pos of t, the file name, to the sink when the rules select it, and returns
// the line's outcome; false when the sink has no room or ctx ended, so the line is read again.
func (r *Reader) entry(ctx context.Context, logger *slog.Logger, t *tracked, name string, pos int64, line []byte) (Outcome, bool) {
	e, err := Parse(line)
	if err != nil {
		return OutcomeInvalid, true
	}
	rules := r.rules.Load()
	if !rules.Select(e) {
		return OutcomeFiltered, true
	}
	rules.Drop(e)
	rec, err := NewRecord(e, clock.Now())
	if err != nil {
		r.report(func() { logger.Warn("convert a server log entry", "file", name, "offset", pos, "error", err) })
		return OutcomeInvalid, true
	}
	var o Outcome
	if ctx.Err() == nil {
		r.report(func() {
			o = r.sink(rec)
			if o == OutcomeQueued && r.unsent != nil {
				r.queued = append(r.queued, queuedEntry{file: t, pos: pos})
				r.trim()
			}
		})
	}
	return o, o != ""
}

// fail counts a read error and logs it with logFn unless key's failure is already logged.
func (r *Reader) fail(key string, logFn func()) {
	r.report(func() {
		r.stats.LogReadError()
		if r.failing.Set(key) {
			logFn()
		}
	})
}

// report calls fn with r.mu held unless Run returned.
func (r *Reader) report(fn func()) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.stopped {
		fn()
	}
}

// recovered logs that key reads again when its failure was logged, unless Run returned.
func (r *Reader) recovered(logger *slog.Logger, key string) {
	r.report(func() {
		switch {
		case !r.failing.Clear(key):
		case key == dirKey:
			logger.Info("reading the server log directory again", "directory", r.dir)
		default:
			logger.Info("reading a server log file again", "file", key)
		}
	})
}

// close closes c, the file name or the directory for dirKey, and logs a failure unless Run returned.
func (r *Reader) close(logger *slog.Logger, c io.Closer, name string) {
	err := c.Close()
	if err == nil {
		return
	}
	r.report(func() {
		if name == dirKey {
			logger.Warn("close the server log directory", "directory", r.dir, "error", err)
			return
		}
		logger.Warn("close a server log file", "file", name, "error", err)
	})
}

// readerAtFunc is an io.ReaderAt made of a function.
type readerAtFunc func(p []byte, off int64) (int, error)

func (f readerAtFunc) ReadAt(p []byte, off int64) (int, error) { return f(p, off) }
