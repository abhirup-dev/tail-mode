package source

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

	"github.com/abhirup-dev/tail-mode/internal/transport"
)

// Size of the terminal a viewed cmd runs in. Fixed: the job outlives (and may have several) viewers.
const (
	ViewCols = 100
	ViewRows = 18
)

// terminalEnv replaces defaultEnv for a viewed cmd: it has a terminal, so colour is wanted, but
// nobody can type into a pager.
var terminalEnv = map[string]string{"PYTHONUNBUFFERED": "1", "PAGER": "cat", "GIT_PAGER": "cat", "TERM": "xterm-256color", "COLORTERM": "truecolor"}

// inTerminal runs argv in a pseudo-terminal made by the target's own script(1), so nothing needs
// installing there. util-linux and BSD/macOS script take different arguments; both return the command's
// status. Without script, argv runs without a terminal. The terminal is its own session, out of reach of a
// kill of the caller's group, so a durable job (which sets TM_TTY) gets its pid in that file.
func inTerminal(argv []string) []string {
	words := make([]string, len(argv))
	for i, a := range argv {
		words[i] = transport.Quote(a)
	}
	inner := fmt.Sprintf(`stty cols %d rows %d 2>/dev/null; [ -z "$TM_TTY" ] || echo $$ >"$TM_TTY"; unset TM_TTY; exec %s`, ViewCols, ViewRows, strings.Join(words, " "))
	return []string{"sh", "-c", `if script --version >/dev/null 2>&1; then exec script -qefc "$1" /dev/null
elif command -v script >/dev/null 2>&1; then exec script -q /dev/null sh -c "$1"
else exec sh -c "$1"; fi`, "sh", inner}
}

type (
	recorderKey struct{}
	terminalKey struct{}
)

// WithRecorder makes a source copy its raw output to r.
func WithRecorder(ctx context.Context, r *Recording) context.Context {
	return context.WithValue(ctx, recorderKey{}, r)
}

// WithTerminal makes a cmd run in a terminal.
func WithTerminal(ctx context.Context) context.Context {
	return context.WithValue(ctx, terminalKey{}, true)
}

func terminal(ctx context.Context) bool { return ctx.Value(terminalKey{}) != nil }

func recorder(ctx context.Context) *Recording {
	r, _ := ctx.Value(recorderKey{}).(*Recording)
	return r
}

// record is r, copied to ctx's recorder as it is read (r itself without one).
func record(ctx context.Context, r io.Reader) io.Reader {
	if w := recorder(ctx); w != nil {
		return io.TeeReader(r, w)
	}
	return r
}

// recordLog is record for a durable job, whose output comes from byte offset of its log and ends with a
// line starting with marker. Recording offsets are log offsets, so a resume records nothing twice.
func recordLog(ctx context.Context, r io.Reader, offset int64, marker string) io.Reader {
	w := recorder(ctx)
	if w == nil {
		return r
	}
	w.skipTo(offset)
	return io.TeeReader(r, &logTee{w: w, marker: marker, skip: w.end() - offset, bol: true})
}

type logTee struct {
	w      *Recording
	marker string
	skip   int64  // bytes the recording already has
	held   []byte // a line's start that may still become the marker
	bol    bool   // at the start of a line, or in held
	done   bool   // the marker came
}

func (t *logTee) Write(p []byte) (int, error) {
	n := len(p)
	for len(p) > 0 && !t.done {
		if !t.bol {
			i := bytes.IndexByte(p, '\n') + 1
			if t.bol = i > 0; !t.bol {
				i = len(p)
			}
			t.out(p[:i])
			p = p[i:]
			continue
		}
		b := p[0]
		p, t.held = p[1:], append(t.held, b)
		switch {
		case string(t.held) == t.marker:
			t.done = true
		case !strings.HasPrefix(t.marker, string(t.held)):
			t.out(t.held)
			t.held, t.bol = t.held[:0], b == '\n'
		}
	}
	return n, nil
}

func (t *logTee) out(b []byte) {
	k := min(t.skip, int64(len(b)))
	t.skip -= k
	_, _ = t.w.Write(b[k:])
}

// eofEcho is what a terminal echoes first when script's stdin is already at EOF.
const eofEcho = "^D\b\b"

// A recording is a dir of segment files, each named after the offset of its first byte. Only the last two
// are kept, so a chatty job keeps its latest output and a view of it stays live.
var segmentSize int64 = 16 << 20

// lateTail is how far back a view that opens late starts.
const lateTail = 1 << 20

// Recording is a job's raw output on disk. Writes never fail: a full disk must not end the job.
type Recording struct {
	mu      sync.Mutex
	dir     string
	f       *os.File
	base, n int64 // the open segment's first offset and size
}

// NewRecording opens the recording in dir, continuing the one that is there.
func NewRecording(dir string) (*Recording, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	segs, err := segments(dir)
	if err != nil {
		return nil, err
	}
	r := &Recording{dir: dir}
	if len(segs) > 0 {
		r.base = segs[len(segs)-1]
	}
	if r.f, err = r.open(r.base); err != nil {
		return nil, err
	}
	st, err := r.f.Stat()
	if err != nil {
		r.f.Close()
		return nil, err
	}
	r.n = st.Size()
	return r, nil
}

func segmentPath(dir string, base int64) string {
	return filepath.Join(dir, fmt.Sprintf("%020d", base))
}

func (r *Recording) open(base int64) (*os.File, error) {
	return os.OpenFile(segmentPath(r.dir, base), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
}

// segments lists the first offsets of dir's segments, in order.
func segments(dir string) ([]int64, error) {
	es, err := os.ReadDir(dir) // sorted by name
	if err != nil {
		return nil, err
	}
	var out []int64
	for _, e := range es {
		if n, err := strconv.ParseInt(e.Name(), 10, 64); err == nil {
			out = append(out, n)
		}
	}
	return out, nil
}

func (r *Recording) Write(p []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.n >= segmentSize {
		r.next(r.base + r.n)
	}
	n, _ := r.f.Write(p)
	r.n += int64(n)
	return len(p), nil
}

// next starts a segment at base and drops all but the one before it. On error the open one goes on.
func (r *Recording) next(base int64) {
	f, err := r.open(base)
	if err != nil {
		return
	}
	r.f.Close()
	prev := r.base
	r.f, r.base, r.n = f, base, 0
	segs, _ := segments(r.dir)
	for _, s := range segs {
		if s < prev {
			_ = os.Remove(segmentPath(r.dir, s))
		}
	}
}

func (r *Recording) end() int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.base + r.n
}

// skipTo leaves a gap up to offset if the recording ends before it.
func (r *Recording) skipTo(offset int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.base+r.n < offset {
		r.next(offset)
	}
}

func (r *Recording) Close() error { return r.f.Close() }

// ReadRecording returns up to max bytes of the recording in dir from offset on, and the offset after them.
// Offset 0 of a long recording starts near its end. No recording: an fs.ErrNotExist error.
func ReadRecording(dir string, offset int64, max int) ([]byte, int64, error) {
	segs, err := segments(dir)
	if err != nil {
		return nil, offset, err
	}
	if len(segs) == 0 {
		return nil, offset, nil
	}
	first, late := offset == 0, false
	if first {
		last := segs[len(segs)-1]
		st, err := os.Stat(segmentPath(dir, last))
		if err != nil {
			return nil, offset, err
		}
		if end := last + st.Size(); end > lateTail {
			offset, late = end-lateTail, true
		}
	}
	i := len(segs) - 1
	for i > 0 && segs[i] > offset {
		i--
	}
	for ; i < len(segs); i++ { // past a segment's end, go on with the next one
		if segs[i] > offset {
			offset = segs[i]
		}
		b, err := readAt(segmentPath(dir, segs[i]), offset-segs[i], max)
		if err != nil {
			return nil, offset, err
		}
		if len(b) == 0 {
			continue
		}
		offset += int64(len(b))
		if first {
			b = bytes.TrimPrefix(b, []byte(eofEcho))
		}
		if late {
			b = b[bytes.IndexByte(b, '\n')+1:]
		}
		return b, offset, nil
	}
	return nil, offset, nil
}

func readAt(path string, off int64, max int) ([]byte, error) {
	f, err := os.Open(path)
	if errors.Is(err, fs.ErrNotExist) { // dropped since it was listed: the next read finds what is there now
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()
	b := make([]byte, max)
	n, err := f.ReadAt(b, off)
	if err != nil && err != io.EOF {
		return nil, err
	}
	return b[:n], nil
}
