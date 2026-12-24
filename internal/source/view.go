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
// status. With neither (BusyBox has another one), argv runs without a terminal.
//
// The terminal is its own session, out of reach of a kill of the caller's group, so terminalWrapper stays
// in that group and passes the kill on. Its args are the script for the terminal, how many seconds
// the command gets between TERM and KILL (well under the caller's own grace), then argv.
func inTerminal(argv []string, grace string) []string {
	words := make([]string, len(argv))
	for i, a := range argv {
		words[i] = transport.Quote(a)
	}
	inner := fmt.Sprintf(`echo $$ >"$TM_TTY/pid" && [ ! -e "$TM_TTY/stop" ] || exit 143; unset TM_TTY; stty cols %d rows %d 2>/dev/null; exec %s`,
		ViewCols, ViewRows, strings.Join(words, " "))
	return append([]string{"sh", "-c", terminalWrapper, "sh", inner, grace}, argv...)
}

// terminalWrapper and the terminal meet in a temp dir, TM_TTY (always the wrapper's own, and unset before
// the command starts, so a job started from inside a job never sees the outer one's). The terminal writes
// pid, then looks for stop; a stop writes stop, then looks for pid. So whichever comes first, a stopped
// command is killed or never starts. script runs outside the caller's group (setsid, or set -m on
// BSD/macOS): a TERM must not end it before it has passed on what the command prints while it shuts down.
// The KILL comes from a timer of its own, so a slow machine cannot push it past the caller's grace, when
// this wrapper is killed and nobody is left to send it.
const terminalWrapper = `inner=$1 g=$2; shift 2
case "$(script --version 2>/dev/null </dev/null)" in *util-linux*) k=linux;; *)
  case "$(uname -s)" in Darwin|*BSD|DragonFly) command -v script >/dev/null 2>&1 && k=bsd || k=;; *) k=;; esac;; esac
s=; unset TM_TTY
clean() { rm -f "$TM_TTY/pid" "$TM_TTY/stop"; rmdir "$TM_TTY" 2>/dev/null; }
after() { (sleep "$1" 2>/dev/null || sleep 1; shift; kill -KILL "$@") >/dev/null 2>&1 & }
end() { trap '' TERM INT HUP; exec 2>/dev/null; [ -n "$TM_TTY" ] || exit 143
  echo 1 >"$TM_TTY/stop"; read -r t 2>/dev/null <"$TM_TTY/pid" || t=
  if [ -n "$t" ]; then kill -TERM "-$t" 2>/dev/null; after "$g" "-$t"; k=$!
    while kill -0 "-$t" 2>/dev/null; do sleep 0.1 2>/dev/null || sleep 1; done
    kill -KILL "$k" 2>/dev/null
  elif [ -n "$s" ]; then kill -KILL "-$s" "$s" 2>/dev/null; fi
  if [ -n "$s" ]; then after 0.3 "-$s" "$s"; k=$!; wait "$s" 2>/dev/null; kill -KILL "$k" 2>/dev/null; fi
  clean; exit 143; }
trap end TERM INT HUP
[ -n "$k" ] && TM_TTY=$(mktemp -d "${TMPDIR:-/tmp}/tail-mode.XXXXXX" 2>/dev/null) || { unset TM_TTY; exec "$@"; }
export TM_TTY
if [ $k = linux ]; then
  if command -v setsid >/dev/null 2>&1; then setsid script -qefc "$inner" /dev/null </dev/null &
  else script -qefc "$inner" /dev/null </dev/null & fi
  s=$!
else set -m 2>/dev/null; script -q /dev/null sh -c "$inner" </dev/null & s=$!; set +m 2>/dev/null; fi
wait "$s"; rc=$?
read -r t 2>/dev/null <"$TM_TTY/pid" && kill -KILL "-$t" 2>/dev/null; clean; exit $rc`

type (
	recorderKey struct{}
	terminalKey struct{}
)

// WithRecorder makes a source copy its raw output to r.
func WithRecorder(ctx context.Context, r *Recording) context.Context {
	return context.WithValue(ctx, recorderKey{}, r)
}

// WithTerminal makes a cmd run in a terminal. ctx keeps what is on its screen, so that a durable job
// followed again after a link drop goes on where it was.
func WithTerminal(ctx context.Context) context.Context {
	return context.WithValue(ctx, terminalKey{}, &redraws{})
}

// terminal is ctx's screen, nil without one.
func terminal(ctx context.Context) *redraws {
	s, _ := ctx.Value(terminalKey{}).(*redraws)
	return s
}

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
// line starting with marker. Recording offsets are log offsets, so a resume records nothing twice. If the
// recording ends before offset (a worker that did not record was here), it is marked incomplete.
func recordLog(ctx context.Context, r io.Reader, offset int64, marker string) io.Reader {
	w := recorder(ctx)
	if w == nil {
		return r
	}
	skip := w.end() - offset
	if skip < 0 {
		w.fail()
		return r
	}
	return io.TeeReader(r, &logTee{w: w, marker: marker, skip: skip, bol: true})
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

// incomplete is a file in a recording's dir that says output is missing: a view shows the stored lines.
const incomplete = "incomplete"

// Recording is a job's raw output on disk. Writes never fail: a full disk must not end the job.
type Recording struct {
	mu      sync.Mutex
	dir     string
	failed  bool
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
	if _, err := os.Stat(filepath.Join(dir, incomplete)); err == nil {
		r.failed = true
	}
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
	if r.failed {
		return len(p), nil
	}
	if r.n >= segmentSize {
		r.next(r.base + r.n)
	}
	n, err := r.f.Write(p)
	r.n += int64(n)
	if err != nil {
		r.markFailed()
	}
	return len(p), nil
}

// fail ends the recording: output is missing from it.
func (r *Recording) fail() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.markFailed()
}

func (r *Recording) markFailed() {
	r.failed = true
	if err := os.WriteFile(filepath.Join(r.dir, incomplete), nil, 0o600); err != nil {
		fmt.Fprintln(os.Stderr, "tail-mode: recording:", err)
	}
}

// Complete reports whether the recording in dir has everything up to stored, the offset up to which a
// durable job's output is in the store (0: not known). The recording is written before the store.
func Complete(dir string, stored int64) bool {
	if _, err := os.Stat(filepath.Join(dir, incomplete)); err == nil {
		return false
	}
	return stored == 0 || Recorded(dir) >= stored
}

// Recorded is the offset after the last byte of the recording in dir, 0 without one.
func Recorded(dir string) int64 {
	for range 10 { // a chatty job may have dropped the listed segment by now
		segs, err := segments(dir)
		if err != nil || len(segs) == 0 {
			return 0
		}
		last := segs[len(segs)-1]
		if st, err := os.Stat(segmentPath(dir, last)); err == nil {
			return last + st.Size()
		}
	}
	return 0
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
