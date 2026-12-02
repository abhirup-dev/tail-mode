package source

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/abhirup-dev/tail-mode/internal/transport"
)

// ZmxConfig is the "zmx" adapter's config: observe an existing zmx (terminal session persistence)
// session, never start, write to or kill it.
type ZmxConfig struct {
	Session string `json:"session"`
	Backlog *int   `json:"backlog,omitempty"` // scrollback lines on first start; nil → DefaultBacklog; ignored on resume
}

func init() {
	Register("zmx", func(raw json.RawMessage) (Source, error) {
		var c ZmxConfig
		if err := decode("zmx", raw, &c); err != nil {
			return nil, err
		}
		if c.Session == "" {
			return nil, fmt.Errorf("zmx source needs a session")
		}
		if err := transport.CheckWord(c.Session); err != nil {
			return nil, fmt.Errorf("zmx source: invalid session %q: %w", c.Session, err)
		}
		if c.Backlog != nil && *c.Backlog < 0 {
			return nil, fmt.Errorf("zmx source backlog must be ≥ 0, got %d", *c.Backlog)
		}
		return zmx{c}, nil
	})
}

type zmx struct{ ZmxConfig }

// Exit codes and marker lines of zmxScript; Stream turns the codes into errors naming the target.
const (
	zmxMissing     = 94
	zmxNoSession   = 95
	zmxSocketsLine = "__TM_ZMX_SOCKETS="
	zmxSeamLine    = "__TM_ZMX_SEAM__"
	zmxSeamEndLine = "__TM_ZMX_SEAM_END__"
)

// zmxHistoryAwk ends every history row with a newline (history leaves the cursor row unterminated, which
// would glue it to the first live line) and rejoins a run's marker echo that the screen width wrapped onto
// the next row, so that zmxClean can strip it. Other long lines stay wrapped as the screen shows them.
const zmxHistoryAwk = `{ if (h && (p $0) ~ /; echo ZMX_TASK_COMPLETED:[0-9a-f]+:[$][?]$/ && p !~ /; echo ZMX_TASK_COMPLETED:[0-9a-f]+:[$][?]$/) { print p $0; h = 0; next } if (h) print p; p = $0; h = 1 } END { if (h) print p }`

// zmxScript ($1 session, $2 backlog) follows a session with `zmx tail`, which needs no tty and does not
// replay history. With a backlog, the first `zmx tail` attaches first and its output is held back (in the
// pipe) while the last $2 rows of history are printed, then the seam line, then the held output (cat
// drains it within ms of the gate opening), then 0.1 s later the seam-end line: lines written between
// attach and snapshot appear on both sides, and Stream drops the repeats between the two seam lines
// (zmxSeam). The 0.2 s is a guess at attach time; if it is short, lines in the gap are lost. The gate file
// is removed on exit and TERM. `zmx tail` returns 0
// after every ZMX_TASK_COMPLETED marker (a finished `zmx run`), so it is re-run while the session is
// listed; once it is not, a note is printed and the script exits 0. It only ever reads: list, version,
// history, tail (never attach or run, which would create a missing session).
const zmxScript = `s=$1 n=$2
command -v zmx >/dev/null 2>&1 || exit 94
alive() { zmx list --short 2>/dev/null | grep -qxF -- "$s"; }
if ! alive; then printf '` + zmxSocketsLine + `%s\n' "$(zmx version 2>/dev/null | sed -n 's/^socket_dir[[:space:]]*//p')"; exit 95; fi
if [ "$n" -gt 0 ]; then
  g=$(mktemp) || exit 1
  trap 'rm -f "$g"' EXIT; trap 'exit 143' TERM HUP INT
  zmx tail "$s" | { while [ -e "$g" ]; do sleep 0.02; done; exec cat; } &
  sleep 0.2
  zmx history "$s" --scrollback "$n" | tail -n "$n" | awk '` + zmxHistoryAwk + `'
  echo ` + zmxSeamLine + `
  rm -f "$g"
  sleep 0.1
  echo ` + zmxSeamEndLine + `
  wait $!
fi
while alive; do
  zmx tail "$s" && continue
  rc=$?; alive || break; exit "$rc"
done
echo "[tail-mode] zmx session $s ended"`

func (z zmx) Stream(ctx context.Context, t transport.Transport, resumed bool, emit func([]string)) error {
	var (
		sockets string
		seam    zmxSeam
		ended   = "[tail-mode] zmx session " + z.Session + " ended"
	)
	err := stream(ctx, t, z.argv(t.Target() != "", resumed), func(lines []string) {
		var out []string
		for _, l := range lines {
			switch d, ok := strings.CutPrefix(l, zmxSocketsLine); {
			case ok:
				sockets = d
			case l == zmxSeamLine:
				seam.open = true
			case l == zmxSeamEndLine:
				out = append(out, seam.flush()...)
			case l != ended && strings.HasSuffix(l, ended):
				// the session's last row had no newline (a prompt): split the note off it
				if l, ok := zmxClean(strings.TrimSuffix(l, ended)); ok && strings.TrimSpace(l) != "" {
					out = append(out, seam.push(l)...)
				}
				out = append(out, ended)
			default:
				if l, ok := zmxClean(l); ok {
					out = append(out, seam.push(l)...)
				}
			}
		}
		if len(out) > 0 {
			emit(out)
		}
	})
	if rest := seam.flush(); len(rest) > 0 {
		emit(rest)
	}
	var ee *exec.ExitError
	if ctx.Err() != nil || !errors.As(err, &ee) {
		return err
	}
	where := t.Target()
	if where == "" {
		where = "local"
	}
	switch ee.ExitCode() {
	case zmxMissing:
		if t.Target() != "" {
			return fmt.Errorf("zmx not found on %s (PATH from the login shell profile there)", where)
		}
		return fmt.Errorf("zmx not found on %s (not on this process's PATH)", where)
	case zmxNoSession:
		return fmt.Errorf("zmx session %q not found on %s (zmx socket dir %s; zmx list there shows the live sessions, and ZMX_DIR/XDG_RUNTIME_DIR/TMPDIR move it)", z.Session, where, sockets)
	}
	return err
}

// argv is [sh, -c, zmxScript, sh, session, backlog]; remote targets first take PATH from the login shell
// profile (zmx is often only on that PATH).
func (z zmx) argv(remote, resumed bool) []string {
	n := DefaultBacklog
	if z.Backlog != nil {
		n = *z.Backlog
	}
	if resumed {
		n = 0
	}
	argv := []string{"sh", "-c", zmxScript, "sh", z.Session, strconv.Itoa(n)}
	if remote {
		argv = append([]string{"sh", "-c", command{}.profileStep(), "sh"}, argv...)
	}
	return argv
}

// zmxSeamMax bounds the backlog lines zmxSeam remembers: the overlap is what was written in the ~0.2 s
// between the first `zmx tail` attaching and the history snapshot.
const zmxSeamMax = 200

// zmxSeam drops the live lines that repeat the end of the backlog. Before the seam line it records the
// backlog's last zmxSeamMax lines; between the seam and seam-end lines it holds the live lines (the burst
// held back while history was taken), then drops the longest prefix of them that equals the backlog's
// end. Only that burst is compared: identical repeating lines can be under-counted by at most the burst,
// and a new line equal to the backlog's end is dropped only if it is written in the 0.1 s before the
// seam-end line. A line wider than the session in the overlap does not match its wrapped history rows,
// and then the overlap appears twice; a burst slower than 0.1 s to drain is shown, not dropped.
type zmxSeam struct {
	hist, held []string
	open, done bool
}

func (s *zmxSeam) push(l string) []string {
	switch {
	case s.done:
		return []string{l}
	case s.open:
		s.held = append(s.held, l)
		return nil
	}
	if s.hist = append(s.hist, l); len(s.hist) > zmxSeamMax {
		s.hist = s.hist[1:]
	}
	return []string{l}
}

// flush resolves the seam with the lines held so far.
func (s *zmxSeam) flush() []string {
	if s.done || !s.open {
		return nil
	}
	s.done = true
	for k := min(len(s.held), len(s.hist)); k > 0; k-- {
		if slices.Equal(s.hist[len(s.hist)-k:], s.held[:k]) {
			return s.held[k:]
		}
	}
	return s.held
}

func (z zmx) Describe() string       { return "zmx tail " + z.Session }
func (z zmx) RestartByDefault() bool { return false }

var (
	zmxMarker = regexp.MustCompile(`^ZMX_TASK_COMPLETED:[0-9a-f]+:-?[0-9]+$`)
	zmxSuffix = regexp.MustCompile(`; echo ZMX_TASK_COMPLETED:[0-9a-f]+:\$\?$`)
)

// zmxClean applies backspaces (a shell's line editor redraws typed input with them), drops `zmx run`'s
// completion marker lines and strips the marker echo it appends to the typed command. Prompts and echoed
// input are kept: they are what the terminal shows.
func zmxClean(l string) (string, bool) {
	if strings.IndexByte(l, '\b') >= 0 {
		r := make([]rune, 0, len(l))
		for _, c := range l {
			if c != '\b' {
				r = append(r, c)
			} else if len(r) > 0 {
				r = r[:len(r)-1]
			}
		}
		l = string(r)
	}
	if zmxMarker.MatchString(l) {
		return "", false
	}
	return zmxSuffix.ReplaceAllString(l, ""), true
}
