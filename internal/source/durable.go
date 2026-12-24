package source

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/abhirup-dev/tail-mode/internal/transport"
)

// Durable is implemented by sources whose process lives on the target on its own, so that it outlives
// the link and the worker (a cmd with durable: true). The worker calls Follow and Kill instead of Stream.
//
// A durable job lives in DurableDir(key) on the target: pid (its process group), log (stdout+stderr) and,
// once it has ended, exit (its exit status).
type Durable interface {
	Source
	// Follow launches the job under key if launch is set and that was not already done (mkdir of its dir is
	// the claim, so it never runs twice); without launch, a missing dir ends it as Gone (pruned or deleted:
	// the command is never run again). Then it streams its log from byte offset. emit gets each batch of lines with the
	// offset just past them; storing both together makes a resume exact. Follow returns the job's End
	// once its exit status exists and the log is drained, or (nil, err) when the link dropped (ctx.Err()
	// when cancelled): call it again with the last emitted offset.
	Follow(ctx context.Context, t transport.Transport, key string, offset int64, launch bool, emit func(lines []string, offset int64)) (*End, error)
	// Kill ends the job under key: SIGTERM to its process group, SIGKILL after ~5 s.
	Kill(ctx context.Context, t transport.Transport, key string) error
}

// End is how a durable job ended: its exit status, Lost when its process is gone without one (killed
// with SIGKILL, or the host rebooted), or Gone when its dir is missing on a follow that may not launch.
type End struct {
	Code int
	Lost bool
	Gone bool
}

// DurableDir is where the job under key lives on its target ("~" = the target user's home).
func DurableDir(key string) string { return "~/.cache/tail-mode/jobs/" + key }

// IsDurable reports whether spec is a durable cmd.
func IsDurable(spec Spec) bool {
	var c CmdConfig
	return spec.Kind == "cmd" && decode("cmd", spec.Config, &c) == nil && c.Durable
}

type durable struct{ command }

func (durable) Stream(context.Context, transport.Transport, bool, func([]string)) error {
	return errors.New("a durable cmd is followed by its job worker (Follow), not streamed")
}

// jobWrapper runs the job ("$@") in the new session the launch made, so its pid is the process group:
// it records that pid, appends stdout+stderr to log (line-buffered where stdbuf exists), then writes
// the exit status. SIGHUP is ignored (like nohup) and SIGTERM/SIGINT only end the job, not the wrapper,
// so a group kill still leaves an exit status. pid and exit are written to a temp file and renamed.
const jobWrapper = `d=$1; shift; echo $$ >"$d/pid.tmp" && mv "$d/pid.tmp" "$d/pid"; trap '' HUP; trap : INT TERM; ` +
	`b=; command -v stdbuf >/dev/null 2>&1 && b='stdbuf -oL -eL'; ` +
	`$b "$@" </dev/null >>"$d/log" 2>&1; echo $? >"$d/exit.tmp"; mv "$d/exit.tmp" "$d/exit"`

// followScript is Follow's remote side; its args are key, offset, launch (1/0), nonce, jobWrapper, then the
// job's argv. Without launch, a missing dir prints the end marker "… gone". It launches the job if its dir
// does not exist yet (setsid, else perl's POSIX::setsid: the job must
// leave the link's process group, which is reaped when the link goes), then every ~0.5 s sends the
// log's new bytes. Once exit exists (or pid names a dead process and there is still no exit: lost) and
// the log is drained, it ends the last line if needed and prints the end marker "__TM_<nonce> exit N"
// (or "… lost"), which the job's own output cannot forge.
const followScript = `r="$HOME/.cache/tail-mode/jobs"; d="$r/$1"; o=$2; l=$3; e="__TM_$4"; w=$5; shift 5
end() { [ -n "$(tail -c 1 "$d/log" 2>/dev/null)" ] && echo; echo "$e $1"; exit 0; }
if [ ! -d "$d" ]; then
  [ "$l" = 1 ] || { echo "$e gone"; exit 0; }
  command -v setsid >/dev/null 2>&1 || command -v perl >/dev/null 2>&1 || { echo "tail-mode: a durable job needs setsid or perl on the host"; echo "$e exit 126"; exit 0; }
  mkdir -p "$r" || { echo "tail-mode: cannot create $r"; echo "$e exit 126"; exit 0; }
  if mkdir "$d" 2>/dev/null; then
    : >"$d/log"
    if command -v setsid >/dev/null 2>&1; then setsid sh -c "$w" sh "$d" "$@" </dev/null >/dev/null 2>&1 &
    else perl -MPOSIX -e 'POSIX::setsid(); exec @ARGV or exit 127' sh -c "$w" sh "$d" "$@" </dev/null >/dev/null 2>&1 &
    fi
  fi
fi
while :; do
  st=
  if [ -e "$d/exit" ]; then st=exit
  elif [ -e "$d/pid" ] && ! kill -0 "$(cat "$d/pid")" 2>/dev/null; then
    if [ -e "$d/exit" ]; then st=exit; else st=lost; fi
  fi
  s=$(wc -c <"$d/log" 2>/dev/null | tr -d ' '); s=${s:-0}
  if [ "$s" -gt "$o" ]; then tail -c +$((o+1)) "$d/log" | head -c $((s-o)); o=$s; fi
  case $st in exit) end "exit $(cat "$d/exit")";; lost) end lost;; esac
  sleep 0.5 2>/dev/null || sleep 1
done`

// killScript is Kill's remote side; its arg is the key. A job that has not been launched or has ended is
// left alone; one killed by SIGKILL gets exit status 137.
const killScript = `d="$HOME/.cache/tail-mode/jobs/$1"
[ -d "$d" ] && [ ! -e "$d/exit" ] || exit 0
p=$(cat "$d/pid" 2>/dev/null)
if [ -n "$p" ]; then
  kill -TERM -"$p" 2>/dev/null
  i=0; while [ $i -lt 10 ] && kill -0 -"$p" 2>/dev/null; do sleep 0.5 2>/dev/null || sleep 1; i=$((i+1)); done
  kill -KILL -"$p" 2>/dev/null
fi
[ -e "$d/exit" ] || { echo 137 >"$d/exit.tmp" && mv "$d/exit.tmp" "$d/exit"; }`

func (d durable) Follow(ctx context.Context, t transport.Transport, key string, offset int64, launch bool, emit func([]string, int64)) (*End, error) {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	nonce := hex.EncodeToString(b)
	marker := "__TM_" + nonce + " "
	l := "0"
	if launch {
		l = "1"
	}
	argv := append([]string{"sh", "-c", followScript, "sh", key, strconv.FormatInt(offset, 10), l, nonce, jobWrapper},
		d.argv(t.Target() != "", terminal(ctx) != nil)...)

	inR, inW, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	defer inW.Close()
	outR, outW, err := os.Pipe()
	if err != nil {
		inR.Close()
		return nil, err
	}
	defer outR.Close()
	cmd := t.Command(ctx, argv...)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return killGroup(cmd.Process.Pid) } // the job is elsewhere: nothing to drain
	if cmd.Stdin == nil {                                           // held open: ssh's remote side stops on its EOF
		cmd.Stdin = inR
	}
	var stderr lastBytes
	cmd.Stdout, cmd.Stderr = outW, &stderr
	err = cmd.Start()
	inR.Close()
	outW.Close()
	if err != nil {
		return nil, err
	}

	lines := make(chan rawLine, batchLines)
	var (
		readErr error
		screen  = terminal(ctx)
		cleaner = clean
	)
	if screen != nil { // the loop below cleans the lines
		cleaner = uncleaned
	}
	go func() {
		readErr = readRaw(recordLog(ctx, outR, offset, marker), []byte(marker), cleaner, lines)
		close(lines)
	}()
	tick := time.NewTicker(batchEvery)
	defer tick.Stop()
	var (
		batch []string
		end   *End
		next  = offset // past every line read
		safe  = offset // past every line emitted or in batch: next, unless screen holds rows
	)
	sent := offset
	flush := func() {
		// A redraw that changed nothing has no lines but moved the cursor: read again, it would draw elsewhere.
		if len(batch) > 0 || screen != nil && safe > sent {
			emit(batch, safe)
			batch, sent = nil, safe
		}
	}
	for lines != nil {
		select {
		case l, ok := <-lines:
			switch {
			case !ok:
				lines = nil
			case end != nil: // nothing follows the marker
			case l.end != "":
				end = parseEnd(l.end)
			default:
				next += l.n
				if screen != nil {
					batch = append(batch, screen.line([]byte(l.text), time.Now())...)
				} else if l.keep {
					batch = append(batch, l.text)
				}
				if screen == nil || !screen.held() {
					safe = next
				}
				if len(batch) >= batchLines {
					flush()
				}
			}
		case <-tick.C:
			if screen != nil {
				if batch = append(batch, screen.tick(time.Now())...); !screen.held() {
					safe = next
				}
			}
			flush()
		}
	}
	if screen != nil {
		batch = append(batch, screen.end(time.Now())...)
	}
	safe = next
	flush()
	waitErr := cmd.Wait()
	switch {
	case end != nil:
		return end, nil
	case ctx.Err() != nil:
		return nil, ctx.Err()
	case readErr != nil:
		return nil, fmt.Errorf("read output: %w", readErr)
	}
	reason := lastLine(stderr.b)
	if reason == "" && waitErr != nil {
		reason = waitErr.Error()
	}
	if reason == "" {
		reason = "connection closed"
	}
	return nil, fmt.Errorf("link lost: %s", reason)
}

func (d durable) Kill(ctx context.Context, t transport.Transport, key string) error {
	inR, inW, err := os.Pipe()
	if err != nil {
		return err
	}
	defer inW.Close()
	cmd := t.Command(ctx, "sh", "-c", killScript, "sh", key)
	if cmd.Stdin == nil {
		cmd.Stdin = inR
	}
	var out lastBytes
	cmd.Stdout, cmd.Stderr = &out, &out
	err = cmd.Start()
	inR.Close()
	if err == nil {
		err = cmd.Wait()
	}
	if err != nil && lastLine(out.b) != "" {
		return fmt.Errorf("%w: %s", err, lastLine(out.b))
	}
	return err
}

// parseEnd reads the end marker's text: "exit N", "gone" or "lost".
func parseEnd(s string) *End {
	if s == "gone" {
		return &End{Gone: true}
	}
	if code, ok := strings.CutPrefix(s, "exit "); ok {
		if n, err := strconv.Atoi(code); err == nil {
			return &End{Code: n}
		}
	}
	return &End{Lost: true}
}

type rawLine struct {
	text string
	keep bool   // false: clean emptied it (still counted in n)
	n    int64  // raw size, "\n" included
	end  string // the end marker's text, if this line is the marker
}

// readRaw is readLines for durable jobs: each complete line also carries its raw size, so the offset it
// resumes from never splits or skips a line, and a last line without "\n" (the link dropped mid-line) is
// not sent; it is read again on resume. A line starting with marker is the end marker.
func readRaw(r io.Reader, marker []byte, clean func([]byte) (string, bool), out chan<- rawLine) error {
	br := bufio.NewReaderSize(r, 64<<10)
	var (
		line []byte
		n    int64
		cut  bool
	)
	for {
		chunk, err := br.ReadSlice('\n')
		n += int64(len(chunk))
		if !cut {
			if room := maxLine - len(line); len(chunk) > room {
				line, cut = append(line, chunk[:room]...), true
			} else {
				line = append(line, chunk...)
			}
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		if err != nil {
			if err == io.EOF {
				return nil
			}
			return err
		}
		l := rawLine{n: n}
		raw := bytes.TrimSuffix(line, []byte("\n"))
		if rest, ok := bytes.CutPrefix(raw, marker); ok {
			l.end = string(rest)
		} else {
			l.text, l.keep = clean(raw)
		}
		out <- l
		line, n, cut = line[:0], 0, false
	}
}

// lastBytes keeps the last 4 KiB written to it.
type lastBytes struct{ b []byte }

func (w *lastBytes) Write(p []byte) (int, error) {
	if w.b = append(w.b, p...); len(w.b) > 4096 {
		w.b = w.b[len(w.b)-4096:]
	}
	return len(p), nil
}

func lastLine(b []byte) string {
	s := strings.TrimSpace(string(b))
	return strings.TrimSpace(s[strings.LastIndexByte(s, '\n')+1:])
}
