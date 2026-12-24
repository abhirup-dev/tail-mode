package source

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/abhirup-dev/tail-mode/internal/testutil"
)

func newRecording(t *testing.T, dir string) *Recording {
	t.Helper()
	r, err := NewRecording(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { r.Close() })
	return r
}

// readAll reads a recording from offset 0 the way a view does.
func readAll(t *testing.T, dir string) string {
	t.Helper()
	var out []byte
	for off := int64(0); ; {
		b, next, err := ReadRecording(dir, off, 7)
		if err != nil {
			t.Fatal(err)
		}
		if len(b) == 0 && next == off {
			return string(out)
		}
		out, off = append(out, b...), next
	}
}

// A cmd with a terminal has one of the view's size, keeps its exit code, and its raw bytes are recorded
// while the emitted lines stay clean. Without a terminal it is recorded all the same.
func TestCmdIsRecorded(t *testing.T) {
	for tty, want := range map[bool][2]string{
		true:  {"18 100\r\n\x1b[31mred\x1b[0m\r\n", "18 100|red"},
		false: {"\x1b[31mred\x1b[0m\n", "red"},
	} {
		src, err := New(Spec{Kind: "cmd", Config: json.RawMessage(`{"cmd":"test -t 1 && stty size; printf '\\033[31mred\\033[0m\\n'; exit 5"}`)})
		if err != nil {
			t.Fatal(err)
		}
		dir := t.TempDir()
		ctx := WithRecorder(context.Background(), newRecording(t, dir))
		if tty {
			ctx = WithTerminal(ctx)
		}
		var lines []string
		err = src.Stream(ctx, local(t), false, func(l []string) { lines = append(lines, l...) })
		var ee *exec.ExitError
		if !errors.As(err, &ee) || ee.ExitCode() != 5 {
			t.Errorf("tty=%v: err %v, want exit 5", tty, err)
		}
		if got := strings.Join(lines, "|"); got != want[1] {
			t.Errorf("tty=%v: lines %q", tty, got)
		}
		if raw := readAll(t, dir); raw != want[0] {
			t.Errorf("tty=%v: raw %q", tty, raw)
		}
	}
}

// A long recording keeps its latest output, and offsets stay valid across segments and reopening.
func TestRecordingKeepsLatest(t *testing.T) {
	defer func(n int64) { segmentSize = n }(segmentSize)
	segmentSize = 10
	dir := t.TempDir()
	r := newRecording(t, dir)
	for _, s := range []string{"aaaaaaaaaa", "bbbbbbbbbb", "cccccccccc"} {
		_, _ = r.Write([]byte(s))
	}
	r = newRecording(t, dir)
	_, _ = r.Write([]byte("dd"))
	if got := readAll(t, dir); got != "ccccccccccdd" {
		t.Errorf("kept %q", got)
	}
	if b, next, err := ReadRecording(dir, 25, 100); string(b) != "ccccc" || next != 30 || err != nil {
		t.Errorf("from 25: %q %d %v", b, next, err)
	}
	if !Complete(dir, 32) || Complete(dir, 33) {
		t.Error("the recording ends at 32")
	}
}

// A worker that did not record (an older version, a full disk) leaves a gap: the job goes on, and the
// recording says it is incomplete, also to the next worker.
func TestRecordingGap(t *testing.T) {
	dir := t.TempDir()
	for _, r := range []*Recording{newRecording(t, dir), newRecording(t, dir)} {
		if b, err := io.ReadAll(recordLog(WithRecorder(context.Background(), r), strings.NewReader("x\n"), 42, "__TM")); string(b) != "x\n" || err != nil {
			t.Errorf("%q %v", b, err)
		}
	}
	if Complete(dir, 0) {
		t.Error("not marked incomplete")
	}
}

func TestLateReadStartsNearTheEnd(t *testing.T) {
	dir := t.TempDir()
	_, _ = newRecording(t, dir).Write(bytes.Repeat([]byte("0123456\n"), lateTail/8+100))
	b, next, err := ReadRecording(dir, 0, 100)
	if err != nil || next != 800+100 || !strings.HasPrefix(string(b), "0123456\n") {
		t.Errorf("%q %d %v", b, next, err)
	}
}

// However the log is chunked and wherever the link drops, it is recorded once and without the end marker.
func TestLogTee(t *testing.T) {
	const log, marker = "ab\n__TM_x\n\n__TM_n\nlast\n", "__TM_n "
	for size := 1; size < 30; size++ {
		for cut := 0; cut <= len(log); cut++ {
			dir := t.TempDir()
			ctx := WithRecorder(context.Background(), newRecording(t, dir))
			resume := int64(strings.LastIndexByte(log[:cut], '\n') + 1) // the store has whole lines only
			for _, part := range []struct {
				off int64
				s   string
			}{{0, log[:cut]}, {resume, log[resume:] + marker + "exit 0\n"}} {
				r := recordLog(ctx, strings.NewReader(part.s), part.off, marker)
				for b := make([]byte, size); ; {
					if _, err := r.Read(b); err != nil {
						break
					}
				}
			}
			if got := readAll(t, dir); got != log {
				t.Fatalf("size %d cut %d: %q", size, cut, got)
			}
		}
	}
}

// A durable cmd with a terminal: recorded, and a kill also ends its processes, which are in the
// terminal's own session.
func TestDurableTerminalKill(t *testing.T) {
	d, home := durableSource(t, `test -t 1 && echo tty; sh -c 'echo $$ >"$HOME/child"; exec sleep 60'; echo end`)
	dir := t.TempDir()
	ctx := WithTerminal(WithRecorder(context.Background(), newRecording(t, dir)))
	var c offsetCollector
	ended := make(chan *End, 1)
	go func() { e, _ := d.Follow(ctx, local(t), "k", 0, true, c.emit); ended <- e }()
	var child int
	testutil.WaitFor(t, 10*time.Second, func() bool {
		b, _ := os.ReadFile(filepath.Join(home, "child"))
		child, _ = strconv.Atoi(strings.TrimSpace(string(b)))
		l, _ := c.get()
		return child > 0 && len(l) > 0
	})
	if err := d.Kill(context.Background(), local(t), "k"); err != nil {
		t.Fatal(err)
	}
	if e := <-ended; e == nil || e.Code == 0 {
		t.Errorf("end %+v", e)
	}
	testutil.WaitFor(t, 5*time.Second, func() bool { return syscall.Kill(child, 0) != nil })
	if l, _ := c.get(); l[0] != "tty" {
		t.Errorf("lines %q", l)
	}
	if raw := readAll(t, dir); !strings.HasPrefix(raw, "tty\r\n") {
		t.Errorf("raw %q", raw)
	}
}

// Stopping a viewed job also ends a command that ignores HUP, and leaves no pid file behind.
func TestTerminalStop(t *testing.T) {
	tmp, bin := t.TempDir(), t.TempDir()
	t.Setenv("TMPDIR", tmp)
	for _, name := range []string{"cat", "sleep"} { // a slow machine must not delay the KILL past the grace
		real, err := exec.LookPath(name)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(bin, name), []byte("#!/bin/sh\n/bin/sleep 0.15\nexec "+real+` "$@"`+"\n"), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("PATH", bin+":"+os.Getenv("PATH"))
	pid := filepath.Join(t.TempDir(), "pid")
	src, err := New(Spec{Kind: "cmd", Config: json.RawMessage(`{"cmd":"trap 'echo bye' TERM; trap '' HUP; echo $$ >` + pid + `; echo \"[$TM_TTY]\"; while :; do sleep 1; done"}`)})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(WithTerminal(context.Background()))
	var lines []string
	ended := make(chan error, 1)
	go func() {
		ended <- src.Stream(ctx, local(t), false, func(l []string) { lines = append(lines, l...) })
	}()
	var child int
	testutil.WaitFor(t, 10*time.Second, func() bool {
		b, _ := os.ReadFile(pid)
		child, _ = strconv.Atoi(strings.TrimSpace(string(b)))
		return child > 0
	})
	time.Sleep(300 * time.Millisecond)
	cancel()
	<-ended
	testutil.WaitFor(t, 3*time.Second, func() bool { return syscall.Kill(child, 0) != nil })
	if left, _ := os.ReadDir(tmp); len(left) != 0 || lines[0] != "[]" || lines[len(lines)-1] != "bye" { // what it prints on TERM is kept
		t.Errorf("left %v, lines %q", left, lines)
	}
}

// The pid file is the terminal's own: one named by an outer job's environment is not touched.
func TestTerminalIgnoresInheritedFile(t *testing.T) {
	outer := filepath.Join(t.TempDir(), "outer")
	if err := os.WriteFile(outer, []byte("1"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("TM_TTY", outer)
	src, err := New(Spec{Kind: "cmd", Config: json.RawMessage(`{"cmd":"true"}`)})
	if err != nil {
		t.Fatal(err)
	}
	if err := src.Stream(WithTerminal(context.Background()), local(t), false, func([]string) {}); err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(outer); string(b) != "1" {
		t.Errorf("overwritten: %q", b)
	}
}

// A viewed durable job followed again after a link drop goes on with the same screen: a row that is only
// drawn again is not stored twice.
func TestDurableScreenOutlivesLink(t *testing.T) {
	d, home := durableSource(t, `printf 'A\nB\nC\n'; sleep 0.5; printf '\033[2AB\n'; echo x >"$HOME/drawn"; while [ ! -e "$HOME/go" ]; do sleep 0.1; done; printf '\nend\n'`)
	ctx := WithTerminal(context.Background())
	var c offsetCollector
	link, drop := context.WithCancel(ctx)
	ended := make(chan *End, 1)
	go func() { e, _ := d.Follow(link, local(t), "k", 0, true, c.emit); ended <- e }()
	testutil.WaitFor(t, 10*time.Second, func() bool { _, err := os.Stat(filepath.Join(home, "drawn")); return err == nil })
	time.Sleep(1200 * time.Millisecond) // the follow script reads every 0.5 s
	drop()
	if e := <-ended; e != nil {
		t.Fatalf("ended: %+v", e)
	}
	if err := os.WriteFile(filepath.Join(home, "go"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	_, off := c.get()
	if e, err := d.Follow(ctx, local(t), "k", off, false, c.emit); e == nil || err != nil {
		t.Fatal(e, err)
	}
	if l, _ := c.get(); strings.Join(l, "|") != "A|B|C|end" {
		t.Errorf("lines %q", l)
	}
}

// A stop while the terminal is still starting: the command never runs on, however slow the start is.
func TestTerminalStopWhileStarting(t *testing.T) {
	script, err := exec.LookPath("script")
	if err != nil {
		t.Skip("no script")
	}
	bin, out, tmp := t.TempDir(), t.TempDir(), t.TempDir()
	for name, sh := range map[string]string{
		"script": "case $1 in --version) exec " + script + " --version;; esac\n" +
			`sleep "$(printf %s "$*" | tr '\n' ' ' | sed 's/.*DELAY=\([0-9.]*\).*/\1/')"` + "\nexec " + script + ` "$@"`,
		"stty": "sleep 0.15",
	} {
		if err := os.WriteFile(filepath.Join(bin, name), []byte("#!/bin/sh\n"+sh+"\n"), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("PATH", bin+":"+os.Getenv("PATH"))
	t.Setenv("TMPDIR", tmp)
	var wg sync.WaitGroup
	for _, delay := range []string{"0", "0.05", "0.1", "0.15", "0.2", "0.25", "0.3", "0.6"} {
		src, err := New(Spec{Kind: "cmd", Config: json.RawMessage(`{"cmd":"DELAY=` + delay + `; trap '' HUP TERM; sleep 2; echo x >` + out + `/$DELAY"}`)})
		if err != nil {
			t.Fatal(err)
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(WithTerminal(context.Background()), 400*time.Millisecond)
			defer cancel()
			_ = src.Stream(ctx, local(t), false, func([]string) {})
		}()
	}
	wg.Wait()
	time.Sleep(2500 * time.Millisecond)
	if ran, _ := os.ReadDir(out); len(ran) != 0 {
		t.Errorf("ran on after the stop: %v", ran)
	}
	if left, _ := os.ReadDir(tmp); len(left) != 0 {
		t.Errorf("left %v", left)
	}
}

// Without a usable script or temp dir the command runs as it is, with nothing added to its output.
func TestTerminalFallback(t *testing.T) {
	t.Setenv("TMPDIR", filepath.Join(t.TempDir(), "missing"))
	src, err := New(Spec{Kind: "cmd", Config: json.RawMessage(`{"cmd":"echo a; exit 4"}`)})
	if err != nil {
		t.Fatal(err)
	}
	var lines []string
	err = src.Stream(WithTerminal(context.Background()), local(t), false, func(l []string) { lines = append(lines, l...) })
	var ee *exec.ExitError
	if !errors.As(err, &ee) || ee.ExitCode() != 4 || strings.Join(lines, "|") != "a" {
		t.Errorf("%q %v", lines, err)
	}
}
