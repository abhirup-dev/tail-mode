package source

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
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
	r.skipTo(50)
	_, _ = r.Write([]byte("e"))
	if b, next, err := ReadRecording(dir, 32, 100); string(b) != "e" || next != 51 || err != nil {
		t.Errorf("over a gap: %q %d %v", b, next, err)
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
