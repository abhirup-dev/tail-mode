package source

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/abhirup-dev/tail-mode/internal/testutil"
)

// durableSource is a durable cmd; its jobs live under a temp $HOME.
func durableSource(t *testing.T, cmd string) (Durable, string) {
	t.Helper()
	home := t.TempDir()
	t.Setenv("HOME", home)
	cfg, _ := json.Marshal(CmdConfig{Cmd: cmd, Durable: true})
	src, err := New(Spec{Kind: "cmd", Config: cfg})
	if err != nil {
		t.Fatal(err)
	}
	d, ok := src.(Durable)
	if !ok {
		t.Fatalf("durable cmd is a %T", src)
	}
	return d, home
}

// offsetCollector records emitted lines and the last offset.
type offsetCollector struct {
	mu     sync.Mutex
	lines  []string
	offset int64
}

func (c *offsetCollector) emit(b []string, off int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lines, c.offset = append(c.lines, b...), off
}

func (c *offsetCollector) get() ([]string, int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.lines...), c.offset
}

func TestDurableResumesWithoutRelaunch(t *testing.T) {
	d, home := durableSource(t, `echo run >>"$HOME/runs"; i=1; while [ $i -le 6 ]; do echo line$i; i=$((i+1)); sleep 0.2; done; exit 3`)
	var c offsetCollector
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		testutil.WaitFor(t, 10*time.Second, func() bool { l, _ := c.get(); return len(l) >= 2 })
		cancel() // the link drops mid-job
	}()
	if end, err := d.Follow(ctx, local(t), "k1", 0, true, c.emit); end != nil || err != context.Canceled {
		t.Fatalf("first follow: %+v %v", end, err)
	}
	_, off := c.get()
	end, err := d.Follow(context.Background(), local(t), "k1", off, true, c.emit)
	if err != nil || end == nil || end.Code != 3 || end.Lost {
		t.Fatalf("second follow: %+v %v", end, err)
	}
	lines, off := c.get()
	if want := []string{"line1", "line2", "line3", "line4", "line5", "line6"}; !reflect.DeepEqual(lines, want) {
		t.Fatalf("lines %q, want %q", lines, want)
	}
	if off != 36 {
		t.Fatalf("offset %d, want 36", off)
	}
	if runs, _ := os.ReadFile(filepath.Join(home, "runs")); string(runs) != "run\n" {
		t.Fatalf("job ran %q, want once", runs)
	}
	// An ended job is drained again from any offset, never relaunched.
	var again offsetCollector
	if end, err := d.Follow(context.Background(), local(t), "k1", 30, true, again.emit); err != nil || end == nil || end.Code != 3 {
		t.Fatalf("follow after end: %+v %v", end, err)
	}
	if l, _ := again.get(); !reflect.DeepEqual(l, []string{"line6"}) {
		t.Fatalf("from offset 30: %q", l)
	}
}

// A follow that may not launch (a reattach or resume) and finds the dir missing (pruned) ends Gone and
// never runs the command again.
func TestDurableMissingDirIsNotRelaunched(t *testing.T) {
	d, home := durableSource(t, `echo run >>"$HOME/runs"; echo hi`)
	var c offsetCollector
	end, err := d.Follow(context.Background(), local(t), "k", 0, false, c.emit)
	if err != nil || end == nil || !end.Gone {
		t.Fatalf("follow: %+v %v", end, err)
	}
	if _, err := os.Stat(filepath.Join(home, "runs")); !os.IsNotExist(err) {
		t.Fatalf("the command ran: %v", err)
	}
	if _, err := os.Stat(filepath.Join(home, ".cache/tail-mode/jobs/k")); !os.IsNotExist(err) {
		t.Fatalf("the dir was created: %v", err)
	}
}

func TestDurableCleansLinesAndEndsLastLine(t *testing.T) {
	d, _ := durableSource(t, `printf 'a\r\nb\033[0m\n\n\033[0m\nlast'`)
	var c offsetCollector
	end, err := d.Follow(context.Background(), local(t), "k", 0, true, c.emit)
	if err != nil || end == nil || end.Code != 0 {
		t.Fatalf("follow: %+v %v", end, err)
	}
	if l, _ := c.get(); !reflect.DeepEqual(l, []string{"a", "b", "", "last"}) {
		t.Fatalf("lines %q", l)
	}
}

func TestReadRawHoldsBackPartialLine(t *testing.T) {
	out := make(chan rawLine, 10)
	in := "a\r\n\x1b[0m\n" + strings.Repeat("x", maxLine+5) + "\n__TM_n exit 4\nb"
	if err := readRaw(strings.NewReader(in), []byte("__TM_n "), clean, out); err != nil {
		t.Fatal(err)
	}
	close(out)
	var got []rawLine
	for l := range out {
		got = append(got, l)
	}
	want := []rawLine{{text: "a", keep: true, n: 3}, {n: 5}, {text: strings.Repeat("x", maxLine), keep: true, n: maxLine + 6}, {n: 14, end: "exit 4"}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %d lines %+v", len(got), got[:min(len(got), 2)])
	}
}

// jobPID waits for the durable job under key to record its pid (its process group).
func jobPID(t *testing.T, home, key string) int {
	t.Helper()
	var pid int
	testutil.WaitFor(t, 10*time.Second, func() bool {
		b, err := os.ReadFile(filepath.Join(home, ".cache/tail-mode/jobs", key, "pid"))
		pid, _ = strconv.Atoi(strings.TrimSpace(string(b)))
		return err == nil && pid > 0
	})
	return pid
}

func TestDurableKill(t *testing.T) {
	d, home := durableSource(t, `echo started; sleep 30`)
	var c offsetCollector
	type res struct {
		end *End
		err error
	}
	done := make(chan res, 1)
	go func() {
		end, err := d.Follow(context.Background(), local(t), "k", 0, true, c.emit)
		done <- res{end, err}
	}()
	testutil.WaitFor(t, 10*time.Second, func() bool { l, _ := c.get(); return len(l) == 1 })
	pgid := jobPID(t, home, "k")
	if err := d.Kill(context.Background(), local(t), "k"); err != nil {
		t.Fatal(err)
	}
	select {
	case r := <-done:
		if r.err != nil || r.end == nil || r.end.Code != 143 {
			t.Fatalf("after kill: %+v %v", r.end, r.err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("follow did not end after kill")
	}
	if syscall.Kill(-pgid, 0) == nil {
		t.Fatalf("process group %d still alive", pgid)
	}
	// Killing an ended job is a no-op.
	if err := d.Kill(context.Background(), local(t), "k"); err != nil {
		t.Fatal(err)
	}
}

func TestDurableLost(t *testing.T) {
	d, home := durableSource(t, `sleep 30`)
	done := make(chan *End, 1)
	go func() {
		end, _ := d.Follow(context.Background(), local(t), "k", 0, true, func([]string, int64) {})
		done <- end
	}()
	_ = syscall.Kill(-jobPID(t, home, "k"), syscall.SIGKILL) // the wrapper too: no exit status
	select {
	case end := <-done:
		if end == nil || !end.Lost {
			t.Fatalf("want lost, got %+v", end)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("follow did not notice the job vanished")
	}
}
