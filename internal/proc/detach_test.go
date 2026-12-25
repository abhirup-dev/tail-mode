package proc

import (
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// A detached process is its own session leader, below nobody of ours, and without T3's session mark; it
// keeps the rest of the environment.
func TestDetachLeavesTheSession(t *testing.T) {
	t.Setenv(sessionMark, "x")
	t.Setenv("KEEP", "1")
	out := filepath.Join(t.TempDir(), "out")
	t.Setenv("DETACHED_OUT", out)
	pid, err := Detach(t.TempDir(), "_report")
	if err != nil {
		t.Fatal(err)
	}
	var got string
	for end := time.Now().Add(5 * time.Second); got == "" && time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		b, _ := os.ReadFile(out)
		got = string(b)
	}
	if want := "mark= stage= keep=1 leader=true"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
	defer syscall.Kill(pid, syscall.SIGKILL)
	for p := pid; p > 1; { // up from the child: this process must not be there
		b, err := exec.Command("ps", "-o", "ppid=", "-p", strconv.Itoa(p)).Output()
		if err != nil {
			t.Fatal(err)
		}
		if p, _ = strconv.Atoi(strings.TrimSpace(string(b))); p == os.Getpid() {
			t.Fatal("still below its caller")
		}
	}
}

// A detached test binary must not detach again: a TestMain that does not handle the args would fork without end.
func TestDetachedTestCannotDetach(t *testing.T) {
	t.Setenv(testChildVar, "1")
	if pid, err := Detach(t.TempDir(), "_report"); err == nil {
		t.Fatalf("started %d", pid)
	}
}
