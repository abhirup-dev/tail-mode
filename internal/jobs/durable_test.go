package jobs

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/abhirup-dev/tail-mode/internal/source"
	"github.com/abhirup-dev/tail-mode/internal/store"
	"github.com/abhirup-dev/tail-mode/internal/testutil"
)

// startDurable starts a local durable cmd job (its dir under a temp $HOME, which detached workers inherit).
func startDurable(t *testing.T, s *store.Store, cmd string) (store.Job, string) {
	t.Helper()
	home := t.TempDir()
	t.Setenv("HOME", home)
	cfg, _ := json.Marshal(source.CmdConfig{Cmd: cmd, Durable: true})
	j, err := Start(s, StartOpts{Spec: source.Spec{Kind: "cmd", Config: cfg}, Cwd: home})
	if err != nil || j.Status != "running" {
		t.Fatalf("start: %+v %v", j, err)
	}
	return j, filepath.Join(home, ".cache/tail-mode/jobs", DurableKey(j))
}

func TestDurableJobOutlivesWorker(t *testing.T) {
	s := testutil.Store(t)
	j, _ := startDurable(t, s, `i=1; while [ $i -le 30 ]; do echo n$i; i=$((i+1)); sleep 0.1; done; exit 3`)
	testutil.WaitFor(t, 10*time.Second, func() bool { return len(texts(t, s, j.ID)) >= 5 })
	if err := syscall.Kill(j.PID, syscall.SIGKILL); err != nil { // the worker dies; the job does not
		t.Fatal(err)
	}
	testutil.WaitDead(t, j.PID)
	if st := Status(s, j); st != "running" { // looking at it revives a worker
		t.Fatalf("status after worker death: %s", st)
	}
	testutil.WaitFor(t, 20*time.Second, func() bool { cur, _ := s.GetJob(j.ID, ""); return !store.Live(Status(s, cur)) })
	cur, _ := s.GetJob(j.ID, "")
	if cur.Status != "exited" || cur.ExitCode != 3 || cur.PID == j.PID {
		t.Fatalf("end: %+v", cur)
	}
	var got []string
	reattached := false
	for _, l := range texts(t, s, j.ID) {
		if strings.HasPrefix(l, "[tail-mode] reattached") {
			reattached = true
		} else {
			got = append(got, l)
		}
	}
	want := make([]string, 30)
	for i := range want {
		want[i] = fmt.Sprintf("n%d", i+1)
	}
	if strings.Join(got, ",") != strings.Join(want, ",") || !reattached {
		t.Fatalf("reattached=%v lines %q", reattached, got)
	}
}

func TestDurableStop(t *testing.T) {
	s := testutil.Store(t)
	j, dir := startDurable(t, s, `echo up; sleep 30`)
	testutil.WaitFor(t, 10*time.Second, func() bool { return len(texts(t, s, j.ID)) == 1 })
	b, _ := os.ReadFile(filepath.Join(dir, "pid"))
	pgid, _ := strconv.Atoi(strings.TrimSpace(string(b)))
	j, err := Stop(s, j.ID, "", false)
	if err != nil || j.Status != "stopped" {
		t.Fatalf("stop: %+v %v", j, err)
	}
	if pgid == 0 || syscall.Kill(-pgid, 0) == nil {
		t.Fatalf("job group %d still alive", pgid)
	}
	if _, err := os.Stat(filepath.Join(dir, "exit")); err != nil {
		t.Fatalf("no exit status after stop: %v", err)
	}
}
