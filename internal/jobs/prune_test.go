package jobs

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/abhirup-dev/tail-mode/internal/source"
	"github.com/abhirup-dev/tail-mode/internal/store"
	"github.com/abhirup-dev/tail-mode/internal/testutil"
	"github.com/abhirup-dev/tail-mode/internal/transport"
)

// fakeDir makes a durable job dir under root as a job's wrapper would leave it: pid ("alive" = this test
// process, "dead" = an exited child, "" = no pid file), exit (if exit >= 0), log, all aged by age.
func fakeDir(t *testing.T, root, key, pid string, exit int, log string, age time.Duration) string {
	t.Helper()
	d := filepath.Join(root, key)
	if err := os.MkdirAll(d, 0o755); err != nil {
		t.Fatal(err)
	}
	write := func(name, s string) {
		if err := os.WriteFile(filepath.Join(d, name), []byte(s), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write("log", log)
	switch pid {
	case "alive":
		write("pid", strconv.Itoa(os.Getpid()))
	case "dead":
		write("pid", strconv.Itoa(deadPID(t)))
	}
	if exit >= 0 {
		write("exit", strconv.Itoa(exit))
	}
	ts := time.Now().Add(-age)
	ents, _ := os.ReadDir(d)
	for _, e := range ents {
		_ = os.Chtimes(filepath.Join(d, e.Name()), ts, ts)
	}
	_ = os.Chtimes(d, ts, ts)
	return d
}

func deadPID(t *testing.T) int {
	c := exec.Command("true")
	if err := c.Run(); err != nil {
		t.Fatal(err)
	}
	return c.Process.Pid
}

// knownRow records key's job in s as a local durable job with status and stored offset.
func knownRow(t *testing.T, s *store.Store, key, status string, stored int64) {
	t.Helper()
	id, started, _ := strings.Cut(key, "-")
	ms, _ := strconv.ParseInt(started, 10, 64)
	cfg, _ := json.Marshal(source.CmdConfig{Cmd: "x", Durable: true})
	spec, _ := json.Marshal(source.Spec{Kind: "cmd", Config: cfg})
	j := store.Job{ID: id, Kind: "cmd", Transport: "local", Spec: string(spec), Status: "running", StartedAt: ms}
	if err := s.CreateJob(j); err != nil {
		t.Fatal(err)
	}
	if err := s.AppendAt(id, []string{"x"}, store.NowMS(), stored); err != nil {
		t.Fatal(err)
	}
	if status != "running" {
		if err := s.Finish(id, status, 0, "", true); err != nil {
			t.Fatal(err)
		}
	}
}

func pruneHome(t *testing.T) (root string, tr transport.Transport) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	root = filepath.Join(home, ".cache/tail-mode/jobs")
	tr, err := transport.New("local", "")
	if err != nil {
		t.Fatal(err)
	}
	return root, tr
}

func keys(items []PruneItem) []string {
	var ks []string
	for _, it := range items {
		ks = append(ks, it.Key+" "+it.Reason)
	}
	slices.Sort(ks)
	return ks
}

func TestPruneRules(t *testing.T) {
	s := testutil.Store(t)
	root, tr := pruneHome(t)
	const day = 24 * time.Hour
	old := 8 * day
	// Rule 1: running jobs are kept at any age; so is a launch in progress and a job this store still follows.
	fakeDir(t, root, "ja00001-1", "alive", -1, "up\n", 30*day)
	fakeDir(t, root, "ja00002-1", "", -1, "", 0)
	fakeDir(t, root, "ja00003-1", "", 0, "a\n", old)
	knownRow(t, s, "ja00003-1", "running", 2)
	fakeDir(t, root, "ja00004-1", "dead", 0, "a\n", old) // live row naming the host another way (root@vps vs vps)
	if err := s.CreateJob(store.Job{ID: "ja00004", Kind: "cmd", Transport: "ssh", Target: "elsewhere", Status: "running", StartedAt: 1,
		Spec: `{"kind":"cmd","config":{"cmd":"x","durable":true}}`}); err != nil {
		t.Fatal(err)
	}
	// Rule 2: ended, known, fully stored → removed at once (also with the offset past a log without "\n").
	fakeDir(t, root, "jb00001-1", "dead", 0, "a\nb\n", 0)
	knownRow(t, s, "jb00001-1", "exited", 4)
	fakeDir(t, root, "jb00002-1", "dead", 3, "a\nb", 0)
	knownRow(t, s, "jb00002-1", "exited", 4)
	// Rule 3: not fully stored, unknown, lost: by age only.
	fakeDir(t, root, "jc00001-1", "dead", 0, "a\nb\n", day)
	knownRow(t, s, "jc00001-1", "stopped", 2)
	fakeDir(t, root, "jc00002-1", "dead", 0, "a\nb\n", old)
	knownRow(t, s, "jc00002-1", "exited", 2)
	fakeDir(t, root, "jc00003-1", "dead", 0, "a\n", day)
	fakeDir(t, root, "jc00004-1", "dead", 0, "a\n", old)
	fakeDir(t, root, "jc00005-1", "dead", -1, "a\n", time.Hour)
	fakeDir(t, root, "jc00006-1", "dead", -1, "a\n", old)
	fakeDir(t, root, "jc00007-2", "dead", 0, "a\n", day) // same id as a row, other start time: unknown
	knownRow(t, s, "jc00007-1", "exited", 2)
	fakeDir(t, root, "jc00008-1", "dead", -1, "a\n", old)
	knownRow(t, s, "jc00008-1", "failed", 2)
	// Rule 4: anything that is not a job dir is reported, never touched.
	outside := t.TempDir()
	fakeDir(t, outside, "jd00001-1", "dead", 0, "keep\n", old)
	if err := os.Symlink(filepath.Join(outside, "jd00001-1"), filepath.Join(root, "jd00001-1")); err != nil {
		t.Fatal(err)
	}
	fakeDir(t, root, "notes", "", -1, "", old)
	fakeDir(t, root, "jzz-1", "", 0, "", old)
	fakeDir(t, root, "j12-34-5", "", 0, "", old)
	_ = os.WriteFile(filepath.Join(root, "README"), []byte("x"), 0o644)
	_ = os.WriteFile(filepath.Join(root, "jf00001-1"), []byte("a file"), 0o644)

	wantPruned := []string{
		"jb00001-1 fully stored here",
		"jb00002-1 fully stored here",
		"jc00002-1 not fully stored, 8d old",
		"jc00004-1 unknown to this tail-mode, 8d old",
		"jc00006-1 unknown to this tail-mode, 8d old",
		"jc00008-1 lost (no exit status, pid gone), 8d old",
	}
	wantKept := map[string]int{KeptRunning: 4, KeptPartial: 1, KeptYoung: 3}
	wantOthers := []string{"README", "j12-34-5", "jd00001-1", "jf00001-1", "jzz-1", "notes"}

	// Rule 5: a dry run reports exactly that and deletes nothing.
	dry, err := Prune(context.Background(), s, tr, PruneOpts{OlderThan: DefaultPruneAge, DryRun: true})
	if err != nil {
		t.Fatal(err)
	}
	others := slices.Sorted(slices.Values(dry.Others))
	if got := keys(dry.Pruned); !slices.Equal(got, wantPruned) || !maps(dry.Kept, wantKept) || !slices.Equal(others, wantOthers) {
		t.Fatalf("dry run:\npruned %q\nkept %v\nothers %q", got, dry.Kept, others)
	}
	for _, p := range wantPruned {
		if _, err := os.Stat(filepath.Join(root, strings.Fields(p)[0])); err != nil {
			t.Fatalf("dry run deleted %s", p)
		}
	}

	rep, err := Prune(context.Background(), s, tr, PruneOpts{OlderThan: DefaultPruneAge})
	if err != nil {
		t.Fatal(err)
	}
	if got := keys(rep.Pruned); !slices.Equal(got, wantPruned) || len(rep.Skipped) != 0 || rep.FreedKB() <= 0 {
		t.Fatalf("prune: %q skipped %v freed %d", got, rep.Skipped, rep.FreedKB())
	}
	ents, _ := os.ReadDir(root)
	var left []string
	for _, e := range ents {
		left = append(left, e.Name())
	}
	wantLeft := slices.Sorted(slices.Values(append([]string{"ja00001-1", "ja00002-1", "ja00003-1", "ja00004-1", "jc00001-1", "jc00003-1", "jc00005-1", "jc00007-2"}, wantOthers...)))
	if !slices.Equal(left, wantLeft) {
		t.Fatalf("left %q\nwant %q", left, wantLeft)
	}
	if _, err := os.Stat(filepath.Join(outside, "jd00001-1", "log")); err != nil {
		t.Fatal("a symlinked dir's target was touched")
	}

	// Idempotent: nothing left to remove. older_than 0 removes everything not running, still sparing the
	// launch in progress and the job this store follows.
	if rep, _ = Prune(context.Background(), s, tr, PruneOpts{OlderThan: DefaultPruneAge}); len(rep.Pruned) != 0 {
		t.Fatalf("second prune removed %v", rep.Pruned)
	}
	rep, _ = Prune(context.Background(), s, tr, PruneOpts{})
	if got := len(rep.Pruned); got != 4 || rep.Kept[KeptRunning] != 4 {
		t.Fatalf("older_than 0: pruned %q kept %v", keys(rep.Pruned), rep.Kept)
	}
}

func maps(a, b map[string]int) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	return true
}

func TestPruneNoRoot(t *testing.T) {
	s := testutil.Store(t)
	_, tr := pruneHome(t)
	rep, err := Prune(context.Background(), s, tr, PruneOpts{OlderThan: DefaultPruneAge})
	if err != nil || rep.Root || len(rep.Pruned)+len(rep.Kept)+len(rep.Others) != 0 {
		t.Fatalf("%+v %v", rep, err)
	}
}

// A real durable job: kept while it runs, removed once it ended and its worker stored all of it.
func TestPruneRealDurableJob(t *testing.T) {
	s := testutil.Store(t)
	j, dir := startDurable(t, s, `echo one; sleep 1; echo two`)
	testutil.WaitFor(t, 5*time.Second, func() bool { _, err := os.Stat(dir); return err == nil }) // launched
	tr, _ := transport.New("local", "")
	rep, err := Prune(context.Background(), s, tr, PruneOpts{})
	if err != nil || len(rep.Pruned) != 0 || rep.Kept[KeptRunning] != 1 {
		t.Fatalf("while running: %+v %v", rep, err)
	}
	testutil.WaitFor(t, 15*time.Second, func() bool { cur, _ := s.GetJob(j.ID, ""); return !store.Live(cur.Status) })
	rep, err = Prune(context.Background(), s, tr, PruneOpts{OlderThan: DefaultPruneAge})
	if err != nil || len(rep.Pruned) != 1 || rep.Pruned[0].Reason != "fully stored here" {
		t.Fatalf("after end: %+v %v", rep, err)
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("dir still there: %v", err)
	}
}

func TestParseAge(t *testing.T) {
	for in, want := range map[string]time.Duration{"7d": 7 * 24 * time.Hour, "1.5d": 36 * time.Hour, "36h": 36 * time.Hour, "0": 0, "0d": 0} {
		if got, err := ParseAge(in); err != nil || got != want {
			t.Errorf("ParseAge(%q) = %v, %v", in, got, err)
		}
	}
	for _, in := range []string{"", "7x", "d", "-1d", "-5m", "NaNd", "Infd", "7 d"} {
		if _, err := ParseAge(in); err == nil {
			t.Errorf("ParseAge(%q): no error", in)
		}
	}
}
