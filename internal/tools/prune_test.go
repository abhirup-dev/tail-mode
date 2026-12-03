package tools

import (
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"
)

// tail_prune's text: a dry run lists what would go, a prune what went and what it freed, then a definitive
// "nothing to remove" with the kept counts; bad params name the fix.
func TestPruneTool(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	root := filepath.Join(home, ".cache/tail-mode/jobs")
	mk := func(key string, files map[string]string, age time.Duration) {
		d := filepath.Join(root, key)
		_ = os.MkdirAll(d, 0o755)
		ts := time.Now().Add(-age)
		for n, s := range files {
			_ = os.WriteFile(filepath.Join(d, n), []byte(s), 0o644)
			_ = os.Chtimes(filepath.Join(d, n), ts, ts)
		}
		_ = os.Chtimes(d, ts, ts)
	}
	mk("ja00001-1", map[string]string{"log": "x\n", "exit": "0"}, 9*24*time.Hour)                    // unknown, old
	mk("ja00002-1", map[string]string{"log": "x\n", "exit": "0"}, time.Hour)                         // unknown, young
	mk("ja00003-1", map[string]string{"log": "x\n", "pid": strconv.Itoa(os.Getpid())}, 30*time.Hour) // running
	_ = os.WriteFile(filepath.Join(root, "notes.txt"), nil, 0o644)
	cs := client(t, testStore(t))

	out := call(t, cs, "tail_prune", map[string]any{"dry_run": true})
	has(t, "dry run", out, "prune: dry run · would remove 1 dir on this machine · would free ",
		"\nkept: 2 · 1 running · 1 newer than 7d\n", "not_job_dirs[1]: notes.txt",
		"pruned[1]{dir,reason,size}:\n  ja00001-1,\"unknown to this tail-mode, 9d old\",", "tail_prune older_than=7d (without dry_run) removes them")
	if _, err := os.Stat(filepath.Join(root, "ja00001-1")); err != nil {
		t.Fatal("dry run deleted")
	}
	out = call(t, cs, "tail_prune", map[string]any{})
	has(t, "prune", out, "prune: removed 1 dir on this machine · freed ", "pruned[1]{dir,reason,size}:\n  ja00001-1,")
	out = call(t, cs, "tail_prune", map[string]any{})
	has(t, "again", out, "prune: nothing to remove on this machine\nkept: 2 · 1 running · 1 newer than 7d\n",
		"tail_prune older_than=<shorter, e.g. 1d> also removes the 1 kept by age")

	has(t, "bad age", callErr(t, cs, "tail_prune", map[string]any{"older_than": "-1d"}), "error: older_than \"-1d\": must not be negative", "help: a duration such as")
	has(t, "bad host", callErr(t, cs, "tail_prune", map[string]any{"host": "-oProxyCommand=x"}), "error: invalid ssh host", "help: host is an ssh host")
}
