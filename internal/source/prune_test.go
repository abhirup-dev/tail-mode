package source

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"

	"github.com/abhirup-dev/tail-mode/internal/transport"
)

// RemoveDurable's script checks every name itself: only key-shaped, real, non-running dirs directly under
// the jobs root are removed, whatever names it is given.
func TestRemoveDurableChecksInScript(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	root := filepath.Join(home, ".cache/tail-mode/jobs")
	mk := func(rel string, files map[string]string) {
		d := filepath.Join(home, rel)
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
		for n, s := range files {
			_ = os.WriteFile(filepath.Join(d, n), []byte(s), 0o644)
		}
	}
	mk(".cache/tail-mode/jobs/ja1-1", map[string]string{"log": "x\n", "exit": "0"})
	mk(".cache/tail-mode/jobs/ja2-1", map[string]string{"log": "x\n", "pid": strconv.Itoa(os.Getpid())}) // running
	mk(".cache/tail-mode/jobs/notakey", nil)
	mk("victim", map[string]string{"keep": "1"})
	mk("target", map[string]string{"keep": "1"})
	_ = os.Symlink(filepath.Join(home, "target"), filepath.Join(root, "ja3-1"))
	tr, _ := transport.New("local", "")

	names := []string{"ja1-1", "ja2-1", "ja3-1", "ja4-1", "notakey", "../../../victim", "ja1-1/../../../../victim",
		"ja5-1\n", "-rf", "j-1", "jA1-1", ""}
	removed, skipped, err := RemoveDurable(context.Background(), tr, names)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(removed, []string{"ja1-1"}) {
		t.Fatalf("removed %q (skipped %q)", removed, skipped)
	}
	want := map[string]string{"ja2-1": "running", "ja3-1": "gone", "ja4-1": "gone", "notakey": "not a job dir name",
		"../../../victim": "not a job dir name", "ja1-1/../../../../victim": "not a job dir name", "-rf": "not a job dir name",
		"j-1": "not a job dir name", "jA1-1": "not a job dir name", "": "not a job dir name"}
	for n, why := range want {
		if skipped[n] != why {
			t.Errorf("%q: skipped %q, want %q", n, skipped[n], why)
		}
	}
	for _, p := range []string{"victim/keep", "target/keep", ".cache/tail-mode/jobs/ja2-1/log", ".cache/tail-mode/jobs/notakey"} {
		if _, err := os.Stat(filepath.Join(home, p)); err != nil {
			t.Errorf("%s was removed", p)
		}
	}
}

// A symlinked jobs root is never scanned or removed from.
func TestPruneSymlinkedRoot(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	elsewhere := filepath.Join(home, "elsewhere")
	if err := os.MkdirAll(filepath.Join(elsewhere, "ja1-1"), 0o755); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(elsewhere, "ja1-1", "exit"), []byte("0"), 0o644)
	_ = os.MkdirAll(filepath.Join(home, ".cache/tail-mode"), 0o755)
	_ = os.Symlink(elsewhere, filepath.Join(home, ".cache/tail-mode/jobs"))
	tr, _ := transport.New("local", "")
	sc, err := ScanDurable(context.Background(), tr)
	if err != nil || sc.Root || len(sc.Entries) != 0 || sc.Now == 0 {
		t.Fatalf("scan %+v %v", sc, err)
	}
	removed, skipped, err := RemoveDurable(context.Background(), tr, []string{"ja1-1"})
	if err != nil || len(removed) != 0 || skipped["ja1-1"] != "gone" {
		t.Fatalf("remove %q %q %v", removed, skipped, err)
	}
	if _, err := os.Stat(filepath.Join(elsewhere, "ja1-1", "exit")); err != nil {
		t.Fatal("removed through a symlinked root")
	}
}

// The scan reads ages on this OS's stat (BSD on macOS, GNU on Linux).
func TestScanDurableAges(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	d := filepath.Join(home, ".cache/tail-mode/jobs/ja1-1")
	_ = os.MkdirAll(d, 0o755)
	_ = os.WriteFile(filepath.Join(d, "log"), []byte("abc\n"), 0o644)
	tr, _ := transport.New("local", "")
	sc, err := ScanDurable(context.Background(), tr)
	if err != nil || len(sc.Entries) != 1 {
		t.Fatalf("%+v %v", sc, err)
	}
	e := sc.Entries[0]
	if e.MTime <= 0 || sc.Now-e.MTime > 60 || e.LogSize != 4 || e.PID != "none" || e.Exit {
		t.Fatalf("%+v now %d", e, sc.Now)
	}
}
