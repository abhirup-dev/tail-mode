package source

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/abhirup-dev/tail-mode/internal/testutil"
)

func zmxSource(t *testing.T, cfg string) Source {
	t.Helper()
	src, err := New(Spec{Kind: "zmx", Config: json.RawMessage(cfg)})
	if err != nil {
		t.Fatal(err)
	}
	return src
}

func TestZmxConfig(t *testing.T) {
	for _, cfg := range []string{``, `{"session":""}`, `{"session":"-x"}`, `{"session":"a b"}`,
		`{"session":"a","backlog":-1}`, `{"sesion":"a"}`} {
		if _, err := New(Spec{Kind: "zmx", Config: json.RawMessage(cfg)}); err == nil {
			t.Errorf("New(zmx %s) succeeded", cfg)
		}
	}
	argv := func(cfg, target string, resumed bool) []string {
		t.Helper()
		r := argvRecorder{target: target}
		if err := zmxSource(t, cfg).Stream(context.Background(), &r, resumed, func([]string) {}); err != nil {
			t.Fatal(err)
		}
		return r.argv
	}
	if got := argv(`{"session":"dev"}`, "", false); !reflect.DeepEqual(got, []string{"sh", "-c", zmxScript, "sh", "dev", "50"}) {
		t.Fatalf("local argv %q", got)
	}
	if got := argv(`{"session":"dev","backlog":7}`, "", true); got[5] != "0" {
		t.Fatalf("resumed argv %q", got)
	}
	got := argv(`{"session":"dev","backlog":7}`, "box", false)
	if want := []string{"sh", "-c", command{}.profileStep(), "sh", "sh", "-c", zmxScript, "sh", "dev", "7"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("remote argv %q", got)
	}
	if d := zmxSource(t, `{"session":"dev"}`).Describe(); d != "zmx tail dev" {
		t.Fatalf("Describe %q", d)
	}
}

func TestZmxClean(t *testing.T) {
	for in, want := range map[string]string{
		"ZMX_TASK_COMPLETED:5bcc:127":                            "",
		"ZMX_TASK_COMPLETED:d2a2:0":                              "",
		"me$ make test; echo ZMX_TASK_COMPLETED:92f4:$?":         "me$ make test",
		"echo one; echo ZMX_TASK_COMPLETED:d2a2:$?":              "echo one",
		"echo ZMX_TASK_COMPLETED:d2a2:0 is a fine line to print": "echo ZMX_TASK_COMPLETED:d2a2:0 is a fine line to print",
		"line 3":              "line 3",
		"me % e\becho second": "me % echo second",
		"\bx\b\by":            "y",
	} {
		got, ok := zmxClean(in)
		if (want == "") == ok || got != want {
			t.Errorf("zmxClean(%q) = %q, %v; want %q", in, got, ok, want)
		}
	}
}

// fakeZmx puts a fake zmx first on PATH. It lists session "dev" while <dir>/alive exists; history prints
// h1..h60, the echoed run command wrapped at the screen width, its output and marker, then an unterminated
// prompt; tail calls run tail<N>.sh (N = 1, 2, …) from dir.
func fakeZmx(t *testing.T, tails ...string) string {
	t.Helper()
	dir := t.TempDir()
	script := `#!/bin/sh
d=$(dirname "$0")
case $1 in
list) echo other; [ -e "$d/alive" ] && echo dev; exit 0;;
version) printf 'socket_dir\t/fake/sock\n';;
history) [ "$2" = dev ] && [ "$3" = --scrollback ] || exit 9
  [ -e "$d/hist" ] && exec cat "$d/hist"
  i=1; while [ $i -le 60 ]; do echo h$i; i=$((i+1)); done
  echo 'me$ echo hi; echo ZMX_TA'; echo 'SK_COMPLETED:ab12:$?'; echo hi; echo ZMX_TASK_COMPLETED:ab12:0; printf 'me$ ';;
tail) [ "$2" = dev ] || exit 9; n=$(cat "$d/n" 2>/dev/null || echo 0); n=$((n+1)); echo $n > "$d/n"; . "$d/tail$n.sh";;
*) exit 9;;
esac
`
	if err := os.WriteFile(filepath.Join(dir, "zmx"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	for i, body := range tails {
		if err := os.WriteFile(filepath.Join(dir, "tail"+strconv.Itoa(i+1)+".sh"), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(dir, "alive"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+":/usr/bin:/bin")
	return dir
}

func TestZmxBacklogRetailAndEnd(t *testing.T) {
	fakeZmx(t,
		`printf 'echo a; echo ZMX_TASK_COMPLETED:cd34:$?\r\n\ra\r\nZMX_TASK_COMPLETED:cd34:0\r\n'`, // a run task ends tail; 6 rows of history = h60, the echoed run (2 rows), hi, marker, prompt
		`printf '\033[1mb\033[0m\r\n'; rm "$d/alive"`,                                              // the session goes away
	)
	var c collector
	if err := zmxSource(t, `{"session":"dev","backlog":6}`).Stream(context.Background(), local(t), false, c.emit); err != nil {
		t.Fatal(err)
	}
	want := []string{"h60", "me$ echo hi", "hi", "me$ ", "echo a", "a", "b", "[tail-mode] zmx session dev ended"}
	if got := c.get(); !reflect.DeepEqual(got, want) {
		t.Fatalf("lines\n got %q\nwant %q", got, want)
	}
}

// A session that ends while its last row is an unterminated prompt: the note gets its own line.
func TestZmxEndAfterPrompt(t *testing.T) {
	fakeZmx(t, `printf 'c\r\nme$ '; rm "$d/alive"`)
	var c collector
	if err := zmxSource(t, `{"session":"dev","backlog":0}`).Stream(context.Background(), local(t), false, c.emit); err != nil {
		t.Fatal(err)
	}
	want := []string{"c", "me$ ", "[tail-mode] zmx session dev ended"}
	if got := c.get(); !reflect.DeepEqual(got, want) {
		t.Fatalf("lines\n got %q\nwant %q", got, want)
	}
}

func TestZmxSeamDropsRepeats(t *testing.T) {
	dir := fakeZmx(t, `printf 'n4\r\nn5\r\nn6\r\n'; rm "$d/alive"`) // tail attached at n4, history ran at n5
	if err := os.WriteFile(filepath.Join(dir, "hist"), []byte("n1\nn2\nn3\nn4\nn5"), 0o644); err != nil {
		t.Fatal(err)
	}
	var c collector
	if err := zmxSource(t, `{"session":"dev"}`).Stream(context.Background(), local(t), false, c.emit); err != nil {
		t.Fatal(err)
	}
	if got, want := c.get(), []string{"n1", "n2", "n3", "n4", "n5", "n6", "[tail-mode] zmx session dev ended"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("lines\n got %q\nwant %q", got, want)
	}
}

func TestZmxSeam(t *testing.T) {
	run := func(burst, after []string) []string {
		var s zmxSeam
		var out []string
		for _, l := range []string{"a", "b", "x", "x"} {
			out = append(out, s.push(l)...)
		}
		s.open = true
		for _, l := range burst {
			out = append(out, s.push(l)...)
		}
		out = append(out, s.flush()...)
		for _, l := range after {
			out = append(out, s.push(l)...)
		}
		return out
	}
	for _, tc := range []struct{ burst, after, want []string }{
		{nil, []string{"c", "d"}, []string{"a", "b", "x", "x", "c", "d"}},                     // nothing held
		{[]string{"c", "d"}, nil, []string{"a", "b", "x", "x", "c", "d"}},                     // no overlap
		{[]string{"b", "x", "x", "c"}, []string{"x"}, []string{"a", "b", "x", "x", "c", "x"}}, // overlap 3
		{[]string{"x", "x", "x"}, nil, []string{"a", "b", "x", "x", "x"}},                     // repeats: only the burst is compared
		{nil, []string{"x", "x"}, []string{"a", "b", "x", "x", "x", "x"}},                     // lines after the seam end are new
	} {
		if got := run(tc.burst, tc.after); !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%q + %q: got %q want %q", tc.burst, tc.after, got, tc.want)
		}
	}
}

func TestZmxSeamLateLinesKept(t *testing.T) {
	dir := fakeZmx(t, `sleep 1; printf 'n5\r\n'; rm "$d/alive"`) // quiet at attach; n5 again after the seam end
	if err := os.WriteFile(filepath.Join(dir, "hist"), []byte("n4\nn5\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	var c collector
	if err := zmxSource(t, `{"session":"dev"}`).Stream(context.Background(), local(t), false, c.emit); err != nil {
		t.Fatal(err)
	}
	if got, want := c.get(), []string{"n4", "n5", "n5", "[tail-mode] zmx session dev ended"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("lines %q want %q", got, want)
	}
}

func TestZmxResumedSkipsHistory(t *testing.T) {
	fakeZmx(t, `echo live; rm "$d/alive"`)
	var c collector
	if err := zmxSource(t, `{"session":"dev"}`).Stream(context.Background(), local(t), true, c.emit); err != nil {
		t.Fatal(err)
	}
	if got := c.get(); !reflect.DeepEqual(got, []string{"live", "[tail-mode] zmx session dev ended"}) {
		t.Fatalf("lines %q", got)
	}
}

func TestZmxErrors(t *testing.T) {
	dir := fakeZmx(t, `exit 1`)
	var ee *exec.ExitError
	err := zmxSource(t, `{"session":"dev","backlog":0}`).Stream(context.Background(), local(t), false, func([]string) {})
	if !errors.As(err, &ee) || ee.ExitCode() != 1 {
		t.Fatalf("tail failing while the session lives: want exit 1, got %v", err)
	}

	os.Remove(filepath.Join(dir, "alive"))
	var c collector
	err = zmxSource(t, `{"session":"dev"}`).Stream(context.Background(), local(t), false, c.emit)
	if err == nil || errors.As(err, &ee) || !strings.Contains(err.Error(), `zmx session "dev" not found on local (zmx socket dir /fake/sock`) {
		t.Fatalf("missing session: %v", err)
	}
	if got := c.get(); len(got) != 0 {
		t.Fatalf("missing session emitted %q", got)
	}

	t.Setenv("PATH", "/usr/bin:/bin")
	err = zmxSource(t, `{"session":"dev"}`).Stream(context.Background(), local(t), false, func([]string) {})
	if err == nil || !strings.HasPrefix(err.Error(), "zmx not found on local") {
		t.Fatalf("missing zmx: %v", err)
	}
}

// Live check against the real zmx: TAIL_MODE_ZMX_TEST=1 go test -run ZmxLive ./internal/source/
func TestZmxLive(t *testing.T) {
	if os.Getenv("TAIL_MODE_ZMX_TEST") == "" {
		t.Skip("TAIL_MODE_ZMX_TEST not set")
	}
	name := fmt.Sprintf("tm-zmx-test-%d", time.Now().UnixNano())
	zmxCmd := func(args ...string) {
		t.Helper()
		if out, err := exec.Command("zmx", args...).CombinedOutput(); err != nil {
			t.Fatalf("zmx %q: %v\n%s", args, err, out)
		}
	}
	zmxCmd("run", name, "-d", "bash", "-c", "for i in 1 2 3; do echo before-$i; done")
	t.Cleanup(func() { exec.Command("zmx", "kill", name).Run() })
	time.Sleep(time.Second)

	ctx, cancel := context.WithCancel(context.Background())
	var c collector
	done := make(chan error, 1)
	go func() { done <- zmxSource(t, `{"session":"`+name+`"}`).Stream(ctx, local(t), false, c.emit) }()
	has := func(s string) bool { return slices.Contains(c.get(), s) }
	testutil.WaitFor(t, 10*time.Second, func() bool { return has("before-3") })
	time.Sleep(500 * time.Millisecond) // let tail attach
	zmxCmd("run", name, "-d", "bash", "-c", "echo after-1")
	testutil.WaitFor(t, 10*time.Second, func() bool { return has("after-1") })
	zmxCmd("run", name, "-d", "bash", "-c", "echo after-2") // the first task ended the first zmx tail
	testutil.WaitFor(t, 10*time.Second, func() bool { return has("after-2") })
	for _, l := range c.get() {
		if strings.Contains(l, "ZMX_TASK_COMPLETED") {
			t.Fatalf("marker leaked: %q", c.get())
		}
	}
	cancel()
	<-done
	if out, _ := exec.Command("zmx", "list", "--short").Output(); !slices.Contains(strings.Fields(string(out)), name) {
		t.Fatal("stop killed the zmx session")
	}

	var c2 collector // a session that ends ends the job cleanly, with a note
	go func() {
		done <- zmxSource(t, `{"session":"`+name+`","backlog":0}`).Stream(context.Background(), local(t), false, c2.emit)
	}()
	time.Sleep(time.Second)
	zmxCmd("kill", name)
	select {
	case err := <-done:
		if got := c2.get(); err != nil || len(got) == 0 || got[len(got)-1] != "[tail-mode] zmx session "+name+" ended" {
			t.Fatalf("session end: %v, lines %q", err, got)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("stream did not end with the session")
	}
}
