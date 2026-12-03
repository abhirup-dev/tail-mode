package source

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"regexp"
	"strconv"
	"strings"

	"github.com/abhirup-dev/tail-mode/internal/transport"
)

// KeyRE is the shape of a durable job's key (jobs.DurableKey: "<id>-<started_at ms>", id "j" + hex): the
// only names prune ever deletes. pruneScripts check the same shape in sh (keyOK).
var KeyRE = regexp.MustCompile(`^j[0-9a-f]+-[0-9]+$`)

// DurableEntry is one durable job dir on a target, as ScanDurable saw it.
type DurableEntry struct {
	Key     string
	Exit    bool   // the exit file exists: the job ended
	PID     string // "alive", "dead" (kill -0 fails) or "none" (no pid file yet)
	LogSize int64  // bytes in log; -1 = no log
	MTime   int64  // newest mtime of the dir and its files, unix seconds on the target; 0 = unknown
	KB      int64  // du -sk
}

// DurableScan is ScanDurable's result: the target's clock, its job dirs, and the other entries in the jobs
// root, which prune reports but never touches.
type DurableScan struct {
	Now     int64 // unix seconds on the target
	Root    bool  // the jobs root exists
	Entries []DurableEntry
	Others  []string
}

// pruneLib is shared by both prune scripts: the jobs root (built here, never passed in) and keyOK, the
// KeyRE check in POSIX sh (case patterns, so a newline or a second '-' cannot slip through).
const pruneLib = `[ -n "$HOME" ] || { echo "tail-mode: HOME is not set"; exit 1; }
r="$HOME/.cache/tail-mode/jobs"
keyOK() { case $1 in j?*-?*) ;; *) return 1;; esac; h=${1%%-*}; h=${h#j}; t=${1#*-}
  case $h in *[!0-9a-f]*) return 1;; esac; case $t in *[!0-9]*) return 1;; esac; }
`

// scanScript lists the jobs root read-only: "now <secs>", then one tab-separated line per entry:
// "D key exit pid logsize mtime kb" for a job dir, "O name" for anything else (a symlink, a file, another
// name). The mtime is GNU stat's, else BSD's; anything else prints 0 (unknown: prune keeps it).
const scanScript = pruneLib + `echo "now $(date +%s)"
[ -d "$r" ] && [ ! -L "$r" ] || exit 0
echo root
mt() { stat -c %Y "$1" 2>/dev/null || stat -f %m "$1" 2>/dev/null || echo 0; }
for e in "$r"/* "$r"/.[!.]* "$r"/..?*; do
  [ -e "$e" ] || [ -L "$e" ] || continue
  n=${e##*/}
  if [ -L "$e" ] || [ ! -d "$e" ] || ! keyOK "$n"; then printf 'O\t%s\n' "$n"; continue; fi
  x=0; [ -e "$e/exit" ] && x=1
  p=none; if [ -e "$e/pid" ]; then p=dead; kill -0 "$(cat "$e/pid" 2>/dev/null)" 2>/dev/null && p=alive; fi
  s=-1; [ -f "$e/log" ] && s=$(wc -c <"$e/log" | tr -d ' ')
  m=$(mt "$e"); for f in "$e"/*; do [ -e "$f" ] || continue; v=$(mt "$f"); [ "$v" -gt "$m" ] 2>/dev/null && m=$v; done
  k=$(du -sk "$e" 2>/dev/null | cut -f1)
  printf 'D\t%s\t%s\t%s\t%s\t%s\t%s\n' "$n" "$x" "$p" "$s" "$m" "${k:-0}"
done`

// removeScript deletes the job dirs named by its args, each only if it is still safe: a name of the key
// shape, a real dir (not a symlink) directly under a root that is not a symlink, and not a running job
// (no exit file and a live pid). It prints "R key" per removed dir and "S key reason" per skipped one.
const removeScript = pruneLib + `[ -d "$r" ] && [ ! -L "$r" ] || { for n in "$@"; do printf 'S\t%s\tgone\n' "$n"; done; exit 0; }
for n in "$@"; do
  keyOK "$n" || { printf 'S\t%s\tnot a job dir name\n' "$n"; continue; }
  e="$r/$n"
  if [ -L "$e" ] || [ ! -d "$e" ]; then printf 'S\t%s\tgone\n' "$n"; continue; fi
  if [ ! -e "$e/exit" ] && [ -e "$e/pid" ] && kill -0 "$(cat "$e/pid" 2>/dev/null)" 2>/dev/null; then printf 'S\t%s\trunning\n' "$n"; continue; fi
  if rm -rf -- "$e" 2>/dev/null && [ ! -e "$e" ]; then printf 'R\t%s\n' "$n"; else printf 'S\t%s\tcould not remove\n' "$n"; fi
done`

// ScanDurable lists the durable job dirs on t (read-only).
func ScanDurable(ctx context.Context, t transport.Transport) (DurableScan, error) {
	out, err := runScript(ctx, t, scanScript)
	if err != nil {
		return DurableScan{}, err
	}
	var sc DurableScan
	seenNow := false
	for _, l := range strings.Split(string(out), "\n") {
		fs := strings.Split(l, "\t")
		switch {
		case strings.HasPrefix(l, "now "):
			sc.Now, err = strconv.ParseInt(strings.TrimPrefix(l, "now "), 10, 64)
			seenNow = err == nil
		case l == "root":
			sc.Root = true
		case fs[0] == "O" && len(fs) >= 2:
			sc.Others = append(sc.Others, strings.Join(fs[1:], "\t"))
		case fs[0] == "D" && len(fs) == 7 && KeyRE.MatchString(fs[1]):
			e := DurableEntry{Key: fs[1], Exit: fs[2] == "1", PID: fs[3]}
			e.LogSize = num(fs[4], -1)
			e.MTime = num(fs[5], 0)
			e.KB = num(fs[6], 0)
			sc.Entries = append(sc.Entries, e)
		}
	}
	if !seenNow {
		return sc, fmt.Errorf("unexpected output from the scan: %q", lastLine(out))
	}
	return sc, nil
}

// RemoveDurable deletes the job dirs keys on t in one script, which re-checks each one (removeScript). It
// returns the removed keys and, for the others, why they were skipped.
func RemoveDurable(ctx context.Context, t transport.Transport, keys []string) (removed []string, skipped map[string]string, err error) {
	skipped = map[string]string{}
	if len(keys) == 0 {
		return nil, skipped, nil
	}
	out, err := runScript(ctx, t, removeScript, keys...)
	if err != nil {
		return nil, skipped, err
	}
	for _, l := range strings.Split(string(out), "\n") {
		fs := strings.SplitN(l, "\t", 3)
		switch {
		case fs[0] == "R" && len(fs) == 2:
			removed = append(removed, fs[1])
		case fs[0] == "S" && len(fs) == 3:
			skipped[fs[1]] = fs[2]
		}
	}
	return removed, skipped, nil
}

func num(s string, def int64) int64 {
	if n, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64); err == nil {
		return n
	}
	return def
}

// runScript runs `sh -c script sh args…` on t and returns its stdout. stdin is held open and unwritten:
// ssh's remote side stops on its EOF. A failure carries the last line of stderr (e.g. ssh's reason).
func runScript(ctx context.Context, t transport.Transport, script string, args ...string) ([]byte, error) {
	inR, inW, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	defer inW.Close()
	cmd := t.Command(ctx, append([]string{"sh", "-c", script, "sh"}, args...)...)
	if cmd.Stdin == nil {
		cmd.Stdin = inR
	}
	var out bytes.Buffer
	var stderr lastBytes
	cmd.Stdout, cmd.Stderr = &out, &stderr
	err = cmd.Start()
	inR.Close()
	if err == nil {
		err = cmd.Wait()
	}
	if err != nil {
		if why := lastLine(stderr.b); why != "" {
			return out.Bytes(), fmt.Errorf("%s", why)
		}
		if why := lastLine(out.Bytes()); why != "" {
			return out.Bytes(), fmt.Errorf("%w: %s", err, why)
		}
		return out.Bytes(), err
	}
	return out.Bytes(), nil
}
