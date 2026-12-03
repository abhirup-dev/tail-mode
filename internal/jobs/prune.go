package jobs

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/abhirup-dev/tail-mode/internal/source"
	"github.com/abhirup-dev/tail-mode/internal/store"
	"github.com/abhirup-dev/tail-mode/internal/transport"
)

// DefaultPruneAge is how old a durable job dir that is not fully stored here must be before Prune removes it.
const DefaultPruneAge = 7 * 24 * time.Hour

// launchGrace: a dir with neither exit nor pid is a launch in progress for at least this long.
const launchGrace = time.Minute

// Why Prune kept a dir.
const (
	KeptRunning = "running"          // no exit and a live pid, or this tail-mode's row is still live
	KeptPartial = "not fully stored" // ended and known here, but its log is not all stored yet; too young to drop
	KeptYoung   = "newer"            // unknown or lost, younger than OlderThan
)

// pruneTimeout bounds each of Prune's two scripts.
var pruneTimeout = 2 * time.Minute

type PruneOpts struct {
	OlderThan time.Duration
	DryRun    bool
}

// PruneItem is one job dir Prune removed (or would remove), or one its script skipped.
type PruneItem struct {
	Key    string
	Reason string
	KB     int64
}

// PruneReport is what Prune did on one target.
type PruneReport struct {
	Root    bool           // the jobs root exists on the target
	Pruned  []PruneItem    // removed; with DryRun, the dirs that would be
	Kept    map[string]int // Kept* reason → count
	Skipped []PruneItem    // chosen, but the remove script found them unsafe or gone
	Others  []string       // entries in the jobs root that are not job dirs: never touched
}

// FreedKB is the size of the dirs in Pruned.
func (r PruneReport) FreedKB() (kb int64) {
	for _, p := range r.Pruned {
		kb += p.KB
	}
	return kb
}

// Prune removes durable job dirs (source.DurableDir) on t's target that are safe to remove, deciding each
// dir separately (pruneDecide). It never removes a running job's dir, nor one whose row in s is still live:
// that job's worker would relaunch the command on its next Follow. Errors are the target's (unreachable)
// or the store's.
func Prune(ctx context.Context, s *store.Store, t transport.Transport, o PruneOpts) (PruneReport, error) {
	rep := PruneReport{Kept: map[string]int{}}
	sctx, cancel := context.WithTimeout(ctx, pruneTimeout)
	defer cancel()
	sc, err := source.ScanDurable(sctx, t)
	if err != nil {
		return rep, err
	}
	rep.Root, rep.Others = sc.Root, sc.Others
	var chosen []PruneItem
	for _, e := range sc.Entries {
		k, err := knownJob(s, t, e.Key)
		if err != nil {
			return rep, err
		}
		prune, reason := pruneDecide(e, k, sc.Now, o.OlderThan)
		if !prune {
			rep.Kept[reason]++
			continue
		}
		chosen = append(chosen, PruneItem{Key: e.Key, Reason: reason, KB: e.KB})
	}
	if o.DryRun || len(chosen) == 0 {
		rep.Pruned = chosen
		return rep, nil
	}
	keys := make([]string, len(chosen))
	for i, c := range chosen {
		keys[i] = c.Key
	}
	rctx, cancel2 := context.WithTimeout(ctx, pruneTimeout)
	defer cancel2()
	removed, skipped, err := source.RemoveDurable(rctx, t, keys)
	if err != nil {
		return rep, err
	}
	gone := map[string]bool{}
	for _, k := range removed {
		gone[k] = true
	}
	for _, c := range chosen {
		switch why, ok := skipped[c.Key]; {
		case gone[c.Key]:
			rep.Pruned = append(rep.Pruned, c)
		case ok:
			rep.Skipped = append(rep.Skipped, PruneItem{Key: c.Key, Reason: why, KB: c.KB})
		default:
			rep.Skipped = append(rep.Skipped, PruneItem{Key: c.Key, Reason: "no answer from the remove script", KB: c.KB})
		}
	}
	return rep, nil
}

// known is what this store knows about a job dir: its row's status, and how much of its log is stored.
type known struct {
	live   bool
	stored int64
}

// knownJob looks key up in s (nil = unknown here). A live durable row with this key (id + start ms) keeps
// the dir whatever target it names: the same host may be reached as vps, root@vps or an IP. Only a row
// that also matches transport and target counts as storing this dir's log (ids are short; a key from
// another state dir can share an id).
func knownJob(s *store.Store, t transport.Transport, key string) (*known, error) {
	id, _, _ := strings.Cut(key, "-")
	j, err := s.GetJob(id, "")
	if errors.Is(err, store.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if DurableKey(j) != key || !durable(j) {
		return nil, nil
	}
	if store.Live(j.Status) {
		return &known{live: true}, nil
	}
	if j.Transport != t.Name() || j.Target != t.Target() {
		return nil, nil
	}
	off, err := s.Offset(j.ID)
	if err != nil {
		return nil, err
	}
	return &known{live: store.Live(j.Status), stored: off}, nil
}

// pruneDecide is the per-dir rule (SPEC "Durable jobs", Prune):
//
//  1. a running job (no exit, live pid; or neither exit nor pid yet, within launchGrace) is kept;
//     so is a job whose row here is still live;
//  2. an ended job known here whose stored offset reaches its log size is removed at once;
//  3. anything else (unknown here, lost, or not fully stored) is removed once its newest file is older
//     than olderThan. An unknown age (no mtime) counts as new.
func pruneDecide(e source.DurableEntry, k *known, now int64, olderThan time.Duration) (bool, string) {
	age, aged := time.Duration(0), e.MTime > 0 && now > 0
	if aged {
		age = time.Duration(now-e.MTime) * time.Second
	}
	if !e.Exit && (e.PID == "alive" || e.PID == "none" && (!aged || age < launchGrace)) {
		return false, KeptRunning
	}
	if k != nil && k.live {
		return false, KeptRunning
	}
	if e.Exit && k != nil && k.stored >= e.LogSize {
		return true, "fully stored here"
	}
	var why string
	switch {
	case k == nil:
		why = "unknown to this tail-mode"
	case !e.Exit:
		why = "lost (no exit status, pid gone)"
	default:
		why = "not fully stored"
	}
	if !aged || age < olderThan {
		if k != nil && e.Exit {
			return false, KeptPartial
		}
		return false, KeptYoung
	}
	return true, why + ", " + FormatAge(age) + " old"
}

// FormatAge is a coarse age or duration: 9d, 5h, 12m, 30s (whole units, rounded down).
func FormatAge(d time.Duration) string {
	switch {
	case d >= 24*time.Hour:
		return fmt.Sprintf("%dd", d/(24*time.Hour))
	case d >= time.Hour:
		return fmt.Sprintf("%dh", d/time.Hour)
	case d >= time.Minute:
		return fmt.Sprintf("%dm", d/time.Minute)
	}
	return fmt.Sprintf("%ds", d/time.Second)
}

// ParseAge reads --older-than / older_than: a Go duration ("36h", "90m") or whole or fractional days
// ("7d", "1.5d"). Negative ages are refused.
func ParseAge(s string) (time.Duration, error) {
	s = strings.TrimSpace(s)
	var d time.Duration
	var err error
	if days, ok := strings.CutSuffix(s, "d"); ok {
		var f float64
		if f, err = strconv.ParseFloat(days, 64); err == nil && f >= -1e5 && f <= 1e5 { // no NaN/Inf; sign checked below
			d = time.Duration(f * float64(24*time.Hour))
		} else {
			err = errors.New("not a number of days")
		}
	} else {
		d, err = time.ParseDuration(s)
	}
	if err != nil {
		return 0, err
	}
	if d < 0 {
		return 0, errors.New("must not be negative")
	}
	return d, nil
}
