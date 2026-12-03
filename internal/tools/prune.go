package tools

import (
	"context"
	"fmt"
	"strings"

	toon "github.com/toon-format/toon-go"

	"github.com/abhirup-dev/tail-mode/internal/jobs"
	"github.com/abhirup-dev/tail-mode/internal/transport"
)

type PruneIn struct {
	Caller           // unused: every tool takes owner; prune is per target, not per owner
	Host      string `json:"host,omitempty" jsonschema:"ssh host whose durable job dirs to clean up (as in your ssh config, e.g. vps); omit for this machine"`
	OlderThan string `json:"older_than,omitempty" jsonschema:"dirs of jobs unknown to this tail-mode, lost, or not fully stored here are removed once their newest file is older than this, e.g. 7d, 36h (default ${pruneAge}); running jobs are always kept, fully stored ended jobs always removed"`
	DryRun    bool   `json:"dry_run,omitempty" jsonschema:"report what would be removed; delete nothing"`
}

func (h *handler) prune(ctx context.Context, in PruneIn) (string, error) {
	age := jobs.DefaultPruneAge
	if in.OlderThan != "" {
		var err error
		if age, err = jobs.ParseAge(in.OlderThan); err != nil {
			return "", fail(`a duration such as "7d", "36h" or "90m"`, "older_than %q: %v", in.OlderThan, err)
		}
	}
	tname, where := "local", "this machine"
	if in.Host != "" {
		tname, where = "ssh", in.Host
	}
	t, err := transport.New(tname, in.Host)
	if err != nil {
		return "", fail(`host is an ssh host as in your ssh config, e.g. host="vps"`, "%v", err)
	}
	again := "tail_prune" + hostArg(in.Host)
	rep, err := jobs.Prune(ctx, h.s, t, jobs.PruneOpts{OlderThan: age, DryRun: in.DryRun})
	if err != nil {
		if in.Host != "" {
			return "", fail(fmt.Sprintf("check that `ssh %s true` works without a prompt, then retry %s", in.Host, again),
				"cannot reach %s: %v", in.Host, err)
		}
		return "", fail("retry "+again, "prune on %s: %v", where, err)
	}
	newer := "newer than " + jobs.FormatAge(age)
	kept := keptText(rep.Kept, newer)

	if len(rep.Pruned) == 0 && len(rep.Skipped) == 0 {
		head := []toon.Field{f("prune", "nothing to remove on "+where)}
		switch {
		case kept != "":
			head = append(head, f("kept", kept))
		case !rep.Root:
			head[0].Value = "nothing to remove on " + where + " (no durable job dirs)"
		}
		out := kv(head...)
		if len(rep.Others) > 0 {
			out += kv(f("not_job_dirs", rep.Others))
		}
		var help []string
		if n := rep.Kept[jobs.KeptYoung] + rep.Kept[jobs.KeptPartial]; n > 0 {
			help = append(help, fmt.Sprintf("%s older_than=<shorter, e.g. 1d> also removes the %d kept by age", again, n))
		}
		return out + helpBlock(help...), nil
	}

	verb := fmt.Sprintf("removed %s on %s · freed %s", plural(len(rep.Pruned), "dir", "dirs"), where, kbText(rep.FreedKB()))
	if in.DryRun {
		verb = fmt.Sprintf("dry run · would remove %s on %s · would free %s", plural(len(rep.Pruned), "dir", "dirs"), where, kbText(rep.FreedKB()))
	}
	head := []toon.Field{f("prune", verb), f("root", "~/.cache/tail-mode/jobs")}
	if kept != "" {
		head = append(head, f("kept", kept))
	}
	out := kv(head...)
	if len(rep.Skipped) > 0 {
		out += newTable("skipped", itemRows(rep.Skipped, false), len(rep.Skipped)).String()
	}
	if len(rep.Others) > 0 {
		out += kv(f("not_job_dirs", rep.Others))
	}
	rows := itemRows(rep.Pruned, true)
	return render(out, newTable("pruned", rows, len(rows)), func(shown int) string {
		var help []string
		if in.DryRun {
			help = append(help, fmt.Sprintf("%s older_than=%s (without dry_run) removes them", again, jobs.FormatAge(age)))
		}
		if shown < len(rows) {
			help = append(help, fmt.Sprintf("%d of %d dirs shown (output budget)", shown, len(rows)))
		}
		return helpBlock(help...)
	}), nil
}

func hostArg(host string) string {
	if host == "" {
		return ""
	}
	return " host=" + host
}

// keptText is "2 · 1 running · 1 newer than 7d" ("" when nothing was kept; no commas, which TOON would quote).
func keptText(kept map[string]int, newer string) string {
	total := 0
	var parts []string
	for _, r := range []string{jobs.KeptRunning, jobs.KeptPartial, jobs.KeptYoung} {
		if n := kept[r]; n > 0 {
			total += n
			if r == jobs.KeptYoung {
				r = newer
			}
			parts = append(parts, fmt.Sprintf("%d %s", n, r))
		}
	}
	if total == 0 {
		return ""
	}
	return fmt.Sprintf("%d · %s", total, strings.Join(parts, " · "))
}

func itemRows(items []jobs.PruneItem, withSize bool) []toon.Object {
	rows := make([]toon.Object, len(items))
	for i, it := range items {
		fs := []toon.Field{f("dir", it.Key), f("reason", it.Reason)}
		if withSize {
			fs = append(fs, f("size", kbText(it.KB)))
		}
		rows[i] = toon.NewObject(fs...)
	}
	return rows
}

// kbText renders a size in KiB (du -sk) as 12K, 3.4M or 1.2G.
func kbText(kb int64) string {
	switch {
	case kb >= 1<<20:
		return fmt.Sprintf("%.1fG", float64(kb)/(1<<20))
	case kb >= 1<<10:
		return fmt.Sprintf("%.1fM", float64(kb)/(1<<10))
	}
	return fmt.Sprintf("%dK", kb)
}
