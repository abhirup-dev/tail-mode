package jobs

import (
	"context"
	"fmt"
	"time"

	"github.com/cenkalti/backoff/v4"

	"github.com/abhirup-dev/tail-mode/internal/source"
	"github.com/abhirup-dev/tail-mode/internal/store"
	"github.com/abhirup-dev/tail-mode/internal/transport"
)

// runDurable is the worker loop of a durable job: follow it from the stored offset (each batch is stored
// with the offset past it, so a resume has no gaps or repeats), reconnecting with backoff whenever the
// link drops, until it ends on its target.
//
// Cancellation (SIGTERM/SIGINT) leaves the row running: Stop marks it stopped before signalling the
// worker, and anything else (a shutdown) only ends this worker; the next look at the job revives one
// (Status), which resumes where this one stopped.
func runDurable(ctx context.Context, s *store.Store, j store.Job, spec source.Spec, d source.Durable, t transport.Transport,
	reattach bool, finish func(string, int, string) error, fail func(error) error) error {
	var off int64
	if err := retryWrite(appendBudget, "read offset", func() (err error) { off, err = s.Offset(j.ID); return err }); err != nil {
		return fail(err)
	}
	srcCtx, cancelSrc := context.WithCancel(ctx)
	defer cancelSrc()
	var appendErr error
	emit := func(lines []string, o int64) { // Follow's calls and note's never overlap
		if appendErr != nil {
			return
		}
		ts, budget := store.NowMS(), appendBudget
		if ctx.Err() != nil {
			budget = flushBudget
		}
		if err := retryWrite(budget, "append", func() error { return s.AppendAt(j.ID, lines, ts, o) }); err != nil {
			appendErr = fmt.Errorf("append failed, dropped %d line(s): %w", len(lines), err)
			cancelSrc()
			return
		}
		off = o
	}
	note := func(format string, a ...any) { emit([]string{"[tail-mode] " + fmt.Sprintf(format, a...)}, off) }
	where := j.Target
	if where == "" {
		where = "local"
	}
	if reattach {
		note("reattached (new worker), resuming at byte %d", off)
	}

	b := backoff.NewExponentialBackOff(
		backoff.WithInitialInterval(restartMin),
		backoff.WithMaxInterval(restartMax),
		backoff.WithRandomizationFactor(0),
		backoff.WithMaxElapsedTime(0)) // never give up reconnecting
	for attempt := 1; ; attempt++ {
		began := time.Now()
		// Only this job's first worker, before anything was stored, may launch it: a reattach or a resume
		// that finds the dir missing (pruned, deleted) must not run the command a second time.
		end, err := d.Follow(srcCtx, t, DurableKey(j), off, !reattach && off == 0, emit)
		switch {
		case appendErr != nil:
			return fail(appendErr)
		case ctx.Err() != nil:
			return nil
		case end != nil && end.Gone:
			return finish("failed", 0, "its dir "+source.DurableDir(DurableKey(j))+" is gone on "+where+
				" (pruned or deleted); not relaunched, so the command never runs twice")
		case end != nil && end.Lost:
			return finish("failed", 0, "the job vanished on "+where+" without an exit status (killed with SIGKILL, or the host rebooted)")
		case end != nil:
			return finish("exited", end.Code, source.ExitHint(spec, j.Target, end.Code))
		}
		if time.Since(began) >= healthyAfter {
			b.Reset()
		}
		note("%v; reconnecting (attempt %d), the job keeps running on %s", err, attempt, where)
		select {
		case <-srcCtx.Done():
			if appendErr != nil {
				return fail(appendErr)
			}
			return nil
		case <-time.After(b.NextBackOff()):
		}
	}
}
