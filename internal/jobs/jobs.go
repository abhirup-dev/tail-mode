// Package jobs is the job lifecycle: start a detached worker, run the source loop, stop, list.
// It knows nothing about specific source adapters or transports.
package jobs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/cenkalti/backoff/v4"

	"github.com/abhirup-dev/tail-mode/internal/proc"
	"github.com/abhirup-dev/tail-mode/internal/source"
	"github.com/abhirup-dev/tail-mode/internal/store"
	"github.com/abhirup-dev/tail-mode/internal/transport"
)

// NameRunningError: Start refuses a name the owner already has running (names must stay unambiguous).
type NameRunningError struct{ Name, ID string }

func (e *NameRunningError) Error() string {
	return fmt.Sprintf("job %q is already running as %s", e.Name, e.ID)
}

// Timings; variables so tests can shorten them.
var (
	claimWait     = 2 * time.Second  // Start waits this long for the worker to claim
	startingGrace = 10 * time.Second // an unlocked "starting" job is lost only after this
	stopWait      = 3 * time.Second  // SIGTERM → SIGKILL
	killWait      = 30 * time.Second // a durable job's remote kill
	appendBudget  = 30 * time.Second // retry budget for one Append batch
	flushBudget   = time.Second      // retry budget for a batch emitted while stopping
	finishBudget  = 30 * time.Second // retry budget for the final status write
	restartMin    = time.Second
	restartMax    = 30 * time.Second
	healthyAfter  = 60 * time.Second // a run this long resets the restart backoff
	// retried reports a failed store write about to be retried.
	retried = func(what string, err error, d time.Duration) {
		fmt.Fprintf(os.Stderr, "tail-mode _job: %s failed, retrying in %v: %v\n", what, d.Round(time.Millisecond), err)
	}
)

type StartOpts struct {
	Name      string
	Owner     string // "" = shared namespace
	Transport string // "" = local
	Target    string
	Spec      source.Spec
	Cwd       string // caller's working dir for local defaults; "" = unknown (relative local paths refused)
}

// Resolve applies source.LocalDefaults against o.Cwd to a local job (remote jobs keep the remote's
// defaults). Start calls it, and the returned job's Spec is the resolved one.
func (o StartOpts) Resolve() (StartOpts, error) {
	if o.Transport != "" && o.Transport != "local" {
		return o, nil
	}
	var err error
	o.Spec, err = source.LocalDefaults(o.Spec, o.Cwd)
	return o, err
}

// Start applies local defaults (Resolve), validates the source and transport, creates a "starting" row,
// launches the detached worker, and waits up to 2 s for it to claim the job. It returns the fresh row.
func Start(s *store.Store, o StartOpts) (store.Job, error) {
	o, err := o.Resolve()
	if err != nil {
		return store.Job{}, err
	}
	if o.Name != "" {
		if cur, err := s.GetJob(o.Name, o.Owner); err == nil && cur.Name == o.Name && store.Live(Status(s, cur)) {
			return store.Job{}, &NameRunningError{o.Name, cur.ID}
		}
	}
	src, err := source.New(o.Spec)
	if err != nil {
		return store.Job{}, err
	}
	t, err := transport.New(o.Transport, o.Target)
	if err != nil {
		return store.Job{}, err
	}
	spec, err := json.Marshal(o.Spec)
	if err != nil {
		return store.Job{}, err
	}
	desc := store.OneLine(src.Describe()) // one line: a multi-line cmd would break tables and headers
	if t.Target() != "" {
		desc = t.Target() + ": " + desc
	}
	j := store.Job{ID: store.NewJobID(), Name: o.Name, Owner: o.Owner, Kind: o.Spec.Kind, Transport: t.Name(), Target: t.Target(),
		Spec: string(spec), Describe: desc, Status: "starting", StartedAt: store.NowMS()}
	if err := s.CreateJob(j); err != nil {
		return j, err
	}
	if _, err := proc.Detach(s.Dir, "_job", j.ID); err != nil {
		_ = s.Finish(j.ID, "failed", 0, err.Error(), false)
		return j, err
	}
	for end := time.Now().Add(claimWait); ; time.Sleep(25 * time.Millisecond) {
		cur, err := s.GetJob(j.ID, "")
		if err != nil || cur.Status != "starting" || time.Now().After(end) {
			return cur, err
		}
	}
}

// Status is the effective status: a starting/running job whose worker does not hold its lock is lost
// ("starting" only after a grace period, since the worker may not have locked yet).
func Status(s *store.Store, j store.Job) string {
	if !store.Live(j.Status) {
		return j.Status
	}
	if proc.Locked(s.JobLock(j.ID)) {
		return j.Status
	}
	// The worker finishes its row before releasing the lock, so a fresh read settles a stale j.
	if cur, err := s.GetJob(j.ID, ""); err == nil && cur.Status != j.Status {
		return Status(s, cur)
	}
	if j.Status == "starting" && time.Since(time.UnixMilli(j.StartedAt)) < startingGrace {
		return "starting"
	}
	if j.Status == "running" && durable(j) && revive(s, j) {
		return "running"
	}
	return "lost"
}

// durable reports whether j runs on its own on its target (source.Durable): its worker can die without
// ending it.
func durable(j store.Job) bool {
	var spec source.Spec
	return json.Unmarshal([]byte(j.Spec), &spec) == nil && source.IsDurable(spec)
}

// DurableKey names j's dir on its target (source.DurableDir). The start time keeps it unique across state
// dirs that share a host.
func DurableKey(j store.Job) string { return fmt.Sprintf("%s-%d", j.ID, j.StartedAt) }

// revive detaches a new worker for a running durable job whose worker died, and reports whether one holds
// the lock within claimWait. Concurrent revivers are harmless: only one worker gets the lock.
func revive(s *store.Store, j store.Job) bool {
	if _, err := proc.Detach(s.Dir, "_job", j.ID); err != nil {
		return false
	}
	for end := time.Now().Add(claimWait); time.Now().Before(end); time.Sleep(25 * time.Millisecond) {
		if proc.Locked(s.JobLock(j.ID)) {
			return true
		}
	}
	return false
}

// List returns owner's jobs (every owner's if all) newest first, persisting lost ones.
func List(s *store.Store, owner string, all bool) ([]store.Job, error) {
	js, err := s.ListJobs(owner, all)
	if err != nil {
		return nil, err
	}
	for i, j := range js {
		st := Status(s, j)
		if st == j.Status {
			continue
		}
		if st == "lost" && !durable(j) { // a durable job is revived again on the next look
			_ = s.Finish(j.ID, "lost", 0, "", false)
		}
		js[i], _ = Refresh(s, j)
	}
	return js, nil
}

// Refresh re-reads j's row, keeping j's line stats, and sets its effective Status (also on a read error).
func Refresh(s *store.Store, j store.Job) (store.Job, error) {
	cur, err := s.GetJob(j.ID, "")
	if err != nil {
		j.Status = Status(s, j)
		return j, err
	}
	cur.Lines, cur.LastID, cur.LastTS = j.Lines, j.LastID, j.LastTS
	cur.Status = Status(s, cur)
	return cur, nil
}

// NotOwnerError is Stop refusing another owner's job without force. It names no flag or param:
// tail_stop adds "force: true".
type NotOwnerError struct{ Job, Owner, Caller string }

func (e *NotOwnerError) Error() string {
	return fmt.Sprintf("job %s belongs to owner %q, not you (owner %q)", e.Job, e.Owner, e.Caller)
}

// Stop stops a job. A starting job is marked stopped (its worker's claim then fails and it exits).
// A running job's worker is signalled only while it holds the lock (so the pid is ours):
// SIGTERM, wait ≤ 3 s, then SIGKILL its process group; an error if it still holds the lock.
// ref is resolved for owner (ids match any owner, names only owner's). A job of another non-empty
// owner is refused unless force; jobs in the shared namespace (owner "") can be stopped by anyone.
func Stop(s *store.Store, ref, owner string, force bool) (store.Job, error) {
	j, err := s.GetJob(ref, owner)
	if err != nil {
		return j, err
	}
	if j.Owner != "" && j.Owner != owner && !force {
		return j, &NotOwnerError{Job: j.ID, Owner: j.Owner, Caller: owner}
	}
	if j.Status == "starting" {
		ok, err := s.Abort(j.ID)
		if err != nil {
			return j, err
		}
		if ok {
			return s.GetJob(j.ID, "")
		}
		if j, err = s.GetJob(j.ID, ""); err != nil { // claimed meanwhile
			return j, err
		}
	}
	if j.Status != "running" {
		return j, nil
	}
	if durable(j) {
		return stopDurable(s, j)
	}
	// shortcut: on SIGKILL the source child has its own process group and survives until its next write
	// hits SIGPIPE; record the child's pgid if hung workers become common.
	if !proc.Terminate(j.PID, s.JobLock(j.ID), true, stopWait) {
		return j, fmt.Errorf("job %s: worker pid %d did not stop", j.ID, j.PID)
	}
	// Non-force: keep a terminal status the worker wrote itself (stopped, or failed if it dropped lines).
	if err := s.Finish(j.ID, "stopped", 0, "", false); err != nil {
		return j, err
	}
	return s.GetJob(j.ID, "")
}

// stopDurable kills a durable job on its target first (if that fails the job keeps running, attached),
// then marks it stopped, so that no observer revives its worker, then stops the worker. The worker may
// have seen the kill and written "exited"; stopped wins.
func stopDurable(s *store.Store, j store.Job) (store.Job, error) {
	src, t, err := open(j)
	if err != nil {
		return j, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), killWait)
	defer cancel()
	if err := src.(source.Durable).Kill(ctx, t, DurableKey(j)); err != nil {
		return j, fmt.Errorf("job %s: kill it on %s: %w", j.ID, j.Target, err)
	}
	if cur, err := s.GetJob(j.ID, ""); err == nil && (cur.Status == "running" || cur.Status == "exited") {
		if err := s.Finish(j.ID, "stopped", 0, "", true); err != nil {
			return j, err
		}
	}
	if !proc.Terminate(j.PID, s.JobLock(j.ID), true, stopWait) {
		return j, fmt.Errorf("job %s: worker pid %d did not stop", j.ID, j.PID)
	}
	return s.GetJob(j.ID, "")
}

// open builds j's source and transport.
func open(j store.Job) (source.Source, transport.Transport, error) {
	var spec source.Spec
	if err := json.Unmarshal([]byte(j.Spec), &spec); err != nil {
		return nil, nil, err
	}
	src, err := source.New(spec)
	if err != nil {
		return nil, nil, err
	}
	t, err := transport.New(j.Transport, j.Target)
	return src, t, err
}

// Run is the _job worker: lock, claim, then run the source loop. SIGTERM/SIGINT stop it.
// If the claim fails (stopped while starting) it exits cleanly without running, unless the job is a
// running durable one whose worker died: then it reattaches (the lock proves the old worker is gone).
func Run(s *store.Store, id string) error {
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer cancel()
	release, err := proc.Lock(s.JobLock(id))
	if err != nil {
		return err
	}
	defer release() // after the final Finish, so observers never see an unlocked live row
	ok, err := s.Claim(id, os.Getpid())
	reattach := false
	if err == nil && !ok {
		if j, gerr := s.GetJob(id, ""); gerr == nil && durable(j) {
			ok, err = s.Reattach(id, os.Getpid())
			reattach = ok
		}
	}
	if err != nil || !ok {
		return err
	}
	return runJob(ctx, s, id, reattach)
}

// retryWrite retries a store write with backoff for up to budget. It is never cancelled: a stop must
// still store the last lines and the final status.
func retryWrite(budget time.Duration, what string, op func() error) error {
	b := backoff.NewExponentialBackOff(
		backoff.WithInitialInterval(100*time.Millisecond),
		backoff.WithMaxInterval(5*time.Second),
		backoff.WithMaxElapsedTime(budget))
	return backoff.RetryNotify(op, b, func(err error, d time.Duration) { retried(what, err, d) })
}

func run(ctx context.Context, s *store.Store, id string) error { return runJob(ctx, s, id, false) }

// runJob runs job id's source loop; reattach: a new worker for a running durable job.
func runJob(ctx context.Context, s *store.Store, id string, reattach bool) error {
	j, err := s.GetJob(id, "")
	if err != nil {
		return err
	}
	finish := func(status string, code int, msg string) error {
		return retryWrite(finishBudget, "finish", func() error { return s.Finish(j.ID, status, code, msg, false) })
	}
	fail := func(err error) error {
		return errors.Join(err, finish("failed", 0, err.Error()))
	}
	var spec source.Spec
	if err := json.Unmarshal([]byte(j.Spec), &spec); err != nil {
		return fail(err)
	}
	src, err := source.New(spec)
	if err != nil {
		return fail(err)
	}
	t, err := transport.New(j.Transport, j.Target)
	if err != nil {
		return fail(err)
	}
	if rec, err := source.NewRecording(s.RawPath(j.ID)); err != nil {
		fmt.Fprintln(os.Stderr, "tail-mode: no recording:", err) // a view then shows the stored lines
	} else {
		defer rec.Close()
		ctx = source.WithRecorder(ctx, rec)
	}
	sweepRecordings(s)
	if spec.View {
		ctx = source.WithTerminal(ctx)
	}
	if d, ok := src.(source.Durable); ok {
		return runDurable(ctx, s, j, spec, d, t, reattach, finish, fail)
	}
	restart := src.RestartByDefault()
	if spec.Restart != nil {
		restart = *spec.Restart
	}

	// A batch that cannot be stored after retries cancels the source and fails the job:
	// never a clean exit after dropping lines.
	srcCtx, cancelSrc := context.WithCancel(ctx)
	defer cancelSrc()
	var mu sync.Mutex
	var appendErr error
	emit := func(lines []string) {
		mu.Lock()
		defer mu.Unlock()
		if appendErr != nil || len(lines) == 0 {
			return
		}
		ts, budget := store.NowMS(), appendBudget
		if ctx.Err() != nil {
			budget = flushBudget
		}
		if err := retryWrite(budget, "append", func() error { return s.Append(j.ID, lines, ts) }); err != nil {
			appendErr = fmt.Errorf("append failed, dropped %d line(s): %w", len(lines), err)
			cancelSrc()
		}
	}
	// ended reports how the job ends once srcCtx is done: failed on a dropped batch, else stopped.
	ended := func() (bool, error) {
		mu.Lock()
		aerr := appendErr
		mu.Unlock()
		if aerr != nil {
			return true, fail(aerr)
		}
		if ctx.Err() != nil {
			return true, finish("stopped", 0, "")
		}
		return false, nil
	}

	b := backoff.NewExponentialBackOff(
		backoff.WithInitialInterval(restartMin),
		backoff.WithMaxInterval(restartMax),
		backoff.WithRandomizationFactor(0),
		backoff.WithMaxElapsedTime(0)) // never give up restarting
	for attempt := 1; ; attempt++ {
		began := time.Now()
		err := src.Stream(srcCtx, t, attempt > 1, emit)
		if done, ret := ended(); done {
			return ret
		}
		if !restart {
			var ee *exec.ExitError
			switch {
			case err == nil:
				return finish("exited", 0, "")
			case errors.As(err, &ee):
				return finish("exited", ee.ExitCode(), source.ExitHint(spec, j.Target, ee.ExitCode()))
			default:
				return fail(err)
			}
		}
		if time.Since(began) >= healthyAfter {
			b.Reset()
		}
		reason := "source ended"
		if err != nil {
			reason = err.Error()
		}
		emit([]string{fmt.Sprintf("[tail-mode] restarted (attempt %d): %s", attempt, reason)})
		select {
		case <-srcCtx.Done():
			_, ret := ended()
			return ret
		case <-time.After(b.NextBackOff()):
		}
	}
}
