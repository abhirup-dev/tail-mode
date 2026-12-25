package follow

import (
	"context"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"time"

	"github.com/abhirup-dev/tail-mode/internal/deliver"
	"github.com/abhirup-dev/tail-mode/internal/proc"
	"github.com/abhirup-dev/tail-mode/internal/store"
)

// To hear only of one job's end, a Claude agent in T3 runs `tail-mode wait JOB --done` as a background command: its exit wakes the agent
// and T3 shows it as a background-activity row, where a T3 notifier's digest shows as a message from another
// agent. The two agree on who reports the end through a claim: a notifiers row (job, "wait:THREAD") whose
// lock the waiter holds. PID 0 means reported. A notifier that finds neither reports the end itself.

const reported = 0

func claimName(thread string) string { return "wait:" + thread }

// yieldWait is how long a notifier waits for a live waiter to report the end.
var yieldWait = 15 * time.Second

// WaitDone waits for job to end and delivers its final digest to sink. ended is false if timeout passed
// first. With a thread it holds the claim, and makes sure a notifier is there for when this process does
// not live to see the end (startNotifier: StartNotifier).
func WaitDone(ctx context.Context, s *store.Store, job store.Job, thread string, timeout time.Duration, sink deliver.Sink,
	startNotifier func(*store.Store, string, Options) (int, error)) (ended bool, err error) {
	if thread != "" {
		claim := claimName(thread)
		release, err := Register(s, job.ID, claim)
		if err != nil {
			return false, err
		}
		defer release() // leaves a "reported" row alone
		parents := ancestors()
		inner := sink
		sink = sinkFunc(func(ctx context.Context, d deliver.Digest) error {
			if ancestors() != parents { // the agent's session is gone: nobody reads this
				return nil
			}
			if err := inner.Deliver(ctx, d); err != nil {
				return err
			}
			if err := s.SetNotifier(job.ID, claim, reported); err != nil {
				return err
			}
			return s.DropFinal(thread, job.ID) // the notifier may have been first, and be waiting for a free thread
		})
		if running, err := liveStatus(s, &job); err != nil {
			return false, err
		} else if running && !proc.Locked(NotifierLock(s, job.ID, "t3:"+thread)) {
			if _, err := startNotifier(s, job.ID, Options{FinalOnly: true, Deliver: "t3:" + thread}); err != nil {
				return false, err
			}
		}
	}
	tctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	err = Follow(tctx, s, job, Options{FinalOnly: true}, sink)
	if err != nil && ctx.Err() == nil && tctx.Err() != nil {
		return false, nil
	}
	return err == nil, err
}

type sinkFunc func(context.Context, deliver.Digest) error

func (f sinkFunc) Deliver(ctx context.Context, d deliver.Digest) error { return f(ctx, d) }

// waiterReports reports whether a waiter in thread has told or will tell its agent that job ended.
func waiterReports(s *store.Store, job, thread string) bool {
	claim := claimName(thread)
	for end := time.Now().Add(yieldWait); ; time.Sleep(50 * time.Millisecond) {
		// A waiter takes the lock, then writes its row; at the end it sets the row to reported, then unlocks.
		// So a row read after the lock was seen free is final.
		free := !proc.Locked(NotifierLock(s, job, claim))
		n, ok, err := s.GetNotifier(job, claim)
		switch {
		case err == nil && ok && n.PID == reported:
			return true
		case time.Now().After(end):
			return false
		case free && ok && !proc.Locked(NotifierLock(s, job, claim)): // it died, unless it only just registered
			if n2, ok2, err := s.GetNotifier(job, claim); err == nil && ok2 && n2 == n {
				return false
			}
		case free && !ok:
			return false
		}
	}
}

// ancestors is this process's parent and grandparent: the shell an agent runs commands in, and the agent.
func ancestors() string {
	pp := strconv.Itoa(os.Getppid())
	gp, _ := exec.Command("ps", "-o", "ppid=", "-p", pp).Output()
	return pp + " " + strings.TrimSpace(string(gp))
}
