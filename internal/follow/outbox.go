package follow

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/cenkalti/backoff/v4"

	"github.com/abhirup-dev/tail-mode/internal/deliver"
	"github.com/abhirup-dev/tail-mode/internal/proc"
	"github.com/abhirup-dev/tail-mode/internal/store"
)

// News for a T3 thread waits in the store's outbox until the thread is free, then all of it goes out at
// once: anything sent to a busy thread becomes a queued turn of its own, and they pile up. It leaves by
//   - the thread's waiter (WaitThread), a background command of the agent whose exit wakes it and shows as
//     a background-activity row;
//   - with no live waiter, a message from the one notifier that holds the courier lock ("c").
//
// Whoever delivers holds the send lock ("s") from reading the rows to dropping them.
// Rows are dropped after they went out, so a crash in between repeats news and never loses it.

var (
	busyPoll = 3 * time.Second // how often T3 is asked whether the thread is free
	// messageAfter is how long a thread must be free before news goes as a message: right after a turn or
	// a waiter's exit, T3 may be about to start the next turn.
	messageAfter = 6 * time.Second
	rowAfter     = 1500 * time.Millisecond // the same for a waiter's exit: its own turn must have settled
	idleExit     = 30 * time.Second        // how long a waiter stays with nothing to wait for
	// outboxRetry paces sends that fail: T3 may be restarting, or closed for a while.
	outboxRetry = func() backoff.BackOff {
		return backoff.NewExponentialBackOff(backoff.WithInitialInterval(2*time.Second), backoff.WithMultiplier(2),
			backoff.WithMaxInterval(30*time.Second), backoff.WithMaxElapsedTime(time.Hour))
	}
	t3Status = deliver.T3Status // test seams
	t3Send   = deliver.SendT3
)

// maxNews is how many jobs' news a waiter reports at once: more would not fit into what T3 passes on.
const maxNews = 8

// Report prints news; more is how many jobs' news is left for the next waiter, watched the jobs still watched.
type Report func(news []deliver.Digest, more int, watched []store.Job) error

func threadLock(s *store.Store, kind, thread string) string {
	h := sha256.Sum256([]byte(thread))
	return filepath.Join(s.Dir, "run", kind+"-"+hex.EncodeToString(h[:6])+".lock")
}

// Waited reports whether a waiter (WaitThread) is running for thread.
func Waited(s *store.Store, thread string) bool { return proc.Locked(threadLock(s, "w", thread)) }

// freeness tracks since when a thread has been free.
type freeness struct {
	thread string
	asking bool // a question to the user counts as busy
	next   time.Time
	since  time.Time
}

// free reports whether the thread has been free for d. It asks T3 every busyPoll at most, or sooner when d
// is up. An error means that T3 could not say.
func (f *freeness) free(ctx context.Context, d time.Duration) (bool, error) {
	if time.Now().Before(f.next) {
		return false, nil
	}
	st, err := t3Status(ctx, f.thread)
	now := time.Now()
	if err != nil || st.Busy || f.asking && st.Asking {
		f.since, f.next = time.Time{}, now.Add(busyPoll)
		return false, err
	}
	if f.since.IsZero() {
		f.since = now
	}
	left := d - now.Sub(f.since)
	f.next = now.Add(max(0, min(left, busyPoll)))
	return left <= 0, nil
}

// Outbox is a notifier's sink for a T3 thread. Follow drives it: Deliver only queues.
type Outbox struct {
	s       *store.Store
	thread  string
	more    deliver.More
	seq     int64 // the version that waits, 0 = none
	free    freeness
	release func() // holds the courier lock
}

func NewOutbox(s *store.Store, thread string, more deliver.More) *Outbox {
	return &Outbox{s: s, thread: thread, more: more, free: freeness{thread: thread, asking: true}}
}

var errSending = errors.New("news for the thread is just going out")

// Deliver puts d in the outbox, replacing what still waits there for the same job. A digest that is not
// final is refused (errSending) if the one it replaces is going out or just did.
func (b *Outbox) Deliver(_ context.Context, d deliver.Digest) error {
	raw, err := json.Marshal(d)
	if err != nil {
		return err
	}
	if b.seq != 0 && !d.Final {
		unlock, ok, err := proc.TryLock(threadLock(b.s, "s", b.thread))
		if err != nil {
			return err
		}
		if !ok {
			return errSending
		}
		defer unlock()
		if gone, err := b.gone(); err != nil || gone {
			return cmp.Or(err, errSending)
		}
	}
	b.seq, err = b.s.PutOutgoing(b.thread, d.Job, string(raw))
	return err
}

// gone reports whether the digest last put was delivered.
func (b *Outbox) gone() (bool, error) {
	waits, err := b.s.Waiting(b.seq)
	if err != nil || waits {
		return false, err
	}
	b.seq = 0
	return true, nil
}

func (b *Outbox) close() {
	if b.release != nil {
		b.release()
		b.release = nil
	}
}

// push sends all that waits for the thread as one message, if this process is the courier, there is no
// waiter and the thread is free.
func (b *Outbox) push(ctx context.Context) error {
	if Waited(b.s, b.thread) {
		b.close()
		b.free.since = time.Time{}
		return nil
	}
	if b.release == nil {
		release, ok, err := proc.TryLock(threadLock(b.s, "c", b.thread))
		if !ok {
			return err
		}
		b.release = release
	}
	if free, err := b.free.free(ctx, messageAfter); !free {
		return err // if T3 cannot say, no message: it might become the answer to a question
	}
	unlock, ok, err := proc.TryLock(threadLock(b.s, "s", b.thread))
	if !ok {
		return err
	}
	defer unlock()
	if Waited(b.s, b.thread) {
		return nil
	}
	out, ds, err := outgoing(b.s, b.thread)
	if err != nil || len(out) == 0 {
		return err
	}
	texts := make([]string, len(ds))
	for i, d := range ds {
		texts[i] = deliver.Text(d, b.more)
	}
	if err := t3Send(ctx, b.thread, strings.Join(texts, "\n")); err != nil {
		return err
	}
	return b.s.DropOutgoing(out)
}

// finish delivers the final digest.
func (b *Outbox) finish(ctx context.Context, d deliver.Digest) error {
	if err := b.Deliver(ctx, d); err != nil {
		return err
	}
	return b.wait(ctx)
}

// wait returns once the digest last put is out. Failures are retried (outboxRetry); what could not be
// sent stays in the outbox, for the thread's next delivery.
func (b *Outbox) wait(ctx context.Context) error {
	pace := outboxRetry()
	for {
		gone, err := b.gone()
		if gone || err != nil {
			return err
		}
		next := pollEvery
		if err := b.push(ctx); err != nil {
			if next = pace.NextBackOff(); next == backoff.Stop {
				return fmt.Errorf("final digest: %w", err)
			}
			fmt.Fprintf(os.Stderr, "tail-mode follow: final deliver: %v (retry in %v)\n", err, next)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(next):
		}
	}
}

func outgoing(s *store.Store, thread string) ([]store.Outgoing, []deliver.Digest, error) {
	out, err := s.Outgoing(thread)
	if err != nil {
		return nil, nil, err
	}
	ds := make([]deliver.Digest, len(out))
	for i, o := range out {
		if err := json.Unmarshal([]byte(o.Digest), &ds[i]); err != nil {
			return nil, nil, fmt.Errorf("outbox: job %s: %w", o.Job, err)
		}
	}
	return out, ds, nil
}

// ErrWaited: the thread has a waiter already.
var ErrWaited = errors.New("a wait for this thread's jobs is already running")

// WaitThread waits for news of any job thread is notified about, and until the thread is free, so that T3
// shows this process's exit as one background-activity row and starts one turn for all of it. It hands
// the news to report, with the jobs that are still watched. A nil error without a call to report means
// there was nothing to wait for, or this process's agent is gone (a notifier then sends the news).
func WaitThread(ctx context.Context, s *store.Store, thread string, report Report) error {
	release, ok, err := proc.TryLock(threadLock(s, "w", thread))
	if err != nil {
		return err
	}
	if !ok {
		return ErrWaited
	}
	defer release()
	parents, ppid := ancestors(), os.Getppid()
	free := freeness{thread: thread}
	lastWatched := time.Now()
	t := time.NewTicker(pollEvery)
	defer t.Stop()
	for {
		if os.Getppid() != ppid {
			return nil
		}
		out, _, err := outgoing(s, thread)
		if err != nil {
			return err
		}
		if len(out) > 0 {
			lastWatched = time.Now()
			// If T3 cannot say, exit all the same: at worst the row queues.
			if ok, err := free.free(ctx, rowAfter); ok || err != nil {
				if ancestors() != parents { // the agent's session is gone: nobody reads this
					return nil
				}
				done, err := handOver(s, thread, report)
				if done || err != nil {
					return err
				}
			}
		} else if watched, err := watchedJobs(s, thread, nil); err != nil {
			return err
		} else if len(watched) > 0 {
			lastWatched = time.Now()
		} else if time.Since(lastWatched) > idleExit {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-t.C:
		}
	}
}

// handOver reports what waits for thread; done is false if a courier sends it.
func handOver(s *store.Store, thread string, report Report) (done bool, err error) {
	release, ok, err := proc.TryLock(threadLock(s, "s", thread))
	if !ok { // a courier is sending: look again
		return false, err
	}
	defer release()
	out, ds, err := outgoing(s, thread)
	if err != nil || len(out) == 0 {
		return false, err
	}
	watched, err := watchedJobs(s, thread, ds)
	if err != nil {
		return false, err
	}
	n := min(len(ds), maxNews)
	if err := report(ds[:n], len(ds)-n, watched); err != nil {
		return false, err
	}
	return true, s.DropOutgoing(out[:n])
}

// watchedJobs are the jobs with a live notifier for thread, without those whose end is in news.
func watchedJobs(s *store.Store, thread string, news []deliver.Digest) ([]store.Job, error) {
	ids, err := s.Notified("t3:" + thread)
	if err != nil {
		return nil, err
	}
	var out []store.Job
	for _, id := range ids {
		if slices.ContainsFunc(news, func(d deliver.Digest) bool { return d.Final && d.Job == id }) ||
			!proc.Locked(NotifierLock(s, id, "t3:"+thread)) {
			continue
		}
		if j, err := s.GetJob(id, ""); err == nil {
			out = append(out, j)
		}
	}
	return out, nil
}
