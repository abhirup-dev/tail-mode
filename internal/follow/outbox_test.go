package follow

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v4"

	"github.com/abhirup-dev/tail-mode/internal/deliver"
	"github.com/abhirup-dev/tail-mode/internal/store"
	"github.com/abhirup-dev/tail-mode/internal/testutil"
)

// fakeT3 stands in for the thread "th".
type fakeT3 struct {
	mu   sync.Mutex
	st   deliver.T3State
	err  error // of asking for st
	fail int   // sends that fail first
	sent []string
}

func (f *fakeT3) set(st deliver.T3State) { f.mu.Lock(); f.st = st; f.mu.Unlock() }
func (f *fakeT3) texts() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.sent...)
}

func fakeThread(t *testing.T) *fakeT3 {
	f := &fakeT3{}
	oldS, oldD, b, m, r, i := t3Status, t3Send, busyPoll, messageAfter, rowAfter, idleExit
	t.Cleanup(func() { t3Status, t3Send, busyPoll, messageAfter, rowAfter, idleExit = oldS, oldD, b, m, r, i })
	busyPoll, messageAfter, rowAfter, idleExit = 20*time.Millisecond, 200*time.Millisecond, 50*time.Millisecond, 300*time.Millisecond
	t3Status = func(context.Context, string) (deliver.T3State, error) {
		f.mu.Lock()
		defer f.mu.Unlock()
		return f.st, f.err
	}
	t3Send = func(_ context.Context, thread, text string) error {
		f.mu.Lock()
		defer f.mu.Unlock()
		if f.fail > 0 {
			f.fail--
			return errors.New("t3 is down")
		}
		f.sent = append(f.sent, thread+" "+text)
		return nil
	}
	return f
}

// notify runs a registered notifier for a new job; the channel yields Follow's error.
func notify(t *testing.T, s *store.Store, name string, o Options) (store.Job, chan error) {
	t.Helper()
	j := testutil.LiveJob(t, s, store.Job{Name: name})
	o.Deliver = "t3:th"
	release, err := Register(s, j.ID, o.Deliver)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		defer release()
		done <- Follow(context.Background(), s, j, o, NewOutbox(s, "th", nil))
	}()
	return j, done
}

func finish(t *testing.T, s *store.Store, jobs ...store.Job) {
	t.Helper()
	for _, j := range jobs {
		if err := s.Finish(j.ID, "exited", 0, "", false); err != nil {
			t.Fatal(err)
		}
	}
}

func wait(t *testing.T, chans ...chan error) {
	t.Helper()
	for _, c := range chans {
		select {
		case err := <-c:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("still waiting")
		}
	}
}

type news struct {
	ds      []deliver.Digest
	watched []store.Job
	more    int
}

func waitThread(s *store.Store, ctx context.Context) (chan news, chan error) {
	got, done := make(chan news, 5), make(chan error, 1)
	go func() {
		done <- WaitThread(ctx, s, "th", func(ds []deliver.Digest, more int, w []store.Job) error { got <- news{ds, w, more}; return nil })
	}()
	return got, done
}

func empty(t *testing.T, s *store.Store) {
	t.Helper()
	if out, err := s.Outgoing("th"); err != nil || len(out) != 0 {
		t.Errorf("left in the outbox: %v %v", out, err)
	}
}

// Nothing goes to a busy thread, or to one waiting for the user's answer; then all of it is one message.
func TestMessageHeldAndMerged(t *testing.T) {
	setup(t, true)
	for name, st := range map[string]deliver.T3State{"busy": {Busy: true}, "asking": {Asking: true}} {
		t.Run(name, func(t *testing.T) {
			s := testutil.Store(t)
			f := fakeThread(t)
			f.set(st)
			a, da := notify(t, s, "aa", Options{FinalOnly: true})
			b, db := notify(t, s, "bb", Options{FinalOnly: true})
			finish(t, s, a, b)
			time.Sleep(600 * time.Millisecond)
			if n := f.texts(); len(n) != 0 {
				t.Fatalf("sent to a %s thread: %q", name, n)
			}
			f.set(deliver.T3State{})
			wait(t, da, db)
			if n := f.texts(); len(n) != 1 || !strings.Contains(n[0], "aa FINISHED") || !strings.Contains(n[0], "bb FINISHED") {
				t.Fatalf("want one message for both: %q", n)
			}
			empty(t, s)
		})
	}
}

// A live waiter takes everything in one go, also while a question is open, and no message is sent.
func TestWaiterTakesAll(t *testing.T) {
	setup(t, true)
	s, f := testutil.Store(t), fakeThread(t)
	f.set(deliver.T3State{Busy: true})
	a, da := notify(t, s, "aa", Options{FinalOnly: true})
	b, db := notify(t, s, "bb", Options{FinalOnly: true})
	c, dc := notify(t, s, "cc", Options{FinalOnly: true})
	got, done := waitThread(s, context.Background())
	time.Sleep(100 * time.Millisecond)
	if err := WaitThread(context.Background(), s, "th", nil); !errors.Is(err, ErrWaited) {
		t.Fatalf("second waiter: %v", err)
	}
	finish(t, s, a, b)
	time.Sleep(400 * time.Millisecond)
	if len(got) != 0 {
		t.Fatal("reported to a busy thread")
	}
	f.set(deliver.T3State{Asking: true})
	wait(t, done, da, db)
	n := <-got
	if len(n.ds) != 2 || !n.ds[0].Final || !n.ds[1].Final || len(n.watched) != 1 || n.watched[0].ID != c.ID {
		t.Fatalf("news %+v", n)
	}
	// The waiter is gone and the agent starts no new one: a message.
	f.set(deliver.T3State{})
	finish(t, s, c)
	wait(t, dc)
	if n := f.texts(); len(n) != 1 || !strings.Contains(n[0], "cc FINISHED") {
		t.Fatalf("messages %q", n)
	}
	empty(t, s)
}

// A waiter that dies while it holds news back leaves it to the notifiers; so does a store of news whose
// notifier died: the next delivery takes it along.
func TestWaiterDies(t *testing.T) {
	setup(t, true)
	s, f := testutil.Store(t), fakeThread(t)
	f.set(deliver.T3State{Busy: true})
	if _, err := s.PutOutgoing("th", "j0", `{"job":"j0","name":"orphan","status":"lost","final":true}`); err != nil {
		t.Fatal(err)
	}
	a, da := notify(t, s, "aa", Options{FinalOnly: true})
	ctx, kill := context.WithCancel(context.Background())
	got, done := waitThread(s, ctx)
	finish(t, s, a)
	time.Sleep(200 * time.Millisecond)
	kill()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	f.set(deliver.T3State{})
	wait(t, da)
	if n := f.texts(); len(got) != 0 || len(n) != 1 || !strings.Contains(n[0], "aa FINISHED") || !strings.Contains(n[0], "orphan FINISHED") {
		t.Fatalf("messages %q", n)
	}
	empty(t, s)
}

func TestWaiterWithNothingToWaitFor(t *testing.T) {
	setup(t, true)
	s := testutil.Store(t)
	fakeThread(t)
	got, done := waitThread(s, context.Background())
	wait(t, done)
	if len(got) != 0 {
		t.Fatal("reported nothing")
	}
}

// Progress news held for a busy thread grows, goes out once, and is not repeated.
func TestProgressGrowsWhileHeld(t *testing.T) {
	setup(t, true)
	s, f := testutil.Store(t), fakeThread(t)
	f.set(deliver.T3State{Busy: true})
	j, done := notify(t, s, "aa", Options{Every: MinEvery, Match: "hit"})
	for _, l := range []string{"hit 1", "miss", "hit 2"} {
		s.Append(j.ID, []string{l}, store.NowMS())
		time.Sleep(150 * time.Millisecond)
	}
	f.set(deliver.T3State{})
	time.Sleep(600 * time.Millisecond)
	n := f.texts()
	if len(n) != 1 || !strings.Contains(n[0], "3 new lines, 2 match") || !strings.Contains(n[0], "hit 1") || !strings.Contains(n[0], "hit 2") {
		t.Fatalf("messages %q", n)
	}
	s.Append(j.ID, []string{"hit 2b"}, store.NowMS()) // the next one does not wait for the end
	testutil.WaitFor(t, 2*time.Second, func() bool { return len(f.texts()) == 2 })
	if n := f.texts()[1]; !strings.Contains(n, "hit 2b") || strings.Contains(n, "hit 1") || strings.Contains(n, "FINISHED") {
		t.Fatalf("second message %q", n)
	}
	s.Append(j.ID, []string{"hit 3"}, store.NowMS())
	time.Sleep(100 * time.Millisecond)
	finish(t, s, j)
	wait(t, done)
	all := strings.Join(f.texts()[2:], "\n")
	if !strings.Contains(all, "FINISHED") || !strings.Contains(all, "hit 3") || strings.Contains(all, "hit 2") {
		t.Fatalf("messages after the first %q", all)
	}
	empty(t, s)
}

// A failing T3 is retried; what never got out stays for the next delivery.
func TestSendFails(t *testing.T) {
	setup(t, true)
	testutil.Swap(t, &outboxRetry, func() backoff.BackOff {
		return backoff.WithMaxRetries(backoff.NewConstantBackOff(50*time.Millisecond), 3)
	})
	s, f := testutil.Store(t), fakeThread(t)
	f.fail = 1
	a, da := notify(t, s, "aa", Options{FinalOnly: true})
	finish(t, s, a)
	wait(t, da)
	if n := f.texts(); len(n) != 1 {
		t.Fatalf("messages %q", n)
	}
	f.fail = 1000
	b, db := notify(t, s, "bb", Options{FinalOnly: true})
	finish(t, s, b)
	if err := <-db; err == nil {
		t.Fatal("want an error")
	}
	f.mu.Lock()
	f.fail = 0
	f.mu.Unlock()
	c, dc := notify(t, s, "cc", Options{FinalOnly: true})
	finish(t, s, c)
	wait(t, dc)
	if n := f.texts(); len(n) != 2 || !strings.Contains(n[1], "bb FINISHED") || !strings.Contains(n[1], "cc FINISHED") {
		t.Fatalf("messages %q", n)
	}
	empty(t, s)
}
