package follow

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v4"

	"github.com/abhirup-dev/tail-mode/internal/deliver"
	"github.com/abhirup-dev/tail-mode/internal/store"
	"github.com/abhirup-dev/tail-mode/internal/testutil"
)

// A job that has sent news and goes quiet does not keep the others from sending theirs.
func TestQuietJobFreesCourier(t *testing.T) {
	setup(t, true)
	s, f := testutil.Store(t), fakeThread(t)
	a, da := notify(t, s, "aa", Options{Every: MinEvery})
	s.Append(a.ID, []string{"hello"}, store.NowMS())
	testutil.WaitFor(t, 3*time.Second, func() bool { return len(f.texts()) == 1 })
	b, db := notify(t, s, "bb", Options{FinalOnly: true})
	finish(t, s, b)
	wait(t, db)
	finish(t, s, a)
	wait(t, da)
	if n := f.texts(); len(n) != 3 || !strings.Contains(n[1], "bb FINISHED") {
		t.Fatalf("messages %q", n)
	}
}

// What does not fit in one report stays for the next.
func TestWaiterLeavesTheRest(t *testing.T) {
	setup(t, true)
	s := testutil.Store(t)
	fakeThread(t)
	for i := range maxNews + 3 {
		id := fmt.Sprint("j", i)
		if _, err := s.PutOutgoing("th", id, `{"job":"`+id+`","status":"exited","final":true}`); err != nil {
			t.Fatal(err)
		}
	}
	for _, want := range [][2]int{{maxNews, 3}, {3, 0}} {
		got, done := waitThread(s, context.Background())
		wait(t, done)
		if n := <-got; len(n.ds) != want[0] || n.more != want[1] {
			t.Fatalf("%d reported, %d more; want %v", len(n.ds), n.more, want)
		}
	}
	empty(t, s)
}

// While T3 cannot say what the thread does, no message goes out: it could answer a question.
func TestNoMessageOnUnknownStatus(t *testing.T) {
	setup(t, true)
	testutil.Swap(t, &outboxRetry, func() backoff.BackOff { return backoff.NewConstantBackOff(20 * time.Millisecond) })
	s, f := testutil.Store(t), fakeThread(t)
	f.err = errors.New("t3 is starting")
	a, da := notify(t, s, "aa", Options{FinalOnly: true})
	finish(t, s, a)
	time.Sleep(500 * time.Millisecond)
	if n := f.texts(); len(n) != 0 {
		t.Fatalf("messages %q", n)
	}
	f.mu.Lock()
	f.err = nil
	f.mu.Unlock()
	wait(t, da)
	if n := f.texts(); len(n) != 1 {
		t.Fatalf("messages %q", n)
	}
}

// A Claude waiter for one job that starts after the notifier has queued the end takes it over.
func TestLateJobWaiterTakesOver(t *testing.T) {
	setup(t, true)
	s, f := testutil.Store(t), fakeThread(t)
	f.set(deliver.T3State{Busy: true})
	a, da := notify(t, s, "aa", Options{FinalOnly: true})
	finish(t, s, a)
	testutil.WaitFor(t, 2*time.Second, func() bool { out, _ := s.Outgoing("th"); return len(out) == 1 })
	told := &fakeSink{}
	if ended, err := WaitDone(context.Background(), s, a, "th", time.Minute, told, nil); !ended || err != nil {
		t.Fatal(ended, err)
	}
	f.set(deliver.T3State{})
	wait(t, da)
	if n := f.texts(); len(n) != 0 || told.n() != 1 {
		t.Fatalf("told %d times, messages %q", told.n(), n)
	}
}
