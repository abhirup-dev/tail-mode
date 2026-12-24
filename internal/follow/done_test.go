package follow

import (
	"context"
	"testing"
	"time"

	"github.com/abhirup-dev/tail-mode/internal/store"
)

// The end is reported once: by a live waiter, or by the thread's notifier when there is no waiter or it
// gave up before the end. Neither sends anything earlier.
func TestWaiterAndNotifierReportOnce(t *testing.T) {
	for name, c := range map[string]struct {
		waiter       bool
		timeout      time.Duration
		waited, sent int
		late         bool // the job ends, and its notifier sees that, before the waiter starts
	}{
		"waiter":         {true, time.Minute, 1, 0, false},
		"late waiter":    {true, time.Minute, 1, 0, true},
		"no waiter":      {false, 0, 0, 1, false},
		"waiter gave up": {true, 100 * time.Millisecond, 0, 1, false},
	} {
		t.Run(name, func(t *testing.T) {
			s, j := setup(t, true)
			waited, sent := &fakeSink{}, &fakeSink{}
			done := make(chan error, 2)
			notifier := func(s *store.Store, id string, o Options) (int, error) {
				if id != j.ID || !o.FinalOnly || o.Deliver != "t3:th" {
					t.Errorf("notifier %s %+v", id, o)
				}
				go func() { done <- Follow(context.Background(), s, j, o, sent) }()
				return 1, nil
			}
			if c.late {
				_, _ = notifier(s, j.ID, Options{FinalOnly: true, Waiter: true, Deliver: "t3:th"})
				if err := s.Finish(j.ID, "exited", 0, "", false); err != nil {
					t.Fatal(err)
				}
				time.Sleep(300 * time.Millisecond)
			}
			if c.waiter {
				go func() {
					_, err := WaitDone(context.Background(), s, j, "th", c.timeout, waited, notifier)
					done <- err
				}()
			} else {
				_, _ = notifier(s, j.ID, Options{FinalOnly: true, Deliver: "t3:th"})
				done <- nil
			}
			s.Append(j.ID, []string{"news"}, store.NowMS())
			time.Sleep(400 * time.Millisecond)
			if !c.late && waited.n()+sent.n() != 0 {
				t.Error("reported before the end")
			}
			if err := s.Finish(j.ID, "exited", 0, "", false); err != nil && !c.late {
				t.Fatal(err)
			}
			for range 2 {
				select {
				case err := <-done:
					if err != nil {
						t.Error(err)
					}
				case <-time.After(10 * time.Second):
					t.Fatal("still waiting")
				}
			}
			if waited.n() != c.waited || sent.n() != c.sent {
				t.Errorf("waiter reported %d times, notifier %d; want %d, %d", waited.n(), sent.n(), c.waited, c.sent)
			}
		})
	}
}
