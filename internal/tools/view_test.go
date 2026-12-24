package tools

import (
	"context"
	"os"
	"strings"
	"testing"

	"github.com/abhirup-dev/tail-mode/internal/source"
	"github.com/abhirup-dev/tail-mode/internal/store"
)

// A job with a recording is polled by byte offset, one without by stored line; both end with done.
func TestViewPoll(t *testing.T) {
	s := testStore(t)
	h := newHandler(s, MCP)
	for id, spec := range map[string]string{"jraw": `{"kind":"cmd"}`, "jplain": `{"kind":"cmd"}`} {
		if err := s.CreateJob(store.Job{ID: id, Kind: "cmd", Transport: "local", Spec: spec, Status: "exited", StartedAt: 1, EndedAt: 2}); err != nil {
			t.Fatal(err)
		}
	}
	rec, err := source.NewRecording(s.RawPath("jraw"))
	if err != nil {
		t.Fatal(err)
	}
	_, _ = rec.Write([]byte("\x1b[1mhi\r\n"))
	rec.Close()
	if err := s.Append("jplain", []string{"a", "b"}, 1); err != nil {
		t.Fatal(err)
	}
	for id, want := range map[string]string{"jraw": "\x1b[1mhi\r\n", "jplain": "a\r\nb\r\n"} {
		out, err := h.poll(context.Background(), PollIn{Job: id})
		if err != nil || string(out.Data) != want || out.Done {
			t.Errorf("%s: %q done=%v %v", id, out.Data, out.Done, err)
		}
		if out, err = h.poll(context.Background(), PollIn{Job: id, Offset: out.Next, Stored: !out.Raw}); err != nil || len(out.Data) != 0 || !out.Done {
			t.Errorf("%s second poll: %q done=%v %v", id, out.Data, out.Done, err)
		}
	}
}

// Without the read-only hint T3 asks the user before every poll.
func TestViewPollIsReadOnly(t *testing.T) {
	res, err := connect(t, testStore(t), true).ListTools(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, tool := range res.Tools {
		if tool.Name == "tail_view_poll" {
			if tool.Annotations == nil || !tool.Annotations.ReadOnlyHint {
				t.Errorf("annotations %+v", tool.Annotations)
			}
			return
		}
	}
	t.Error("no tail_view_poll")
}

// A Claude agent in T3 is told to run the waiter, whose exit is a background event there, instead of
// getting a T3 notifier; elsewhere in T3 tail_view starts a notifier for the end only.
func TestViewWakesAtTheEnd(t *testing.T) {
	_, notes := fakes(t)
	t.Setenv("T3CODE_THREAD_ID", "thread-1")
	args := map[string]any{"cmd": "make", "dir": "/abs", "name": "build"}
	t.Setenv("CLAUDE_CODE_ENTRYPOINT", "t3-code")
	out := call(t, client(t, testStore(t)), "tail_view", args)
	exe, _ := os.Executable() // not just tail-mode: the agent's PATH may have another version
	has(t, "claude", out, exe+" wait ", " --done --timeout 115m", "run_in_background=true", "end your turn")
	if len(notes()) != 0 {
		t.Errorf("notifiers %+v", notes())
	}
	t.Setenv("CLAUDE_CODE_ENTRYPOINT", "")
	call(t, client(t, testStore(t)), "tail_view", args)
	if ns := notes(); len(ns) != 1 || !ns[0].FinalOnly || ns[0].Deliver != "t3:thread-1" {
		t.Errorf("notifiers %+v", ns)
	}
	args["notify_end"] = false
	call(t, client(t, testStore(t)), "tail_view", args)
	if len(notes()) != 1 {
		t.Errorf("notify_end=false: %+v", notes())
	}
}

func pollAll(t *testing.T, h *handler, in PollIn) (data string, polls []PollOut) {
	t.Helper()
	for range 200 {
		out, err := h.poll(context.Background(), in)
		if err != nil {
			t.Fatal(err)
		}
		data, polls = data+string(out.Data), append(polls, out)
		if out.Done {
			return data, polls
		}
		in.Offset, in.Stored = out.Next, !out.Raw
	}
	t.Fatal("never done")
	return
}

// The poll goes on over a chunk that was all trimmed, stays within its size, stops for a job that is not
// there, and shows the stored lines when the recording misses output.
func TestViewPollEdges(t *testing.T) {
	s := testStore(t)
	h := newHandler(s, MCP)
	job := func(id string) *source.Recording {
		if err := s.CreateJob(store.Job{ID: id, Kind: "cmd", Transport: "local", Spec: `{"kind":"cmd"}`, Status: "exited", StartedAt: 1, EndedAt: 2}); err != nil {
			t.Fatal(err)
		}
		rec, err := source.NewRecording(s.RawPath(id))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { rec.Close() })
		return rec
	}

	_, _ = job("j1").Write([]byte("x" + strings.Repeat(strings.Repeat("y", viewMax-1)+"\n", 9)))
	if data, _ := pollAll(t, h, PollIn{Job: "j1"}); len(data) < 7*viewMax {
		t.Errorf("got only %d bytes", len(data))
	}

	job("j2")
	lines := make([]string, 1000)
	for i := range lines {
		lines[i] = strings.Repeat("z", 4000)
	}
	if err := s.Append("j2", lines, 1); err != nil {
		t.Fatal(err)
	}
	data, polls := pollAll(t, h, PollIn{Job: "j2"})
	if len(data) != 1000*4002 {
		t.Errorf("stored lines: %d bytes", len(data))
	}
	for _, p := range polls {
		if len(p.Data) > viewMax+5000 {
			t.Fatalf("one poll returned %d bytes", len(p.Data))
		}
	}

	rec := job("j3")
	_, _ = rec.Write([]byte("A\n"))
	first, err := h.poll(context.Background(), PollIn{Job: "j3"})
	if err != nil || string(first.Data) != "A\n" {
		t.Fatalf("%+v %v", first, err)
	}
	if err := s.AppendAt("j3", []string{"A", "B"}, 1, 4); err != nil { // B by a worker that did not record
		t.Fatal(err)
	}
	if data, polls := pollAll(t, h, PollIn{Job: "j3", Offset: first.Next}); data != "A\r\nB\r\n" || !polls[0].Reset {
		t.Errorf("incomplete recording: %q %+v", data, polls[0])
	}

	if out, err := h.poll(context.Background(), PollIn{Job: "jnone"}); err != nil || !out.Done {
		t.Errorf("no such job: %+v %v", out, err)
	}
}
