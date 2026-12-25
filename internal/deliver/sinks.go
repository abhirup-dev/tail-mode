package deliver

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

// New builds a sink from a --deliver spec: "stdout" | "jsonl" | "t3:THREAD". The thread is always
// explicit: resolving it from the environment is the integration layer's job. more is passed to Text.
func New(spec string, more More) (Sink, error) {
	switch {
	case spec == "" || spec == "stdout":
		return writerSink{w: os.Stdout, more: more}, nil
	case spec == "jsonl":
		return writerSink{w: os.Stdout, json: true, more: more}, nil
	case spec == "t3" || spec == "t3:":
		return nil, fmt.Errorf("t3 sink: no thread (use t3:THREAD)")
	case strings.HasPrefix(spec, "t3:"):
		return t3Sink{thread: spec[len("t3:"):], more: more}, nil
	}
	return nil, fmt.Errorf("unknown sink %q (stdout|jsonl|t3:THREAD)", spec)
}

type writerSink struct {
	w    io.Writer
	json bool
	more More
}

func (s writerSink) Deliver(_ context.Context, d Digest) error {
	if s.json {
		if d.Lines == nil {
			d.Lines = []Line{}
		}
		// text lets consumers (the Pi extension) show the digest without re-implementing Text.
		return json.NewEncoder(s.w).Encode(struct {
			Digest
			Text string `json:"text"`
		}{d, Text(d, s.more)})
	}
	_, err := io.WriteString(s.w, Text(d, s.more))
	return err
}

type t3Sink struct {
	thread string
	more   More
}

func (s t3Sink) Deliver(ctx context.Context, d Digest) error {
	return SendT3(ctx, s.thread, Text(d, s.more))
}

// SendT3 sends text to a T3 thread as a message: it starts a turn, or queues behind a running one.
func SendT3(ctx context.Context, thread, text string) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, t3Bin(), "thread", "send", thread, "-")
	cmd.Stdin = strings.NewReader(text)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("t3 thread send: %w: %s", err, strings.TrimSpace(stderr.String()))
	}
	return nil
}

// T3State is what a T3 thread is doing.
type T3State struct {
	Busy   bool // a turn is running or about to
	Asking bool // it waits for the user's answer, and a message would be taken as that
}

// T3Status asks T3 what thread is doing.
func T3Status(ctx context.Context, thread string) (st T3State, err error) {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, t3Bin(), "thread", "show", thread, "--messages", "1", "--json").Output()
	if err != nil {
		return st, fmt.Errorf("t3 thread show: %w", err)
	}
	var v struct {
		Thread struct {
			Status              string  `json:"status"`
			ActiveRunID         *string `json:"activeRunId"`
			PendingRequestCount int     `json:"pendingRequestCount"`
		} `json:"thread"`
	}
	if err := json.Unmarshal(out, &v); err != nil {
		return st, fmt.Errorf("t3 thread show: %w", err)
	}
	// "waiting" without a run means between turns with background work pending, such as our own waiter.
	st.Busy = v.Thread.ActiveRunID != nil || slices.Contains([]string{"queued", "preparing", "starting", "running"}, v.Thread.Status)
	st.Asking = v.Thread.PendingRequestCount > 0
	return st, nil
}

func t3Bin() string {
	if b := os.Getenv("TAIL_MODE_T3_BIN"); b != "" {
		return b
	}
	if b, err := exec.LookPath("t3"); err == nil {
		return b
	}
	if h := os.Getenv("T3CODE_HOME"); h != "" {
		if b := filepath.Join(h, "bin", "t3"); fileExists(b) {
			return b
		}
	}
	home, _ := os.UserHomeDir()
	return filepath.Join(home, ".t3", "bin", "t3")
}

func fileExists(p string) bool { _, err := os.Stat(p); return err == nil }
