package source

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"syscall"
	"time"

	"github.com/charmbracelet/x/ansi"

	"github.com/abhirup-dev/tail-mode/internal/transport"
)

const (
	maxLine    = 1 << 20 // longer lines are cut here; the rest of the line is dropped
	batchLines = 500
	batchEvery = 200 * time.Millisecond
	drainAfter = 2 * time.Second // how long to keep reading after the leader exits
)

// stream runs argv on t in its own process group, merges stdout+stderr, and emits lines in batches.
//
// If the transport leaves Stdin nil, the command's stdin is a pipe that is never written to and stays open
// until stream returns: remote commands (see transport ssh) stop on its EOF, which also comes if this
// process dies. Local commands get an immediate EOF from their transport.
//
// The stream ends when the leader exits, not at pipe EOF, so a backgrounded descendant holding stdout
// cannot keep it alive: output is drained for up to drainAfter, then the group is killed and the leader's
// status returned (an error wrapping *exec.ExitError if non-zero). ctx cancel sends the group SIGTERM,
// keeps reading for up to drainAfter (so shutdown output is kept), then kills it; it returns ctx.Err().
func stream(ctx context.Context, t transport.Transport, argv []string, emit func([]string)) error {
	inR, inW, err := os.Pipe()
	if err != nil {
		return err
	}
	defer inW.Close()
	outR, outW, err := os.Pipe()
	if err != nil {
		inR.Close()
		return err
	}
	defer outR.Close()

	cmd := t.Command(ctx, argv...)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGTERM) }
	if cmd.Stdin == nil { // the transport wants a held-open stdin (ssh: remote cleanup keys off its EOF)
		cmd.Stdin = inR
	}
	cmd.Stdout, cmd.Stderr = outW, outW
	err = cmd.Start()
	inR.Close()
	outW.Close()
	if err != nil {
		return err
	}
	pgid := cmd.Process.Pid

	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()
	lines := make(chan string, batchLines)
	var (
		readErr error
		screen  = terminal(ctx)
		cleaner = clean
	)
	if screen != nil { // the loop below cleans the lines
		*screen, cleaner = redraws{}, uncleaned // a new terminal
	}
	go func() { readErr = readLines(record(ctx, outR), cleaner, lines); close(lines) }()

	tick := time.NewTicker(batchEvery)
	defer tick.Stop()
	var batch []string
	flush := func() {
		if len(batch) > 0 {
			emit(batch)
			batch = nil
		}
	}
	var (
		waitErr              error
		readDone, leaderDone bool
		readFailed           bool
		drain                <-chan time.Time
		done                 = ctx.Done()
		stopReading          = func() { killGroup(pgid); outR.Close() } // Close unblocks a pending Read
	)
	for !readDone || !leaderDone {
		select {
		case l, ok := <-lines:
			if !ok {
				readDone, lines = true, nil
				if readErr != nil && !errors.Is(readErr, os.ErrClosed) {
					readFailed = true
					killGroup(pgid)
				}
				continue
			}
			if screen != nil {
				batch = append(batch, screen.line([]byte(l), time.Now())...)
			} else {
				batch = append(batch, l)
			}
			if len(batch) >= batchLines {
				flush()
			}
		case <-tick.C:
			if screen != nil {
				batch = append(batch, screen.tick(time.Now())...)
			}
			flush()
		case waitErr = <-exited:
			leaderDone, exited = true, nil
			if drain == nil {
				drain = time.After(drainAfter)
			}
		case <-drain:
			drain = nil
			stopReading()
		case <-done: // cmd.Cancel sent SIGTERM; the grace is the same drain
			done = nil
			if drain == nil {
				drain = time.After(drainAfter)
			}
		}
	}
	if screen != nil {
		batch = append(batch, screen.end(time.Now())...)
	}
	flush()
	killGroup(pgid) // leftovers that closed their output but outlived the leader

	switch {
	case ctx.Err() != nil:
		return ctx.Err()
	case readFailed:
		return fmt.Errorf("read output: %w", readErr)
	}
	var ee *exec.ExitError
	if errors.As(waitErr, &ee) {
		return fmt.Errorf("exit %d: %w", ee.ExitCode(), ee)
	}
	return waitErr
}

func killGroup(pgid int) error { return syscall.Kill(-pgid, syscall.SIGKILL) }

// clean makes a raw line read like a terminal shows it: trailing "\r"s are dropped, only the text after
// the last remaining "\r" is kept (progress bars redraw with "\r"), and ANSI escape sequences are
// stripped. ok is false for a line that only became empty here (a pure redraw or colour reset); lines
// that were already empty are kept.
func clean(raw []byte) (line string, ok bool) {
	if len(bytes.TrimSuffix(raw, []byte("\r"))) == 0 { // blank, including a blank CRLF line
		return "", true
	}
	b := bytes.TrimRight(bytes.TrimPrefix(raw, []byte(eofEcho)), "\r")
	if i := bytes.LastIndexByte(b, '\r'); i >= 0 {
		b = b[i+1:]
	}
	line = string(b)
	if bytes.IndexByte(b, 0x1b) >= 0 || bytes.Contains(b, []byte("\u009b")) {
		line = ansi.Strip(line)
	}
	return line, line != ""
}

// uncleaned passes a line on for redraws, which needs its escape sequences.
func uncleaned(raw []byte) (string, bool) { return string(raw), true }

// readLines sends each line of r (without "\n"), cleaned by clean, to out. Lines longer than maxLine
// are cut at maxLine bytes and the rest of the line is discarded. Returns nil at EOF, else the read error.
func readLines(r io.Reader, clean func([]byte) (string, bool), out chan<- string) error {
	br := bufio.NewReaderSize(r, 64<<10)
	var line []byte
	cut := false
	for {
		chunk, err := br.ReadSlice('\n')
		if !cut {
			if room := maxLine - len(line); len(chunk) > room {
				line, cut = append(line, chunk[:room]...), true
			} else {
				line = append(line, chunk...)
			}
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		if err == nil || len(line) > 0 {
			if !cut {
				line = bytes.TrimSuffix(line, []byte("\n"))
			}
			if l, ok := clean(line); ok {
				out <- l
			}
		}
		if err != nil {
			if err == io.EOF {
				return nil
			}
			return err
		}
		line, cut = line[:0], false
	}
}
