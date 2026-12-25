// Package proc starts and stops detached tail-mode child processes (job workers, followers) and holds the
// lock files that prove a worker is alive.
package proc

import (
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// Detach re-execs this binary with args in a new session, stdin /dev/null, stdout/stderr appended to
// <dir>/proc.log (dir: the state dir), and returns its pid. The child outlives the caller, also in T3:
// when a Claude turn is stopped or its thread archived, T3 kills every process it has ever seen below the
// agent's session, and every one that carries sessionMark in its environment. So the child never has the
// mark, and is started by a helper that has already left the caller's process tree (see stage).
func Detach(dir string, args ...string) (int, error) {
	exe, err := os.Executable()
	if err != nil {
		return 0, err
	}
	env := append(environ(sessionMark, stageVar), stageVar+"=leave")
	if strings.HasSuffix(exe, ".test") {
		// A test binary whose TestMain does not know args runs all its tests again. If one of those detached
		// too, copies would multiply until the machine dies.
		if os.Getenv(testChildVar) != "" {
			return 0, errors.New("detach: refused in a detached test binary")
		}
		env = append(env, testChildVar+"=1")
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return 0, err
	}
	logf, err := os.OpenFile(filepath.Join(dir, "proc.log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return 0, err
	}
	defer logf.Close()
	r, w, err := os.Pipe()
	if err != nil {
		return 0, err
	}
	defer r.Close()
	cmd := exec.Command(exe, args...)
	cmd.Env = env
	cmd.Stdout, cmd.Stderr, cmd.ExtraFiles = logf, logf, []*os.File{w}
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	err = cmd.Run()
	w.Close()
	if err != nil {
		return 0, fmt.Errorf("detach: %w", err)
	}
	_ = r.SetReadDeadline(time.Now().Add(10 * time.Second))
	out, err := io.ReadAll(r) // the helper writes the pid and exits
	pid, perr := strconv.Atoi(string(out))
	if perr != nil {
		return 0, fmt.Errorf("detach: no process started (%q, %v); see %s", out, err, logf.Name())
	}
	return pid, nil
}

const (
	sessionMark = "T3CODE_CLAUDE_CLI"
	stageVar    = "TAIL_MODE_DETACH"
	// testChildVar marks a detached test binary.
	testChildVar = "TAIL_MODE_TEST_CHILD"
)

// environ is the environment without the named variables.
func environ(without ...string) []string {
	return slices.DeleteFunc(os.Environ(), func(kv string) bool {
		k, _, _ := strings.Cut(kv, "=")
		return slices.Contains(without, k)
	})
}

// init turns a process started by Detach into one of its two helpers, before anything else runs (also in
// a test binary).
func init() {
	if v := os.Getenv(stageVar); v != "" {
		if err := stage(v); err != nil {
			fmt.Fprintln(os.Stderr, "tail-mode: detach:", err)
			syscall.Exit(1)
		}
		syscall.Exit(0) // not os.Exit: with -race that takes a second
	}
}

// stage is a helper's work. The first ("leave") starts the second and exits, which takes the second out of
// the caller's process tree. The second (v: the first's pid) waits for that, and only then starts the real
// process, so nobody ever sees that below the caller. fd 3 takes its pid.
func stage(v string) error {
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	syscall.CloseOnExec(3)
	pipe := os.NewFile(3, "pid")
	cmd := exec.Command(exe, os.Args[1:]...)
	cmd.Env, cmd.Stdout, cmd.Stderr = environ(sessionMark, stageVar), os.Stdout, os.Stderr
	if v == "leave" {
		cmd.Env = append(cmd.Env, stageVar+"="+strconv.Itoa(os.Getpid()))
		cmd.ExtraFiles = []*os.File{pipe}
		return cmd.Start()
	}
	for end := time.Now().Add(5 * time.Second); strconv.Itoa(os.Getppid()) == v; time.Sleep(time.Millisecond) {
		if time.Now().After(end) {
			return errors.New("still below the caller")
		}
	}
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if err := cmd.Start(); err != nil {
		return err
	}
	_, err = pipe.WriteString(strconv.Itoa(cmd.Process.Pid))
	return err
}

// Terminate ends pid, the holder of lockPath: SIGTERM, wait ≤ grace for the lock to free, then SIGKILL
// (its process group if group) and wait ≤ 1 s. It signals only while the lock is held (PID-reuse safe)
// and reports whether the lock is free.
func Terminate(pid int, lockPath string, group bool, grace time.Duration) bool {
	if pid <= 0 || !Locked(lockPath) {
		return true
	}
	_ = syscall.Kill(pid, syscall.SIGTERM)
	if WaitUnlocked(lockPath, grace) {
		return true
	}
	if group {
		pid = -pid
	}
	_ = syscall.Kill(pid, syscall.SIGKILL)
	return WaitUnlocked(lockPath, time.Second)
}
