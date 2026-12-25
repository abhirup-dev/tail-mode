package proc

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/gofrs/flock"
)

// LockWait is how long Lock retries a held lock (a test knob).
var LockWait = 2 * time.Second

// Lock takes an exclusive lock on path (creating it and its dir), retrying for up to LockWait.
// It fails if another process keeps holding it. The fd is close-on-exec, so children never inherit
// the lock; it is released by release() or when this process dies.
func Lock(path string) (release func(), err error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, err
	}
	f := flock.New(path)
	ctx, cancel := context.WithTimeout(context.Background(), LockWait)
	defer cancel()
	ok, err := f.TryLockContext(ctx, 50*time.Millisecond)
	if !ok {
		if err == nil || ctx.Err() != nil {
			err = fmt.Errorf("lock %s is held by another process", path)
		}
		return nil, err
	}
	return func() { _ = f.Close() }, nil
}

// TryLock is Lock without the retry: ok is false at once if another process holds the lock.
func TryLock(path string) (release func(), ok bool, err error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, false, err
	}
	f := flock.New(path)
	if ok, err = f.TryLock(); !ok {
		return nil, false, err
	}
	return func() { _ = f.Close() }, true, nil
}

// Locked reports whether another process holds the exclusive lock on path. It probes with a shared
// lock, so concurrent probes do not see each other, and never creates the file.
func Locked(path string) bool {
	f := flock.New(path, flock.SetFlag(os.O_RDONLY))
	ok, err := f.TryRLock()
	if err != nil { // missing file or dir: nobody ever locked it
		return false
	}
	if ok {
		_ = f.Close()
	}
	return !ok
}

// WaitUnlocked waits up to d for path to be unlocked and reports whether it is.
func WaitUnlocked(path string, d time.Duration) bool {
	for end := time.Now().Add(d); Locked(path); time.Sleep(50 * time.Millisecond) {
		if time.Now().After(end) {
			return false
		}
	}
	return true
}
