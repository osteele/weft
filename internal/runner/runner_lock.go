package runner

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

// runnerLockFD intentionally remains open for the process lifetime. It is
// close-on-exec, so job wrappers and other children never inherit it: a child
// holding the open file description would hold the flock after this runner
// exits and keep a successor waiting until that job ends. Only the runner's
// own re-exec (execKeepingRunnerLock) clears the flag, so the replacement
// image inherits the descriptor and the lock with no unlocked interval.
var runnerLockFD = -1

const runnerLockFDEnv = "WEFT_QUEUE_RUNNER_LOCK_FD"

// AcquireQueueLock serializes every run-queue process for a queue directory.
// A supervisor process waits here behind a legacy tmux runner until that
// runner exits, rather than repeatedly failing and triggering KeepAlive.
func AcquireQueueLock(queueDir string) error {
	if runnerLockFD >= 0 {
		return nil
	}
	if err := os.MkdirAll(queueDir, 0755); err != nil {
		return fmt.Errorf("create queue directory: %w", err)
	}
	path := filepath.Join(queueDir, "runner.lock")
	if fd, ok := inheritedRunnerLock(path); ok {
		runnerLockFD = fd
		syscall.CloseOnExec(fd)
		return nil
	}
	fd, err := syscall.Open(path, syscall.O_CREAT|syscall.O_RDWR, 0600)
	if err != nil {
		return fmt.Errorf("open %s: %w", path, err)
	}
	if err := flockRetry(syscall.Flock, fd, syscall.LOCK_EX); err != nil {
		_ = syscall.Close(fd)
		return fmt.Errorf("lock %s: %w", path, err)
	}
	runnerLockFD = fd
	syscall.CloseOnExec(fd)
	if err := os.Setenv(runnerLockFDEnv, strconv.Itoa(fd)); err != nil {
		return fmt.Errorf("publish inherited runner lock descriptor: %w", err)
	}
	return nil
}

// AcquireQueueLockWithCancel waits for the queue lock but returns acquired=false
// when a signal arrives first. It is used by run-queue so a supervised waiter
// can exit successfully without ever taking the lock.
func AcquireQueueLockWithCancel(queueDir string, cancel <-chan os.Signal) (bool, error) {
	if runnerLockFD >= 0 {
		return true, nil
	}
	if cancel == nil {
		return true, AcquireQueueLock(queueDir)
	}
	if err := os.MkdirAll(queueDir, 0755); err != nil {
		return false, fmt.Errorf("create queue directory: %w", err)
	}
	path := filepath.Join(queueDir, "runner.lock")
	if fd, ok := inheritedRunnerLock(path); ok {
		runnerLockFD = fd
		syscall.CloseOnExec(fd)
		return true, nil
	}
	fd, err := syscall.Open(path, syscall.O_CREAT|syscall.O_RDWR, 0600)
	if err != nil {
		return false, fmt.Errorf("open %s: %w", path, err)
	}
	closeFD := true
	defer func() {
		if closeFD {
			_ = syscall.Close(fd)
		}
	}()
	for {
		select {
		case <-cancel:
			return false, nil
		default:
		}
		err := syscall.Flock(fd, syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			break
		}
		if err == syscall.EINTR {
			continue
		}
		if err != syscall.EWOULDBLOCK && err != syscall.EAGAIN {
			return false, fmt.Errorf("lock %s: %w", path, err)
		}
		timer := time.NewTimer(50 * time.Millisecond)
		select {
		case <-cancel:
			timer.Stop()
			return false, nil
		case <-timer.C:
		}
	}
	runnerLockFD = fd
	syscall.CloseOnExec(fd)
	closeFD = false
	if err := os.Setenv(runnerLockFDEnv, strconv.Itoa(fd)); err != nil {
		return false, fmt.Errorf("publish inherited runner lock descriptor: %w", err)
	}
	return true, nil
}

// inheritedRunnerLock identifies the descriptor intentionally passed through
// syscall.Exec. Verifying its inode prevents a stale or caller-supplied env var
// from bypassing the queue lock. LOCK_NB succeeds immediately on the inherited
// open file description and avoids self-deadlock in the replacement image.
func inheritedRunnerLock(path string) (int, bool) {
	fd, err := strconv.Atoi(os.Getenv(runnerLockFDEnv))
	if err != nil || fd < 0 {
		return -1, false
	}
	var held, expected syscall.Stat_t
	if syscall.Fstat(fd, &held) != nil || syscall.Stat(path, &expected) != nil || held.Dev != expected.Dev || held.Ino != expected.Ino {
		return -1, false
	}
	if flockRetry(syscall.Flock, fd, syscall.LOCK_EX|syscall.LOCK_NB) != nil {
		return -1, false
	}
	return fd, true
}

// flockRetry treats EINTR as an interrupted wait, not as loss of the lock.
func flockRetry(flock func(int, int) error, fd, operation int) error {
	for {
		err := flock(fd, operation)
		if err != syscall.EINTR {
			return err
		}
	}
}

// execKeepingRunnerLock re-execs the runner with the lock descriptor
// inheritable. ForkLock is held for reading while the flag is clear, which
// blocks every fork in this process, so no concurrently started child can
// inherit the descriptor in that window.
func execKeepingRunnerLock(argv0 string, argv, envv []string) error {
	if runnerLockFD < 0 {
		return execRunner(argv0, argv, envv)
	}
	syscall.ForkLock.RLock()
	defer syscall.ForkLock.RUnlock()
	if _, err := unix.FcntlInt(uintptr(runnerLockFD), unix.F_SETFD, 0); err != nil {
		return fmt.Errorf("make runner lock inheritable for re-exec: %w", err)
	}
	err := execRunner(argv0, argv, envv)
	// Only a failed exec returns; children started afterwards must not
	// inherit the lock.
	syscall.CloseOnExec(runnerLockFD)
	return err
}
