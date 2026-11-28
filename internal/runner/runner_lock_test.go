package runner

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func TestAcquireQueueLockWaitsForCurrentOwner(t *testing.T) {
	resetRunnerLockForTest(t)
	queueDir := t.TempDir()
	path := filepath.Join(queueDir, "runner.lock")
	fd, err := syscall.Open(path, syscall.O_CREAT|syscall.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer syscall.Close(fd)
	if err := syscall.Flock(fd, syscall.LOCK_EX); err != nil {
		t.Fatal(err)
	}
	got := make(chan error, 1)
	go func() { got <- AcquireQueueLock(queueDir) }()
	select {
	case err := <-got:
		t.Fatalf("lock acquired before owner released: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	if err := syscall.Flock(fd, syscall.LOCK_UN); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-got:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("lock did not become available after owner released")
	}
	if runnerLockFD < 0 {
		t.Fatal("runner lock descriptor was not retained")
	}
	_ = syscall.Flock(runnerLockFD, syscall.LOCK_UN)
	_ = syscall.Close(runnerLockFD)
	runnerLockFD = -1
	_ = os.Unsetenv(runnerLockFDEnv)
	_ = os.Remove(path)
}

func TestAcquireQueueLockReusesInheritedDescriptor(t *testing.T) {
	resetRunnerLockForTest(t)
	queueDir := t.TempDir()
	if err := AcquireQueueLock(queueDir); err != nil {
		t.Fatal(err)
	}
	fd := runnerLockFD
	runnerLockFD = -1 // the package globals reset when syscall.Exec loads the new image
	defer func() {
		_ = syscall.Flock(fd, syscall.LOCK_UN)
		_ = syscall.Close(fd)
		runnerLockFD = -1
		_ = os.Unsetenv(runnerLockFDEnv)
	}()
	if err := AcquireQueueLock(queueDir); err != nil {
		t.Fatal(err)
	}
	if runnerLockFD != fd {
		t.Fatalf("inherited lock fd = %d, want %d", runnerLockFD, fd)
	}
}

// A job wrapper that inherited the lock would hold the flock after the runner
// exits, so a successor waits until that job ends. Children must not inherit
// it; only the runner's own re-exec may, and the flag returns if exec fails.
func TestRunnerLockIsInheritedOnlyByReexec(t *testing.T) {
	resetRunnerLockForTest(t)
	t.Cleanup(func() { resetRunnerLockForTest(t) })
	queueDir := t.TempDir()
	if err := AcquireQueueLock(queueDir); err != nil {
		t.Fatal(err)
	}
	fd := runnerLockFD
	child := exec.Command("/bin/sh", "-c", fmt.Sprintf("[ -e /dev/fd/%d ] && echo inherited || echo closed", fd))
	out, err := child.Output()
	if err != nil {
		t.Fatal(err)
	}
	if strings.TrimSpace(string(out)) != "closed" {
		t.Fatalf("child process sees runner lock fd %d: %q", fd, out)
	}

	originalExec := execRunner
	t.Cleanup(func() { execRunner = originalExec })
	var flagsAtExec int
	execRunner = func(string, []string, []string) error {
		flags, err := unix.FcntlInt(uintptr(fd), unix.F_GETFD, 0)
		if err != nil {
			t.Fatal(err)
		}
		flagsAtExec = flags
		return syscall.ENOEXEC
	}
	if err := execKeepingRunnerLock("/bin/true", nil, nil); err != syscall.ENOEXEC {
		t.Fatalf("exec error = %v, want the stub's failure", err)
	}
	if flagsAtExec&unix.FD_CLOEXEC != 0 {
		t.Fatal("runner lock was close-on-exec during re-exec; the replacement image would lose the lock")
	}
	flags, err := unix.FcntlInt(uintptr(fd), unix.F_GETFD, 0)
	if err != nil {
		t.Fatal(err)
	}
	if flags&unix.FD_CLOEXEC == 0 {
		t.Fatal("runner lock stayed inheritable after a failed re-exec")
	}
}

func resetRunnerLockForTest(t *testing.T) {
	t.Helper()
	if runnerLockFD >= 0 {
		_ = syscall.Flock(runnerLockFD, syscall.LOCK_UN)
		_ = syscall.Close(runnerLockFD)
		runnerLockFD = -1
	}
	_ = os.Unsetenv(runnerLockFDEnv)
}

func TestFlockRetryRetriesInterruptedCalls(t *testing.T) {
	calls := 0
	err := flockRetry(func(fd, operation int) error {
		calls++
		if fd != 7 || operation != syscall.LOCK_EX {
			t.Fatalf("flock args = %d/%d", fd, operation)
		}
		if calls == 1 {
			return syscall.EINTR
		}
		return nil
	}, 7, syscall.LOCK_EX)
	if err != nil || calls != 2 {
		t.Fatalf("flockRetry = %v after %d calls, want nil after 2", err, calls)
	}
}

func TestAcquireQueueLockWithCancelExitsWithoutLock(t *testing.T) {
	resetRunnerLockForTest(t)
	queueDir := t.TempDir()
	path := filepath.Join(queueDir, "runner.lock")
	fd, err := syscall.Open(path, syscall.O_CREAT|syscall.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer syscall.Close(fd)
	if err := syscall.Flock(fd, syscall.LOCK_EX); err != nil {
		t.Fatal(err)
	}
	cancel := make(chan os.Signal, 1)
	go func() {
		time.Sleep(100 * time.Millisecond)
		cancel <- syscall.SIGTERM
	}()
	acquired, err := AcquireQueueLockWithCancel(queueDir, cancel)
	if err != nil || acquired {
		t.Fatalf("acquired=%v err=%v, want false without error", acquired, err)
	}
	if runnerLockFD >= 0 {
		t.Fatalf("runner lock fd = %d, want no acquired lock", runnerLockFD)
	}
}
