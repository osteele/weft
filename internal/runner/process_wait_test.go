package runner

import (
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

func awaitOwnedFixtureFile(t *testing.T, name string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := os.Stat(name); err == nil {
			return
		} else if !os.IsNotExist(err) {
			t.Fatal(err)
		}
		if time.Now().After(deadline) {
			t.Fatalf("owned fixture never produced %s", name)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestOwnedWaitPinsLeaderThroughDescendantTermGrace(t *testing.T) {
	dir := t.TempDir()
	command := `sh -c 'trap "echo term > term; while [ ! -f release ]; do sleep 0.02; done; echo graceful > graceful; exit 0" TERM; echo ready > ready; while :; do sleep 0.05; done' &
while [ ! -f ready ]; do sleep 0.01; done
exit 0`
	proc, err := StartProcess(command, dir, nil, filepath.Join(dir, "command.log"))
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- proc.Wait() }()
	joined := false
	t.Cleanup(func() {
		_ = os.WriteFile(filepath.Join(dir, "release"), nil, 0600)
		if !joined {
			_ = proc.Signal(syscall.SIGKILL)
			select {
			case <-done:
			case <-time.After(DefaultKillGrace + 5*time.Second):
				t.Error("owned waiter did not join")
			}
		}
	})
	awaitOwnedFixtureFile(t, filepath.Join(dir, "term"))
	if !CheckProcessZombie(proc.PID) {
		t.Fatal("leader was reaped before its descendant completed TERM grace")
	}
	if err := os.WriteFile(filepath.Join(dir, "release"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		joined = true
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(DefaultKillGrace + 5*time.Second):
		t.Fatal("owned waiter failed to drain descendant")
	}
	if _, err := os.Stat(filepath.Join(dir, "graceful")); err != nil {
		t.Fatalf("TERM grace was replaced by immediate KILL: %v", err)
	}
	if CheckPIDAlive(proc.PID) {
		t.Fatal("leader remained unreaped after group finality")
	}
	if err := proc.Signal(syscall.SIGTERM); !errors.Is(err, os.ErrProcessDone) {
		t.Fatalf("post-reap signal=%v", err)
	}
}

func TestOwnedWaitRejectsAlreadyReapedChild(t *testing.T) {
	dir := t.TempDir()
	proc, err := StartProcess("exit 0", dir, nil, filepath.Join(dir, "command.log"))
	if err != nil {
		t.Fatal(err)
	}
	// A foreign reaper destroys the native ownership proof, not just a flag.
	if err := proc.cmd.Wait(); err != nil {
		t.Fatal(err)
	}
	if err := proc.Wait(); !errors.Is(err, ErrPhysicalStopUnknown) {
		t.Fatalf("lost ownership=%v", err)
	}
	if err := proc.Signal(syscall.SIGTERM); !errors.Is(err, os.ErrProcessDone) {
		t.Fatalf("signal after ownership loss=%v", err)
	}
}

func TestOwnedWaitAcceptsExitedUnreapedChild(t *testing.T) {
	dir := t.TempDir()
	proc, err := StartProcess("exit 0", dir, nil, filepath.Join(dir, "command.log"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if proc.waitOwned.Load() {
			_ = proc.Signal(syscall.SIGKILL)
			_ = proc.Wait()
		}
	})
	deadline := time.Now().Add(5 * time.Second)
	for !CheckProcessZombie(proc.PID) {
		if time.Now().After(deadline) {
			t.Fatal("owned child did not become waitable")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := proc.Wait(); err != nil {
		t.Fatalf("exited unreaped child: %v", err)
	}
	if CheckPIDAlive(proc.PID) {
		t.Fatal("child was not reaped")
	}
}
