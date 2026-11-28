package runner

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

const postKillTestWaitBudget = DefaultKillGrace + postKillDrainGrace + 10*time.Second

type postKillFixture struct {
	process *Process
	child   int
	done    chan struct{}
	waitErr error
	started time.Time
}

func startPostKillFixture(t *testing.T, observer func(int) processGroupObservation) *postKillFixture {
	t.Helper()
	dir := t.TempDir()
	command := `
(trap '' TERM
 echo ready > child.ready
 i=0
 while [ ! -f child.release ] && [ "$i" -lt 900 ]; do
   i=$((i + 1))
   sleep 0.05
 done) &
echo $! > child.pid
i=0
while [ ! -f child.ready ] && [ "$i" -lt 300 ]; do
  i=$((i + 1))
  sleep 0.01
done
exit 0
`
	process, err := StartProcess(command, dir, nil, filepath.Join(dir, "process.log"))
	if err != nil {
		t.Fatal(err)
	}
	process.groupObserver = observer
	fixture := &postKillFixture{process: process, done: make(chan struct{}), started: time.Now()}
	t.Cleanup(func() {
		// Release-file cleanup remains safe even if a broken waiter reaped the
		// leader early; no numeric group signal is sent after ownership ends.
		if err := os.WriteFile(filepath.Join(dir, "child.release"), nil, 0600); err != nil {
			t.Errorf("release descendant: %v", err)
		}
		if process.waitOwned.Load() {
			_ = process.Signal(syscall.SIGKILL)
		}
		select {
		case <-fixture.done:
		case <-time.After(postKillTestWaitBudget):
			t.Error("owned waiter did not join during cleanup")
		}
	})
	go func() {
		fixture.waitErr = process.Wait()
		close(fixture.done)
	}()

	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	check := time.NewTicker(10 * time.Millisecond)
	defer check.Stop()
	for {
		data, readErr := os.ReadFile(filepath.Join(dir, "child.pid"))
		_, readyErr := os.Stat(filepath.Join(dir, "child.ready"))
		if readErr == nil && readyErr == nil {
			child, parseErr := strconv.Atoi(strings.TrimSpace(string(data)))
			if parseErr == nil && child > 0 && child != process.PID {
				pgid, groupErr := syscall.Getpgid(child)
				if groupErr == nil && pgid == process.PGID && CheckPIDAlive(child) && !CheckProcessZombie(child) {
					fixture.child = child
					return fixture
				}
			}
		}
		select {
		case <-deadline.C:
			t.Fatal("TERM-ignoring descendant did not become ready in the owned group")
		case <-check.C:
		}
	}
}

func TestOwnedWaitDrainsAfterKillBeforeLeaderReap(t *testing.T) {
	other, err := StartProcess("sleep 60", t.TempDir(), nil, filepath.Join(t.TempDir(), "unrelated.log"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if other.waitOwned.Load() {
			_ = other.Signal(syscall.SIGKILL)
		}
		if err := other.Wait(); err != nil {
			var exitErr *exec.ExitError
			if !errors.As(err, &exitErr) {
				t.Errorf("unrelated waiter: %v", err)
			}
		}
	})

	allowAbsence := make(chan struct{})
	releaseAbsence := sync.OnceFunc(func() { close(allowAbsence) })
	defer releaseAbsence()
	heldCensus := make(chan struct{})
	var sawUnknown atomic.Bool
	var holdOnce sync.Once
	observer := func(pgid int) processGroupObservation {
		observed := observeProcessGroup(pgid)
		if observed != processGroupAbsent {
			return observed
		}
		// A transient unknown must be observed again before finality. The
		// subsequent native absence is delayed while the test checks ownership.
		if !sawUnknown.Swap(true) {
			return processGroupUnknown
		}
		holdOnce.Do(func() {
			close(heldCensus)
			select {
			case <-allowAbsence:
			case <-time.After(5 * time.Second):
			}
		})
		select {
		case <-allowAbsence:
			return observed
		default:
			return processGroupUnknown
		}
	}
	fixture := startPostKillFixture(t, observer)
	select {
	case <-heldCensus:
	case <-fixture.done:
		t.Fatalf("Wait reaped before a repeated post-KILL census: %v", fixture.waitErr)
	case <-time.After(postKillTestWaitBudget):
		t.Fatal("post-KILL census never reached confirmed native absence")
	}
	if !fixture.process.waitOwned.Load() || !CheckProcessZombie(fixture.process.PID) {
		t.Fatal("leader identity was not retained unreaped through post-KILL census")
	}
	if CheckPIDAlive(fixture.child) && !CheckProcessZombie(fixture.child) {
		t.Fatal("TERM-ignoring descendant remained active at final census")
	}
	select {
	case <-fixture.done:
		t.Fatal("Wait returned while physical census was still held")
	default:
	}
	if !other.waitOwned.Load() || observeProcessGroup(other.PGID) != processGroupPresent {
		t.Fatal("owned stop affected the unrelated live process group")
	}
	releaseAbsence()
	select {
	case <-fixture.done:
		if fixture.waitErr != nil {
			t.Fatalf("Wait: %v", fixture.waitErr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Wait did not join after confirmed native group absence")
	}
	if err := finishOwnedProcess(fixture.process); err != nil {
		t.Fatalf("confirmed native absence rejected: %v", err)
	}
}

func TestOwnedWaitUnknownAfterPostKillBoundRemainsUnfinalized(t *testing.T) {
	fixture := startPostKillFixture(t, func(int) processGroupObservation { return processGroupUnknown })
	select {
	case <-fixture.done:
		if fixture.waitErr != nil {
			t.Fatalf("Wait: %v", fixture.waitErr)
		}
	case <-time.After(postKillTestWaitBudget):
		t.Fatal("unknown census exceeded the finite owned-stop bound")
	}
	if elapsed := time.Since(fixture.started); elapsed < DefaultKillGrace+postKillDrainGrace {
		t.Fatalf("unknown census returned before TERM grace and post-KILL bound: %s", elapsed)
	}
	if fixture.process.waitOwned.Load() {
		t.Fatal("leader remained owned after bounded stop and waiter join")
	}
	if err := finishOwnedProcess(fixture.process); !errors.Is(err, ErrPhysicalStopUnknown) {
		t.Fatalf("unknown group census authorized physical finality: %v", err)
	}
	if CheckPIDAlive(fixture.child) && !CheckProcessZombie(fixture.child) {
		t.Fatal("TERM-ignoring descendant remained physically active after SIGKILL")
	}
}
