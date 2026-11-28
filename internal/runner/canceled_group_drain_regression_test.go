package runner

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osteele/weft/internal/opsqueue"
)

// The wrapper exits with its own nonzero result while an owned group member
// awaits release during TERM grace. Unrelated groups are never signaled.
func canceledDrainFixture(t *testing.T, unknown bool, onFinish func(int64, int64, string, int)) (*Runner, *Process, JobPaths, RunningJobState, <-chan struct{}, *atomic.Bool, func()) {
	t.Helper()
	r, _ := initTestRunner(t)
	r.nowFunc = time.Now
	r.tickInterval = 10 * time.Millisecond
	r.OnJobFinish = onFinish
	r.cmdProc = NewCommandProcessor(r.commandsFile, r.queueDir, r.logDir)
	const jobID, runID int64 = 3981, 9041
	id := strconv.FormatInt(jobID, 10)
	workdir := t.TempDir()
	release := func() {
		if err := os.WriteFile(filepath.Join(workdir, "child.release"), nil, 0o644); err != nil {
			t.Error(err)
		}
	}
	paths := NewJobPaths(r.logDir, jobID)
	proc, err := StartProcess(`(trap '' TERM; echo ready > child.ready; i=0; while [ ! -f child.release ] && [ "$i" -lt 1000 ]; do i=$((i+1)); sleep 0.02; done) & echo $! > child.pid; while [ ! -f child.ready ]; do sleep 0.01; done; exit 7`, workdir, nil, paths.Log)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	waiterStarted := false
	t.Cleanup(func() {
		release()
		if !waiterStarted {
			_ = proc.Wait()
			return
		}
		select {
		case <-done:
		case <-time.After(8 * time.Second):
			t.Error("owned drain waiter did not exit after fixture release")
		}
	})
	ready := time.Now().Add(5 * time.Second)
	for time.Now().Before(ready) {
		data, err := os.ReadFile(filepath.Join(workdir, "child.pid"))
		if err == nil {
			pid, parseErr := strconv.Atoi(strings.TrimSpace(string(data)))
			if parseErr != nil || !CheckPIDAlive(pid) || !CheckProcessGroupAlive(proc.PGID) {
				t.Fatalf("descendant not physically live: %q (%v)", data, parseErr)
			}
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !CheckProcessGroupAlive(proc.PGID) {
		t.Fatal("fixture group did not remain live")
	}
	rs := RunningJobState{RunID: runID, StartedAt: time.Now().Add(-time.Second).Unix(), DiskPath: workdir, RAMReservationKB: 512}
	r.state.AddRunning(id, rs)
	proc.waitOwned.Store(true)
	r.processes[id] = proc
	if err := opsqueue.AppendCommandLocal(r.commandsFile, opsqueue.NewCancelAttemptCommand(jobID, runID)); err != nil {
		t.Fatal(err)
	}
	if _, err := r.cmdProc.ProcessCommands(r.state); err != nil || !r.state.AttemptCanceled(jobID, runID) {
		t.Fatalf("durable cancellation fence: %v", err)
	}
	conservative := &atomic.Bool{}
	conservative.Store(unknown)
	r.canceledGroupLiveOrUnknown = func(pgid int) bool {
		// Only true can be injected; absence always requires the real census.
		return conservative.Load() || CheckProcessGroupAlive(pgid)
	}
	waiterStarted = true
	go func() {
		r.waitForJob(jobID, proc, paths, rs.StartedAt,
			&RunnerJob{ID: jobID, Data: &opsqueue.CommandJob{ID: jobID, RunID: runID, Dir: workdir}},
			workdir, &processDeadlineState{}, nil)
		close(done)
	}()
	return r, proc, paths, rs, done, conservative, release
}

func waitDrainCondition(t *testing.T, description string, condition func() bool) {
	t.Helper()
	until := time.Now().Add(8 * time.Second)
	for time.Now().Before(until) {
		if condition() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", description)
}

func TestCanceledWaiterDrainsLiveMemberThenReleasesSourceFence(t *testing.T) {
	var finishes atomic.Int32
	r, proc, paths, rs, done, _, release := canceledDrainFixture(t, false, func(jobID, runID int64, logDir string, exitCode int) {
		if jobID != 3981 || runID != 9041 || exitCode != 7 {
			t.Errorf("incorrect finish: job=%d run=%d exit=%d", jobID, runID, exitCode)
		}
		finishes.Add(1)
	})
	id := strconv.FormatInt(3981, 10)
	waitDrainCondition(t, "leader pinned while member awaits TERM grace", func() bool {
		return proc.waitOwned.Load() && CheckProcessZombie(proc.PID) && CheckProcessGroupAlive(proc.PGID)
	})
	r.refreshRunningJobs()
	if _, ok := r.state.GetRunning(id); !ok || r.state.RunningCount() != 1 {
		t.Fatal("live descendant lost scheduler occupancy")
	}
	if _, err := ReadCompletionRecord(paths); err == nil || finishes.Load() != 0 {
		t.Fatal("source finality published before physical group absence")
	}
	select {
	case <-done:
		t.Fatal("waiter returned before group drained")
	default:
	}
	release()
	select {
	case <-done:
	case <-time.After(8 * time.Second):
		t.Fatal("waiter failed to revisit group census")
	}
	if CheckProcessGroupAlive(proc.PGID) || r.state.RunningCount() != 0 || finishes.Load() != 1 {
		t.Fatal("group drain did not release occupancy and finish exactly once")
	}
	finished := r.state.Finished[id]
	rec, err := ReadCompletionRecord(paths)
	if err != nil || finished.RunID != rs.RunID || finished.ExitCode != 7 || rec.RunID != rs.RunID || rec.ExitCode != 7 {
		t.Fatalf("exact exit or source fence lost: finished=%+v completion=%+v err=%v", finished, rec, err)
	}
	r.refreshRunningJobs()
	if finishes.Load() != 1 {
		t.Fatal("completion delivered twice")
	}
}

func TestCanceledWaiterUnknownCensusAndSuccessorCannotPublish(t *testing.T) {
	r, proc, paths, rs, done, unknown, release := canceledDrainFixture(t, true, nil)
	other, err := StartProcess("sleep 6", t.TempDir(), nil, filepath.Join(t.TempDir(), "unrelated.log"))
	if err != nil {
		t.Fatal(err)
	}
	defer other.Wait() // natural exit; never signal an unrelated group
	id := strconv.FormatInt(3981, 10)
	release()
	waitDrainCondition(t, "leader reaped after owned member release", func() bool { return !proc.waitOwned.Load() })
	waitDrainCondition(t, "group naturally absent", func() bool { return !CheckProcessGroupAlive(proc.PGID) })
	if _, ok := r.state.GetRunning(id); !ok {
		t.Fatal("unknown census was mistaken for absence")
	}
	r.stopCanceledAttempts() // no owned leader remains; this must not signal
	if !CheckProcessGroupAlive(other.PGID) {
		t.Fatal("unrelated group stopped during post-Wait cancellation tick")
	}
	// Even an absent old group cannot authorize writes to a successor's
	// shared files or completion of its running entry.
	successor := rs
	successor.RunID++
	successor.StartedAt++
	r.state.AddRunning(id, successor)
	if err := os.WriteFile(paths.Status, []byte("99\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	unknown.Store(false)
	select {
	case <-done:
	case <-time.After(8 * time.Second):
		t.Fatal("stale observer did not relinquish its exact pointer")
	}
	current, ok := r.state.GetRunning(id)
	status, found := ReadStatusFile(paths.Status)
	if !ok || current.RunID != successor.RunID || !found || status != 99 || r.state.Finished[id].RunID == rs.RunID {
		t.Fatalf("stale drain overwrote successor: current=%+v status=%d finished=%+v", current, status, r.state.Finished[id])
	}
	if _, err := ReadCompletionRecord(paths); err == nil {
		t.Fatal("stale waiter wrote a completion")
	}
	if !CheckProcessGroupAlive(other.PGID) {
		t.Fatal("stale drain affected an unrelated physical process group")
	}
}
