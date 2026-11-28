package runner

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/osteele/weft/internal/opsqueue"
)

func startZombieWithLiveDescendant(t *testing.T) *exec.Cmd {
	t.Helper()
	childFile := filepath.Join(t.TempDir(), "descendant.pid")
	cmd := exec.Command("sh", "-c", `sleep 30 & echo $! > "$1"; exit 7`, "sh", childFile)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		KillProcessGroup(cmd.Process.Pid)
		_ = cmd.Wait()
	})
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if child, err := os.ReadFile(childFile); err == nil {
			childPID, parseErr := strconv.Atoi(strings.TrimSpace(string(child)))
			if parseErr == nil && CheckPIDAlive(childPID) && CheckProcessZombie(cmd.Process.Pid) && CheckProcessGroupAlive(cmd.Process.Pid) {
				return cmd
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("fixture did not establish a zombie wrapper with a live descendant")
	return nil
}

func TestRefreshRunningJobs_ZombieWithStatusDrainsDescendantsAndReleasesAttempt(t *testing.T) {
	for _, tc := range []struct {
		name      string
		hasWaiter bool
		exitCode  int
	}{
		{name: "failed wrapper without waiter", exitCode: 7},
		{name: "successful wrapper with stale waiter", hasWaiter: true, exitCode: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, _ := initTestRunner(t)
			r.nowFunc = time.Now
			cmd := startZombieWithLiveDescendant(t)
			pid := cmd.Process.Pid
			const id = "3901"
			paths := NewJobPaths(r.logDir, 3901)
			for _, path := range []string{paths.PID, paths.PGID} {
				if err := os.WriteFile(path, []byte(fmt.Sprintf("%d\n", pid)), 0o644); err != nil {
					t.Fatal(err)
				}
			}
			if err := os.WriteFile(paths.Status, []byte(fmt.Sprintf("%d\n", tc.exitCode)), 0o644); err != nil {
				t.Fatal(err)
			}
			rs := RunningJobState{RunID: 901, StartedAt: time.Now().Add(-time.Second).Unix(), RAMReservationKB: 6 * 1024 * 1024}
			r.state.AddRunning(id, rs)
			if tc.hasWaiter {
				r.processes[id] = &Process{cmd: cmd, PID: pid, PGID: pid}
			}
			deadline := time.Now().Add(5 * time.Second)
			for time.Now().Before(deadline) {
				r.refreshRunningJobs()
				if _, running := r.state.GetRunning(id); !running {
					break
				}
				time.Sleep(10 * time.Millisecond)
			}
			if _, running := r.state.GetRunning(id); running {
				t.Fatal("status-file branch retained the zombie attempt and its RAM reservation")
			}
			if CheckProcessGroupAlive(pid) {
				t.Fatal("attempt was released while an owned descendant remained alive")
			}
			if CheckPIDAlive(pid) {
				t.Fatal("wrapper was not reaped")
			}
			finished := r.state.Finished[id]
			if finished.RunID != rs.RunID || finished.ExitCode != tc.exitCode {
				t.Fatalf("finished attempt = %+v, want run %d exit %d", finished, rs.RunID, tc.exitCode)
			}
			record, err := ReadCompletionRecord(paths)
			if err != nil || record.RunID != rs.RunID || record.ExitCode != tc.exitCode {
				t.Fatalf("completion = %+v, error=%v", record, err)
			}
		})
	}
}

func TestRefreshRunningJobs_ZombieStatusCoordinatesWithActiveWaiter(t *testing.T) {
	r, _ := initTestRunner(t)
	r.nowFunc = time.Now
	childFile := filepath.Join(t.TempDir(), "descendant.pid")
	cmd := exec.Command("sh", "-c", `sleep 30 & echo $! > "$1"; exit 0`, "sh", childFile)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	pid := cmd.Process.Pid
	waitDone := make(chan struct{})
	waitGate := make(chan struct{})
	waiterStarted, waiterReleased := false, false
	releaseWaiter := func() {
		if !waiterReleased {
			close(waitGate)
			waiterReleased = true
		}
	}
	defer func() {
		KillProcessGroup(pid)
		if !waiterStarted {
			_ = cmd.Wait()
			return
		}
		releaseWaiter()
		select {
		case <-waitDone:
		case <-time.After(5 * time.Second):
			t.Error("owned waiter did not stop during cleanup")
		}
	}()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if child, err := os.ReadFile(childFile); err == nil {
			childPID, parseErr := strconv.Atoi(strings.TrimSpace(string(child)))
			if parseErr == nil && CheckPIDAlive(childPID) && CheckProcessZombie(pid) && CheckProcessGroupAlive(pid) {
				break
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !CheckProcessZombie(pid) {
		t.Fatal("fixture did not establish zombie leader")
	}

	const jobID int64 = 3904
	id := strconv.FormatInt(jobID, 10)
	paths := NewJobPaths(r.logDir, jobID)
	for _, path := range []string{paths.PID, paths.PGID} {
		if err := os.WriteFile(path, []byte(fmt.Sprintf("%d\n", pid)), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(paths.Status, []byte("0\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	rs := RunningJobState{RunID: 904, StartedAt: time.Now().Add(-time.Second).Unix(), RAMReservationKB: 6 * 1024 * 1024, DiskPath: t.TempDir()}
	r.state.AddRunning(id, rs)
	proc := &Process{cmd: cmd, PID: pid, PGID: pid}
	proc.waitOwned.Store(true)
	r.processes[id] = proc
	job := &opsqueue.CommandJob{ID: jobID, RunID: rs.RunID, Dir: rs.DiskPath}
	// Ownership precedes goroutine scheduling in startJob. Hold that launch
	// boundary while refresh observes the zombie and drains its descendants.
	waiterStarted = true
	go func() {
		<-waitGate
		r.waitForJob(jobID, proc, paths, rs.StartedAt, &RunnerJob{ID: jobID, Data: job}, rs.DiskPath, &processDeadlineState{}, nil)
		close(waitDone)
	}()
	r.refreshRunningJobs()
	if _, running := r.state.GetRunning(id); !running {
		t.Fatal("refresh finalized the registered waiter's attempt")
	}
	if !CheckProcessZombie(pid) {
		t.Fatal("refresh reaped the registered waiter's child")
	}
	releaseWaiter()
	select {
	case <-waitDone:
	case <-time.After(5 * time.Second):
		t.Fatal("actual waitForJob did not finish")
	}
	if cmd.ProcessState == nil || cmd.ProcessState.ExitCode() != 0 {
		t.Fatalf("waiter lost its child exit status: %v", cmd.ProcessState)
	}
	finished := r.state.Finished[id]
	if finished.RunID != rs.RunID || finished.ExitCode != 0 {
		t.Fatalf("finished attempt = %+v, want run %d exit 0", finished, rs.RunID)
	}
	if _, running := r.state.GetRunning(id); running {
		t.Fatal("waiter did not release attempt occupancy")
	}
	if CheckProcessGroupAlive(pid) {
		t.Fatal("attempt completed while descendant remained alive")
	}
	if CheckPIDAlive(pid) {
		t.Fatal("waiter did not reap zombie leader")
	}
	record, err := ReadCompletionRecord(paths)
	if err != nil || record.RunID != rs.RunID || record.ExitCode != 0 {
		t.Fatalf("completion = %+v, error=%v", record, err)
	}
}

func TestRefreshRunningJobs_StaleStatusCannotDrainZombieAttempt(t *testing.T) {
	r, _ := initTestRunner(t)
	cmd := startZombieWithLiveDescendant(t)
	pid := cmd.Process.Pid
	paths := NewJobPaths(r.logDir, 3902)
	for _, path := range []string{paths.PID, paths.PGID} {
		if err := os.WriteFile(path, []byte(fmt.Sprintf("%d\n", pid)), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(paths.Status, []byte("0\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	current := RunningJobState{RunID: 902, StartedAt: time.Now().Add(time.Minute).Unix()}
	r.state.AddRunning("3902", current)
	r.refreshRunningJobs()
	if got, present := r.state.GetRunning("3902"); !present || got.RunID != current.RunID {
		t.Fatalf("stale status changed current attempt: %+v present=%v", got, present)
	}
	if !CheckProcessGroupAlive(pid) {
		t.Fatal("stale status authorized descendant termination")
	}
}

func TestRefreshRunningJobs_ConflictingGroupCannotDrainZombieAttempt(t *testing.T) {
	r, _ := initTestRunner(t)
	r.nowFunc = time.Now
	cmd := startZombieWithLiveDescendant(t)
	pid := cmd.Process.Pid
	other, err := StartProcess("sleep 30", t.TempDir(), nil, filepath.Join(t.TempDir(), "other.log"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		KillProcessGroup(other.PGID)
		_ = other.Wait()
	})
	paths := NewJobPaths(r.logDir, 3903)
	for path, value := range map[string]int{paths.PID: pid, paths.PGID: other.PGID} {
		if err := os.WriteFile(path, []byte(fmt.Sprintf("%d\n", value)), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(paths.Status, []byte("0\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	current := RunningJobState{RunID: 903, StartedAt: time.Now().Add(-time.Second).Unix()}
	r.state.AddRunning("3903", current)
	r.refreshRunningJobs()
	if got, present := r.state.GetRunning("3903"); !present || got.RunID != current.RunID {
		t.Fatalf("conflicting handle changed current attempt: %+v present=%v", got, present)
	}
	if !CheckProcessGroupAlive(pid) || !CheckProcessGroupAlive(other.PGID) {
		t.Fatal("conflicting handle authorized process-group termination")
	}
}
