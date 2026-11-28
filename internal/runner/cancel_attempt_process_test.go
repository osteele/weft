package runner

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/opsqueue"
)

func TestCancelAttemptStopsOwnedDescendantsWithoutTouchingAnotherRun(t *testing.T) {
	r, _ := initTestRunner(t)
	cleanupRunnerProcesses(t, r)
	r.cmdProc = NewCommandProcessor(r.commandsFile, r.queueDir, r.logDir)
	r.cpuConfig.HostLoadCeiling = 0

	start := func(jobID, runID int64) (*opsqueue.CommandJob, int) {
		t.Helper()
		dir := t.TempDir()
		job := &opsqueue.CommandJob{
			ID:          jobID,
			RunID:       runID,
			Dir:         dir,
			Cmd:         "sleep 30 & child=$!; printf '%s\\n' \"$child\" > child.pid.next; mv child.pid.next child.pid; wait \"$child\"",
			SetupPolicy: "none",
		}
		if err := r.startJob(jobID, job, nil); err != nil {
			t.Fatalf("start private fixture: %v", err)
		}
		deadline := time.Now().Add(10 * time.Second)
		for time.Now().Before(deadline) {
			data, err := os.ReadFile(filepath.Join(dir, "child.pid"))
			if err == nil {
				pid, parseErr := strconv.Atoi(strings.TrimSpace(string(data)))
				if parseErr != nil || pid <= 0 {
					t.Fatalf("invalid fixture descendant: %q (%v)", data, parseErr)
				}
				if !CheckPIDAlive(pid) {
					t.Fatal("fixture descendant exited before cancellation")
				}
				return job, pid
			}
			if !os.IsNotExist(err) {
				t.Fatalf("read fixture readiness: %v", err)
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatal("bounded fixture readiness expired")
		return nil, 0
	}

	target, descendant := start(991, 1101)
	protected, protectedDescendant := start(992, 1102)
	r.processesMu.Lock()
	targetGroup := r.processes[fmt.Sprint(target.ID)].PGID
	r.processesMu.Unlock()
	appendCancel := func(jobID, runID int64) {
		t.Helper()
		if err := opsqueue.AppendCommandLocal(r.commandsFile, opsqueue.NewCancelAttemptCommand(jobID, runID)); err != nil {
			t.Fatal(err)
		}
		if err := r.tick(); err != nil {
			t.Fatalf("native runner cancellation tick: %v", err)
		}
	}

	appendCancel(target.ID, 1100)
	if current, ok := r.state.GetRunning(fmt.Sprint(target.ID)); !ok || current.RunID != target.RunID || !CheckPIDAlive(descendant) {
		t.Fatal("a stale attempt cancellation stopped the current run")
	}
	appendCancel(target.ID, target.RunID)
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if _, running := r.state.GetRunning(fmt.Sprint(target.ID)); !running {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, running := r.state.GetRunning(fmt.Sprint(target.ID)); running {
		t.Fatal("canceled attempt retained occupancy after its owned processes exited")
	}
	if CheckProcessGroupAlive(targetGroup) {
		t.Fatal("cancellation left an owned group member executing")
	}
	current, ok := r.state.GetRunning(fmt.Sprint(protected.ID))
	if !ok || current.RunID != protected.RunID || !CheckPIDAlive(protectedDescendant) {
		t.Fatal("cancellation stopped the unrelated positive-control run")
	}
	completion, err := ReadCompletionRecord(NewJobPaths(r.logDir, target.ID))
	if err != nil {
		t.Fatalf("read actual cancellation completion: %v", err)
	}
	if completion.RunID != target.RunID || completion.ExitCode == 0 {
		t.Fatalf("cancellation lost its exact nonzero physical outcome: %+v", completion)
	}
}
