package runner

import (
	"os"
	"os/exec"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/osteele/weft/internal/opsqueue"
)

func TestAdoptedJobRetainsNativeOwnershipThroughCancellation(t *testing.T) {
	r, _ := initTestRunner(t)
	const jobID, runID = int64(755), int64(756)
	id := strconv.FormatInt(jobID, 10)
	paths := NewJobPaths(r.logDir, jobID)
	cmd := exec.Command("sleep", "30")
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	pid := cmd.Process.Pid
	adopted := false
	t.Cleanup(func() {
		if !adopted {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
			return
		}
		r.processesMu.Lock()
		proc := r.processes[id]
		r.processesMu.Unlock()
		if proc != nil {
			_ = proc.Signal(syscall.SIGKILL)
		}
		until := time.Now().Add(5 * time.Second)
		for CheckPIDAlive(pid) && time.Now().Before(until) {
			time.Sleep(10 * time.Millisecond)
		}
		if CheckPIDAlive(pid) {
			t.Error("owned inherited fixture was not reaped")
		}
	})
	for _, name := range []string{paths.PID, paths.PGID} {
		if err := os.WriteFile(name, []byte(strconv.Itoa(pid)+"\n"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	r.state.AddRunning(id, RunningJobState{RunID: runID, StartedAt: time.Now().Unix(), DiskPath: t.TempDir()})
	r.inheritedChildren = []InheritedChild{{PID: pid, Comm: "sleep"}}
	r.adoptRunningChildren()
	adopted = true
	r.cmdProc = NewCommandProcessor(r.commandsFile, r.queueDir, r.logDir)
	if err := opsqueue.AppendCommandLocal(r.commandsFile, opsqueue.NewCancelAttemptCommand(jobID, runID)); err != nil {
		t.Fatal(err)
	}
	if _, err := r.cmdProc.ProcessCommands(r.state); err != nil {
		t.Fatal(err)
	}
	r.stopCanceledAttempts()
	until := time.Now().Add(5 * time.Second)
	for {
		r.processesMu.Lock()
		_, tracked := r.processes[id]
		r.processesMu.Unlock()
		if !tracked {
			break
		}
		if time.Now().After(until) {
			t.Fatal("qualified inherited child could not be canceled without an exec.Cmd")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if CheckPIDAlive(pid) {
		t.Fatal("inherited child was removed before native reap")
	}
	r.refreshRunningJobs()
	if _, occupied := r.state.GetRunning(id); occupied {
		t.Fatal("reaped canceled inherited attempt retained its scheduler slot")
	}
	completion, err := ReadCompletionRecord(paths)
	if err != nil || completion.RunID != runID {
		t.Fatalf("canceled inherited attempt lacks exact completion: %+v, %v", completion, err)
	}
}
