package runner

import (
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/osteele/weft/internal/opsqueue"
)

func TestDeferredSuccessorCommandLoopAndReload(t *testing.T) {
	r, _ := initTestRunner(t)
	old := &opsqueue.CommandJob{ID: 41001, RunID: 501, Cmd: "old", Dir: t.TempDir()}
	if err := persistJobFile(filepath.Join(r.queueDir, "job-41001.json"), old); err != nil {
		t.Fatal(err)
	}
	proc := exec.Command("sleep", "30")
	if err := proc.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = proc.Process.Kill(); _ = proc.Wait() })
	rs := RunningJobState{RunID: old.RunID, StartedAt: time.Now().Unix(), DiskPath: old.Dir}
	r.state.AddRunning("41001", rs)
	paths := NewJobPaths(r.logDir, old.ID)
	if err := os.WriteFile(paths.PID, []byte(strconv.Itoa(proc.Process.Pid)+"\n"), 0644); err != nil {
		t.Fatal(err)
	}
	commands := filepath.Join(r.queueDir, opsqueue.CommandsFileName())
	cp := NewCommandProcessor(commands, r.queueDir, r.logDir)
	next := &opsqueue.CommandJob{ID: old.ID, RunID: 502, Cmd: "next", Dir: old.Dir}
	other := &opsqueue.CommandJob{ID: 41002, RunID: 601, Cmd: "other", Dir: t.TempDir()}
	canceled := &opsqueue.CommandJob{ID: 41003, RunID: 701, Cmd: "canceled", Dir: t.TempDir()}
	for _, cmd := range []opsqueue.QueueCommand{
		{Op: opsqueue.OpAdd, Job: next}, {Op: opsqueue.OpAdd, Job: other},
		{Op: opsqueue.OpAdd, Job: canceled}, {Op: opsqueue.OpPriority, JobID: other.ID},
		{Op: opsqueue.OpCancel, JobID: canceled.ID}, opsqueue.NewCancelAttemptCommand(old.ID, old.RunID),
	} {
		if err := opsqueue.AppendCommandLocal(commands, cmd); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := cp.ProcessCommands(r.state); err != nil {
		t.Fatal(err)
	}
	if r.state.PendingEmpty() {
		t.Fatal("stop drain forgot deferred successor")
	}
	if r.state.CursorLine != 6 || !slices.Equal(r.state.PendingSnapshot(), []int64{other.ID}) || !r.state.AttemptCanceled(old.ID, old.RunID) {
		t.Fatalf("host loop stalled: cursor=%d pending=%v", r.state.CursorLine, r.state.PendingSnapshot())
	}
	if got, err := ReadJobFile(r.queueDir, old.ID); err != nil || got.RunID != old.RunID {
		t.Fatalf("old descriptor rebound: %+v %v", got, err)
	}
	if pid, ok := ReadPIDFile(paths.PID); !ok || pid != proc.Process.Pid {
		t.Fatal("old PID artifact changed")
	}
	r.state.RemovePending(other.ID) // isolate successor eligibility after proving later work was consumed
	r.tryStartNextJob()
	if r.state.IsPending(old.ID) || r.state.Running["41001"].RunID != old.RunID {
		t.Fatal("stop request treated as physical closure")
	}
	path := filepath.Join(r.queueDir, opsqueue.StateFileName())
	if err := r.state.Save(path); err != nil {
		t.Fatal(err)
	}
	restored, err := LoadState(path)
	if err != nil {
		t.Fatal(err)
	}
	if restored.CursorLine != 6 || restored.DeferredAdds["41001"].RunID != next.RunID || restored.Running["41001"].RunID != old.RunID {
		t.Fatalf("successor lost on reload: %+v", restored)
	}
	r.state = restored
	r.tryStartNextJob()
	if restored.IsPending(old.ID) {
		t.Fatal("successor eligible before old exit")
	}
	_ = proc.Process.Kill()
	_ = proc.Wait()
	if !restored.FinishRunningAttempt("41001", rs, 1, time.Now().Unix()) {
		t.Fatal("old attempt not closed")
	}
	r.promoteDeferredAdds()
	if !restored.IsPending(old.ID) || restored.PendingRuns["41001"] != next.RunID {
		t.Fatal("successor not eligible after old closure")
	}
	if got, err := ReadJobFile(r.queueDir, old.ID); err != nil || got.RunID != next.RunID {
		t.Fatalf("successor descriptor: %+v %v", got, err)
	}
	r.promoteDeferredAdds()
	if !slices.Equal(restored.PendingSnapshot(), []int64{old.ID}) || len(restored.DeferredAdds) != 0 {
		t.Fatal("successor promoted twice")
	}
}

func TestDeferredSuccessorDuplicateAndExactCancel(t *testing.T) {
	dir := t.TempDir()
	commands := filepath.Join(dir, opsqueue.CommandsFileName())
	cp := NewCommandProcessor(commands, dir, "")
	state := NewState()
	state.AddRunning("42", RunningJobState{RunID: 11, StartedAt: 1})
	if err := persistJobFile(filepath.Join(dir, "job-42.json"), &opsqueue.CommandJob{ID: 42, RunID: 11, Cmd: "old"}); err != nil {
		t.Fatal(err)
	}
	for _, cmd := range []opsqueue.QueueCommand{
		{Op: opsqueue.OpAdd, Job: &opsqueue.CommandJob{ID: 42, RunID: 12, Cmd: "next", GPU: "GPU-1"}},
		{Op: opsqueue.OpAdd, Job: &opsqueue.CommandJob{ID: 42, RunID: 12, Cmd: "next"}},
	} {
		if err := opsqueue.AppendCommandLocal(commands, cmd); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := cp.ProcessCommands(state); err != nil {
		t.Fatal(err)
	}
	if state.CursorLine != 2 || state.DeferredAdds["42"].GPU != "GPU-1" {
		t.Fatal("same-run successor duplicate lost resources")
	}
	persisted, err := LoadState(filepath.Join(dir, opsqueue.StateFileName()))
	if err != nil || persisted.CursorLine != 2 || persisted.DeferredAdds["42"].GPU != "GPU-1" {
		t.Fatalf("deferred add/cursor not durably committed: %+v %v", persisted, err)
	}
	for _, cmd := range []opsqueue.QueueCommand{
		opsqueue.NewCancelAttemptCommand(42, 12),
		{Op: opsqueue.OpAdd, Job: &opsqueue.CommandJob{ID: 43, RunID: 13, Cmd: "independent"}},
	} {
		if err := opsqueue.AppendCommandLocal(commands, cmd); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := cp.ProcessCommands(state); err != nil {
		t.Fatal(err)
	}
	if state.CursorLine != 4 || !state.IsPending(43) || len(state.DeferredAdds) != 0 || !state.AttemptCanceled(42, 12) {
		t.Fatal("successor cancel stalled later work")
	}
	if got, err := ReadJobFile(dir, 42); err != nil || got.RunID != 11 || state.Running["42"].RunID != 11 {
		t.Fatalf("successor cancel touched old run: %+v %v", got, err)
	}
}

func TestDeferredSuccessorSameRunLiveDuplicate(t *testing.T) {
	dir := t.TempDir()
	commands := filepath.Join(dir, opsqueue.CommandsFileName())
	cp := NewCommandProcessor(commands, dir, "")
	state := NewState()
	state.AddRunning("42", RunningJobState{RunID: 11, StartedAt: 1})
	for _, cmd := range []opsqueue.QueueCommand{
		{Op: opsqueue.OpAdd, Job: &opsqueue.CommandJob{ID: 42, RunID: 11, GPU: "GPU-1"}},
		{Op: opsqueue.OpAdd, Job: &opsqueue.CommandJob{ID: 42, RunID: 11}},
	} {
		if err := opsqueue.AppendCommandLocal(commands, cmd); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := cp.ProcessCommands(state); err != nil {
		t.Fatal(err)
	}
	if got, err := ReadJobFile(dir, 42); err != nil || got.GPU != "GPU-1" || state.CursorLine != 2 || len(state.DeferredAdds) != 0 {
		t.Fatalf("live duplicate: %+v %v", got, err)
	}
}

func TestDeferredSuccessorFutureProtocolStillHolds(t *testing.T) {
	dir := t.TempDir()
	commands := filepath.Join(dir, opsqueue.CommandsFileName())
	cp := NewCommandProcessor(commands, dir, "")
	state := NewState()
	for _, cmd := range []opsqueue.QueueCommand{
		{Op: opsqueue.OpAdd, ProtocolVersion: opsqueue.QueueProtocolVersion + 1, Job: &opsqueue.CommandJob{ID: 7, RunID: 8}},
		{Op: opsqueue.OpAdd, Job: &opsqueue.CommandJob{ID: 9, RunID: 10}},
	} {
		if err := opsqueue.AppendCommandLocal(commands, cmd); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := cp.ProcessCommands(state); err == nil || state.CursorLine != 0 || state.IsPending(9) {
		t.Fatal("future protocol crossed cursor")
	}
}
