package runner

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/osteele/weft/internal/opsqueue"
)

func requirePolicy(t *testing.T, state *State, generation int64, cordoned bool) {
	t.Helper()
	if state.AdmissionGeneration != generation || state.AdmissionCordoned != cordoned {
		t.Fatalf("admission = generation %d cordoned=%t, want generation %d cordoned=%t",
			state.AdmissionGeneration, state.AdmissionCordoned, generation, cordoned)
	}
}

// The command log is the only path for policy: generations only increase,
// one generation names one policy (a conflict closes, never reopens), every
// admission line is committed with its cursor, and ordinary add/cancel
// processing continues behind admission commands.
func TestHostAdmissionGenerationFenceIsDurableAndNeverReopensOnStaleInput(t *testing.T) {
	dir := t.TempDir()
	log := filepath.Join(dir, opsqueue.CommandsFileName())
	statePath := filepath.Join(dir, opsqueue.StateFileName())
	state := NewState()
	state.Running["11"] = RunningJobState{RunID: 23, StartedAt: 100}
	state.AddPending(12)
	cp := NewCommandProcessor(log, dir, dir)
	process := func(s *State) {
		t.Helper()
		if _, err := cp.ProcessCommands(s); err != nil {
			t.Fatal(err)
		}
	}

	appendCmd(t, log, opsqueue.NewHostAdmissionCommand(1, true))
	process(state)
	loaded, err := LoadState(statePath)
	if err != nil {
		t.Fatal(err)
	}
	requirePolicy(t, loaded, 1, true)
	if loaded.CursorLine != 1 {
		t.Fatalf("cordon persisted without its cursor: line %d", loaded.CursorLine)
	}
	if loaded.Running["11"].RunID != 23 || !loaded.IsPending(12) {
		t.Fatalf("cordon changed running or queued work: running=%+v pending=%v", loaded.Running, loaded.Pending)
	}

	// Uncordon lifts only the admission gate; an operator stop stays.
	loaded.StopRequested = true
	appendCmd(t, log, opsqueue.NewHostAdmissionCommand(2, false))
	process(loaded)
	requirePolicy(t, loaded, 2, false)
	if !loaded.StopRequested {
		t.Fatal("uncordon cleared the operator stop")
	}

	steps := []struct {
		command   opsqueue.QueueCommand
		wantGen   int64
		wantClose bool
		why       string
	}{
		{opsqueue.NewHostAdmissionCommand(1, true), 2, false, "a delayed older cordon is ignored"},
		{opsqueue.NewHostAdmissionCommand(2, true), 2, true, "a conflicting value at the persisted generation fails closed"},
		{opsqueue.NewHostAdmissionCommand(2, false), 2, true, "a conflicting replay cannot reopen admission"},
		{opsqueue.NewHostAdmissionCommand(3, false), 3, false, "a newer generation reopens admission"},
		{opsqueue.NewHostAdmissionCommand(4, true), 4, true, "a newer cordon closes admission"},
		{opsqueue.NewHostAdmissionCommand(3, false), 4, true, "a stale uncordon cannot reopen admission"},
	}
	for _, step := range steps {
		appendCmd(t, log, step.command)
		process(loaded)
		if loaded.AdmissionGeneration != step.wantGen || loaded.AdmissionCordoned != step.wantClose {
			t.Fatalf("%s: admission = generation %d cordoned=%t", step.why, loaded.AdmissionGeneration, loaded.AdmissionCordoned)
		}
	}
	if !loaded.StopRequested {
		t.Fatal("admission commands changed the operator stop")
	}

	// Normal queue operations still flow behind admission commands.
	appendCmd(t, log, opsqueue.QueueCommand{Op: opsqueue.OpAdd, Job: &opsqueue.CommandJob{ID: 13, RunID: 1, Cmd: "true"}})
	appendCmd(t, log, opsqueue.NewCancelCommand(12))
	process(loaded)
	if !loaded.IsPending(13) || loaded.IsPending(12) {
		t.Fatalf("add/cancel behind admission commands: pending=%v", loaded.Pending)
	}
	const lastLine = 10
	if loaded.CursorLine != lastLine {
		t.Fatalf("cursor = %d, want %d", loaded.CursorLine, lastLine)
	}

	// Restart: the persisted policy and cursor are reloaded together and the
	// log is not reapplied.
	restarted, err := LoadState(statePath)
	if err != nil {
		t.Fatal(err)
	}
	requirePolicy(t, restarted, 4, true)
	process(restarted)
	requirePolicy(t, restarted, 4, true)

	// Replaying the whole log from an empty state converges on the same
	// policy: no prefix of stale or conflicting lines reopens admission.
	replayDir := t.TempDir()
	replayed := NewState()
	if _, err := NewCommandProcessor(log, replayDir, replayDir).ProcessCommands(replayed); err != nil {
		t.Fatal(err)
	}
	requirePolicy(t, replayed, 4, true)
	if replayed.CursorLine != lastLine {
		t.Fatalf("replay cursor = %d, want %d", replayed.CursorLine, lastLine)
	}
}

// An unidentified policy is refused without being applied, and does not hold
// the shared cursor in front of later work.
func TestHostAdmissionRefusesUnidentifiedPolicyWithoutBlockingTheLog(t *testing.T) {
	invalid := []opsqueue.QueueCommand{
		{Op: opsqueue.OpHostAdmission, AdmissionGeneration: 1, AdmissionCordoned: true},
		opsqueue.NewHostAdmissionCommand(0, true),
		opsqueue.NewHostAdmissionCommand(-3, true),
	}
	withJob := opsqueue.NewHostAdmissionCommand(5, true)
	withJob.JobID = 7
	invalid = append(invalid, withJob)
	for i, command := range invalid {
		t.Run(strconv.Itoa(i), func(t *testing.T) {
			dir := t.TempDir()
			log := filepath.Join(dir, opsqueue.CommandsFileName())
			appendCmd(t, log, command)
			appendCmd(t, log, opsqueue.QueueCommand{Op: opsqueue.OpAdd, Job: &opsqueue.CommandJob{ID: 31, RunID: 1, Cmd: "true"}})
			state := NewState()
			if _, err := NewCommandProcessor(log, dir, dir).ProcessCommands(state); err != nil {
				t.Fatalf("invalid admission policy blocked the log: %v", err)
			}
			requirePolicy(t, state, 0, false)
			if state.CursorLine != 2 || !state.IsPending(31) {
				t.Fatalf("later add not processed: cursor=%d pending=%v", state.CursorLine, state.Pending)
			}
		})
	}
}

// A failed state commit must not leave the policy applied without its
// cursor; the retried line then applies it durably.
func TestHostAdmissionPolicyRollsBackWithCursorOnFailedCommit(t *testing.T) {
	base := t.TempDir()
	log := filepath.Join(base, opsqueue.CommandsFileName())
	queueDir := filepath.Join(base, "queue")
	if err := os.WriteFile(queueDir, []byte("not a directory"), 0o644); err != nil {
		t.Fatal(err)
	}
	appendCmd(t, log, opsqueue.NewHostAdmissionCommand(1, true))
	state := NewState()
	cp := NewCommandProcessor(log, queueDir, base)
	if _, err := cp.ProcessCommands(state); !errors.Is(err, errCancelFencePersistence) {
		t.Fatalf("failed commit error = %v, want persistence failure", err)
	}
	requirePolicy(t, state, 0, false)
	if state.CursorLine != 0 {
		t.Fatalf("cursor advanced past an uncommitted policy: %d", state.CursorLine)
	}
	if err := os.Remove(queueDir); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(queueDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := cp.ProcessCommands(state); err != nil {
		t.Fatal(err)
	}
	persisted, err := LoadState(filepath.Join(queueDir, opsqueue.StateFileName()))
	if err != nil {
		t.Fatal(err)
	}
	requirePolicy(t, persisted, 1, true)
	if persisted.CursorLine != 1 {
		t.Fatalf("retried policy persisted with cursor %d", persisted.CursorLine)
	}
}

// Cordon is a drain: the running attempt and an in-flight transfer continue,
// but no pending attempt begins preparation and a ready preparation does not
// start. Uncordon lifts only that gate and the held work runs exactly once.
func TestCordonHoldsPreparationAndStartWithoutPreemptingRunningWork(t *testing.T) {
	r, rec := newPreparationTestRunner(t)
	r.cmdProc = NewCommandProcessor(r.commandsFile, r.queueDir, r.logDir)
	const runningID, stagingID, laterStagedID, readyID = int64(9601), int64(9602), int64(9603), int64(9604)
	stagingEntered, releaseStaging := make(chan struct{}), make(chan struct{})
	releaseStagingOnce := releaser(t, releaseStaging)
	var laterStagingCalls atomic.Int32
	r.EnsureSourceFromR2 = func(ctx context.Context, jobID int64, _ string, dir string) error {
		switch jobID {
		case stagingID:
			close(stagingEntered)
			select {
			case <-releaseStaging:
			case <-ctx.Done():
				return ctx.Err()
			}
		case laterStagedID:
			laterStagingCalls.Add(1)
		default:
			return fmt.Errorf("unexpected staging for job %d", jobID)
		}
		return os.MkdirAll(dir, 0o755)
	}
	releaseRunning := filepath.Join(t.TempDir(), "release-running")
	running := &opsqueue.CommandJob{ID: runningID, RunID: 1, Dir: t.TempDir(), CPU: cpuPercent(10),
		Cmd: fmt.Sprintf("while [ ! -f %q ]; do sleep 0.01; done", releaseRunning)}
	staging := &opsqueue.CommandJob{ID: stagingID, RunID: 1, Dir: t.TempDir(), Cmd: "true", CPU: cpuPercent(10), SourceR2Key: "sources/staging.tar.gz"}
	appendCmd(t, r.commandsFile, opsqueue.QueueCommand{Op: opsqueue.OpAdd, Job: running})
	appendCmd(t, r.commandsFile, opsqueue.QueueCommand{Op: opsqueue.OpAdd, Job: staging})
	if err := r.tick(); err != nil {
		t.Fatal(err)
	}
	awaitSignal(t, "staging before cordon", stagingEntered)
	if _, ok := r.state.GetRunning(strconv.FormatInt(runningID, 10)); !ok {
		t.Fatal("running attempt did not start before cordon")
	}

	laterStaged := &opsqueue.CommandJob{ID: laterStagedID, RunID: 1, Dir: t.TempDir(), Cmd: "true", CPU: cpuPercent(10), SourceR2Key: "sources/later.tar.gz"}
	ready := &opsqueue.CommandJob{ID: readyID, RunID: 1, Dir: t.TempDir(), Cmd: "true", CPU: cpuPercent(10)}
	appendCmd(t, r.commandsFile, opsqueue.NewHostAdmissionCommand(1, true))
	appendCmd(t, r.commandsFile, opsqueue.QueueCommand{Op: opsqueue.OpAdd, Job: laterStaged})
	appendCmd(t, r.commandsFile, opsqueue.QueueCommand{Op: opsqueue.OpAdd, Job: ready})
	if err := r.tick(); err != nil {
		t.Fatal(err)
	}

	// The in-flight transfer finishes into a ready preparation that is held.
	releaseStagingOnce()
	tickAndJoin(t, r, 3)
	if prep, ok := r.state.PreparingRecord(stagingID); !ok || prep.Phase != PreparationPhaseReady {
		t.Fatalf("staged attempt record = %+v (present=%v), want held ready preparation", prep, ok)
	}
	for _, id := range []int64{stagingID, laterStagedID, readyID} {
		if n := rec.jobStarts(id); n != 0 {
			t.Fatalf("job %d started %d times while cordoned", id, n)
		}
		if reason := r.state.PendingReason(id); reason != hostAdmissionCordonedReason {
			t.Fatalf("job %d pending reason = %q, want the host admission gate", id, reason)
		}
	}
	assertJobNotStarted(t, r.logDir, laterStagedID)
	assertJobNotStarted(t, r.logDir, readyID)
	if laterStagingCalls.Load() != 0 {
		t.Fatal("a pending attempt began preparation while cordoned")
	}
	if _, ok := r.state.GetRunning(strconv.FormatInt(runningID, 10)); !ok || rec.finished(runningID, 1) {
		t.Fatal("cordon preempted the running attempt")
	}
	persisted, err := LoadState(r.stateFile)
	if err != nil {
		t.Fatal(err)
	}
	requirePolicy(t, persisted, 1, true)

	// The running attempt completes normally; freed capacity is not a
	// reason to admit while the cordon holds.
	if err := os.WriteFile(releaseRunning, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	rec.awaitFinish(t, r.logDir, runningID, 1)
	tickAndJoin(t, r, 2)
	for _, id := range []int64{stagingID, laterStagedID, readyID} {
		if n := rec.jobStarts(id); n != 0 {
			t.Fatalf("job %d started after capacity freed while cordoned", id)
		}
	}

	appendCmd(t, r.commandsFile, opsqueue.NewHostAdmissionCommand(2, false))
	tickAndJoin(t, r, 8)
	for _, id := range []int64{stagingID, laterStagedID, readyID} {
		rec.awaitFinish(t, r.logDir, id, 1)
		if n := rec.startCount(id, 1); n != 1 {
			t.Fatalf("job %d started %d times after uncordon, want exactly once", id, n)
		}
	}
	if laterStagingCalls.Load() != 1 {
		t.Fatalf("held attempt staged %d times after uncordon, want once", laterStagingCalls.Load())
	}
	if slices.ContainsFunc(r.state.PendingSnapshot(), func(id int64) bool {
		return r.state.PendingReason(id) == hostAdmissionCordonedReason
	}) {
		t.Fatal("cordon hold reason outlived the uncordon")
	}
}
