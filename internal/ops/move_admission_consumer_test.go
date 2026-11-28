package ops_test

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/osteele/weft/internal/ops"
	"github.com/osteele/weft/internal/opsqueue"
	"github.com/osteele/weft/internal/runner"
)

// The target adapters drive the real queue-runner command processor over
// the SSH command log (the only replaced boundary is the SSH runner): a held
// add is unknown until the receiver applies it, release publication is not
// application, the applied release is observed exactly, and an unreachable
// receiver is unobserved with no fallback.
func TestMoveTargetAdaptersDriveRealReceiverOverSSH(t *testing.T) {
	const host = "inventory-move-target"
	const jobID, runID, intent = int64(901), int64(9901), int64(61)
	const timeout = time.Second
	receiver := newSSHInventoryReceiver(t, host, opsqueue.QueueProtocolVersion)

	if err := ops.RequireMoveTargetHoldProtocol(host, timeout); err != nil {
		t.Fatalf("protocol-7 receiver refused: %v", err)
	}
	add := opsqueue.NewHeldMoveTargetAddCommand(opsqueue.QueueEntry{JobID: jobID, RunID: runID, WorkingDir: receiver.queueDir, Command: "true"}, intent)
	if err := opsqueue.AppendCommand(host, add, opsqueue.AppendCommandOptions{Timeout: timeout}); err != nil {
		t.Fatal(err)
	}
	observation, err := ops.ObserveMoveTargetAdmission(host, jobID, runID, intent, timeout)
	if err != nil || observation.State != ops.MoveTargetAdmissionUnknown || observation.HeldQueueAccepted() {
		t.Fatalf("published-but-unapplied held add observed as %+v, %v", observation, err)
	}
	if err := ops.ReleaseMoveTarget(host, jobID, runID, intent, timeout); !errors.Is(err, ops.ErrMoveTargetHoldUnobserved) {
		t.Fatalf("release before the hold was applied: %v", err)
	}
	if receiver.appendedCount() != 1 {
		t.Fatalf("appends = %d, want only the held add", receiver.appendedCount())
	}

	applied := receiver.applyQueuedCommands()
	if !applied.IsPending(jobID) {
		t.Fatal("receiver did not queue the held target")
	}
	observation, err = ops.ObserveMoveTargetAdmission(host, jobID, runID, intent, timeout)
	if err != nil || !observation.HeldQueueAccepted() {
		t.Fatalf("applied held add observed as %+v, %v", observation, err)
	}

	if err := ops.ReleaseMoveTarget(host, jobID, runID, intent, timeout); err != nil {
		t.Fatal(err)
	}
	if last := receiver.lastAppended(); last.Op != opsqueue.OpReleaseMoveAttempt || last.JobID != jobID || last.RunID != runID || last.MoveIntentID != intent {
		t.Fatalf("published release = %+v", last)
	}
	if observation, _ := ops.ObserveMoveTargetAdmission(host, jobID, runID, intent, timeout); observation.Released() {
		t.Fatal("release publication was observed as applied")
	}

	released := receiver.applyQueuedCommands()
	observation, err = ops.ObserveMoveTargetAdmission(host, jobID, runID, intent, timeout)
	if err != nil || !observation.Released() || !observation.Queued {
		t.Fatalf("applied release observed as %+v, %v", observation, err)
	}
	if released.AdmissionGeneration != 0 || released.AdmissionCordoned || released.IsRegularStopRequested() {
		t.Fatal("release changed host admission or operator stop")
	}
	appends := receiver.appendedCount()
	if err := ops.ReleaseMoveTarget(host, jobID, runID, intent, timeout); err != nil || receiver.appendedCount() != appends {
		t.Fatalf("idempotent release republished: %v", err)
	}

	receiver.mu.Lock()
	receiver.unreachable = true
	receiver.mu.Unlock()
	if _, err := ops.ObserveMoveTargetAdmission(host, jobID, runID, intent, timeout); !errors.Is(err, ops.ErrMoveReceiverUnobserved) {
		t.Fatalf("unreachable receiver: %v", err)
	}
	if err := ops.RequireMoveTargetHoldProtocol(host, timeout); !errors.Is(err, ops.ErrMoveReceiverUnobserved) {
		t.Fatalf("unreachable receiver protocol check: %v", err)
	}
}

// A receiver older than protocol 7 is refused before anything is published.
func TestMoveHandoffAdaptersRefuseLegacyReceiverOverSSH(t *testing.T) {
	const host = "inventory-move-legacy"
	const timeout = time.Second
	receiver := newSSHInventoryReceiver(t, host, opsqueue.QueueProtocolVersionMoveHandoff-1)
	if err := ops.RequireMoveTargetHoldProtocol(host, timeout); !errors.Is(err, ops.ErrMoveHandoffUnsupported) {
		t.Fatalf("legacy receiver protocol check: %v", err)
	}
	if err := ops.ReleaseMoveTarget(host, 42, 1, 1, timeout); !errors.Is(err, ops.ErrMoveHandoffUnsupported) {
		t.Fatalf("legacy release: %v", err)
	}
	if err := ops.RetireQueuedMoveSource(host, 42, 1, 1, 1, timeout); !errors.Is(err, ops.ErrMoveHandoffUnsupported) {
		t.Fatalf("legacy retirement: %v", err)
	}
	if _, err := ops.ObserveMoveSourceRetirement(host, 42, 1, 1, 1, timeout); !errors.Is(err, ops.ErrMoveHandoffUnsupported) {
		t.Fatalf("legacy retirement observation: %v", err)
	}
	if receiver.appendedCount() != 0 {
		t.Fatal("a command was published to a legacy receiver")
	}
}

// The source adapters drive the real receiver over SSH. The receiver, not
// the controller's earlier observation, decides: an uncordon applied after
// arming yields admission_changed and preserves the source; a source the
// scheduler admitted before the retirement was applied yields source_started
// and keeps running; only the exact queued source is retired, with its
// descriptor removed and an exact tombstone.
func TestQueuedSourceRetirementOverSSHLetsTheReceiverDecideRaces(t *testing.T) {
	const host = "inventory-move-source"
	const timeout = time.Second
	receiver := newSSHInventoryReceiver(t, host, opsqueue.QueueProtocolVersion)
	local := func(commands ...opsqueue.QueueCommand) {
		t.Helper()
		for _, command := range commands {
			if err := opsqueue.AppendCommandLocal(receiver.commandsPath(), command); err != nil {
				t.Fatal(err)
			}
		}
	}
	add := func(jobID, runID int64) opsqueue.QueueCommand {
		return opsqueue.QueueCommand{Op: opsqueue.OpAdd, Job: &opsqueue.CommandJob{ID: jobID, RunID: runID, Cmd: "true"}}
	}
	const raced, started, retired = int64(701), int64(702), int64(703)
	const racedRun, startedRun, retiredRun = int64(8001), int64(8002), int64(8003)
	local(add(raced, racedRun), add(started, startedRun), add(retired, retiredRun), opsqueue.NewHostAdmissionCommand(1, true))
	receiver.applyQueuedCommands()

	// Armed by fresh state at generation 1; the uncordon is already in the
	// receiver's log ahead of the retirement.
	local(opsqueue.NewHostAdmissionCommand(2, false))
	if err := ops.RetireQueuedMoveSource(host, raced, racedRun, 71, 1, timeout); err != nil {
		t.Fatal(err)
	}
	if observation, err := ops.ObserveMoveSourceRetirement(host, raced, racedRun, 71, 1, timeout); err != nil ||
		observation.Outcome != ops.MoveSourceRetirementUnknown {
		t.Fatalf("published-but-unapplied retirement observed as %+v, %v", observation, err)
	}
	state := receiver.applyQueuedCommands()
	observation, err := ops.ObserveMoveSourceRetirement(host, raced, racedRun, 71, 1, timeout)
	if err != nil || observation.Outcome != ops.MoveSourceRetirementAdmissionChanged || observation.Retired() {
		t.Fatalf("raced uncordon retirement observed as %+v, %v", observation, err)
	}
	if !state.IsPending(raced) || state.AttemptCanceled(raced, racedRun) {
		t.Fatal("admission_changed retirement withdrew the source")
	}

	// Armed at generation 3; the scheduler admits the source (its own
	// transition) before the receiver applies the retirement.
	local(opsqueue.NewHostAdmissionCommand(3, true))
	receiver.applyQueuedCommands()
	if err := ops.RetireQueuedMoveSource(host, started, startedRun, 72, 3, timeout); err != nil {
		t.Fatal(err)
	}
	admitted, err := runner.LoadState(receiver.statePath())
	if err != nil {
		t.Fatal(err)
	}
	if !admitted.AdmitRunningAttempt(started, 0, runner.RunningJobState{RunID: startedRun, StartedAt: time.Now().Unix()}) {
		t.Fatal("scheduler admission of the queued source refused")
	}
	if err := admitted.Save(receiver.statePath()); err != nil {
		t.Fatal(err)
	}
	state = receiver.applyQueuedCommands()
	observation, err = ops.ObserveMoveSourceRetirement(host, started, startedRun, 72, 3, timeout)
	if err != nil || !observation.SourceWon() || !observation.SourceRunning || observation.Retired() {
		t.Fatalf("started source retirement observed as %+v, %v", observation, err)
	}
	if running, ok := state.GetRunning(strconv.FormatInt(started, 10)); !ok || running.RunID != startedRun || state.AttemptCanceled(started, startedRun) {
		t.Fatal("retirement disturbed the started source")
	}
	if err := ops.RetireQueuedMoveSource(host, started, startedRun, 72, 3, timeout); err != nil {
		t.Fatalf("final source_started receipt: %v", err)
	}

	// The exact queued source retires.
	appends := receiver.appendedCount()
	if err := ops.RetireQueuedMoveSource(host, retired, retiredRun, 73, 3, timeout); err != nil {
		t.Fatal(err)
	}
	if receiver.appendedCount() != appends+1 {
		t.Fatal("armed retirement was not published")
	}
	state = receiver.applyQueuedCommands()
	observation, err = ops.ObserveMoveSourceRetirement(host, retired, retiredRun, 73, 3, timeout)
	if err != nil || !observation.Retired() {
		t.Fatalf("exact queued source retirement observed as %+v, %v", observation, err)
	}
	if state.IsPending(retired) || !state.AttemptCanceled(retired, retiredRun) {
		t.Fatal("retired source still queued or unfenced")
	}
	if _, err := os.Stat(filepath.Join(receiver.queueDir, fmt.Sprintf("job-%d.json", retired))); !os.IsNotExist(err) {
		t.Fatalf("retired source descriptor remains: %v", err)
	}
	if !state.IsPending(raced) {
		t.Fatal("retirement touched another queued source")
	}
	appends = receiver.appendedCount()
	if err := ops.RetireQueuedMoveSource(host, retired, retiredRun, 73, 3, timeout); err != nil || receiver.appendedCount() != appends {
		t.Fatalf("final retired receipt republished: %v", err)
	}
	if observation, err := ops.ObserveMoveSourceRetirement(host, retired, retiredRun, 74, 3, timeout); err != nil || observation.Retired() {
		t.Fatalf("another intent observed the retirement: %+v, %v", observation, err)
	}
}
