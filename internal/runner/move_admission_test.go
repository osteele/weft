package runner

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osteele/weft/internal/opsqueue"
)

// heldMoveAdd is the protocol-7 add a controller publishes for an automatic
// move destination.
func heldMoveAdd(jobID, runID, moveIntentID int64, dir, r2Key string) opsqueue.QueueCommand {
	return opsqueue.NewHeldMoveTargetAddCommand(opsqueue.QueueEntry{
		JobID: jobID, RunID: runID, WorkingDir: dir, Command: "true",
		CPUAllotment: cpuPercent(10), SourceR2Key: r2Key,
	}, moveIntentID)
}

func plainAdd(jobID, runID int64, dir string) opsqueue.QueueCommand {
	return opsqueue.QueueCommand{Op: opsqueue.OpAdd, Job: &opsqueue.CommandJob{
		ID: jobID, RunID: runID, Dir: dir, Cmd: "true", CPU: cpuPercent(10),
	}}
}

// commandFixture drives the real command processor over a real command log,
// queue directory and log directory.
type commandFixture struct {
	t         *testing.T
	queueDir  string
	logDir    string
	log       string
	statePath string
	cp        *CommandProcessor
	state     *State
}

func newCommandFixture(t *testing.T) *commandFixture {
	t.Helper()
	base := t.TempDir()
	f := &commandFixture{t: t, queueDir: filepath.Join(base, "queue"), logDir: filepath.Join(base, "logs")}
	for _, dir := range []string{f.queueDir, f.logDir} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	f.log = filepath.Join(f.queueDir, opsqueue.CommandsFileName())
	f.statePath = filepath.Join(f.queueDir, opsqueue.StateFileName())
	f.cp = NewCommandProcessor(f.log, f.queueDir, f.logDir)
	f.state = NewState()
	return f
}

func (f *commandFixture) process(commands ...opsqueue.QueueCommand) error {
	f.t.Helper()
	for _, command := range commands {
		appendCmd(f.t, f.log, command)
	}
	_, err := f.cp.ProcessCommands(f.state)
	return err
}

func (f *commandFixture) mustProcess(commands ...opsqueue.QueueCommand) {
	f.t.Helper()
	if err := f.process(commands...); err != nil {
		f.t.Fatal(err)
	}
}

func (f *commandFixture) persisted() *State {
	f.t.Helper()
	loaded, err := LoadState(f.statePath)
	if err != nil {
		f.t.Fatal(err)
	}
	return loaded
}

// blockStateCommit makes the next state commit fail (the state file path is
// replaced by a non-empty directory) and returns a function restoring the
// last durable state file byte for byte, as a restarted runner would find it.
func (f *commandFixture) blockStateCommit() (restore func()) {
	f.t.Helper()
	durable, err := os.ReadFile(f.statePath)
	if err != nil {
		f.t.Fatal(err)
	}
	if err := os.Remove(f.statePath); err != nil {
		f.t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(f.statePath, "blocker"), 0o755); err != nil {
		f.t.Fatal(err)
	}
	return func() {
		f.t.Helper()
		if err := os.RemoveAll(f.statePath); err != nil {
			f.t.Fatal(err)
		}
		if err := os.WriteFile(f.statePath, durable, 0o644); err != nil {
			f.t.Fatal(err)
		}
	}
}

func (f *commandFixture) descriptorExists(jobID int64) bool {
	_, err := os.Stat(filepath.Join(f.queueDir, fmt.Sprintf("job-%d.json", jobID)))
	return err == nil
}

func requireReceipt(t *testing.T, state *State, jobID, runID, intent, generation int64, want opsqueue.MoveSourceRetirementOutcome) {
	t.Helper()
	receipt, ok := state.MoveSourceRetirement(jobID, runID, intent, generation)
	if !ok || receipt.Outcome != want {
		t.Fatalf("retirement receipt for job %d run %d intent %d generation %d = %+v (present=%t), want %s",
			jobID, runID, intent, generation, receipt, ok, want)
	}
}

// A held add is durably queue-accepted with its hold and cursor; a failed
// job-file write accepts nothing and the native retry accepts it. A release
// whose commit fails leaves the hold in force in memory and on disk; the
// retried release commits with its cursor, and replays change nothing.
func TestHeldMoveAddAndReleaseCommitWithTheirCursor(t *testing.T) {
	f := newCommandFixture(t)
	const jobID, runID, intent = int64(9721), int64(51), int64(91)
	held := heldMoveAdd(jobID, runID, intent, f.queueDir, "")

	descriptor := filepath.Join(f.queueDir, fmt.Sprintf("job-%d.json", jobID))
	if err := os.MkdirAll(filepath.Join(descriptor, "blocker"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := f.process(held); err == nil {
		t.Fatal("held add with an unwritable descriptor was accepted")
	}
	if f.state.IsPending(jobID) || len(f.state.MoveAdmissions) != 0 || f.state.CursorLineValue() != 0 {
		t.Fatalf("failed descriptor write changed state: pending=%v holds=%+v cursor=%d",
			f.state.Pending, f.state.MoveAdmissions, f.state.CursorLineValue())
	}
	if err := os.RemoveAll(descriptor); err != nil {
		t.Fatal(err)
	}
	if _, err := f.cp.ProcessCommands(f.state); err != nil {
		t.Fatalf("native retry: %v", err)
	}
	accepted := f.persisted()
	if !accepted.IsPending(jobID) || accepted.PendingRuns[strconv.FormatInt(jobID, 10)] != runID || accepted.CursorLine != 1 {
		t.Fatalf("held add not durably queued with its cursor: pending=%v runs=%v cursor=%d", accepted.Pending, accepted.PendingRuns, accepted.CursorLine)
	}
	if rec, ok := accepted.MoveAdmission(jobID, runID, intent); !ok || rec.State != opsqueue.MoveAdmissionHeld {
		t.Fatalf("durable hold = %+v (present=%t)", rec, ok)
	}
	if job, err := ReadJobFile(f.queueDir, jobID); err != nil || job.HeldForMoveIntentID != intent || job.RunID != runID {
		t.Fatalf("descriptor = %+v, %v; want held for intent %d", job, err, intent)
	}

	restore := f.blockStateCommit()
	if err := f.process(opsqueue.NewReleaseMoveAttemptCommand(jobID, runID, intent)); !errors.Is(err, errCancelFencePersistence) {
		t.Fatalf("failed release commit error = %v", err)
	}
	if rec, ok := f.state.MoveAdmission(jobID, runID, intent); !ok || rec.State != opsqueue.MoveAdmissionHeld {
		t.Fatalf("release visible in memory without its cursor: %+v", rec)
	}
	if _, stillHeld := f.state.MoveHold(jobID, runID, intent); !stillHeld || f.state.CursorLineValue() != 1 {
		t.Fatalf("failed release lifted the hold or advanced the cursor (%d)", f.state.CursorLineValue())
	}
	restore()
	if rec, _ := f.persisted().MoveAdmission(jobID, runID, intent); rec.State != opsqueue.MoveAdmissionHeld {
		t.Fatalf("durable state after a failed release = %+v", rec)
	}
	if _, err := f.cp.ProcessCommands(f.state); err != nil {
		t.Fatalf("retried release: %v", err)
	}
	released := f.persisted()
	if rec, ok := released.MoveAdmission(jobID, runID, intent); !ok || rec.State != opsqueue.MoveAdmissionReleased || released.CursorLine != 2 {
		t.Fatalf("retried release = %+v (present=%t) cursor %d", rec, ok, released.CursorLine)
	}

	// A replayed release and a replayed held add neither re-hold the
	// confirmed attempt nor create a second record.
	f.mustProcess(opsqueue.NewReleaseMoveAttemptCommand(jobID, runID, intent), held)
	replayed := f.persisted()
	if rec, _ := replayed.MoveAdmission(jobID, runID, intent); rec.State != opsqueue.MoveAdmissionReleased || len(replayed.MoveAdmissions) != 1 {
		t.Fatalf("replay changed the released hold: %+v", replayed.MoveAdmissions)
	}
	if _, stillHeld := replayed.MoveHold(jobID, runID, intent); stillHeld {
		t.Fatal("replayed held add re-held a released attempt")
	}
	if replayed.CursorLine != 4 {
		t.Fatalf("cursor = %d, want 4", replayed.CursorLine)
	}
}

// Malformed, legacy and mismatched move commands are refused without a
// receipt and without holding the shared cursor; later work still flows.
func TestInvalidMoveCommandsAreRefusedWithoutReceiptsOrBlockingTheLog(t *testing.T) {
	f := newCommandFixture(t)
	f.mustProcess(plainAdd(801, 9001, f.queueDir), opsqueue.NewHostAdmissionCommand(1, true))

	legacyRetire := opsqueue.NewRetireQueuedMoveSourceCommand(801, 9001, 11, 1)
	legacyRetire.ProtocolVersion = opsqueue.QueueProtocolVersionCancelAttempt
	noGeneration := opsqueue.NewRetireQueuedMoveSourceCommand(801, 9001, 11, 0)
	noIntent := opsqueue.NewRetireQueuedMoveSourceCommand(801, 9001, 0, 1)
	withPayload := opsqueue.NewRetireQueuedMoveSourceCommand(801, 9001, 11, 1)
	withPayload.Job = &opsqueue.CommandJob{ID: 801, RunID: 9001}
	releaseWithGeneration := opsqueue.NewReleaseMoveAttemptCommand(801, 9001, 11)
	releaseWithGeneration.AdmissionGeneration = 1
	negativeHold := heldMoveAdd(802, 9002, 12, f.queueDir, "")
	negativeHold.Job.HeldForMoveIntentID = -12
	negativeHold.MoveIntentID = 0
	legacyHold := heldMoveAdd(803, 9003, 13, f.queueDir, "")
	legacyHold.ProtocolVersion = opsqueue.QueueProtocolVersionCancelAttempt
	intentWithoutHold := plainAdd(804, 9004, f.queueDir)
	intentWithoutHold.MoveIntentID = 14
	intentWithoutHold.ProtocolVersion = opsqueue.QueueProtocolVersionMoveHandoff
	conflictingIntent := heldMoveAdd(805, 9005, 15, f.queueDir, "")
	conflictingIntent.MoveIntentID = 16

	f.mustProcess(legacyRetire, noGeneration, noIntent, withPayload, releaseWithGeneration,
		negativeHold, legacyHold, intentWithoutHold, conflictingIntent, plainAdd(806, 9006, f.queueDir))
	// Refusals and ordinary adds are committed by the runner's next state
	// save; commit it as the runner would and observe the durable view.
	if err := f.state.Save(f.statePath); err != nil {
		t.Fatal(err)
	}
	loaded := f.persisted()
	if loaded.CursorLine != 12 {
		t.Fatalf("cursor = %d, want 12: an invalid move command held the log", loaded.CursorLine)
	}
	if len(loaded.MoveSourceRetirements) != 0 || len(loaded.MoveAdmissions) != 0 || len(loaded.CanceledAttempts) != 0 {
		t.Fatalf("invalid commands wrote receipts: retirements=%+v holds=%+v fences=%+v",
			loaded.MoveSourceRetirements, loaded.MoveAdmissions, loaded.CanceledAttempts)
	}
	for _, refused := range []int64{802, 803, 804, 805} {
		if loaded.IsPending(refused) || f.descriptorExists(refused) {
			t.Fatalf("job %d was accepted from an invalid move add", refused)
		}
	}
	if !loaded.IsPending(801) || !loaded.IsPending(806) {
		t.Fatalf("valid work did not flow: pending=%v", loaded.Pending)
	}
}

// Only the exact queued source is retired, only while the exact expected
// cordon generation is applied; the native exact-attempt tombstone keeps it
// retired across replayed adds, restart and full log replay.
func TestRetirementFencesOnlyTheExactQueuedSourceUnderTheExpectedCordon(t *testing.T) {
	f := newCommandFixture(t)
	const source, sibling = int64(601), int64(602)
	const sourceRun, siblingRun, intent, generation = int64(7001), int64(7002), int64(11), int64(3)
	f.mustProcess(plainAdd(source, sourceRun, f.queueDir), plainAdd(sibling, siblingRun, f.queueDir),
		opsqueue.NewHostAdmissionCommand(1, false), opsqueue.NewHostAdmissionCommand(generation, true))

	f.mustProcess(opsqueue.NewRetireQueuedMoveSourceCommand(source, sourceRun, intent, generation))
	retired := f.persisted()
	requireReceipt(t, retired, source, sourceRun, intent, generation, opsqueue.MoveSourceRetired)
	if !retired.AttemptCanceled(source, sourceRun) || retired.IsPending(source) || f.descriptorExists(source) {
		t.Fatalf("retired source still has queued custody: pending=%v fences=%+v", retired.Pending, retired.CanceledAttempts)
	}
	if !retired.IsPending(sibling) || retired.PendingRuns[strconv.FormatInt(sibling, 10)] != siblingRun || !f.descriptorExists(sibling) {
		t.Fatal("retirement touched another queued attempt")
	}
	if retired.CursorLine != 5 {
		t.Fatalf("receipt committed at cursor %d, want 5", retired.CursorLine)
	}
	for _, other := range [][2]int64{{intent + 1, generation}, {intent, generation + 1}} {
		if _, ok := retired.MoveSourceRetirement(source, sourceRun, other[0], other[1]); ok {
			t.Fatalf("receipt matched other identity intent %d generation %d", other[0], other[1])
		}
	}

	// A replayed source add and a duplicate retirement change nothing.
	before := retired.MoveSourceRetirements[strconv.FormatInt(sourceRun, 10)]
	f.mustProcess(plainAdd(source, sourceRun, f.queueDir), opsqueue.NewRetireQueuedMoveSourceCommand(source, sourceRun, intent, generation))
	if f.state.IsPending(source) || f.descriptorExists(source) {
		t.Fatal("a replayed add re-queued the retired source")
	}
	if err := f.state.Save(f.statePath); err != nil {
		t.Fatal(err)
	}
	replayed := f.persisted()
	if replayed.IsPending(source) || replayed.MoveSourceRetirements[strconv.FormatInt(sourceRun, 10)] != before {
		t.Fatalf("replay resurrected or rewrote the retired source: pending=%v receipt=%+v", replayed.Pending, replayed.MoveSourceRetirements)
	}

	// Restart and full replay converge on the same retirement.
	restarted := f.persisted()
	if _, err := f.cp.ProcessCommands(restarted); err != nil {
		t.Fatal(err)
	}
	requireReceipt(t, restarted, source, sourceRun, intent, generation, opsqueue.MoveSourceRetired)
	replayDir := t.TempDir()
	fromScratch := NewState()
	if _, err := NewCommandProcessor(f.log, replayDir, replayDir).ProcessCommands(fromScratch); err != nil {
		t.Fatal(err)
	}
	requireReceipt(t, fromScratch, source, sourceRun, intent, generation, opsqueue.MoveSourceRetired)
	if fromScratch.IsPending(source) || !fromScratch.IsPending(sibling) {
		t.Fatalf("full replay pending = %v", fromScratch.Pending)
	}
}

// An uncordon or a newer generation that the receiver applied before the
// retirement makes it admission_changed: nothing is retired. A newer
// retirement for the re-applied cordon may then retire; a delayed older one
// never replaces a newer receipt.
func TestRetirementRefusesWhenTheExpectedCordonIsNoLongerApplied(t *testing.T) {
	f := newCommandFixture(t)
	const source, run, intent = int64(611), int64(7011), int64(21)
	f.mustProcess(plainAdd(source, run, f.queueDir), opsqueue.NewHostAdmissionCommand(1, true))

	// The controller armed at generation 1; an uncordon raced ahead of the
	// retirement in the receiver's log.
	f.mustProcess(opsqueue.NewHostAdmissionCommand(2, false), opsqueue.NewRetireQueuedMoveSourceCommand(source, run, intent, 1))
	changed := f.persisted()
	requireReceipt(t, changed, source, run, intent, 1, opsqueue.MoveSourceAdmissionChanged)
	if !changed.IsPending(source) || changed.AttemptCanceled(source, run) || !f.descriptorExists(source) {
		t.Fatal("admission_changed retirement withdrew the source")
	}

	// A newer cordon generation is not the expected one either.
	f.mustProcess(opsqueue.NewHostAdmissionCommand(3, true), opsqueue.NewRetireQueuedMoveSourceCommand(source, run, intent, 1))
	requireReceipt(t, f.persisted(), source, run, intent, 1, opsqueue.MoveSourceAdmissionChanged)
	if !f.state.IsPending(source) {
		t.Fatal("generation mismatch withdrew the source")
	}

	f.mustProcess(opsqueue.NewRetireQueuedMoveSourceCommand(source, run, intent, 3))
	requireReceipt(t, f.persisted(), source, run, intent, 3, opsqueue.MoveSourceRetired)
	f.mustProcess(opsqueue.NewRetireQueuedMoveSourceCommand(source, run, intent, 1), opsqueue.NewRetireQueuedMoveSourceCommand(source, run, intent-1, 3))
	final := f.persisted()
	requireReceipt(t, final, source, run, intent, 3, opsqueue.MoveSourceRetired)
	if _, ok := final.MoveSourceRetirement(source, run, intent, 1); ok {
		t.Fatal("a delayed older retirement replaced the final receipt")
	}
}

// Start evidence always wins: a running, finished or sidecar-evidenced
// source is reported source_started and is never withdrawn or fenced, even
// while the exact cordon is applied, and the outcome is final.
func TestRetirementPreservesAStartedSource(t *testing.T) {
	f := newCommandFixture(t)
	const running, evidenced, finished = int64(621), int64(622), int64(623)
	const runningRun, evidencedRun, finishedRun, intent = int64(7021), int64(7022), int64(7023), int64(31)
	f.mustProcess(plainAdd(evidenced, evidencedRun, f.queueDir), opsqueue.NewHostAdmissionCommand(1, true))
	f.state.Running[strconv.FormatInt(running, 10)] = RunningJobState{RunID: runningRun, StartedAt: 1_700_000_000}
	f.state.Finished[strconv.FormatInt(finished, 10)] = FinishedJobState{RunID: finishedRun, ExitCode: 0, FinishedAt: time.Now().Unix()}
	// A launch wrote this attempt's sidecar before a lost state commit: the
	// state still lists it as queued, but the worker evidence names the run.
	if err := WriteMetaFile(NewJobPaths(f.logDir, evidenced), evidenced, evidencedRun, f.queueDir, "true", "", 1_700_000_000, "", nil); err != nil {
		t.Fatal(err)
	}

	f.mustProcess(
		opsqueue.NewRetireQueuedMoveSourceCommand(running, runningRun, intent, 1),
		opsqueue.NewRetireQueuedMoveSourceCommand(evidenced, evidencedRun, intent, 1),
		opsqueue.NewRetireQueuedMoveSourceCommand(finished, finishedRun, intent, 1),
	)
	loaded := f.persisted()
	for _, source := range [][2]int64{{running, runningRun}, {evidenced, evidencedRun}, {finished, finishedRun}} {
		requireReceipt(t, loaded, source[0], source[1], intent, 1, opsqueue.MoveSourceStarted)
		if loaded.AttemptCanceled(source[0], source[1]) {
			t.Fatalf("started source %d was fenced", source[0])
		}
	}
	if rs, ok := loaded.Running[strconv.FormatInt(running, 10)]; !ok || rs.RunID != runningRun {
		t.Fatal("running source reservation changed")
	}
	if !loaded.IsPending(evidenced) || !f.descriptorExists(evidenced) {
		t.Fatal("a source with start evidence was withdrawn")
	}

	// source_started is final for the physical attempt.
	f.mustProcess(opsqueue.NewHostAdmissionCommand(2, true), opsqueue.NewRetireQueuedMoveSourceCommand(evidenced, evidencedRun, intent+1, 2))
	if _, ok := f.persisted().MoveSourceRetirement(evidenced, evidencedRun, intent+1, 2); ok {
		t.Fatal("a later retirement replaced a final source_started receipt")
	}
}

// Ownership that cannot be verified is unknown_attempt and is never
// destructive: a process-id sidecar of unknown origin (here a real, bounded
// live process), another run, an unreadable descriptor, or a legacy pending
// entry without run binding.
func TestRetirementWithUnverifiedOwnershipIsUnknownAndNonDestructive(t *testing.T) {
	f := newCommandFixture(t)
	const owned, unreadable, legacy = int64(631), int64(632), int64(633)
	const ownedRun, unreadableRun, legacyRun, intent = int64(7031), int64(7032), int64(7033), int64(41)
	f.mustProcess(plainAdd(owned, ownedRun, f.queueDir), plainAdd(unreadable, unreadableRun, f.queueDir),
		opsqueue.NewHostAdmissionCommand(1, true))

	child := exec.Command("sleep", "30")
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	exited := make(chan error, 1)
	go func() { exited <- child.Wait() }()
	t.Cleanup(func() {
		_ = child.Process.Kill()
		<-exited
	})
	if err := os.WriteFile(NewJobPaths(f.logDir, owned).PID, []byte(strconv.Itoa(child.Process.Pid)+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(f.queueDir, fmt.Sprintf("job-%d.json", unreadable)), []byte("{"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := persistJobFile(filepath.Join(f.queueDir, fmt.Sprintf("job-%d.json", legacy)), &opsqueue.CommandJob{ID: legacy, RunID: legacyRun, Cmd: "true"}); err != nil {
		t.Fatal(err)
	}
	f.state.AddPending(legacy)

	f.mustProcess(
		opsqueue.NewRetireQueuedMoveSourceCommand(owned, ownedRun, intent, 1),
		opsqueue.NewRetireQueuedMoveSourceCommand(owned, ownedRun+8, intent, 1),
		opsqueue.NewRetireQueuedMoveSourceCommand(unreadable, unreadableRun, intent, 1),
		opsqueue.NewRetireQueuedMoveSourceCommand(legacy, legacyRun, intent, 1),
	)
	loaded := f.persisted()
	for _, source := range [][2]int64{{owned, ownedRun}, {owned, ownedRun + 8}, {unreadable, unreadableRun}, {legacy, legacyRun}} {
		requireReceipt(t, loaded, source[0], source[1], intent, 1, opsqueue.MoveSourceUnknownAttempt)
		if loaded.AttemptCanceled(source[0], source[1]) {
			t.Fatalf("unverified source %d run %d was fenced", source[0], source[1])
		}
	}
	for _, queued := range []int64{owned, unreadable, legacy} {
		if !loaded.IsPending(queued) {
			t.Fatalf("unverified source %d was withdrawn", queued)
		}
	}
	if loaded.PendingRuns[strconv.FormatInt(owned, 10)] != ownedRun || !f.descriptorExists(owned) {
		t.Fatal("unknown-owner source lost its exact queued custody")
	}
	select {
	case err := <-exited:
		t.Fatalf("the process named by the unknown sidecar exited during retirement: %v", err)
	case <-time.After(200 * time.Millisecond):
	}
}

// A failed retirement commit restores complete queued custody, exposes no
// receipt or fence, leaves the descriptor, and the retried line retires the
// same attempt durably with its cursor.
func TestRetirementRestoresQueuedCustodyWhenItsCommitFails(t *testing.T) {
	f := newCommandFixture(t)
	const source, run, intent = int64(641), int64(7041), int64(51)
	f.mustProcess(plainAdd(source, run, f.queueDir), opsqueue.NewHostAdmissionCommand(1, true))
	f.state.Preparing[strconv.FormatInt(source, 10)] = PreparingJobState{RunID: run, Token: 5, Phase: PreparationPhaseReady}

	restore := f.blockStateCommit()
	if err := f.process(opsqueue.NewRetireQueuedMoveSourceCommand(source, run, intent, 1)); !errors.Is(err, errCancelFencePersistence) {
		t.Fatalf("failed retirement commit error = %v", err)
	}
	if !f.state.IsPending(source) || f.state.PendingRuns[strconv.FormatInt(source, 10)] != run ||
		f.state.AttemptCanceled(source, run) || f.state.CursorLineValue() != 2 {
		t.Fatalf("failed commit exposed the retirement: pending=%v runs=%v cursor=%d", f.state.Pending, f.state.PendingRuns, f.state.CursorLineValue())
	}
	if prep, ok := f.state.PreparingRecord(source); !ok || prep.Token != 5 {
		t.Fatal("failed commit lost the preparation record")
	}
	if _, ok := f.state.MoveSourceRetirement(source, run, intent, 1); ok || !f.descriptorExists(source) {
		t.Fatal("failed commit left a receipt or removed the descriptor")
	}
	restore()
	if _, ok := f.persisted().MoveSourceRetirement(source, run, intent, 1); ok {
		t.Fatal("durable state carries a receipt without its cursor")
	}
	if _, err := f.cp.ProcessCommands(f.state); err != nil {
		t.Fatalf("retried retirement: %v", err)
	}
	retired := f.persisted()
	requireReceipt(t, retired, source, run, intent, 1, opsqueue.MoveSourceRetired)
	if retired.CursorLine != 3 || retired.IsPending(source) || f.descriptorExists(source) {
		t.Fatalf("retried retirement: cursor=%d pending=%v", retired.CursorLine, retired.Pending)
	}
	if _, ok := retired.Preparing[strconv.FormatInt(source, 10)]; ok {
		t.Fatal("retirement left the fenced preparation record")
	}
}

// The real scheduler accepts held destinations without preparation, setup
// or execution. Mismatched, legacy and late commands cannot lift or bypass
// the hold, including across restart and full replay. The exact release
// lifts only the move hold: cordon and operator stop remain independent
// gates, and the released attempts then run exactly once.
func TestHeldMoveTargetRunsOnlyAfterExactReleaseAndRemainingGates(t *testing.T) {
	r, rec := newPreparationTestRunner(t)
	r.cmdProc = NewCommandProcessor(r.commandsFile, r.queueDir, r.logDir)
	const stagedID, plainID, legacyID = int64(9701), int64(9702), int64(9703)
	const stagedRun, plainRun, legacyRun = int64(31), int64(32), int64(33)
	const stagedIntent, plainIntent = int64(71), int64(72)
	var stagingCalls atomic.Int32
	r.EnsureSourceFromR2 = func(_ context.Context, jobID int64, _ string, dir string) error {
		if jobID != stagedID {
			return fmt.Errorf("unexpected staging for job %d", jobID)
		}
		stagingCalls.Add(1)
		return os.MkdirAll(dir, 0o755)
	}
	stagedDir, plainDir := t.TempDir(), t.TempDir()
	appendCmd(t, r.commandsFile, heldMoveAdd(stagedID, stagedRun, stagedIntent, stagedDir, "sources/held.tar.gz"))
	appendCmd(t, r.commandsFile, heldMoveAdd(plainID, plainRun, plainIntent, plainDir, ""))
	tickAndJoin(t, r, 3)

	targets := []struct{ job, run, intent int64 }{{stagedID, stagedRun, stagedIntent}, {plainID, plainRun, plainIntent}}
	requireHeld := func(why string) {
		t.Helper()
		for _, target := range targets {
			if n := rec.jobStarts(target.job); n != 0 {
				t.Fatalf("%s: held job %d started %d times", why, target.job, n)
			}
			assertJobNotStarted(t, r.logDir, target.job)
			if !r.state.IsPending(target.job) {
				t.Fatalf("%s: held job %d is not queued", why, target.job)
			}
			if _, preparing := r.state.PreparingRecord(target.job); preparing {
				t.Fatalf("%s: held job %d began preparation", why, target.job)
			}
			if intent, held := r.state.MoveHold(target.job, target.run, 0); !held || intent != target.intent {
				t.Fatalf("%s: job %d hold = intent %d held=%t", why, target.job, intent, held)
			}
		}
		if stagingCalls.Load() != 0 {
			t.Fatalf("%s: a held destination staged inputs", why)
		}
	}
	requireHeld("accepted")
	if reason := r.state.PendingReason(plainID); holdGate(reason) != moveHoldGate {
		t.Fatalf("held destination reason = %q", reason)
	}
	accepted, err := LoadState(r.stateFile)
	if err != nil {
		t.Fatal(err)
	}
	for _, target := range targets {
		if rec, ok := accepted.MoveAdmission(target.job, target.run, target.intent); !ok || rec.State != opsqueue.MoveAdmissionHeld ||
			accepted.PendingRuns[strconv.FormatInt(target.job, 10)] != target.run {
			t.Fatalf("durable acceptance of job %d = %+v (present=%t) runs=%v", target.job, rec, ok, accepted.PendingRuns)
		}
	}

	legacyRelease := opsqueue.NewReleaseMoveAttemptCommand(stagedID, stagedRun, stagedIntent)
	legacyRelease.ProtocolVersion = opsqueue.QueueProtocolVersionCancelAttempt
	payloadRelease := opsqueue.NewReleaseMoveAttemptCommand(stagedID, stagedRun, stagedIntent)
	payloadRelease.Job = &opsqueue.CommandJob{ID: stagedID, RunID: stagedRun}
	legacyHeldAdd := heldMoveAdd(legacyID, legacyRun, 73, t.TempDir(), "")
	legacyHeldAdd.ProtocolVersion = opsqueue.QueueProtocolVersionCancelAttempt
	invalid := []opsqueue.QueueCommand{
		opsqueue.NewReleaseMoveAttemptCommand(stagedID, stagedRun, stagedIntent+100),
		opsqueue.NewReleaseMoveAttemptCommand(stagedID, stagedRun+1, stagedIntent),
		opsqueue.NewReleaseMoveAttemptCommand(plainID, stagedRun, stagedIntent),
		legacyRelease,
		payloadRelease,
		{Op: opsqueue.OpAdd, Job: &opsqueue.CommandJob{ID: stagedID, RunID: stagedRun, Dir: stagedDir, Cmd: "true", CPU: cpuPercent(10), SourceR2Key: "sources/held.tar.gz"}},
		opsqueue.NewUpdateCommand(opsqueue.QueueEntry{JobID: plainID, RunID: plainRun, WorkingDir: plainDir, Command: "true", CPUAllotment: cpuPercent(10)}, 5),
		heldMoveAdd(plainID, plainRun, plainIntent+1, plainDir, ""),
		plainAdd(plainID, plainRun+100, plainDir),
		legacyHeldAdd,
	}
	for _, command := range invalid {
		appendCmd(t, r.commandsFile, command)
	}
	tickAndJoin(t, r, 3)
	requireHeld("after mismatched, legacy and late commands")
	if r.state.CursorLineValue() != 2+len(invalid) {
		t.Fatalf("cursor = %d: an invalid command held the log", r.state.CursorLineValue())
	}
	if r.state.IsPending(legacyID) {
		t.Fatal("a held add without protocol 7 was accepted")
	}
	if descriptor, err := ReadJobFile(r.queueDir, plainID); err != nil || descriptor.RunID != plainRun || descriptor.HeldForMoveIntentID != plainIntent {
		t.Fatalf("held descriptor after update and displacement = %+v, %v", descriptor, err)
	}

	// Restart reloads the hold with its cursor; replaying the whole log from
	// empty state converges on the same holds.
	restarted, err := LoadState(r.stateFile)
	if err != nil {
		t.Fatal(err)
	}
	r.state = restarted
	tickAndJoin(t, r, 2)
	requireHeld("after restart")
	replayDir := t.TempDir()
	replayed := NewState()
	if _, err := NewCommandProcessor(r.commandsFile, replayDir, replayDir).ProcessCommands(replayed); err != nil {
		t.Fatal(err)
	}
	for _, target := range targets {
		if _, held := replayed.MoveHold(target.job, target.run, 0); !held {
			t.Fatalf("full replay lifted the hold of job %d", target.job)
		}
	}

	// Exact releases while cordoned: the move hold lifts, the cordon holds.
	appendCmd(t, r.commandsFile, opsqueue.NewHostAdmissionCommand(1, true))
	for _, target := range targets {
		appendCmd(t, r.commandsFile, opsqueue.NewReleaseMoveAttemptCommand(target.job, target.run, target.intent))
	}
	tickAndJoin(t, r, 3)
	for _, target := range targets {
		if rec, ok := r.state.MoveAdmission(target.job, target.run, target.intent); !ok || rec.State != opsqueue.MoveAdmissionReleased {
			t.Fatalf("exact release of job %d = %+v (present=%t)", target.job, rec, ok)
		}
		if n := rec.jobStarts(target.job); n != 0 {
			t.Fatalf("released job %d started through the cordon", target.job)
		}
		if reason := r.state.PendingReason(target.job); reason != hostAdmissionCordonedReason {
			t.Fatalf("released job %d reason = %q, want the cordon gate", target.job, reason)
		}
	}
	if stagingCalls.Load() != 0 {
		t.Fatal("a released destination staged through the cordon")
	}

	// Uncordon under an operator stop: the stop still gates.
	appendCmd(t, r.commandsFile, opsqueue.NewStopCommand())
	appendCmd(t, r.commandsFile, opsqueue.NewHostAdmissionCommand(2, false))
	tickAndJoin(t, r, 3)
	for _, target := range targets {
		if n := rec.jobStarts(target.job); n != 0 {
			t.Fatalf("released job %d started through the operator stop", target.job)
		}
	}

	r.state.SetStopRequested(false)
	tickAndJoin(t, r, 8)
	for _, target := range targets {
		rec.awaitFinish(t, r.logDir, target.job, target.run)
	}
	// Replayed release and held add after completion start nothing new.
	appendCmd(t, r.commandsFile, opsqueue.NewReleaseMoveAttemptCommand(plainID, plainRun, plainIntent))
	appendCmd(t, r.commandsFile, heldMoveAdd(plainID, plainRun, plainIntent, plainDir, ""))
	tickAndJoin(t, r, 3)
	for _, target := range targets {
		if n := rec.startCount(target.job, target.run); n != 1 {
			t.Fatalf("job %d run %d started %d times, want exactly once", target.job, target.run, n)
		}
	}
	if stagingCalls.Load() != 1 {
		t.Fatalf("staged destination prepared %d times, want once", stagingCalls.Load())
	}
}

// A descriptor whose held add lost its state commit keeps the attempt held:
// a release without the exact durable record cannot lift it. The replayed
// add re-establishes the record and the exact release then runs it once.
func TestHeldDescriptorWithoutItsStateRecordStaysHeld(t *testing.T) {
	r, rec := newPreparationTestRunner(t)
	r.cmdProc = NewCommandProcessor(r.commandsFile, r.queueDir, r.logDir)
	const jobID, runID, intent = int64(9711), int64(41), int64(81)
	dir := t.TempDir()
	if err := persistJobFile(filepath.Join(r.queueDir, fmt.Sprintf("job-%d.json", jobID)), &opsqueue.CommandJob{
		ID: jobID, RunID: runID, Dir: dir, Cmd: "true", CPU: cpuPercent(10), HeldForMoveIntentID: intent,
	}); err != nil {
		t.Fatal(err)
	}
	r.state.AddPending(jobID)
	r.state.PendingRuns = map[string]int64{strconv.FormatInt(jobID, 10): runID}

	appendCmd(t, r.commandsFile, opsqueue.NewReleaseMoveAttemptCommand(jobID, runID, intent))
	tickAndJoin(t, r, 3)
	if n := rec.jobStarts(jobID); n != 0 {
		t.Fatalf("held descriptor started %d times", n)
	}
	assertJobNotStarted(t, r.logDir, jobID)
	if _, ok := r.state.MoveAdmission(jobID, runID, intent); ok {
		t.Fatal("a release created a receipt without a durable hold record")
	}
	if reason := r.state.PendingReason(jobID); holdGate(reason) != moveHoldGate {
		t.Fatalf("held descriptor reason = %q", reason)
	}

	appendCmd(t, r.commandsFile, heldMoveAdd(jobID, runID, intent, dir, ""))
	appendCmd(t, r.commandsFile, opsqueue.NewReleaseMoveAttemptCommand(jobID, runID, intent))
	tickAndJoin(t, r, 4)
	rec.awaitFinish(t, r.logDir, jobID, runID)
	if n := rec.startCount(jobID, runID); n != 1 {
		t.Fatalf("released job started %d times, want once", n)
	}
}

// Through the real scheduler: a source that started before the retirement
// is delivered is reported source_started and runs to a clean exit (never
// signaled); an uncordon that the receiver applied before the retirement
// preserves the queued source, which then runs once; only the exact queued
// source is retired and its replayed add never runs.
func TestRetirementNeverPreemptsAndRacingUncordonPreservesTheSource(t *testing.T) {
	r, rec := newPreparationTestRunner(t)
	r.cmdProc = NewCommandProcessor(r.commandsFile, r.queueDir, r.logDir)
	const startedID, racedID, retiredID, siblingID = int64(9801), int64(9802), int64(9803), int64(9804)
	const startedRun, racedRun, retiredRun, siblingRun = int64(61), int64(62), int64(63), int64(64)

	releaseFile := filepath.Join(t.TempDir(), "release-started-source")
	t.Cleanup(func() { _ = os.WriteFile(releaseFile, nil, 0o644) })
	appendCmd(t, r.commandsFile, opsqueue.QueueCommand{Op: opsqueue.OpAdd, Job: &opsqueue.CommandJob{
		ID: startedID, RunID: startedRun, Dir: t.TempDir(), CPU: cpuPercent(10),
		Cmd: fmt.Sprintf("while [ ! -f %q ]; do sleep 0.01; done", releaseFile),
	}})
	tickAndJoin(t, r, 2)
	waitUntil(t, "started source to run", func() bool { return rec.startCount(startedID, startedRun) == 1 })

	appendCmd(t, r.commandsFile, opsqueue.NewHostAdmissionCommand(1, true))
	appendCmd(t, r.commandsFile, opsqueue.NewRetireQueuedMoveSourceCommand(startedID, startedRun, 21, 1))
	tickAndJoin(t, r, 2)
	requireReceipt(t, r.state, startedID, startedRun, 21, 1, opsqueue.MoveSourceStarted)
	if rs, ok := r.state.GetRunning(strconv.FormatInt(startedID, 10)); !ok || rs.RunID != startedRun || r.state.AttemptCanceled(startedID, startedRun) {
		t.Fatal("retirement disturbed the started source")
	}
	if _, err := os.Stat(NewJobPaths(r.logDir, startedID).KillReason); !os.IsNotExist(err) {
		t.Fatalf("started source has a kill reason: %v", err)
	}
	if err := os.WriteFile(releaseFile, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	rec.awaitFinish(t, r.logDir, startedID, startedRun)

	// Queued while cordoned at generation 1; the receiver applies an
	// uncordon before the retirement armed at generation 1.
	appendCmd(t, r.commandsFile, plainAdd(racedID, racedRun, t.TempDir()))
	tickAndJoin(t, r, 2)
	if rec.jobStarts(racedID) != 0 || !r.state.IsPending(racedID) {
		t.Fatal("source did not stay queued under the cordon")
	}
	appendCmd(t, r.commandsFile, opsqueue.NewHostAdmissionCommand(2, false))
	appendCmd(t, r.commandsFile, opsqueue.NewRetireQueuedMoveSourceCommand(racedID, racedRun, 22, 1))
	tickAndJoin(t, r, 4)
	requireReceipt(t, r.state, racedID, racedRun, 22, 1, opsqueue.MoveSourceAdmissionChanged)
	rec.awaitFinish(t, r.logDir, racedID, racedRun)

	// Only the exact queued source retires; the sibling runs once after the
	// uncordon and the replayed retired add never runs.
	appendCmd(t, r.commandsFile, opsqueue.NewHostAdmissionCommand(3, true))
	retiredDir := t.TempDir()
	appendCmd(t, r.commandsFile, plainAdd(retiredID, retiredRun, retiredDir))
	appendCmd(t, r.commandsFile, plainAdd(siblingID, siblingRun, t.TempDir()))
	tickAndJoin(t, r, 2)
	appendCmd(t, r.commandsFile, opsqueue.NewRetireQueuedMoveSourceCommand(retiredID, retiredRun, 23, 3))
	tickAndJoin(t, r, 2)
	requireReceipt(t, r.state, retiredID, retiredRun, 23, 3, opsqueue.MoveSourceRetired)
	appendCmd(t, r.commandsFile, opsqueue.NewHostAdmissionCommand(4, false))
	appendCmd(t, r.commandsFile, plainAdd(retiredID, retiredRun, retiredDir))
	tickAndJoin(t, r, 6)
	rec.awaitFinish(t, r.logDir, siblingID, siblingRun)
	tickAndJoin(t, r, 2)
	if n := rec.jobStarts(retiredID); n != 0 {
		t.Fatalf("retired source started %d times", n)
	}
	assertJobNotStarted(t, r.logDir, retiredID)
	if r.state.IsPending(retiredID) {
		t.Fatal("replayed add resurrected the retired source")
	}
	for _, once := range [][2]int64{{startedID, startedRun}, {racedID, racedRun}, {siblingID, siblingRun}} {
		if n := rec.startCount(once[0], once[1]); n != 1 {
			t.Fatalf("job %d started %d times, want once", once[0], n)
		}
	}
}
