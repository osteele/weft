package runner

import (
	"context"
	"os"
	"testing"

	"github.com/osteele/weft/internal/opsqueue"
)

// A held move destination that needs input preparation waits at the start
// screen exactly like an unmet dependency; the preparation pass must show the
// move-hold reason for it, not the dependency gate. An ordinary attempt that
// needs preparation and waits on a dependency keeps the dependency reason.
func TestPreparationPassShowsTheMoveHoldReasonForAHeldDestination(t *testing.T) {
	r, rec := newPreparationTestRunner(t)
	r.cmdProc = NewCommandProcessor(r.commandsFile, r.queueDir, r.logDir)
	r.EnsureSourceFromR2 = func(_ context.Context, jobID int64, _ string, dir string) error {
		t.Errorf("job %d staged inputs while gated", jobID)
		return os.MkdirAll(dir, 0o755)
	}
	const heldID, waitingID = int64(9731), int64(9732)
	const heldRun, waitingRun, intent = int64(51), int64(52), int64(91)
	appendCmd(t, r.commandsFile, heldMoveAdd(heldID, heldRun, intent, t.TempDir(), "sources/held.tar.gz"))
	appendCmd(t, r.commandsFile, opsqueue.QueueCommand{Op: opsqueue.OpAdd, Job: &opsqueue.CommandJob{
		ID: waitingID, RunID: waitingRun, Dir: t.TempDir(), Cmd: "true", CPU: cpuPercent(10),
		SourceR2Key: "sources/waiting.tar.gz", Deps: "999999",
	}})
	tickAndJoin(t, r, 3)

	for _, jobID := range []int64{heldID, waitingID} {
		job, err := ReadJobFile(r.queueDir, jobID)
		if err != nil {
			t.Fatal(err)
		}
		// Both attempts take the preparation path, so admitPreparations is
		// the pass that sets their visible reason.
		if !r.needsPreparation(job) {
			t.Fatalf("job %d does not take the preparation path", jobID)
		}
		if !r.state.IsPending(jobID) || rec.jobStarts(jobID) != 0 {
			t.Fatalf("job %d left the queue or started while gated", jobID)
		}
		if _, preparing := r.state.PreparingRecord(jobID); preparing {
			t.Fatalf("job %d began preparation while gated", jobID)
		}
	}
	if reason := r.state.PendingReason(heldID); reason != moveHoldReason(intent) || holdGate(reason) != moveHoldGate {
		t.Fatalf("held destination reason = %q, want %q", reason, moveHoldReason(intent))
	}
	if reason := r.state.PendingReason(waitingID); reason != dependencyGateReason {
		t.Fatalf("dependency-gated attempt reason = %q, want %q", reason, dependencyGateReason)
	}
}
