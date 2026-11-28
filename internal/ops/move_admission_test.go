package ops

import (
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/osteele/weft/internal/opsqueue"
)

// moveRequests returns the move-handoff commands published to the host's R2
// inbox (the store also holds the state envelope).
func (h *admissionR2Host) moveRequests() []opsqueue.QueueCommand {
	h.t.Helper()
	var commands []opsqueue.QueueCommand
	for _, command := range h.requests() {
		if command.Op == opsqueue.OpReleaseMoveAttempt || command.Op == opsqueue.OpRetireQueuedMoveSource {
			commands = append(commands, command)
		}
	}
	return commands
}

func moveReceiverState() opsqueue.RunnerState {
	return opsqueue.RunnerState{QueueProtocolVersion: opsqueue.QueueProtocolVersionMoveHandoff}
}

// Over R2 the target adapters require a fresh protocol-7 receiver and an
// exact receipt; publication is never application, nothing is published to
// an unobserved, legacy or unheld receiver, and SSH is never used.
func TestMoveTargetAdaptersRequireFreshExactReceiverOverR2(t *testing.T) {
	const host = "move-target-r2"
	const jobID, runID, intent = int64(501), int64(9001), int64(41)
	remote := newAdmissionR2Host(t, host)
	jobKey, runKey := strconv.FormatInt(jobID, 10), strconv.FormatInt(runID, 10)

	if err := RequireMoveTargetHoldProtocol(host, time.Second); !errors.Is(err, ErrMoveReceiverUnobserved) {
		t.Fatalf("absent receiver state: %v", err)
	}
	remote.publish(opsqueue.RunnerState{QueueProtocolVersion: opsqueue.QueueProtocolVersionCancelAttempt}, time.Now())
	if err := RequireMoveTargetHoldProtocol(host, time.Second); !errors.Is(err, ErrMoveHandoffUnsupported) {
		t.Fatalf("legacy receiver: %v", err)
	}
	remote.publish(moveReceiverState(), time.Now().Add(-10*time.Minute))
	if err := RequireMoveTargetHoldProtocol(host, time.Second); !errors.Is(err, ErrMoveReceiverUnobserved) {
		t.Fatalf("stale receiver: %v", err)
	}
	malformed := moveReceiverState()
	malformed.AdmissionCordoned = true
	remote.publish(malformed, time.Now())
	if err := RequireMoveTargetHoldProtocol(host, time.Second); !errors.Is(err, ErrMoveReceiverMalformed) {
		t.Fatalf("malformed admission state: %v", err)
	}
	remote.publish(moveReceiverState(), time.Now())
	if err := RequireMoveTargetHoldProtocol(host, time.Second); err != nil {
		t.Fatalf("fresh protocol-7 receiver: %v", err)
	}

	// No receipt is unknown, never released, and no release is published.
	observation, err := ObserveMoveTargetAdmission(host, jobID, runID, intent, time.Second)
	if err != nil || observation.State != MoveTargetAdmissionUnknown || observation.HeldQueueAccepted() || observation.Released() {
		t.Fatalf("absent receipt observation = %+v, %v", observation, err)
	}
	if err := ReleaseMoveTarget(host, jobID, runID, intent, time.Second); !errors.Is(err, ErrMoveTargetHoldUnobserved) {
		t.Fatalf("release without a held receipt: %v", err)
	}
	if err := ReleaseMoveTarget(host, jobID, runID, 0, time.Second); err == nil {
		t.Fatal("release without a move intent identity was accepted")
	}

	held := moveReceiverState()
	held.Pending = []int64{jobID}
	held.PendingRuns = map[string]int64{jobKey: runID}
	held.MoveAdmissions = map[string]opsqueue.RunnerMoveAdmission{runKey: {JobID: jobID, RunID: runID, MoveIntentID: intent + 1, State: opsqueue.MoveAdmissionHeld}}
	remote.publish(held, time.Now())
	if observation, err := ObserveMoveTargetAdmission(host, jobID, runID, intent, time.Second); err != nil || observation.State != MoveTargetAdmissionUnknown {
		t.Fatalf("other-intent receipt observation = %+v, %v", observation, err)
	}
	held.MoveAdmissions[runKey] = opsqueue.RunnerMoveAdmission{JobID: jobID, RunID: runID, MoveIntentID: intent, State: "paused"}
	remote.publish(held, time.Now())
	if _, err := ObserveMoveTargetAdmission(host, jobID, runID, intent, time.Second); !errors.Is(err, ErrMoveReceiverMalformed) {
		t.Fatalf("undefined hold state: %v", err)
	}
	if err := ReleaseMoveTarget(host, jobID, runID, intent, time.Second); !errors.Is(err, ErrMoveReceiverMalformed) {
		t.Fatalf("release against a malformed receipt: %v", err)
	}
	if got := remote.moveRequests(); len(got) != 0 {
		t.Fatalf("published %+v to an unheld or malformed receiver", got)
	}

	held.MoveAdmissions[runKey] = opsqueue.RunnerMoveAdmission{JobID: jobID, RunID: runID, MoveIntentID: intent, State: opsqueue.MoveAdmissionHeld}
	remote.publish(held, time.Now())
	observation, err = ObserveMoveTargetAdmission(host, jobID, runID, intent, time.Second)
	if err != nil || !observation.HeldQueueAccepted() || observation.ReceiverUpdatedAt.IsZero() {
		t.Fatalf("exact held queue acceptance = %+v, %v", observation, err)
	}

	// A transport failure publishes nothing; a successful append is
	// publication only and the receipt stays held until applied.
	remote.store.putError = errors.New("injected R2 publish failure")
	if err := ReleaseMoveTarget(host, jobID, runID, intent, time.Second); err == nil {
		t.Fatal("transport failure swallowed")
	}
	remote.store.putError = nil
	if got := remote.moveRequests(); len(got) != 0 {
		t.Fatalf("failed publish left requests %+v", got)
	}
	if err := ReleaseMoveTarget(host, jobID, runID, intent, time.Second); err != nil {
		t.Fatal(err)
	}
	requests := remote.moveRequests()
	if len(requests) != 1 || requests[0].Op != opsqueue.OpReleaseMoveAttempt ||
		requests[0].ProtocolVersion != opsqueue.QueueProtocolVersionMoveHandoff ||
		requests[0].JobID != jobID || requests[0].RunID != runID || requests[0].MoveIntentID != intent ||
		requests[0].Job != nil || requests[0].AdmissionGeneration != 0 {
		t.Fatalf("published release = %+v", requests)
	}
	if observation, _ := ObserveMoveTargetAdmission(host, jobID, runID, intent, time.Second); observation.Released() {
		t.Fatal("append success was observed as an applied release")
	}

	// The applied receipt is observed; a further release publishes nothing.
	held.MoveAdmissions[runKey] = opsqueue.RunnerMoveAdmission{JobID: jobID, RunID: runID, MoveIntentID: intent, State: opsqueue.MoveAdmissionReleased}
	remote.publish(held, time.Now())
	if observation, err := ObserveMoveTargetAdmission(host, jobID, runID, intent, time.Second); err != nil || !observation.Released() {
		t.Fatalf("released receipt observation = %+v, %v", observation, err)
	}
	if err := ReleaseMoveTarget(host, jobID, runID, intent, time.Second); err != nil || len(remote.moveRequests()) != 1 {
		t.Fatalf("idempotent release republished: %v, %d requests", err, len(remote.moveRequests()))
	}

	// A cancel-fenced target is never released, even with a held receipt.
	held.MoveAdmissions[runKey] = opsqueue.RunnerMoveAdmission{JobID: jobID, RunID: runID, MoveIntentID: intent, State: opsqueue.MoveAdmissionHeld}
	held.CanceledAttempts = map[string]opsqueue.RunnerCanceledAttempt{runKey: {JobID: jobID, RunID: runID}}
	held.Pending, held.PendingRuns = nil, nil
	remote.publish(held, time.Now())
	if observation, _ := ObserveMoveTargetAdmission(host, jobID, runID, intent, time.Second); observation.HeldQueueAccepted() || !observation.Canceled {
		t.Fatalf("canceled target observation = %+v", observation)
	}
	if err := ReleaseMoveTarget(host, jobID, runID, intent, time.Second); !errors.Is(err, ErrMoveTargetHoldUnobserved) || len(remote.moveRequests()) != 1 {
		t.Fatalf("release of a canceled target: %v", err)
	}
}

// Over R2 a queued-source retirement is published only when fresh state
// shows the exact expected cordon generation and exact queued custody;
// publication is not retirement, and a retired receipt is accepted only when
// the receiver's own state agrees with it.
func TestQueuedSourceRetirementAdaptersRequireArmingAndConsistentReceiptOverR2(t *testing.T) {
	const host = "move-source-r2"
	const jobID, runID, intent, generation = int64(601), int64(7001), int64(51), int64(3)
	remote := newAdmissionR2Host(t, host)
	jobKey, runKey := strconv.FormatInt(jobID, 10), strconv.FormatInt(runID, 10)
	queued := func(gen int64, cordoned bool) opsqueue.RunnerState {
		state := moveReceiverState()
		state.AdmissionGeneration, state.AdmissionCordoned = gen, cordoned
		state.Pending = []int64{jobID}
		state.PendingRuns = map[string]int64{jobKey: runID}
		return state
	}
	retire := func() error { return RetireQueuedMoveSource(host, jobID, runID, intent, generation, time.Second) }
	observe := func() (MoveSourceRetirementObservation, error) {
		return ObserveMoveSourceRetirement(host, jobID, runID, intent, generation, time.Second)
	}

	notArmed := []struct {
		why   string
		state opsqueue.RunnerState
	}{
		{"uncordoned", queued(generation, false)},
		{"other generation", queued(generation+1, true)},
		{"source running", func() opsqueue.RunnerState {
			s := queued(generation, true)
			s.Pending, s.PendingRuns = nil, nil
			s.Running = map[string]opsqueue.RunnerJobState{jobKey: {RunID: runID, StartedAt: 1_700_000_000}}
			return s
		}()},
		{"other queued run", func() opsqueue.RunnerState {
			s := queued(generation, true)
			s.PendingRuns[jobKey] = runID + 1
			return s
		}()},
		{"already fenced", func() opsqueue.RunnerState {
			s := queued(generation, true)
			s.CanceledAttempts = map[string]opsqueue.RunnerCanceledAttempt{runKey: {JobID: jobID, RunID: runID}}
			return s
		}()},
	}
	for _, tc := range notArmed {
		remote.publish(tc.state, time.Now())
		if err := retire(); !errors.Is(err, ErrMoveSourceRetirementNotArmed) {
			t.Fatalf("%s: retirement error = %v", tc.why, err)
		}
	}
	remote.publish(queued(generation, true), time.Now().Add(-10*time.Minute))
	if err := retire(); !errors.Is(err, ErrMoveReceiverUnobserved) {
		t.Fatalf("stale source state: %v", err)
	}
	if got := remote.moveRequests(); len(got) != 0 {
		t.Fatalf("published retirement to an unarmed source: %+v", got)
	}
	if err := RetireQueuedMoveSource(host, jobID, runID, intent, 0, time.Second); err == nil {
		t.Fatal("retirement without an expected generation was accepted")
	}

	remote.publish(queued(generation, true), time.Now())
	if err := retire(); err != nil {
		t.Fatal(err)
	}
	requests := remote.moveRequests()
	if len(requests) != 1 || requests[0].Op != opsqueue.OpRetireQueuedMoveSource ||
		requests[0].ProtocolVersion != opsqueue.QueueProtocolVersionMoveHandoff ||
		requests[0].JobID != jobID || requests[0].RunID != runID || requests[0].MoveIntentID != intent ||
		requests[0].AdmissionGeneration != generation || requests[0].AdmissionCordoned || requests[0].Job != nil {
		t.Fatalf("published retirement = %+v", requests)
	}
	if observation, err := observe(); err != nil || observation.Outcome != MoveSourceRetirementUnknown || observation.Retired() {
		t.Fatalf("published-but-unapplied retirement observed as %+v, %v", observation, err)
	}

	withReceipt := func(state opsqueue.RunnerState, receipt opsqueue.RunnerMoveSourceRetirement) opsqueue.RunnerState {
		state.MoveSourceRetirements = map[string]opsqueue.RunnerMoveSourceRetirement{runKey: receipt}
		return state
	}
	exact := opsqueue.RunnerMoveSourceRetirement{JobID: jobID, RunID: runID, MoveIntentID: intent, AdmissionGeneration: generation}

	other := exact
	other.AdmissionGeneration = generation + 1
	other.Outcome = opsqueue.MoveSourceRetired
	remote.publish(withReceipt(queued(generation, true), other), time.Now())
	if observation, err := observe(); err != nil || observation.Outcome != MoveSourceRetirementUnknown {
		t.Fatalf("other-generation receipt observed as %+v, %v", observation, err)
	}

	// A retired receipt that its own receiver contradicts is never retired.
	contradicted := exact
	contradicted.Outcome = opsqueue.MoveSourceRetired
	remote.publish(withReceipt(queued(generation, true), contradicted), time.Now())
	if observation, err := observe(); !errors.Is(err, ErrMoveReceiverMalformed) || observation.Retired() {
		t.Fatalf("contradicted retired receipt = %+v, %v", observation, err)
	}

	undefined := exact
	undefined.Outcome = "maybe"
	remote.publish(withReceipt(queued(generation, true), undefined), time.Now())
	if _, err := observe(); !errors.Is(err, ErrMoveReceiverMalformed) {
		t.Fatalf("undefined outcome: %v", err)
	}

	for _, outcome := range []opsqueue.MoveSourceRetirementOutcome{opsqueue.MoveSourceAdmissionChanged, opsqueue.MoveSourceUnknownAttempt} {
		receipt := exact
		receipt.Outcome = outcome
		remote.publish(withReceipt(queued(generation, true), receipt), time.Now())
		observation, err := observe()
		if err != nil || observation.Outcome != MoveSourceRetirementOutcome(outcome) || observation.Retired() || observation.SourceWon() {
			t.Fatalf("%s receipt observed as %+v, %v", outcome, observation, err)
		}
	}

	started := exact
	started.Outcome = opsqueue.MoveSourceStarted
	running := queued(generation, true)
	running.Pending, running.PendingRuns = nil, nil
	running.Running = map[string]opsqueue.RunnerJobState{jobKey: {RunID: runID, StartedAt: 1_700_000_000}}
	remote.publish(withReceipt(running, started), time.Now())
	if observation, err := observe(); err != nil || !observation.SourceWon() || !observation.SourceRunning || observation.Retired() {
		t.Fatalf("source_started receipt observed as %+v, %v", observation, err)
	}

	retired := exact
	retired.Outcome = opsqueue.MoveSourceRetired
	fenced := queued(generation, true)
	fenced.Pending, fenced.PendingRuns = nil, nil
	fenced.CanceledAttempts = map[string]opsqueue.RunnerCanceledAttempt{runKey: {JobID: jobID, RunID: runID}}
	remote.publish(withReceipt(fenced, retired), time.Now())
	if observation, err := observe(); err != nil || !observation.Retired() {
		t.Fatalf("consistent retired receipt observed as %+v, %v", observation, err)
	}
	// A final receipt needs no further publication, armed or not.
	if err := retire(); err != nil || len(remote.moveRequests()) != 1 {
		t.Fatalf("final receipt republished: %v, %d requests", err, len(remote.moveRequests()))
	}

	remote.store.putError = errors.New("injected R2 publish failure")
	remote.publish(queued(generation, true), time.Now())
	if err := retire(); err == nil {
		t.Fatal("transport failure swallowed")
	}
	remote.store.putError = nil
	if len(remote.moveRequests()) != 1 {
		t.Fatal("failed publish left a request")
	}
}
