package ops

import (
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/osteele/weft/internal/opsqueue"
)

// Automatic-handoff receiver adapters (unreleased queue protocol 7).
//
// These adapters only speak the receiver protocol over the host's configured
// native queue transport (SSH command log or R2 inventory inbox; never a
// fallback from one to the other) and read fresh, validated runner state for
// exact receipts. They do not decide policy: the caller must already hold
// SDK+consumer admission and the current durable automatic-drain policy, and
// must have created the exact intent/source/target identities, before using
// them. A successful append is publication only; application is observed
// separately through the exact durable receipt in fresh runner state. A
// missing, other-identity, stale, legacy or malformed observation is unknown
// and is never reported as held, released, retired or "nothing started".

var (
	// ErrMoveReceiverUnobserved: no fresh runner state was read over the
	// configured transport (transport error, absent or stale state).
	ErrMoveReceiverUnobserved = errors.New("move receiver state is not freshly observed")
	// ErrMoveHandoffUnsupported: the receiver does not advertise queue
	// protocol 7, so it cannot hold a move target or retire conditionally.
	ErrMoveHandoffUnsupported = errors.New("move receiver does not support the protocol-7 move handoff")
	// ErrMoveReceiverMalformed: the receiver published a record this protocol
	// does not define, or a receipt that contradicts its own state.
	ErrMoveReceiverMalformed = errors.New("move receiver state is malformed")
	// ErrMoveTargetHoldUnobserved: no exact held record is observed for the
	// target, so a release is not published.
	ErrMoveTargetHoldUnobserved = errors.New("exact held move target is not observed")
	// ErrMoveSourceRetirementNotArmed: fresh receiver state does not show the
	// exact expected cordon generation together with exact queued custody of
	// the source, so a retirement is not published.
	ErrMoveSourceRetirementNotArmed = errors.New("queued move source retirement is not armed")
)

// MoveTargetAdmissionState is the observed state of one destination hold.
type MoveTargetAdmissionState string

const (
	// MoveTargetAdmissionUnknown: no exact receipt (absent, other identity).
	MoveTargetAdmissionUnknown  MoveTargetAdmissionState = "unknown"
	MoveTargetAdmissionHeld     MoveTargetAdmissionState = MoveTargetAdmissionState(opsqueue.MoveAdmissionHeld)
	MoveTargetAdmissionReleased MoveTargetAdmissionState = MoveTargetAdmissionState(opsqueue.MoveAdmissionReleased)
)

// MoveTargetAdmissionObservation is one fresh, exact observation of a held
// destination attempt on its receiver.
type MoveTargetAdmissionObservation struct {
	Host         string
	JobID        int64
	RunID        int64
	MoveIntentID int64
	// State comes only from the exact durable move_admissions receipt.
	State MoveTargetAdmissionState
	// Queued: the receiver lists exactly this run as the job's pending
	// attempt (queue-accepted, not admitted to Running).
	Queued bool
	// Started: exactly this run holds a running reservation or finished.
	Started bool
	// Canceled: the receiver holds an exact cancel fence for this run.
	Canceled bool
	// Rejected: the receiver rejected exactly this run at admission.
	Rejected bool
	// ReceiverUpdatedAt is the runner's own publication time.
	ReceiverUpdatedAt time.Time
	Detail            string
}

// HeldQueueAccepted reports the exact held queue acceptance an automatic
// move waits for: the exact hold receipt and the exact run queued, with no
// start, cancel fence or rejection.
func (o MoveTargetAdmissionObservation) HeldQueueAccepted() bool {
	return o.State == MoveTargetAdmissionHeld && o.Queued && !o.Started && !o.Canceled && !o.Rejected
}

// Released reports that the exact release was durably applied.
func (o MoveTargetAdmissionObservation) Released() bool {
	return o.State == MoveTargetAdmissionReleased
}

// MoveSourceRetirementOutcome is the observed receipt of one conditional
// queued-source retirement.
type MoveSourceRetirementOutcome string

const (
	// MoveSourceRetirementUnknown: no exact receipt. Never retired, never
	// evidence that the source did not start.
	MoveSourceRetirementUnknown          MoveSourceRetirementOutcome = "unknown"
	MoveSourceRetirementRetired          MoveSourceRetirementOutcome = MoveSourceRetirementOutcome(opsqueue.MoveSourceRetired)
	MoveSourceRetirementSourceStarted    MoveSourceRetirementOutcome = MoveSourceRetirementOutcome(opsqueue.MoveSourceStarted)
	MoveSourceRetirementAdmissionChanged MoveSourceRetirementOutcome = MoveSourceRetirementOutcome(opsqueue.MoveSourceAdmissionChanged)
	MoveSourceRetirementUnknownAttempt   MoveSourceRetirementOutcome = MoveSourceRetirementOutcome(opsqueue.MoveSourceUnknownAttempt)
)

// MoveSourceRetirementObservation is one fresh, exact observation of a
// retirement receipt on the source receiver.
type MoveSourceRetirementObservation struct {
	Host                string
	JobID               int64
	RunID               int64
	MoveIntentID        int64
	AdmissionGeneration int64
	Outcome             MoveSourceRetirementOutcome
	// SourceRunning: exactly this source run holds a running reservation.
	SourceRunning     bool
	ReceiverUpdatedAt time.Time
	Detail            string
}

// Retired reports a positive, self-consistent retirement receipt: the exact
// queued source was fenced without starting while the expected cordon
// generation was applied. Only this outcome can support a cutover.
func (o MoveSourceRetirementObservation) Retired() bool {
	return o.Outcome == MoveSourceRetirementRetired
}

// SourceWon reports that the receiver positively observed the source start.
func (o MoveSourceRetirementObservation) SourceWon() bool {
	return o.Outcome == MoveSourceRetirementSourceStarted
}

// RequireMoveTargetHoldProtocol verifies, from fresh runner state over the
// host's configured transport, that the receiver honors held move-target
// adds. It must succeed before any held target add is published: an older
// receiver would hold its cursor on (or, without the protocol stamp, run)
// the add.
func RequireMoveTargetHoldProtocol(host string, timeout time.Duration) error {
	_, err := observeMoveReceiver(host, timeout)
	return err
}

// ObserveMoveTargetAdmission reads the exact destination hold receipt.
func ObserveMoveTargetAdmission(host string, jobID, runID, moveIntentID int64, timeout time.Duration) (MoveTargetAdmissionObservation, error) {
	observation := MoveTargetAdmissionObservation{
		Host: host, JobID: jobID, RunID: runID, MoveIntentID: moveIntentID, State: MoveTargetAdmissionUnknown,
	}
	if err := validateMoveIdentity(jobID, runID, moveIntentID); err != nil {
		return observation, err
	}
	state, err := observeMoveReceiver(host, timeout)
	if err != nil {
		return observation, err
	}
	return interpretMoveTargetAdmission(observation, state)
}

// ReleaseMoveTarget publishes the exact release of a held destination. It
// publishes nothing unless fresh state shows the exact held receipt for a
// run that is not cancel-fenced, and it is an idempotent no-op once the
// exact released receipt is observed. A nil return after publishing means
// published, not applied: observe the released receipt separately.
func ReleaseMoveTarget(host string, jobID, runID, moveIntentID int64, timeout time.Duration) error {
	if err := validateMoveIdentity(jobID, runID, moveIntentID); err != nil {
		return err
	}
	state, err := observeMoveReceiver(host, timeout)
	if err != nil {
		return err
	}
	observation, err := interpretMoveTargetAdmission(MoveTargetAdmissionObservation{
		Host: host, JobID: jobID, RunID: runID, MoveIntentID: moveIntentID, State: MoveTargetAdmissionUnknown,
	}, state)
	if err != nil {
		return err
	}
	switch {
	case observation.Released():
		return nil
	case observation.State != MoveTargetAdmissionHeld:
		return fmt.Errorf("%w: job %d run %d intent %d on %s: %s", ErrMoveTargetHoldUnobserved, jobID, runID, moveIntentID, host, observation.Detail)
	case observation.Canceled:
		return fmt.Errorf("%w: job %d run %d on %s is cancel-fenced", ErrMoveTargetHoldUnobserved, jobID, runID, host)
	}
	command := opsqueue.NewReleaseMoveAttemptCommand(jobID, runID, moveIntentID)
	if err := appendQueueCommand(host, command, opsqueue.AppendCommandOptions{Timeout: timeout}); err != nil {
		return fmt.Errorf("publish move release for job %d run %d intent %d to %s: %w", jobID, runID, moveIntentID, host, err)
	}
	return nil
}

// RetireQueuedMoveSource publishes a conditional retirement of the exact
// queued source. It publishes nothing unless fresh source state shows
// exactly the expected applied cordon generation and exact queued custody
// (the run is the job's pending attempt and not running or fenced). That
// controller-side arming is necessary but not sufficient: the receiver
// re-checks start evidence, the cordon generation and queued custody
// atomically when it applies the command, because an uncordon or a start can
// race after this observation. It is a no-op once a final exact receipt
// (retired or source_started) is observed. A nil return after publishing
// means published, not applied.
func RetireQueuedMoveSource(host string, jobID, runID, moveIntentID, admissionGeneration int64, timeout time.Duration) error {
	if err := validateMoveIdentity(jobID, runID, moveIntentID); err != nil {
		return err
	}
	if admissionGeneration <= 0 {
		return fmt.Errorf("queued source retirement requires a positive expected admission generation, got %d", admissionGeneration)
	}
	state, err := observeMoveReceiver(host, timeout)
	if err != nil {
		return err
	}
	runKey := strconv.FormatInt(runID, 10)
	if receipt, ok := state.MoveSourceRetirements[runKey]; ok && receipt.Matches(jobID, runID, moveIntentID, admissionGeneration) {
		if !receipt.Outcome.Valid() {
			return fmt.Errorf("%w: retirement receipt for run %d on %s has outcome %q", ErrMoveReceiverMalformed, runID, host, receipt.Outcome)
		}
		if receipt.Outcome.Final() {
			return nil
		}
	}
	if state.AdmissionGeneration != admissionGeneration || !state.AdmissionCordoned {
		return fmt.Errorf("%w: %s admission is generation %d cordoned=%t, expected cordoned generation %d",
			ErrMoveSourceRetirementNotArmed, host, state.AdmissionGeneration, state.AdmissionCordoned, admissionGeneration)
	}
	jobKey := strconv.FormatInt(jobID, 10)
	if _, running := state.Running[jobKey]; running {
		return fmt.Errorf("%w: job %d holds a running reservation on %s", ErrMoveSourceRetirementNotArmed, jobID, host)
	}
	if fence, ok := state.CanceledAttempts[runKey]; ok {
		return fmt.Errorf("%w: run %d is already cancel-fenced for job %d on %s", ErrMoveSourceRetirementNotArmed, runID, fence.JobID, host)
	}
	if state.PendingRuns[jobKey] != runID || !slices.Contains(state.Pending, jobID) {
		return fmt.Errorf("%w: job %d run %d is not the exact queued attempt on %s", ErrMoveSourceRetirementNotArmed, jobID, runID, host)
	}
	command := opsqueue.NewRetireQueuedMoveSourceCommand(jobID, runID, moveIntentID, admissionGeneration)
	if err := appendQueueCommand(host, command, opsqueue.AppendCommandOptions{Timeout: timeout}); err != nil {
		return fmt.Errorf("publish queued source retirement for job %d run %d intent %d to %s: %w", jobID, runID, moveIntentID, host, err)
	}
	return nil
}

// ObserveMoveSourceRetirement reads the exact retirement receipt. A retired
// receipt is accepted only when the receiver's own state agrees: an exact
// cancel fence for the run, and the run neither queued, running nor
// finished. Anything else is reported as malformed, never as retired.
func ObserveMoveSourceRetirement(host string, jobID, runID, moveIntentID, admissionGeneration int64, timeout time.Duration) (MoveSourceRetirementObservation, error) {
	observation := MoveSourceRetirementObservation{
		Host: host, JobID: jobID, RunID: runID, MoveIntentID: moveIntentID,
		AdmissionGeneration: admissionGeneration, Outcome: MoveSourceRetirementUnknown,
	}
	if err := validateMoveIdentity(jobID, runID, moveIntentID); err != nil {
		return observation, err
	}
	if admissionGeneration <= 0 {
		return observation, fmt.Errorf("queued source retirement requires a positive expected admission generation, got %d", admissionGeneration)
	}
	state, err := observeMoveReceiver(host, timeout)
	if err != nil {
		return observation, err
	}
	return interpretMoveSourceRetirement(observation, state)
}

func validateMoveIdentity(jobID, runID, moveIntentID int64) error {
	if jobID <= 0 || runID <= 0 || moveIntentID <= 0 {
		return fmt.Errorf("move handoff requires positive job, run and move intent identities, got job %d run %d intent %d", jobID, runID, moveIntentID)
	}
	return nil
}

// observeMoveReceiver reads fresh runner state over the host's configured
// transport and requires protocol 7 and well-formed admission state.
func observeMoveReceiver(host string, timeout time.Duration) (*opsqueue.RunnerState, error) {
	transport, err := queueTransportForHost(host)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrMoveReceiverUnobserved, err)
	}
	state, err := queueStateForUpdate(host, transport, timeout)
	if err != nil {
		return nil, fmt.Errorf("%w: %s: %w", ErrMoveReceiverUnobserved, host, err)
	}
	if state == nil {
		return nil, fmt.Errorf("%w: %s published no runner state", ErrMoveReceiverUnobserved, host)
	}
	if err := queueProtocolCompatibilityError(host, state, opsqueue.QueueProtocolVersionMoveHandoff); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrMoveHandoffUnsupported, err)
	}
	if state.AdmissionGeneration < 0 || (state.AdmissionGeneration == 0 && state.AdmissionCordoned) {
		return nil, fmt.Errorf("%w: %s reports admission generation %d cordoned=%t",
			ErrMoveReceiverMalformed, host, state.AdmissionGeneration, state.AdmissionCordoned)
	}
	return state, nil
}

func interpretMoveTargetAdmission(observation MoveTargetAdmissionObservation, state *opsqueue.RunnerState) (MoveTargetAdmissionObservation, error) {
	jobID, runID := observation.JobID, observation.RunID
	jobKey, runKey := strconv.FormatInt(jobID, 10), strconv.FormatInt(runID, 10)
	observation.ReceiverUpdatedAt = time.Unix(state.UpdatedAt, 0)
	if fence, ok := state.CanceledAttempts[runKey]; ok && fence.JobID == jobID && fence.RunID == runID {
		observation.Canceled = true
	}
	if running, ok := state.Running[jobKey]; ok && running.RunID == runID {
		observation.Started = true
	}
	if finished, ok := state.Finished[jobKey]; ok && finished.RunID == runID {
		observation.Started = true
	}
	if rejected, ok := state.Rejected[jobKey]; ok && rejected.RunID == runID {
		observation.Rejected = true
	}
	observation.Queued = !observation.Started && state.PendingRuns[jobKey] == runID && slices.Contains(state.Pending, jobID)
	record, ok := state.MoveAdmissions[runKey]
	switch {
	case !ok:
		observation.Detail = fmt.Sprintf("no move hold receipt for run %d", runID)
		return observation, nil
	case !record.Matches(jobID, runID, observation.MoveIntentID):
		observation.Detail = fmt.Sprintf("move hold receipt names job %d run %d intent %d", record.JobID, record.RunID, record.MoveIntentID)
		return observation, nil
	case !record.State.Valid():
		return observation, fmt.Errorf("%w: move hold receipt for run %d on %s has state %q", ErrMoveReceiverMalformed, runID, observation.Host, record.State)
	}
	observation.State = MoveTargetAdmissionState(record.State)
	return observation, nil
}

func interpretMoveSourceRetirement(observation MoveSourceRetirementObservation, state *opsqueue.RunnerState) (MoveSourceRetirementObservation, error) {
	jobID, runID := observation.JobID, observation.RunID
	jobKey, runKey := strconv.FormatInt(jobID, 10), strconv.FormatInt(runID, 10)
	observation.ReceiverUpdatedAt = time.Unix(state.UpdatedAt, 0)
	running, occupied := state.Running[jobKey]
	observation.SourceRunning = occupied && running.RunID == runID
	receipt, ok := state.MoveSourceRetirements[runKey]
	switch {
	case !ok:
		observation.Detail = fmt.Sprintf("no retirement receipt for run %d", runID)
		return observation, nil
	case !receipt.Matches(jobID, runID, observation.MoveIntentID, observation.AdmissionGeneration):
		observation.Detail = fmt.Sprintf("retirement receipt names job %d run %d intent %d generation %d",
			receipt.JobID, receipt.RunID, receipt.MoveIntentID, receipt.AdmissionGeneration)
		return observation, nil
	case !receipt.Outcome.Valid():
		return observation, fmt.Errorf("%w: retirement receipt for run %d on %s has outcome %q", ErrMoveReceiverMalformed, runID, observation.Host, receipt.Outcome)
	}
	if receipt.Outcome == opsqueue.MoveSourceRetired {
		fence, fenced := state.CanceledAttempts[runKey]
		fenced = fenced && fence.JobID == jobID && fence.RunID == runID
		finished, done := state.Finished[jobKey]
		queued := state.PendingRuns[jobKey] == runID && slices.Contains(state.Pending, jobID)
		if !fenced || observation.SourceRunning || queued || done && finished.RunID == runID {
			return observation, fmt.Errorf("%w: retired receipt for job %d run %d on %s contradicts receiver state (fenced=%t running=%t queued=%t)",
				ErrMoveReceiverMalformed, jobID, runID, observation.Host, fenced, observation.SourceRunning, queued)
		}
	}
	observation.Outcome = MoveSourceRetirementOutcome(receipt.Outcome)
	observation.Detail = receipt.Detail
	return observation, nil
}
