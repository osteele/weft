package orchestration

// Automatic pool relocation step machine.
//
// An automatic-drain handoff (db.MoveCutoverAutomaticDrain) moves one exact
// queued source attempt off a cordoned inventory host to an admitted pool host
// without killing anything and without losing the job. Its only durable state
// is the ledger in internal/db/automatic_moves.go; this file holds no memory
// between calls. AdvanceAutomaticMove reads the ledger record, performs at
// most the next safe external action for its phase, and records only exact
// receiver receipts through the ledger's compare-and-set transitions:
//
//	target_pending   bind the hidden destination attempt; publish the held
//	                 destination add (protocol 7); record the exact held
//	                 receipt once fresh destination state shows it.
//	target_held      re-observe the held destination and the exact source
//	                 custody; on fresh runner state proving the bound cordon
//	                 generation, arm conditional retirement. A started source
//	                 wins; a changed cordon generation cancels before arming.
//	retirement_armed publish retire_queued_move_source; record the receiver's
//	                 exact outcome (retired, source_started, admission_changed,
//	                 unknown_attempt). A running source wins.
//	source_unknown   wait for start evidence or admission expiry.
//	source_retired   re-qualify the destination through the placement gate
//	                 (placementintent.Qualify) and confirm cutover only when
//	                 the qualification is current; otherwise the target stays
//	                 held.
//	confirmed        publish release_move_attempt; record the exact released
//	                 receipt.
//	source_won,      drive the exact destination cancellation until the
//	canceled         receiver's fence and runner absence are observed.
//
// A publication is never application, and a missing, stale, malformed or
// unreachable observation is an operational wait: the step is pending, the
// ledger is unchanged, and the typed receiver error is carried in
// AutomaticMoveStep.Cause. No step ever stops, kills or signals the source,
// and no step changes transport. A contradiction (ledger conflict or
// receiver evidence that contradicts the handoff) leaves the target held and
// is escalated as an operator-visible lifecycle event.

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/oplog"
	"github.com/osteele/weft/internal/ops"
	"github.com/osteele/weft/internal/placementintent"
)

var (
	// ErrAutomaticMoveHandoffNotFound reports an intent with no automatic
	// handoff record (a manual intent, or no intent at all).
	ErrAutomaticMoveHandoffNotFound = errors.New("move intent has no automatic handoff record")
	// ErrAutomaticMoveDepsIncomplete reports an AutomaticMoveDeps value with a
	// missing collaborator or bound; no step runs without every seam.
	ErrAutomaticMoveDepsIncomplete = errors.New("automatic move dependencies are incomplete")
)

const (
	automaticMoveReceiverTimeout = 30 * time.Second
	// automaticMoveMaxEvidenceAge bounds how old the cordon acknowledgment
	// and the source custody observation may be when retirement is armed.
	automaticMoveMaxEvidenceAge = 2 * time.Minute
	// automaticMoveRepublishAfter bounds how often an armed retirement whose
	// receipt is not yet observed is re-published; re-publication is
	// idempotent at the receiver.
	automaticMoveRepublishAfter = 5 * time.Minute
	// automaticMoveWaitBound marks a held handoff waiting on source evidence
	// for operator attention; it never turns missing evidence into proof.
	automaticMoveWaitBound = 30 * time.Minute

	// Lifecycle event kinds that surface automatic handoffs to operators.
	automaticMoveConflictEvent     = "move.automatic.conflict"
	automaticMoveTargetCancelEvent = "move.automatic.target_cancel"
	automaticMoveEventFreshness    = 24 * time.Hour
)

// AutomaticMoveDeps carries every collaborator of the step machine. The
// production value is DefaultAutomaticMoveDeps; tests substitute receivers.
type AutomaticMoveDeps struct {
	DB  *sql.DB
	Now func() time.Time

	// ReceiverTimeout bounds each receiver observation or publication.
	ReceiverTimeout time.Duration
	// MaxEvidenceAge bounds the freshness of arming evidence.
	MaxEvidenceAge time.Duration
	// RepublishAfter bounds re-publication of an unanswered retirement.
	RepublishAfter time.Duration
	// WaitBound flags a long operational wait for operator attention.
	WaitBound time.Duration

	// Receiver adapters (internal/ops/move_admission.go).
	RequireMoveTargetHoldProtocol func(host string, timeout time.Duration) error
	ObserveMoveTargetAdmission    func(host string, jobID, runID, moveIntentID int64, timeout time.Duration) (ops.MoveTargetAdmissionObservation, error)
	ReleaseMoveTarget             func(host string, jobID, runID, moveIntentID int64, timeout time.Duration) error
	RetireQueuedMoveSource        func(host string, jobID, runID, moveIntentID, admissionGeneration int64, timeout time.Duration) error
	ObserveMoveSourceRetirement   func(host string, jobID, runID, moveIntentID, admissionGeneration int64, timeout time.Duration) (ops.MoveSourceRetirementObservation, error)

	// ObserveSourceCustody reads fresh protocol-7 runner state on the source
	// host for the exact source run: Queued, Started, Canceled and Rejected
	// describe that run; the source carries no move hold receipt.
	ObserveSourceCustody func(host string, jobID, runID, moveIntentID int64, timeout time.Duration) (ops.MoveTargetAdmissionObservation, error)
	// PublishHeldMoveTarget appends the protocol-7 held destination add.
	PublishHeldMoveTarget func(database *sql.DB, job *db.Job, moveIntentID int64, timeout time.Duration) error
	// CancelMoveTarget drives one exact destination cancellation obligation.
	CancelMoveTarget func(ctx context.Context, database *sql.DB, cancellation db.AutomaticMoveTargetCancellation, timeout time.Duration) error
	// RefreshSourceAdmission reads the source runner's fresh admission state
	// and records it in the host admission table; only an exact match of the
	// current generation acknowledges it.
	RefreshSourceAdmission func(ctx context.Context, database *sql.DB, host string, timeout time.Duration) error

	// Lookups.
	HostAdmission func(ctx context.Context, database *sql.DB, host string) (*db.InventoryHostAdmission, error)
	LoadJob       func(database *sql.DB, jobID int64) (*db.Job, error)
	Qualify       PlacementQualifier
	Constraints   func(ctx context.Context, job *db.Job) map[string]hostConstraintVerdict
}

// DefaultAutomaticMoveDeps wires the production receivers over each host's
// configured native queue transport, the placement qualifier, and the
// persisted host admission and job tables.
func DefaultAutomaticMoveDeps(database *sql.DB, cfg *config.Config) AutomaticMoveDeps {
	return AutomaticMoveDeps{
		DB:                            database,
		Now:                           time.Now,
		ReceiverTimeout:               automaticMoveReceiverTimeout,
		MaxEvidenceAge:                automaticMoveMaxEvidenceAge,
		RepublishAfter:                automaticMoveRepublishAfter,
		WaitBound:                     automaticMoveWaitBound,
		RequireMoveTargetHoldProtocol: ops.RequireMoveTargetHoldProtocol,
		ObserveMoveTargetAdmission:    ops.ObserveMoveTargetAdmission,
		ReleaseMoveTarget:             ops.ReleaseMoveTarget,
		RetireQueuedMoveSource:        ops.RetireQueuedMoveSource,
		ObserveMoveSourceRetirement:   ops.ObserveMoveSourceRetirement,
		ObserveSourceCustody:          ops.ObserveMoveTargetAdmission,
		PublishHeldMoveTarget:         ops.QueueHeldMoveTargetToRemote,
		CancelMoveTarget:              ops.CancelAutomaticMoveTarget,
		RefreshSourceAdmission:        ops.DeliverHostAdmission,
		HostAdmission:                 db.GetInventoryHostAdmission,
		LoadJob:                       db.GetJobByID,
		Qualify:                       DefaultPlacementQualifier,
		Constraints: func(ctx context.Context, job *db.Job) map[string]hostConstraintVerdict {
			return poolMoveConstraints(ctx, database, cfg, job)
		},
	}
}

func (d AutomaticMoveDeps) validate() error {
	var missing []string
	check := func(name string, absent bool) {
		if absent {
			missing = append(missing, name)
		}
	}
	check("DB", d.DB == nil)
	check("Now", d.Now == nil)
	check("ReceiverTimeout", d.ReceiverTimeout <= 0)
	check("MaxEvidenceAge", d.MaxEvidenceAge <= 0)
	check("RepublishAfter", d.RepublishAfter <= 0)
	check("WaitBound", d.WaitBound <= 0)
	check("RequireMoveTargetHoldProtocol", d.RequireMoveTargetHoldProtocol == nil)
	check("ObserveMoveTargetAdmission", d.ObserveMoveTargetAdmission == nil)
	check("ReleaseMoveTarget", d.ReleaseMoveTarget == nil)
	check("RetireQueuedMoveSource", d.RetireQueuedMoveSource == nil)
	check("ObserveMoveSourceRetirement", d.ObserveMoveSourceRetirement == nil)
	check("ObserveSourceCustody", d.ObserveSourceCustody == nil)
	check("PublishHeldMoveTarget", d.PublishHeldMoveTarget == nil)
	check("CancelMoveTarget", d.CancelMoveTarget == nil)
	check("RefreshSourceAdmission", d.RefreshSourceAdmission == nil)
	check("HostAdmission", d.HostAdmission == nil)
	check("LoadJob", d.LoadJob == nil)
	check("Qualify", d.Qualify == nil)
	check("Constraints", d.Constraints == nil)
	if len(missing) > 0 {
		return fmt.Errorf("%w: %s", ErrAutomaticMoveDepsIncomplete, strings.Join(missing, ", "))
	}
	return nil
}

// AutomaticMoveStepKind classifies one AdvanceAutomaticMove call.
type AutomaticMoveStepKind string

const (
	// AutomaticMoveStepAdvanced: this call changed the durable handoff (a
	// phase transition or the destination attempt binding).
	AutomaticMoveStepAdvanced AutomaticMoveStepKind = "advanced"
	// AutomaticMoveStepPending: an operational wait. The ledger is unchanged
	// except for publication bookkeeping; Cause carries the typed receiver
	// error when an observation was missing, stale, malformed or refused.
	AutomaticMoveStepPending AutomaticMoveStepKind = "pending"
	// AutomaticMoveStepTerminal: nothing remains to do for this handoff.
	AutomaticMoveStepTerminal AutomaticMoveStepKind = "terminal"
	// AutomaticMoveStepConflict: contradictory evidence; nothing changed, the
	// held target is retained and the conflict was escalated.
	AutomaticMoveStepConflict AutomaticMoveStepKind = "conflict"
)

// AutomaticMoveAction names the external or ledger action a step performed
// or attempted.
type AutomaticMoveAction string

const (
	AutomaticMoveActionNone                 AutomaticMoveAction = "none"
	AutomaticMoveActionBindTarget           AutomaticMoveAction = "bind_target"
	AutomaticMoveActionObserveHeldTarget    AutomaticMoveAction = "observe_held_target"
	AutomaticMoveActionPublishHeldTarget    AutomaticMoveAction = "publish_held_target"
	AutomaticMoveActionRecordHeld           AutomaticMoveAction = "record_held"
	AutomaticMoveActionObserveSource        AutomaticMoveAction = "observe_source"
	AutomaticMoveActionRecordSourceStart    AutomaticMoveAction = "record_source_start"
	AutomaticMoveActionArmRetirement        AutomaticMoveAction = "arm_retirement"
	AutomaticMoveActionObserveRetirement    AutomaticMoveAction = "observe_retirement"
	AutomaticMoveActionPublishRetirement    AutomaticMoveAction = "publish_retirement"
	AutomaticMoveActionRecordRetirement     AutomaticMoveAction = "record_retirement"
	AutomaticMoveActionQualifyCutover       AutomaticMoveAction = "qualify_cutover"
	AutomaticMoveActionConfirmCutover       AutomaticMoveAction = "confirm_cutover"
	AutomaticMoveActionPublishRelease       AutomaticMoveAction = "publish_release"
	AutomaticMoveActionRecordRelease        AutomaticMoveAction = "record_release"
	AutomaticMoveActionCancelHandoff        AutomaticMoveAction = "cancel_handoff"
	AutomaticMoveActionCancelTarget         AutomaticMoveAction = "cancel_target"
	AutomaticMoveActionAwaitSourceEvidence  AutomaticMoveAction = "await_source_evidence"
	AutomaticMoveActionAwaitRetirementReply AutomaticMoveAction = "await_retirement_receipt"
)

// AutomaticMoveStep is the typed result of one AdvanceAutomaticMove call.
type AutomaticMoveStep struct {
	Kind     AutomaticMoveStepKind
	IntentID int64
	JobID    int64
	// Phase is the durable handoff phase after the call.
	Phase  db.AutomaticMovePhase
	Action AutomaticMoveAction
	Reason string
	// Cause is the typed receiver error behind a pending step (for example
	// ops.ErrMoveReceiverUnobserved, ops.ErrMoveHandoffUnsupported or
	// ops.ErrMoveReceiverMalformed); nil when the wait is not an observation
	// or publication failure.
	Cause error
	// WaitBoundExceeded marks a pending step whose wait exceeded the bound;
	// it is surfaced for operator attention and changes nothing.
	WaitBoundExceeded bool
}

func newAutomaticStep(h *db.AutomaticMoveHandoff, kind AutomaticMoveStepKind, action AutomaticMoveAction, reason string) AutomaticMoveStep {
	return AutomaticMoveStep{Kind: kind, IntentID: h.IntentID, JobID: h.JobID, Phase: h.Phase, Action: action, Reason: reason}
}

func pendingAutomaticStep(h *db.AutomaticMoveHandoff, action AutomaticMoveAction, reason string, cause error) AutomaticMoveStep {
	step := newAutomaticStep(h, AutomaticMoveStepPending, action, reason)
	if cause != nil {
		step.Cause = cause
		step.Reason = reason + ": " + cause.Error()
	}
	return step
}

func conflictAutomaticStep(h *db.AutomaticMoveHandoff, action AutomaticMoveAction, reason string) AutomaticMoveStep {
	return newAutomaticStep(h, AutomaticMoveStepConflict, action, reason)
}

// outcomeAutomaticStep classifies a ledger transition. Only a call that
// changed the durable phase advances; held and stale outcomes are waits.
func outcomeAutomaticStep(h *db.AutomaticMoveHandoff, action AutomaticMoveAction, out db.AutomaticMoveOutcome) AutomaticMoveStep {
	step := newAutomaticStep(h, AutomaticMoveStepPending, action, out.Reason)
	if out.Phase != "" {
		step.Phase = out.Phase
	}
	switch out.Result {
	case db.AutomaticMoveApplied, db.AutomaticMoveSourceWon, db.AutomaticMoveCanceled:
		step.Kind = AutomaticMoveStepAdvanced
	case db.AutomaticMoveAlreadyApplied:
		if step.Phase != h.Phase {
			step.Kind = AutomaticMoveStepAdvanced
		}
	case db.AutomaticMoveConflict:
		step.Kind = AutomaticMoveStepConflict
	}
	if step.Reason == "" {
		step.Reason = string(out.Result)
	}
	return step
}

// AdvanceAutomaticMove performs the next safe action of the automatic
// handoff opened as intentID and returns its typed step. It may be called
// again at any time, including after a crash at any point: every action is
// either a read, an idempotent receiver publication, or a ledger
// compare-and-set transition that re-checks the exact binding, so repeated
// calls converge to the same durable state. The returned error reports only
// local failures (database, missing record, incomplete deps); receiver
// unknowns are pending steps.
func AdvanceAutomaticMove(ctx context.Context, deps AutomaticMoveDeps, intentID int64) (AutomaticMoveStep, error) {
	if err := deps.validate(); err != nil {
		return AutomaticMoveStep{}, err
	}
	if err := ctx.Err(); err != nil {
		return AutomaticMoveStep{}, err
	}
	h, err := db.GetAutomaticMoveHandoff(ctx, deps.DB, intentID)
	if err != nil {
		return AutomaticMoveStep{}, fmt.Errorf("read automatic move handoff %d: %w", intentID, err)
	}
	if h == nil {
		return AutomaticMoveStep{}, fmt.Errorf("move intent %d: %w", intentID, ErrAutomaticMoveHandoffNotFound)
	}
	step, err := advanceAutomaticMovePhase(ctx, deps, h)
	if err != nil {
		return step, err
	}
	if step.Kind == AutomaticMoveStepPending && h.PhaseChangedAt > 0 &&
		deps.Now().Sub(time.Unix(h.PhaseChangedAt, 0)) >= deps.WaitBound {
		step.WaitBoundExceeded = true
	}
	if step.Kind == AutomaticMoveStepConflict {
		if err := escalateAutomaticMoveConflict(deps, h, step); err != nil {
			return step, err
		}
	}
	return step, nil
}

func advanceAutomaticMovePhase(ctx context.Context, deps AutomaticMoveDeps, h *db.AutomaticMoveHandoff) (AutomaticMoveStep, error) {
	switch h.Phase {
	case db.AutomaticMovePhaseTargetPending:
		return advanceAutomaticTargetPending(ctx, deps, h)
	case db.AutomaticMovePhaseTargetHeld:
		return advanceAutomaticTargetHeld(ctx, deps, h)
	case db.AutomaticMovePhaseRetirementArmed:
		return advanceAutomaticRetirementArmed(ctx, deps, h)
	case db.AutomaticMovePhaseSourceUnknown:
		return advanceAutomaticSourceUnknown(ctx, deps, h)
	case db.AutomaticMovePhaseSourceRetired:
		return advanceAutomaticSourceRetired(ctx, deps, h)
	case db.AutomaticMovePhaseConfirmed:
		return advanceAutomaticConfirmed(ctx, deps, h)
	case db.AutomaticMovePhaseReleased:
		return newAutomaticStep(h, AutomaticMoveStepTerminal, AutomaticMoveActionNone, "destination released; handoff complete"), nil
	case db.AutomaticMovePhaseSourceWon, db.AutomaticMovePhaseCanceled:
		return advanceAutomaticTargetCancellation(ctx, deps, h)
	}
	return AutomaticMoveStep{}, fmt.Errorf("automatic move intent %d has undefined phase %q", h.IntentID, h.Phase)
}

// advanceAutomaticTargetPending binds the destination attempt, publishes the
// held add, and records only the exact held receipt observed afterwards.
func advanceAutomaticTargetPending(ctx context.Context, deps AutomaticMoveDeps, h *db.AutomaticMoveHandoff) (AutomaticMoveStep, error) {
	if h.TargetRunID <= 0 {
		return bindAutomaticTarget(ctx, deps, h)
	}
	target, err := deps.ObserveMoveTargetAdmission(h.TargetHost, h.JobID, h.TargetRunID, h.IntentID, deps.ReceiverTimeout)
	if err != nil {
		return pendingAutomaticStep(h, AutomaticMoveActionObserveHeldTarget, "destination receiver state is unknown; source keeps authority", err), nil
	}
	switch {
	case target.HeldQueueAccepted():
		out, err := db.RecordAutomaticMoveTargetHeld(ctx, deps.DB, h.Binding(), automaticTargetReceipt(h, db.MoveAdmissionHeld, deps.Now()))
		if err != nil {
			return AutomaticMoveStep{}, fmt.Errorf("record automatic move %d held destination: %w", h.IntentID, err)
		}
		return outcomeAutomaticStep(h, AutomaticMoveActionRecordHeld, out), nil
	case target.Started || target.Released():
		return conflictAutomaticStep(h, AutomaticMoveActionObserveHeldTarget,
			"destination reports the unaccepted held run "+describeTargetObservation(target)), nil
	case target.Rejected || target.Canceled:
		return cancelAutomaticHandoff(ctx, deps, h,
			"destination rejected or fenced the held run before acceptance; source keeps authority")
	case target.State == ops.MoveTargetAdmissionHeld:
		return pendingAutomaticStep(h, AutomaticMoveActionObserveHeldTarget,
			"destination holds the receipt without the exact queued run; waiting", nil), nil
	case target.Queued:
		return conflictAutomaticStep(h, AutomaticMoveActionObserveHeldTarget,
			"destination queued the exact run without the move hold receipt"), nil
	}
	if err := deps.RequireMoveTargetHoldProtocol(h.TargetHost, deps.ReceiverTimeout); err != nil {
		return pendingAutomaticStep(h, AutomaticMoveActionPublishHeldTarget,
			"destination does not prove the move hold protocol; nothing published", err), nil
	}
	job, err := automaticTargetJob(deps, h)
	if err != nil {
		return AutomaticMoveStep{}, err
	}
	if err := deps.PublishHeldMoveTarget(deps.DB, job, h.IntentID, deps.ReceiverTimeout); err != nil {
		return pendingAutomaticStep(h, AutomaticMoveActionPublishHeldTarget, "held destination add was not published", err), nil
	}
	return pendingAutomaticStep(h, AutomaticMoveActionPublishHeldTarget,
		"held destination add published; awaiting the exact held receipt", nil), nil
}

// bindAutomaticTarget binds the hidden queued destination attempt of a
// handoff whose opener stopped before binding it. The ledger binds exactly
// once and chooses source_won itself on DB-visible start evidence; a
// destination that cannot be admitted cancels the handoff before anything
// was published.
func bindAutomaticTarget(ctx context.Context, deps AutomaticMoveDeps, h *db.AutomaticMoveHandoff) (AutomaticMoveStep, error) {
	_, bindErr := db.CreateMoveTargetAttempt(deps.DB, h.IntentID, h.JobID, h.TargetHost, nil, db.StatusQueued)
	current, err := db.GetAutomaticMoveHandoff(ctx, deps.DB, h.IntentID)
	if err != nil {
		return AutomaticMoveStep{}, errors.Join(bindErr, fmt.Errorf("re-read automatic move handoff %d: %w", h.IntentID, err))
	}
	if current == nil {
		return AutomaticMoveStep{}, fmt.Errorf("move intent %d: %w", h.IntentID, ErrAutomaticMoveHandoffNotFound)
	}
	if bindErr == nil {
		return newAutomaticStep(current, AutomaticMoveStepAdvanced, AutomaticMoveActionBindTarget,
			fmt.Sprintf("destination attempt %d bound on %s", current.TargetRunID, current.TargetHost)), nil
	}
	if current.Phase != h.Phase || current.TargetRunID > 0 {
		return newAutomaticStep(current, AutomaticMoveStepAdvanced, AutomaticMoveActionBindTarget,
			"destination binding resolved concurrently: "+bindErr.Error()), nil
	}
	return cancelAutomaticHandoff(ctx, deps, current, "destination attempt was not admitted: "+bindErr.Error())
}

// advanceAutomaticTargetHeld arms conditional retirement only while the
// destination still positively holds the exact queued run, the source
// receiver positively reports the exact source queued and unstarted, and the
// source runner's fresh state proves the bound cordon generation.
func advanceAutomaticTargetHeld(ctx context.Context, deps AutomaticMoveDeps, h *db.AutomaticMoveHandoff) (AutomaticMoveStep, error) {
	target, err := deps.ObserveMoveTargetAdmission(h.TargetHost, h.JobID, h.TargetRunID, h.IntentID, deps.ReceiverTimeout)
	if err != nil {
		return pendingAutomaticStep(h, AutomaticMoveActionObserveHeldTarget, "destination receiver state is unknown; retirement is not armed", err), nil
	}
	switch {
	case target.Started || target.Released():
		return conflictAutomaticStep(h, AutomaticMoveActionObserveHeldTarget,
			"destination reports the held run "+describeTargetObservation(target)+" before cutover"), nil
	case target.Rejected || target.Canceled:
		return cancelAutomaticHandoff(ctx, deps, h,
			"destination rejected or fenced the held run before retirement was armed; source keeps authority")
	case !target.HeldQueueAccepted():
		return pendingAutomaticStep(h, AutomaticMoveActionObserveHeldTarget,
			"destination does not show the exact held queue entry; retirement is not armed", nil), nil
	}
	source, err := deps.ObserveSourceCustody(h.SourceHost, h.JobID, h.SourceRunID, h.IntentID, deps.ReceiverTimeout)
	if err != nil {
		return pendingAutomaticStep(h, AutomaticMoveActionObserveSource, "source receiver state is unknown; retirement is not armed", err), nil
	}
	now := deps.Now()
	decision := ops.DecideAutomaticHandoff(ops.AutomaticHandoffInput{
		SourceProtocol:           ops.SourceProtocolCompatible,
		SourceOwnership:          sourceCustodyOwnership(source),
		OwnershipEvidence:        ops.SourceEvidenceReceiver,
		SourceAttemptID:          h.SourceRunID,
		DestinationAttemptID:     h.TargetRunID,
		DestinationQueueAccepted: true,
		WaitingSince:             unixTimeOrZero(h.TargetHeldAt),
		Now:                      now,
		MaxWait:                  deps.WaitBound,
	})
	switch decision.Action {
	case ops.HandoffSourceWins:
		return recordAutomaticSourceStarted(ctx, deps, h, decision.Reason)
	case ops.HandoffAcceptDestination:
	default:
		step := pendingAutomaticStep(h, AutomaticMoveActionObserveSource, decision.Reason, nil)
		step.WaitBoundExceeded = decision.WaitBoundExceeded
		return step, nil
	}
	admission, err := deps.HostAdmission(ctx, deps.DB, h.SourceHost)
	if err != nil {
		return AutomaticMoveStep{}, fmt.Errorf("read source host %s admission: %w", h.SourceHost, err)
	}
	if admission == nil || !admission.Cordoned || admission.Generation != h.SourcePolicyGeneration {
		return cancelAutomaticHandoff(ctx, deps, h, "source cordon changed before retirement was armed ("+
			sourceDrainChange(admission, h.SourcePolicyGeneration)+"); source keeps authority")
	}
	// A persisted acknowledgment alone is not authority: the source runner's
	// own state must be read now, and the ledger arms only on that fresh
	// exact acknowledgment of the bound generation.
	if err := deps.RefreshSourceAdmission(ctx, deps.DB, h.SourceHost, deps.ReceiverTimeout); err != nil {
		return pendingAutomaticStep(h, AutomaticMoveActionArmRetirement,
			"source runner state does not freshly prove the bound cordon generation; retirement is not armed", err), nil
	}
	// The refresh read the source runner over the network and recorded the
	// acknowledgment with the clock at its end, so the ledger's freshness
	// check needs a clock taken after it. The custody itself was observed
	// before the refresh and keeps that earlier time.
	armedAt := deps.Now()
	out, _, err := db.ArmAutomaticMoveSourceRetirement(ctx, deps.DB, db.ArmAutomaticMoveSourceRetirementParams{
		Binding:             h.Binding(),
		AdmissionGeneration: h.SourcePolicyGeneration,
		Custody: db.AutomaticMoveSourceCustody{
			Host: h.SourceHost, JobID: h.JobID, RunID: h.SourceRunID, Queued: true, ObservedAt: now,
		},
		MaxEvidenceAge: deps.MaxEvidenceAge,
		Now:            armedAt,
	})
	if err != nil {
		return AutomaticMoveStep{}, fmt.Errorf("arm automatic move %d source retirement: %w", h.IntentID, err)
	}
	return outcomeAutomaticStep(h, AutomaticMoveActionArmRetirement, out), nil
}

// advanceAutomaticRetirementArmed consumes the source receiver's exact
// retirement receipt, or publishes the conditional retirement while none is
// observed. The receiver alone decides under its own cordon generation; a
// source it reports running wins.
func advanceAutomaticRetirementArmed(ctx context.Context, deps AutomaticMoveDeps, h *db.AutomaticMoveHandoff) (AutomaticMoveStep, error) {
	observation, err := deps.ObserveMoveSourceRetirement(h.SourceHost, h.JobID, h.SourceRunID, h.IntentID, h.RetirementGeneration, deps.ReceiverTimeout)
	if err != nil {
		return pendingAutomaticStep(h, AutomaticMoveActionObserveRetirement, "source retirement receipt is unknown", err), nil
	}
	if observation.Outcome != ops.MoveSourceRetirementUnknown {
		outcome, ok := ledgerRetirementOutcome(observation.Outcome)
		if !ok {
			return pendingAutomaticStep(h, AutomaticMoveActionObserveRetirement, "source retirement receipt is not defined by this protocol",
				fmt.Errorf("%w: outcome %q", ops.ErrMoveReceiverMalformed, observation.Outcome)), nil
		}
		out, err := db.RecordAutomaticMoveRetirementOutcome(ctx, deps.DB, h.Binding(), db.MoveSourceRetirementReceipt{
			Host: h.SourceHost, JobID: h.JobID, RunID: h.SourceRunID, MoveIntentID: h.IntentID,
			AdmissionGeneration: h.RetirementGeneration, Outcome: outcome, ObservedAt: deps.Now(),
		})
		if err != nil {
			return AutomaticMoveStep{}, fmt.Errorf("record automatic move %d retirement outcome: %w", h.IntentID, err)
		}
		return outcomeAutomaticStep(h, AutomaticMoveActionRecordRetirement, out), nil
	}
	if observation.SourceRunning {
		return recordAutomaticSourceStarted(ctx, deps, h,
			"source receiver reports the exact source run running before any retirement receipt")
	}
	now := deps.Now()
	if h.RetirementPublishedAt != nil && now.Sub(time.Unix(*h.RetirementPublishedAt, 0)) < deps.RepublishAfter {
		return pendingAutomaticStep(h, AutomaticMoveActionAwaitRetirementReply,
			"conditional retirement published; awaiting the exact receiver receipt", nil), nil
	}
	if err := deps.RetireQueuedMoveSource(h.SourceHost, h.JobID, h.SourceRunID, h.IntentID, h.RetirementGeneration, deps.ReceiverTimeout); err != nil {
		return pendingAutomaticStep(h, AutomaticMoveActionPublishRetirement, "conditional retirement was not published", err), nil
	}
	retirement := db.AutomaticSourceRetirement{
		IntentID: h.IntentID, Host: h.SourceHost, JobID: h.JobID, RunID: h.SourceRunID,
		AdmissionGeneration: h.RetirementGeneration, PublishedAt: h.RetirementPublishedAt,
	}
	if h.RetirementArmedAt != nil {
		retirement.ArmedAt = *h.RetirementArmedAt
	}
	if _, err := db.RecordAutomaticMoveRetirementPublished(ctx, deps.DB, retirement, now); err != nil {
		return AutomaticMoveStep{}, fmt.Errorf("record automatic move %d retirement publication: %w", h.IntentID, err)
	}
	return pendingAutomaticStep(h, AutomaticMoveActionPublishRetirement,
		"conditional retirement published; awaiting the exact receiver receipt", nil), nil
}

// advanceAutomaticSourceUnknown waits after an unknown_attempt receipt:
// nothing was retired. Positive start evidence lets the source win; admission
// expiry cancels the handoff through PruneMoveIntents.
func advanceAutomaticSourceUnknown(ctx context.Context, deps AutomaticMoveDeps, h *db.AutomaticMoveHandoff) (AutomaticMoveStep, error) {
	source, err := deps.ObserveSourceCustody(h.SourceHost, h.JobID, h.SourceRunID, h.IntentID, deps.ReceiverTimeout)
	if err != nil {
		return pendingAutomaticStep(h, AutomaticMoveActionObserveSource, "source receiver state is unknown after unknown_attempt", err), nil
	}
	if source.Started {
		return recordAutomaticSourceStarted(ctx, deps, h, "source receiver reports the exact source run started")
	}
	return pendingAutomaticStep(h, AutomaticMoveActionAwaitSourceEvidence,
		"receiver reported unknown_attempt; nothing was retired; waiting for start evidence or admission expiry", nil), nil
}

// advanceAutomaticSourceRetired re-qualifies the destination through the
// placement gate and confirms cutover only with a current admission. Any
// other gate decision leaves the destination held.
func advanceAutomaticSourceRetired(ctx context.Context, deps AutomaticMoveDeps, h *db.AutomaticMoveHandoff) (AutomaticMoveStep, error) {
	job, err := deps.LoadJob(deps.DB, h.JobID)
	if err != nil {
		return AutomaticMoveStep{}, fmt.Errorf("read job %s: %w", ids.FormatJobID(h.JobID), err)
	}
	if job == nil {
		return AutomaticMoveStep{}, fmt.Errorf("job %s of automatic move intent %d not found", ids.FormatJobID(h.JobID), h.IntentID)
	}
	var intent *placementintent.Intent
	if job.CLIResourceOverrides != nil {
		intent = job.CLIResourceOverrides.HostPlacementIntent
	}
	if intent == nil {
		return conflictAutomaticStep(h, AutomaticMoveActionQualifyCutover,
			"the job no longer carries its host placement intent; cutover cannot be qualified"), nil
	}
	now := deps.Now()
	policy := poolMovePolicy(deps.DB, deps.Constraints(ctx, job))
	result, err := EvaluatePlacementGate(ctx, PlacementGateInput{
		Intent:  intent,
		JobID:   ids.FormatJobID(h.JobID),
		Command: job.Command,
		Host:    h.TargetHost,
		Now:     now,
		Policy:  policy,
		Qualify: deps.Qualify,
		Recheck: automaticCutoverRecheck(deps.DB, h, policy),
	})
	if err != nil {
		return pendingAutomaticStep(h, AutomaticMoveActionQualifyCutover, "cutover qualification could not be evaluated; destination stays held", err), nil
	}
	if result.Decision != PlacementAdmit {
		return pendingAutomaticStep(h, AutomaticMoveActionQualifyCutover, fmt.Sprintf(
			"destination qualification is %s, not current; destination stays held: %s", result.Decision, strings.Join(result.Reasons, "; ")), nil), nil
	}
	qualification, err := automaticMoveQualification(h.JobID, h.SourceHost, h.TargetHost, now, result)
	if err != nil {
		return AutomaticMoveStep{}, err
	}
	out, err := db.ConfirmAutomaticMoveCutover(ctx, deps.DB, h.Binding(), qualification, now)
	if errors.Is(err, db.ErrAutomaticMoveQualificationInvalid) {
		return pendingAutomaticStep(h, AutomaticMoveActionConfirmCutover, "cutover qualification is not valid; destination stays held", err), nil
	}
	if err != nil {
		return AutomaticMoveStep{}, fmt.Errorf("confirm automatic move %d cutover: %w", h.IntentID, err)
	}
	return outcomeAutomaticStep(h, AutomaticMoveActionConfirmCutover, out), nil
}

// automaticCutoverRecheck admits at cutover only while the handoff is still
// the same open, positively retired binding and the destination is known and
// not cordoned.
func automaticCutoverRecheck(database *sql.DB, h *db.AutomaticMoveHandoff, policy PlacementPolicyLookup) PlacementRecheck {
	return func(ctx context.Context, _ placementintent.Binding, host string) (PlacementRecheckResult, error) {
		current, err := db.GetAutomaticMoveHandoff(ctx, database, h.IntentID)
		if err != nil {
			return PlacementRecheckResult{}, fmt.Errorf("re-read automatic move handoff %d: %w", h.IntentID, err)
		}
		if current == nil {
			return PlacementRecheckResult{Decision: PlacementRefuse, Reasons: []string{"automatic handoff record is gone"}}, nil
		}
		if current.Binding() != h.Binding() || current.Phase != db.AutomaticMovePhaseSourceRetired || current.IntentState != db.MoveIntentStateOpen {
			return PlacementRecheckResult{Decision: PlacementRefuse, Reasons: []string{fmt.Sprintf(
				"automatic handoff is %s (intent %s), not an open positively retired handoff", current.Phase, current.IntentState)}}, nil
		}
		destination, err := policy(ctx, host)
		if err != nil {
			return PlacementRecheckResult{}, err
		}
		switch {
		case !destination.Known:
			return PlacementRecheckResult{Decision: PlacementUnknown, Reasons: []string{"destination cordon state not observed"}}, nil
		case destination.Cordoned:
			return PlacementRecheckResult{Decision: PlacementRefuse, Reasons: []string{"destination " + host + " is cordoned at cutover"}}, nil
		}
		return PlacementRecheckResult{Decision: PlacementAdmit}, nil
	}
}

// advanceAutomaticConfirmed records the exact released receipt, or publishes
// the exact release of the authoritative destination while it is still held.
func advanceAutomaticConfirmed(ctx context.Context, deps AutomaticMoveDeps, h *db.AutomaticMoveHandoff) (AutomaticMoveStep, error) {
	target, err := deps.ObserveMoveTargetAdmission(h.TargetHost, h.JobID, h.TargetRunID, h.IntentID, deps.ReceiverTimeout)
	if err != nil {
		return pendingAutomaticStep(h, AutomaticMoveActionPublishRelease, "destination receiver state is unknown; release not published", err), nil
	}
	if target.Released() {
		out, err := db.RecordAutomaticMoveTargetReleased(ctx, deps.DB, h.Binding(), automaticTargetReceipt(h, db.MoveAdmissionReleased, deps.Now()))
		if err != nil {
			return AutomaticMoveStep{}, fmt.Errorf("record automatic move %d released destination: %w", h.IntentID, err)
		}
		return outcomeAutomaticStep(h, AutomaticMoveActionRecordRelease, out), nil
	}
	if target.State != ops.MoveTargetAdmissionHeld {
		return pendingAutomaticStep(h, AutomaticMoveActionPublishRelease,
			"no exact hold receipt is observed for the confirmed destination; release not published", nil), nil
	}
	if err := deps.ReleaseMoveTarget(h.TargetHost, h.JobID, h.TargetRunID, h.IntentID, deps.ReceiverTimeout); err != nil {
		return pendingAutomaticStep(h, AutomaticMoveActionPublishRelease, "release was not published", err), nil
	}
	return pendingAutomaticStep(h, AutomaticMoveActionPublishRelease,
		"release published; awaiting the exact released receipt", nil), nil
}

// advanceAutomaticTargetCancellation drives the durable cancellation of the
// abandoned destination of a source_won or canceled handoff (including a
// user kill/cancel, which the ledger resolves to source_won) until the
// receiver's exact fence and runner absence are recorded.
func advanceAutomaticTargetCancellation(ctx context.Context, deps AutomaticMoveDeps, h *db.AutomaticMoveHandoff) (AutomaticMoveStep, error) {
	resolved := fmt.Sprintf("handoff resolved %s: %s", h.Phase, strings.TrimSpace(h.Resolution))
	if h.TargetRunID <= 0 || (h.TargetCancelFencedAt != nil && h.TargetCancelRunningAbsentAt != nil) {
		return newAutomaticStep(h, AutomaticMoveStepTerminal, AutomaticMoveActionNone, resolved), nil
	}
	cancellations, err := db.ListAutomaticMoveTargetCancellations(ctx, deps.DB, h.TargetHost)
	if err != nil {
		return AutomaticMoveStep{}, fmt.Errorf("list automatic move target cancellations on %s: %w", h.TargetHost, err)
	}
	var obligation *db.AutomaticMoveTargetCancellation
	for i := range cancellations {
		if cancellations[i].IntentID == h.IntentID {
			obligation = &cancellations[i]
			break
		}
	}
	if obligation == nil {
		return newAutomaticStep(h, AutomaticMoveStepTerminal, AutomaticMoveActionNone, resolved), nil
	}
	if err := surfaceAutomaticMoveEvent(deps, h, automaticMoveTargetCancelEvent, fmt.Sprintf(
		"automatic move intent %d %s; canceling destination run %d on %s", h.IntentID, resolved, h.TargetRunID, h.TargetHost)); err != nil {
		return AutomaticMoveStep{}, err
	}
	if err := deps.CancelMoveTarget(ctx, deps.DB, *obligation, deps.ReceiverTimeout); err != nil {
		return pendingAutomaticStep(h, AutomaticMoveActionCancelTarget, "destination cancellation is not observed", err), nil
	}
	current, err := db.GetAutomaticMoveHandoff(ctx, deps.DB, h.IntentID)
	if err != nil {
		return AutomaticMoveStep{}, fmt.Errorf("re-read automatic move handoff %d: %w", h.IntentID, err)
	}
	if current == nil {
		return AutomaticMoveStep{}, fmt.Errorf("move intent %d: %w", h.IntentID, ErrAutomaticMoveHandoffNotFound)
	}
	if current.TargetCancelFencedAt != nil && current.TargetCancelRunningAbsentAt != nil {
		return newAutomaticStep(current, AutomaticMoveStepTerminal, AutomaticMoveActionCancelTarget,
			"destination run fenced and absent; "+resolved), nil
	}
	return pendingAutomaticStep(current, AutomaticMoveActionCancelTarget,
		"destination cancellation published; awaiting the exact fence and runner absence", nil), nil
}

func cancelAutomaticHandoff(ctx context.Context, deps AutomaticMoveDeps, h *db.AutomaticMoveHandoff, reason string) (AutomaticMoveStep, error) {
	out, err := db.CancelAutomaticMoveHandoff(ctx, deps.DB, h.Binding(), reason, deps.Now())
	if err != nil {
		return AutomaticMoveStep{}, fmt.Errorf("cancel automatic move %d: %w", h.IntentID, err)
	}
	return outcomeAutomaticStep(h, AutomaticMoveActionCancelHandoff, out), nil
}

func recordAutomaticSourceStarted(ctx context.Context, deps AutomaticMoveDeps, h *db.AutomaticMoveHandoff, detail string) (AutomaticMoveStep, error) {
	out, err := db.RecordAutomaticMoveSourceStarted(ctx, deps.DB, h.Binding(), db.AutomaticMoveSourceStartEvidence{
		Host: h.SourceHost, JobID: h.JobID, RunID: h.SourceRunID,
		Kind: db.AutomaticMoveSourceStartObserved, ObservedAt: deps.Now(), Detail: detail,
	})
	if err != nil {
		return AutomaticMoveStep{}, fmt.Errorf("record automatic move %d source start: %w", h.IntentID, err)
	}
	return outcomeAutomaticStep(h, AutomaticMoveActionRecordSourceStart, out), nil
}

// escalateAutomaticMoveConflict surfaces a conflict as a job lifecycle event
// (deduplicated while its detail is unchanged) and an oplog line. It records
// nothing in the ledger: the held destination is retained for the operator.
func escalateAutomaticMoveConflict(deps AutomaticMoveDeps, h *db.AutomaticMoveHandoff, step AutomaticMoveStep) error {
	detail := fmt.Sprintf("automatic move intent %d (%s run %d -> %s run %d, phase %s) conflict at %s: %s; destination stays held, operator attention required",
		h.IntentID, h.SourceHost, h.SourceRunID, h.TargetHost, h.TargetRunID, step.Phase, step.Action, step.Reason)
	return surfaceAutomaticMoveEvent(deps, h, automaticMoveConflictEvent, detail)
}

func surfaceAutomaticMoveEvent(deps AutomaticMoveDeps, h *db.AutomaticMoveHandoff, kind, detail string) error {
	inserted, err := db.InsertLifecycleEventDedup(deps.DB, &db.LifecycleEvent{EventKind: kind, JobID: h.JobID, Detail: detail}, automaticMoveEventFreshness)
	if err != nil {
		return fmt.Errorf("record %s for job %s: %w", kind, ids.FormatJobID(h.JobID), err)
	}
	if inserted {
		oplog.LogJob(kind, h.JobID, h.TargetHost, oplog.WithDetail(detail))
	}
	return nil
}

// automaticTargetJob describes the destination attempt for dispatch: the
// job as recorded, placed on the target host with the exact destination run.
func automaticTargetJob(deps AutomaticMoveDeps, h *db.AutomaticMoveHandoff) (*db.Job, error) {
	job, err := deps.LoadJob(deps.DB, h.JobID)
	if err != nil {
		return nil, fmt.Errorf("read job %s: %w", ids.FormatJobID(h.JobID), err)
	}
	if job == nil {
		return nil, fmt.Errorf("job %s of automatic move intent %d not found", ids.FormatJobID(h.JobID), h.IntentID)
	}
	target := *job
	runID := h.TargetRunID
	target.Host = h.TargetHost
	target.Status = db.StatusQueued
	target.PendingStatus = nil
	target.LaunchID = nil
	target.LatestRunID = &runID
	return &target, nil
}

func automaticTargetReceipt(h *db.AutomaticMoveHandoff, state db.MoveAdmissionState, observedAt time.Time) db.MoveTargetAdmissionReceipt {
	return db.MoveTargetAdmissionReceipt{
		Host: h.TargetHost, JobID: h.JobID, RunID: h.TargetRunID, MoveIntentID: h.IntentID,
		State: state, ObservedAt: observedAt,
	}
}

// sourceCustodyOwnership maps a fresh exact source observation to the
// ownership DecideAutomaticHandoff consumes. Only the exact run queued with
// no fence or rejection is queued; anything short of that is unknown.
func sourceCustodyOwnership(observation ops.MoveTargetAdmissionObservation) ops.SourceOwnershipState {
	switch {
	case observation.Started:
		return ops.SourceOwnershipRunning
	case observation.Queued && !observation.Canceled && !observation.Rejected:
		return ops.SourceOwnershipQueued
	}
	return ops.SourceOwnershipUnknown
}

func ledgerRetirementOutcome(outcome ops.MoveSourceRetirementOutcome) (db.MoveSourceRetirementOutcome, bool) {
	switch outcome {
	case ops.MoveSourceRetirementRetired:
		return db.MoveSourceRetirementRetired, true
	case ops.MoveSourceRetirementSourceStarted:
		return db.MoveSourceRetirementSourceStarted, true
	case ops.MoveSourceRetirementAdmissionChanged:
		return db.MoveSourceRetirementAdmissionChanged, true
	case ops.MoveSourceRetirementUnknownAttempt:
		return db.MoveSourceRetirementUnknownAttempt, true
	}
	return "", false
}

func describeTargetObservation(observation ops.MoveTargetAdmissionObservation) string {
	return fmt.Sprintf("(receipt %s, queued=%t started=%t canceled=%t rejected=%t)",
		observation.State, observation.Queued, observation.Started, observation.Canceled, observation.Rejected)
}

func unixTimeOrZero(at *int64) time.Time {
	if at == nil {
		return time.Time{}
	}
	return time.Unix(*at, 0)
}

// automaticMoveQualificationEvidence is the JSON object the ledger stores
// verbatim as admission or cutover evidence: the placement gate's admit
// decision for one exact destination, with the request digest the SDK
// reported and the consumer echoed.
type automaticMoveQualificationEvidence struct {
	Decision      PlacementDecision `json:"decision"`
	Host          string            `json:"host"`
	RequestSHA256 string            `json:"request_sha256"`
	ValidUntil    time.Time         `json:"valid_until"`
	Reasons       []string          `json:"reasons,omitempty"`
}

// automaticMoveQualification binds an admitting gate result to the exact
// job and source/target hosts, valid from observedAt until the consumer
// proof's expiry.
func automaticMoveQualification(jobID int64, sourceHost, targetHost string, observedAt time.Time, result PlacementGateResult) (db.AutomaticMoveQualification, error) {
	if result.Decision != PlacementAdmit {
		return db.AutomaticMoveQualification{}, fmt.Errorf("placement gate decision %q is not an admission", result.Decision)
	}
	evidence, err := json.Marshal(automaticMoveQualificationEvidence{
		Decision:      result.Decision,
		Host:          result.Host,
		RequestSHA256: result.RequestSHA256,
		ValidUntil:    result.ValidUntil.UTC(),
		Reasons:       result.Reasons,
	})
	if err != nil {
		return db.AutomaticMoveQualification{}, fmt.Errorf("encode placement admission evidence: %w", err)
	}
	return db.AutomaticMoveQualification{
		JobID:      jobID,
		SourceHost: sourceHost,
		TargetHost: targetHost,
		ObservedAt: observedAt,
		ExpiresAt:  result.ValidUntil,
		Evidence:   evidence,
	}, nil
}
