package db

// Automatic-drain move handoff ledger (unreleased protocol 7).
//
// An automatic-drain MoveIntent (CutoverPolicy MoveCutoverAutomaticDrain) moves
// one exact queued inventory source attempt off a cordoned (draining) host to a
// different inventory host. Cordon is drain, not preemption: running source
// work is never touched, the destination is admitted first but HELD (it may
// not prepare or execute the model), and authority moves only after the
// source receiver positively reports that it fenced that exact pending
// attempt without starting it. Explicit manual moves keep their existing
// destination-first policy and kill-capable source stop.
//
// The ledger row (move_automatic_handoffs) is bound at creation to the intent,
// job, pinned source host/run, target host, the source cordon generation that
// opened the drain, and Main's validated original dual-placement admission
// evidence and expiry. Those fields are immutable; the target run is bound
// exactly once. The DB stores Main's evidence verbatim inside a versioned JSON
// envelope and never re-evaluates SDK credentials or placement policy.
//
// Phase invariants (CHECK constraints plus triggers in migration 00112):
//
//	target_pending   intent open; target attempt may be bound, not yet held.
//	target_held      exact receiver move_admissions{state=held} recorded.
//	retirement_armed fresh exact cordon ack (generation == bound generation)
//	                 plus exact queued custody; retirement_generation set. The
//	                 held target is retained: the intent may not be canceled.
//	source_retired   exact receiver outcome 'retired' for the armed identity.
//	                 The intent may not be canceled or obsoleted except by a
//	                 user kill/cancel or a job-owned source result.
//	source_unknown   receiver outcome 'unknown_attempt': operational wait.
//	confirmed        target authoritative, source abandoned; still held on the
//	                 receiver until release is acknowledged. Never resubmitted.
//	released         exact receiver move_admissions{state=released}. Terminal.
//	source_won       source start/completion decided before cutover; intent
//	                 obsoleted; target abandoned and listed for cancellation
//	                 even if it (counterfactually) started. Terminal.
//	canceled         handoff abandoned before retirement could apply; source
//	                 keeps authority; held target listed for cancellation.
//	                 Terminal.
//
// Main-facing API (all transitions are CAS-checked against the exact binding,
// phase, intent state and DB-visible source/target attempts inside one SQLite
// write transaction; callers perform every network observation outside it):
//
//	CreateMoveIntent(db, CreateMoveIntentParams{CutoverPolicy: MoveCutoverAutomaticDrain,
//	    AutomaticHandoff: &AutomaticHandoffOpening{...}})          -> intent + target_pending
//	CreateMoveTargetAttempt(db, intentID, jobID, targetHost, nil, StatusQueued)
//	                                                               -> binds target run
//	GetAutomaticMoveHandoff(ctx, db, intentID) (*AutomaticMoveHandoff, error)
//	RecordAutomaticMoveTargetHeld(ctx, db, AutomaticMoveBinding, MoveTargetAdmissionReceipt)
//	RecordAutomaticMoveSourceStarted(ctx, db, AutomaticMoveBinding, AutomaticMoveSourceStartEvidence)
//	ArmAutomaticMoveSourceRetirement(ctx, db, ArmAutomaticMoveSourceRetirementParams)
//	ListArmedAutomaticMoveSourceRetirements(ctx, db, sourceHost)
//	RecordAutomaticMoveRetirementPublished(ctx, db, AutomaticSourceRetirement, now)
//	RecordAutomaticMoveRetirementOutcome(ctx, db, AutomaticMoveBinding, MoveSourceRetirementReceipt)
//	ConfirmAutomaticMoveCutover(ctx, db, AutomaticMoveBinding, AutomaticMoveQualification, now)
//	ListConfirmedUnreleasedAutomaticMoveTargets(ctx, db, targetHost)
//	RecordAutomaticMoveTargetReleased(ctx, db, AutomaticMoveBinding, MoveTargetAdmissionReceipt)
//	CancelAutomaticMoveHandoff(ctx, db, AutomaticMoveBinding, reason, now)
//	ListPendingAutomaticMoveHandoffs(ctx, db)
//	ListAutomaticMoveTargetCancellations(ctx, db, targetHost)
//	RecordAutomaticMoveTargetCancelObservation(ctx, db, AutomaticMoveTargetCancellation, published, fenced, runningAbsent, now)
//
// Every transition returns a typed AutomaticMoveOutcome. Only an "applied"
// outcome performed the named transition; held/stale/conflict outcomes change
// nothing and are never fake successes. A missing receiver record is unknown
// and has no API: it never stands in for held, released, retired or no-start.

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

// automaticMoveRecordVersion versions both the ledger row and every JSON
// evidence envelope it stores.
const automaticMoveRecordVersion = 1

var (
	// ErrAutomaticMoveSourceStarted refuses an automatic handoff whose pinned
	// source has start evidence: the started source wins before any target
	// admission.
	ErrAutomaticMoveSourceStarted = errors.New("automatic move source has start evidence; source wins")
	// ErrAutomaticMoveSourceNotQueued refuses a source that is not exact,
	// open, queued, inventory-host custody.
	ErrAutomaticMoveSourceNotQueued = errors.New("automatic move source is not exact queued inventory custody")
	// ErrAutomaticMovePolicyChanged refuses an automatic handoff whose source
	// host does not hold the bound cordon generation.
	ErrAutomaticMovePolicyChanged = errors.New("automatic move source admission is not the bound cordon generation")
	// ErrAutomaticMoveCutoverHeld is a safe hold: generic confirmation never
	// moves automatic authority.
	ErrAutomaticMoveCutoverHeld = errors.New("automatic move cutover held until positive source retirement and current qualification")
	// ErrAutomaticMoveTargetRetained refuses a rollback/requeue/cancel that
	// would discard the held target once source retirement is armed or has
	// positively applied.
	ErrAutomaticMoveTargetRetained = errors.New("automatic move target retained: source retirement is armed or positive")
	// ErrAutomaticMoveSourceWon reports that destination admission durably
	// chose source_won because DB-visible evidence shows the source started.
	ErrAutomaticMoveSourceWon = errors.New("automatic move source won before destination admission")
	// ErrAutomaticMoveQualificationInvalid reports malformed or mis-bound
	// qualification evidence (distinct from a merely expired one).
	ErrAutomaticMoveQualificationInvalid = errors.New("automatic move qualification is invalid")
)

// AutomaticMovePhase is the single durable phase of an automatic handoff.
type AutomaticMovePhase string

const (
	AutomaticMovePhaseTargetPending   AutomaticMovePhase = "target_pending"
	AutomaticMovePhaseTargetHeld      AutomaticMovePhase = "target_held"
	AutomaticMovePhaseRetirementArmed AutomaticMovePhase = "retirement_armed"
	AutomaticMovePhaseSourceRetired   AutomaticMovePhase = "source_retired"
	AutomaticMovePhaseSourceUnknown   AutomaticMovePhase = "source_unknown"
	AutomaticMovePhaseConfirmed       AutomaticMovePhase = "confirmed"
	AutomaticMovePhaseReleased        AutomaticMovePhase = "released"
	AutomaticMovePhaseSourceWon       AutomaticMovePhase = "source_won"
	AutomaticMovePhaseCanceled        AutomaticMovePhase = "canceled"
)

// RetainsTarget reports whether the held target must survive any rollback:
// retirement is armed (outcome unknown) or positive, or cutover happened.
func (p AutomaticMovePhase) RetainsTarget() bool {
	switch p {
	case AutomaticMovePhaseRetirementArmed, AutomaticMovePhaseSourceRetired,
		AutomaticMovePhaseConfirmed, AutomaticMovePhaseReleased:
		return true
	}
	return false
}

// AutomaticMoveResult classifies a transition call.
type AutomaticMoveResult string

const (
	// AutomaticMoveApplied: this call performed the named transition.
	AutomaticMoveApplied AutomaticMoveResult = "applied"
	// AutomaticMoveAlreadyApplied: idempotent replay of a recorded fact.
	AutomaticMoveAlreadyApplied AutomaticMoveResult = "already_applied"
	// AutomaticMoveHeld: a safe hold; preconditions are not (yet) met and
	// nothing changed.
	AutomaticMoveHeld AutomaticMoveResult = "held"
	// AutomaticMoveSourceWon: start evidence durably chose source_won in this
	// call (intent obsoleted, target abandoned and listed for cancellation).
	AutomaticMoveSourceWon AutomaticMoveResult = "source_won"
	// AutomaticMoveCanceled: this call durably canceled the handoff before
	// retirement could apply (source keeps authority).
	AutomaticMoveCanceled AutomaticMoveResult = "canceled"
	// AutomaticMoveStale: the binding, phase, policy or intent changed
	// concurrently; nothing changed. Re-read the handoff.
	AutomaticMoveStale AutomaticMoveResult = "stale"
	// AutomaticMoveConflict: contradictory evidence; nothing changed. The
	// held target is retained and the conflict must be escalated.
	AutomaticMoveConflict AutomaticMoveResult = "conflict"
)

// AutomaticMoveOutcome is the typed result of a ledger transition.
type AutomaticMoveOutcome struct {
	Result AutomaticMoveResult
	// Phase is the handoff phase after the call.
	Phase  AutomaticMovePhase
	Reason string
}

func automaticOutcome(result AutomaticMoveResult, phase AutomaticMovePhase, reason string) AutomaticMoveOutcome {
	return AutomaticMoveOutcome{Result: result, Phase: phase, Reason: reason}
}

// AutomaticMoveQualification is Main's already-validated native destination
// qualification (SDK+consumer admission and current policy), bound to the
// exact job and source/target hosts with an explicit validity window. Evidence
// is stored verbatim (a JSON object) and never interpreted here; the DB only
// checks binding, window and expiry.
type AutomaticMoveQualification struct {
	JobID      int64
	SourceHost string
	TargetHost string
	ObservedAt time.Time
	ExpiresAt  time.Time
	Evidence   json.RawMessage
}

type automaticMoveQualificationRecord struct {
	Version    int             `json:"version"`
	JobID      int64           `json:"job_id"`
	SourceHost string          `json:"source_host"`
	TargetHost string          `json:"target_host"`
	ObservedAt int64           `json:"observed_at"`
	ExpiresAt  int64           `json:"expires_at"`
	Evidence   json.RawMessage `json:"evidence"`
}

// check validates the qualification against the exact binding. A malformed or
// mis-bound qualification is an error; an expired one reports expired=true.
func (q AutomaticMoveQualification) check(jobID int64, sourceHost, targetHost string, now time.Time) (expired bool, err error) {
	if q.JobID != jobID || q.SourceHost != sourceHost || q.TargetHost != targetHost {
		return false, fmt.Errorf("%w: bound to job %d %q->%q, want job %d %q->%q",
			ErrAutomaticMoveQualificationInvalid, q.JobID, q.SourceHost, q.TargetHost, jobID, sourceHost, targetHost)
	}
	if q.ObservedAt.IsZero() || q.ExpiresAt.IsZero() || q.ExpiresAt.Unix() <= q.ObservedAt.Unix() {
		return false, fmt.Errorf("%w: invalid validity window", ErrAutomaticMoveQualificationInvalid)
	}
	if q.ObservedAt.Unix() > now.Unix() {
		return false, fmt.Errorf("%w: observed after the evaluation time", ErrAutomaticMoveQualificationInvalid)
	}
	if err := validateAutomaticEvidenceObject(q.Evidence); err != nil {
		return false, err
	}
	return q.ExpiresAt.Unix() <= now.Unix(), nil
}

func (q AutomaticMoveQualification) record() ([]byte, error) {
	return json.Marshal(automaticMoveQualificationRecord{
		Version:    automaticMoveRecordVersion,
		JobID:      q.JobID,
		SourceHost: q.SourceHost,
		TargetHost: q.TargetHost,
		ObservedAt: q.ObservedAt.Unix(),
		ExpiresAt:  q.ExpiresAt.Unix(),
		Evidence:   json.RawMessage(strings.TrimSpace(string(q.Evidence))),
	})
}

func validateAutomaticEvidenceObject(raw json.RawMessage) error {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed[0] != '{' || !json.Valid([]byte(trimmed)) {
		return fmt.Errorf("%w: evidence must be a JSON object", ErrAutomaticMoveQualificationInvalid)
	}
	return nil
}

// AutomaticHandoffOpening binds a new automatic intent to the exact source
// cordon generation that opened the drain and to Main's original
// dual-placement admission qualification.
type AutomaticHandoffOpening struct {
	SourcePolicyGeneration int64
	Admission              AutomaticMoveQualification
}

// AutomaticMoveBinding is the exact immutable identity every transition is
// CAS-checked against. TargetRunID is 0 until the destination attempt exists.
// It maps to the protocol-7 wire identity: JobID -> job_id, SourceRunID or
// TargetRunID -> run_id, IntentID -> move_intent_id, SourcePolicyGeneration ->
// admission_generation.
type AutomaticMoveBinding struct {
	IntentID               int64
	JobID                  int64
	SourceHost             string
	SourceRunID            int64
	TargetHost             string
	TargetRunID            int64
	SourcePolicyGeneration int64
}

// AutomaticMoveHandoff is the durable ledger record.
type AutomaticMoveHandoff struct {
	IntentID               int64
	JobID                  int64
	SourceHost             string
	SourceRunID            int64
	TargetHost             string
	TargetRunID            int64
	SourcePolicyGeneration int64
	Phase                  AutomaticMovePhase
	PhaseChangedAt         int64
	CreatedAt              int64
	// AdmissionEvidence is the versioned envelope around Main's original
	// dual-placement admission evidence; AdmissionExpiresAt its expiry.
	AdmissionEvidence  json.RawMessage
	AdmissionExpiresAt int64
	TargetHeldAt       *int64
	// RetirementGeneration is the expected applied source cordon generation
	// of the armed conditional retirement (0 until armed).
	RetirementGeneration  int64
	RetirementArmedAt     *int64
	RetirementPublishedAt *int64
	RetirementOutcome     MoveSourceRetirementOutcome
	RetirementOutcomeAt   *int64
	SourceStartEvidence   json.RawMessage
	// CutoverEvidence is the envelope around the current qualification that
	// authorized cutover; CutoverExpiresAt its expiry.
	CutoverEvidence             json.RawMessage
	CutoverExpiresAt            *int64
	ConfirmedAt                 *int64
	TargetReleasedAt            *int64
	TargetCancelPublishedAt     *int64
	TargetCancelFencedAt        *int64
	TargetCancelRunningAbsentAt *int64
	Resolution                  string
	IntentState                 MoveIntentState
}

// Binding returns the exact identity for CAS-checked transitions.
func (h *AutomaticMoveHandoff) Binding() AutomaticMoveBinding {
	return AutomaticMoveBinding{
		IntentID:               h.IntentID,
		JobID:                  h.JobID,
		SourceHost:             h.SourceHost,
		SourceRunID:            h.SourceRunID,
		TargetHost:             h.TargetHost,
		TargetRunID:            h.TargetRunID,
		SourcePolicyGeneration: h.SourcePolicyGeneration,
	}
}

// MoveAdmissionState is the receiver's move_admissions state for an exact
// destination attempt.
type MoveAdmissionState string

const (
	MoveAdmissionHeld     MoveAdmissionState = "held"
	MoveAdmissionReleased MoveAdmissionState = "released"
)

// MoveTargetAdmissionReceipt is one exact receiver RunnerState.MoveAdmissions
// record (job_id/run_id/move_intent_id/state) observed fresh on Host.
type MoveTargetAdmissionReceipt struct {
	Host         string
	JobID        int64
	RunID        int64
	MoveIntentID int64
	State        MoveAdmissionState
	ObservedAt   time.Time
}

func (r MoveTargetAdmissionReceipt) checkFor(b AutomaticMoveBinding, want MoveAdmissionState) error {
	if r.State != want {
		return fmt.Errorf("move admission receipt state %q, want %q", r.State, want)
	}
	if r.ObservedAt.IsZero() || r.JobID <= 0 || r.RunID <= 0 || r.MoveIntentID <= 0 || r.Host == "" {
		return fmt.Errorf("move admission receipt has incomplete identity")
	}
	if b.TargetRunID <= 0 || r.Host != b.TargetHost || r.JobID != b.JobID || r.RunID != b.TargetRunID || r.MoveIntentID != b.IntentID {
		return fmt.Errorf("move admission receipt %s job %d run %d intent %d does not carry the bound target identity",
			r.Host, r.JobID, r.RunID, r.MoveIntentID)
	}
	return nil
}

// MoveSourceRetirementOutcome is the receiver's move_source_retirements
// outcome for an exact retire_queued_move_source identity.
type MoveSourceRetirementOutcome string

const (
	// MoveSourceRetirementRetired: the exact pending attempt was fenced
	// without starting while the receiver held the exact cordon generation.
	MoveSourceRetirementRetired MoveSourceRetirementOutcome = "retired"
	// MoveSourceRetirementSourceStarted: the source had started; it was
	// preserved (never killed, signaled or preempted).
	MoveSourceRetirementSourceStarted MoveSourceRetirementOutcome = "source_started"
	// MoveSourceRetirementAdmissionChanged: uncordon/new generation raced;
	// nothing was retired.
	MoveSourceRetirementAdmissionChanged MoveSourceRetirementOutcome = "admission_changed"
	// MoveSourceRetirementUnknownAttempt: the receiver cannot establish the
	// exact attempt's ownership or start state; nothing was retired.
	MoveSourceRetirementUnknownAttempt MoveSourceRetirementOutcome = "unknown_attempt"
)

func (o MoveSourceRetirementOutcome) valid() bool {
	switch o {
	case MoveSourceRetirementRetired, MoveSourceRetirementSourceStarted,
		MoveSourceRetirementAdmissionChanged, MoveSourceRetirementUnknownAttempt:
		return true
	}
	return false
}

// MoveSourceRetirementReceipt is one exact receiver
// RunnerState.MoveSourceRetirements record observed fresh on Host.
type MoveSourceRetirementReceipt struct {
	Host                string
	JobID               int64
	RunID               int64
	MoveIntentID        int64
	AdmissionGeneration int64
	Outcome             MoveSourceRetirementOutcome
	ObservedAt          time.Time
}

// AutomaticMoveSourceStartKind names positive source-start evidence.
type AutomaticMoveSourceStartKind string

const (
	AutomaticMoveSourceStartObserved           AutomaticMoveSourceStartKind = "started"
	AutomaticMoveSourceStartRecoveredOwnership AutomaticMoveSourceStartKind = "recovered_ownership"
	AutomaticMoveSourceStartDescendant         AutomaticMoveSourceStartKind = "descendant"
)

// AutomaticMoveSourceStartEvidence is positive, exact evidence that the pinned
// source attempt started (including recovered ownership or live descendants).
// Unknown observations are not evidence and must not be reported here.
type AutomaticMoveSourceStartEvidence struct {
	Host       string
	JobID      int64
	RunID      int64
	Kind       AutomaticMoveSourceStartKind
	ObservedAt time.Time
	Detail     string
}

type automaticMoveSourceStartRecord struct {
	Version    int    `json:"version"`
	Host       string `json:"host"`
	JobID      int64  `json:"job_id"`
	RunID      int64  `json:"run_id"`
	Kind       string `json:"kind"`
	ObservedAt int64  `json:"observed_at"`
	Detail     string `json:"detail,omitempty"`
}

// AutomaticMoveSourceCustody is a fresh receiver observation of the exact
// pinned source attempt. Queued is true only when the receiver positively
// reports that exact attempt pending and unstarted.
type AutomaticMoveSourceCustody struct {
	Host       string
	JobID      int64
	RunID      int64
	Queued     bool
	ObservedAt time.Time
}

// ArmAutomaticMoveSourceRetirementParams carries the fresh evidence that may
// arm conditional source retirement.
type ArmAutomaticMoveSourceRetirementParams struct {
	Binding AutomaticMoveBinding
	// AdmissionGeneration is the expected applied source cordon generation;
	// it must equal the bound SourcePolicyGeneration.
	AdmissionGeneration int64
	Custody             AutomaticMoveSourceCustody
	// MaxEvidenceAge bounds how old the cordon acknowledgment observation and
	// the custody observation may be at Now.
	MaxEvidenceAge time.Duration
	Now            time.Time
}

// AutomaticMoveTargetCancellation is a durable obligation to cancel the
// destination attempt of a source_won or canceled automatic handoff. Unlike
// the manual cloud retraction (ListAbandonedMoveTargetCancelAttempts, which
// only covers unstarted targets), it is listed even when the target already
// started: automatic source-wins cancels the destination unconditionally.
type AutomaticMoveTargetCancellation struct {
	IntentID        int64
	Host            string
	JobID           int64
	RunID           int64
	Phase           AutomaticMovePhase
	TargetStarted   bool
	PublishedAt     *int64
	FencedAt        *int64
	RunningAbsentAt *int64
}

// --- reads ------------------------------------------------------------------

const automaticMoveHandoffSelect = `SELECT h.intent_id, h.job_id, h.source_host, h.source_run_id, h.target_host, h.target_run_id,
	h.source_policy_generation, h.phase, h.phase_changed_at, h.created_at, h.admission_evidence, h.admission_expires_at,
	h.target_held_at, h.retirement_generation, h.retirement_armed_at, h.retirement_published_at, h.retirement_outcome,
	h.retirement_outcome_at, h.source_start_evidence, h.cutover_evidence, h.cutover_expires_at, h.confirmed_at,
	h.target_released_at, h.target_cancel_published_at, h.target_cancel_fenced_at, h.target_cancel_running_absent_at,
	h.resolution, mi.state
  FROM move_automatic_handoffs h
  JOIN move_intents mi ON mi.id = h.intent_id`

func automaticMoveNullablePtr(v sql.NullInt64) *int64 {
	if !v.Valid {
		return nil
	}
	out := v.Int64
	return &out
}

func scanAutomaticMoveHandoff(s rowScanner) (*AutomaticMoveHandoff, error) {
	var h AutomaticMoveHandoff
	var targetRun, heldAt, retirementGeneration, armedAt, publishedAt, outcomeAt, cutoverExpires, confirmedAt,
		releasedAt, cancelPublished, cancelFenced, cancelAbsent sql.NullInt64
	var phase, intentState, admission string
	var outcome, startEvidence, cutoverEvidence sql.NullString
	if err := s.Scan(&h.IntentID, &h.JobID, &h.SourceHost, &h.SourceRunID, &h.TargetHost, &targetRun,
		&h.SourcePolicyGeneration, &phase, &h.PhaseChangedAt, &h.CreatedAt, &admission, &h.AdmissionExpiresAt,
		&heldAt, &retirementGeneration, &armedAt, &publishedAt, &outcome,
		&outcomeAt, &startEvidence, &cutoverEvidence, &cutoverExpires, &confirmedAt,
		&releasedAt, &cancelPublished, &cancelFenced, &cancelAbsent,
		&h.Resolution, &intentState); err != nil {
		return nil, err
	}
	h.TargetRunID = targetRun.Int64
	h.Phase = AutomaticMovePhase(phase)
	h.IntentState = MoveIntentState(intentState)
	h.AdmissionEvidence = json.RawMessage(admission)
	h.TargetHeldAt = automaticMoveNullablePtr(heldAt)
	h.RetirementGeneration = retirementGeneration.Int64
	h.RetirementArmedAt = automaticMoveNullablePtr(armedAt)
	h.RetirementPublishedAt = automaticMoveNullablePtr(publishedAt)
	h.RetirementOutcome = MoveSourceRetirementOutcome(outcome.String)
	h.RetirementOutcomeAt = automaticMoveNullablePtr(outcomeAt)
	if startEvidence.Valid {
		h.SourceStartEvidence = json.RawMessage(startEvidence.String)
	}
	if cutoverEvidence.Valid {
		h.CutoverEvidence = json.RawMessage(cutoverEvidence.String)
	}
	h.CutoverExpiresAt = automaticMoveNullablePtr(cutoverExpires)
	h.ConfirmedAt = automaticMoveNullablePtr(confirmedAt)
	h.TargetReleasedAt = automaticMoveNullablePtr(releasedAt)
	h.TargetCancelPublishedAt = automaticMoveNullablePtr(cancelPublished)
	h.TargetCancelFencedAt = automaticMoveNullablePtr(cancelFenced)
	h.TargetCancelRunningAbsentAt = automaticMoveNullablePtr(cancelAbsent)
	return &h, nil
}

func loadAutomaticMoveHandoffTx(q dbExecer, intentID int64) (*AutomaticMoveHandoff, error) {
	h, err := scanAutomaticMoveHandoff(q.QueryRow(automaticMoveHandoffSelect+` WHERE h.intent_id = ?`, intentID))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return h, err
}

// GetAutomaticMoveHandoff returns the ledger record for intentID, or nil when
// the intent is not an automatic-drain intent.
func GetAutomaticMoveHandoff(ctx context.Context, database *sql.DB, intentID int64) (*AutomaticMoveHandoff, error) {
	h, err := scanAutomaticMoveHandoff(database.QueryRowContext(ctx, automaticMoveHandoffSelect+` WHERE h.intent_id = ?`, intentID))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return h, err
}

func listAutomaticMoveHandoffs(ctx context.Context, database *sql.DB, where string, args ...any) ([]AutomaticMoveHandoff, error) {
	rows, err := database.QueryContext(ctx, automaticMoveHandoffSelect+` WHERE `+where+` ORDER BY h.intent_id`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []AutomaticMoveHandoff
	for rows.Next() {
		h, err := scanAutomaticMoveHandoff(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *h)
	}
	return out, rows.Err()
}

// ListPendingAutomaticMoveHandoffs returns every handoff that still needs
// orchestration before cutover (target_pending, target_held,
// retirement_armed, source_retired, source_unknown). It is the crash/restart
// resume set: no phase is inferred from process memory.
func ListPendingAutomaticMoveHandoffs(ctx context.Context, database *sql.DB) ([]AutomaticMoveHandoff, error) {
	return listAutomaticMoveHandoffs(ctx, database,
		`h.phase IN ('target_pending', 'target_held', 'retirement_armed', 'source_retired', 'source_unknown')`)
}

// ListConfirmedUnreleasedAutomaticMoveTargets returns confirmed handoffs whose
// authoritative target is still held on the receiver. Main retries the exact
// release_move_attempt until RecordAutomaticMoveTargetReleased; a confirmed,
// held target is never rerun or resubmitted. An empty targetHost lists all.
func ListConfirmedUnreleasedAutomaticMoveTargets(ctx context.Context, database *sql.DB, targetHost string) ([]AutomaticMoveHandoff, error) {
	return listAutomaticMoveHandoffs(ctx, database,
		`h.phase = 'confirmed' AND (? = '' OR h.target_host = ?)`, targetHost, targetHost)
}

// ListAutomaticMoveTargetCancellations returns destination attempts of
// source_won/canceled handoffs whose cancellation has not been observed as
// fenced and running-absent on the target receiver, including targets that
// already started. An empty targetHost lists all.
func ListAutomaticMoveTargetCancellations(ctx context.Context, database *sql.DB, targetHost string) ([]AutomaticMoveTargetCancellation, error) {
	rows, err := database.QueryContext(ctx, `
		SELECT h.intent_id, h.target_host, h.job_id, h.target_run_id, h.phase,
		       CASE WHEN `+automaticSourceStartedPredicate("ta")+` THEN 1 ELSE 0 END,
		       h.target_cancel_published_at, h.target_cancel_fenced_at, h.target_cancel_running_absent_at
		  FROM move_automatic_handoffs h
		  JOIN job_attempts ta ON ta.id = h.target_run_id
		 WHERE h.phase IN ('source_won', 'canceled')
		   AND h.target_run_id IS NOT NULL
		   AND (h.target_cancel_fenced_at IS NULL OR h.target_cancel_running_absent_at IS NULL)
		   AND (? = '' OR h.target_host = ?)
		 ORDER BY h.intent_id`, targetHost, targetHost)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []AutomaticMoveTargetCancellation
	for rows.Next() {
		var c AutomaticMoveTargetCancellation
		var phase string
		var started int
		var published, fenced, absent sql.NullInt64
		if err := rows.Scan(&c.IntentID, &c.Host, &c.JobID, &c.RunID, &phase, &started, &published, &fenced, &absent); err != nil {
			return nil, err
		}
		c.Phase = AutomaticMovePhase(phase)
		c.TargetStarted = started == 1
		c.PublishedAt = automaticMoveNullablePtr(published)
		c.FencedAt = automaticMoveNullablePtr(fenced)
		c.RunningAbsentAt = automaticMoveNullablePtr(absent)
		out = append(out, c)
	}
	return out, rows.Err()
}

// RecordAutomaticMoveTargetCancelObservation records only positive, exact
// target-cancellation evidence for a listed obligation. Publication is not a
// fence and a fence is not runner absence; unknown closes nothing.
func RecordAutomaticMoveTargetCancelObservation(ctx context.Context, database *sql.DB, c AutomaticMoveTargetCancellation, publication, fence, runningAbsent bool, now time.Time) error {
	if c.IntentID <= 0 || c.JobID <= 0 || c.RunID <= 0 || c.Host == "" {
		return fmt.Errorf("invalid automatic move target cancellation identity")
	}
	if runningAbsent && !fence && c.FencedAt == nil {
		return fmt.Errorf("target runner absence without observed exact fence")
	}
	if !publication && !fence && !runningAbsent {
		return nil
	}
	at := now.Unix()
	_, err := database.ExecContext(ctx, `
		UPDATE move_automatic_handoffs
		   SET target_cancel_published_at = CASE WHEN ? THEN COALESCE(target_cancel_published_at, ?) ELSE target_cancel_published_at END,
		       target_cancel_fenced_at = CASE WHEN ? THEN COALESCE(target_cancel_fenced_at, ?) ELSE target_cancel_fenced_at END,
		       target_cancel_running_absent_at = CASE WHEN ? AND (target_cancel_fenced_at IS NOT NULL OR ?) THEN COALESCE(target_cancel_running_absent_at, ?) ELSE target_cancel_running_absent_at END
		 WHERE intent_id = ? AND target_host = ? AND job_id = ? AND target_run_id = ?
		   AND phase IN ('source_won', 'canceled')`,
		publication, at, fence, at, runningAbsent, fence, at,
		c.IntentID, c.Host, c.JobID, c.RunID)
	return err
}

// --- DB-visible attempt evidence ---------------------------------------------

// automaticSourceStartedPredicate is positive DB-visible start evidence for
// the attempt aliased a: a recorded start, a started/terminal job-owned status,
// or the worker's own runtime start clock.
func automaticSourceStartedPredicate(a string) string {
	return "COALESCE(" + a + ".start_time, 0) > 0" +
		" OR " + a + ".status IN ('starting', 'running', 'paused', 'completed', 'failed')" +
		" OR COALESCE(CAST(json_extract(CASE WHEN json_valid(" + a + ".job_metadata) THEN " + a + ".job_metadata END, '$.runtime.start_time') AS INTEGER), 0) > 0"
}

type automaticSourceState int

const (
	automaticSourceExactQueued automaticSourceState = iota
	automaticSourceStarted
	automaticSourceClosedUnstarted
)

// automaticSourceStateTx classifies the pinned source attempt. Start
// evidence always wins over every other classification.
func automaticSourceStateTx(q dbExecer, jobID, runID int64, host string) (automaticSourceState, error) {
	var started int
	var status, attemptHost string
	var endTime, abandonedAt, launchID sql.NullInt64
	err := q.QueryRow(`
		SELECT CASE WHEN `+automaticSourceStartedPredicate("sa")+` THEN 1 ELSE 0 END,
		       sa.status, sa.host, sa.end_time, sa.abandoned_at, sa.launch_id
		  FROM job_attempts sa
		 WHERE sa.id = ? AND sa.job_id = ?`, runID, jobID).
		Scan(&started, &status, &attemptHost, &endTime, &abandonedAt, &launchID)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, fmt.Errorf("automatic move source attempt %d of job %d not found", runID, jobID)
	}
	if err != nil {
		return 0, err
	}
	if started == 1 {
		return automaticSourceStarted, nil
	}
	if launchID.Valid || strings.TrimSpace(attemptHost) != host {
		return 0, fmt.Errorf("automatic move source attempt %d no longer matches pinned inventory host %q", runID, host)
	}
	if endTime.Valid || abandonedAt.Valid || status != StatusQueued {
		return automaticSourceClosedUnstarted, nil
	}
	return automaticSourceExactQueued, nil
}

// requireAutomaticTargetAttemptTx verifies the bound destination attempt's
// identity and reports whether it is still a viable cutover target.
func requireAutomaticTargetAttemptTx(q dbExecer, h *AutomaticMoveHandoff) (viable bool, reason string, err error) {
	if h.TargetRunID <= 0 {
		return false, "destination attempt not bound", nil
	}
	var host, status string
	var moveIntent, abandoned, launch, endTime sql.NullInt64
	if err := q.QueryRow(`
		SELECT host, status, move_intent_id, abandoned_at, launch_id, end_time
		  FROM job_attempts WHERE id = ? AND job_id = ?`, h.TargetRunID, h.JobID).
		Scan(&host, &status, &moveIntent, &abandoned, &launch, &endTime); err != nil {
		return false, "", fmt.Errorf("read automatic move target attempt %d: %w", h.TargetRunID, err)
	}
	if strings.TrimSpace(host) != h.TargetHost || launch.Valid || !moveIntent.Valid || moveIntent.Int64 != h.IntentID {
		return false, "", fmt.Errorf("automatic move target attempt %d no longer matches intent %d on %q", h.TargetRunID, h.IntentID, h.TargetHost)
	}
	if abandoned.Valid {
		return false, "destination attempt abandoned", nil
	}
	if endTime.Valid && status != StatusCompleted && status != StatusFailed {
		return false, "destination attempt closed without a job-owned result (status=" + status + ")", nil
	}
	return true, "", nil
}

// automaticMoveTargetRetainedTx reports whether an open automatic intent's
// target must survive a rollback. A missing ledger row is not evidence of
// safety and is an error.
func automaticMoveTargetRetainedTx(q dbExecer, intentID int64) (bool, AutomaticMovePhase, error) {
	var phase string
	err := q.QueryRow(`SELECT phase FROM move_automatic_handoffs WHERE intent_id = ?`, intentID).Scan(&phase)
	if errors.Is(err, sql.ErrNoRows) {
		return false, "", fmt.Errorf("automatic move intent %d has no handoff record", intentID)
	}
	if err != nil {
		return false, "", err
	}
	p := AutomaticMovePhase(phase)
	return p.RetainsTarget(), p, nil
}

// automaticSourceWonTx durably chooses source_won from a pre-retirement phase:
// the ledger phase first (so move_intents_automatic_cutover_guard sees the
// decision), then the target abandonment and intent obsoletion. It reports
// false when the phase changed concurrently.
func automaticSourceWonTx(q dbExecer, h *AutomaticMoveHandoff, at int64, resolution string, evidence []byte) (bool, error) {
	var evidenceArg any
	if evidence != nil {
		evidenceArg = string(evidence)
	}
	res, err := q.Exec(`
		UPDATE move_automatic_handoffs
		   SET phase = ?, phase_changed_at = ?, resolution = ?,
		       source_start_evidence = COALESCE(?, source_start_evidence)
		 WHERE intent_id = ? AND phase = ?`,
		string(AutomaticMovePhaseSourceWon), at, resolution, evidenceArg, h.IntentID, string(h.Phase))
	if err != nil {
		return false, fmt.Errorf("record automatic move source won: %w", err)
	}
	if n, err := res.RowsAffected(); err != nil || n != 1 {
		return false, err
	}
	if h.TargetRunID > 0 {
		intentID := h.IntentID
		if err := AbandonAttempt(q, h.TargetRunID, AttemptAbandonedMoveSourceWon, &intentID); err != nil {
			return false, fmt.Errorf("abandon automatic move target: %w", err)
		}
	}
	if _, err := q.Exec(
		`UPDATE move_intents SET state = ?, resolved_at = ?, resolution = ? WHERE id = ? AND state = 'open'`,
		string(MoveIntentStateObsoleted), at, resolution, h.IntentID,
	); err != nil {
		return false, fmt.Errorf("obsolete automatic move intent: %w", err)
	}
	return true, nil
}

// automaticCancelTx durably cancels a handoff from a phase that does not
// retain the target: ledger first, then target abandonment and intent cancel.
func automaticCancelTx(q dbExecer, h *AutomaticMoveHandoff, at int64, resolution string) (bool, error) {
	res, err := q.Exec(`
		UPDATE move_automatic_handoffs
		   SET phase = ?, phase_changed_at = ?, resolution = ?
		 WHERE intent_id = ? AND phase = ?`,
		string(AutomaticMovePhaseCanceled), at, resolution, h.IntentID, string(h.Phase))
	if err != nil {
		return false, fmt.Errorf("record automatic move cancel: %w", err)
	}
	if n, err := res.RowsAffected(); err != nil || n != 1 {
		return false, err
	}
	if h.TargetRunID > 0 {
		intentID := h.IntentID
		if err := AbandonAttempt(q, h.TargetRunID, AttemptAbandonedMoveDestinationRejected, &intentID); err != nil {
			return false, fmt.Errorf("abandon automatic move target: %w", err)
		}
	}
	if _, err := q.Exec(
		`UPDATE move_intents SET state = ?, resolved_at = ?, resolution = ? WHERE id = ? AND state = 'open'`,
		string(MoveIntentStateCanceled), at, resolution, h.IntentID,
	); err != nil {
		return false, fmt.Errorf("cancel automatic move intent: %w", err)
	}
	return true, nil
}

// --- constructor helpers (called by CreateMoveIntent / CreateMoveTargetAttempt) -

func validateAutomaticMoveOpeningParams(p CreateMoveIntentParams, targetHost string) error {
	if p.AutomaticHandoff == nil {
		return fmt.Errorf("automatic drain move requires source policy generation and admission evidence")
	}
	if p.TargetKind != MoveTargetExisting || targetHost == "" || p.TargetLaunchID != nil || IsLaunchHost(targetHost) {
		return fmt.Errorf("automatic drain move requires an existing inventory target host")
	}
	if p.TargetAttemptID != nil || strings.TrimSpace(p.TargetRequestID) != "" {
		return fmt.Errorf("automatic drain move target attempt is bound only by CreateMoveTargetAttempt")
	}
	if p.AutomaticHandoff.SourcePolicyGeneration <= 0 {
		return fmt.Errorf("automatic drain move requires a positive source policy generation")
	}
	return nil
}

// checkAutomaticMoveOpeningTx enforces exact still-queued inventory source
// custody, the bound source cordon generation, an uncordoned distinct target
// and an unexpired original admission. It returns the admission envelope.
func checkAutomaticMoveOpeningTx(tx *sql.Tx, p CreateMoveIntentParams, sourceRunID int64, sourceHost, targetHost string, now time.Time) ([]byte, error) {
	if IsLaunchHost(sourceHost) {
		return nil, fmt.Errorf("%w: source host %q is not an inventory host", ErrAutomaticMoveSourceNotQueued, sourceHost)
	}
	if sourceHost == targetHost {
		return nil, fmt.Errorf("automatic drain target host %q is the source host", targetHost)
	}
	opening := p.AutomaticHandoff
	expired, err := opening.Admission.check(p.JobID, sourceHost, targetHost, now)
	if err != nil {
		return nil, err
	}
	if expired {
		return nil, fmt.Errorf("%w: original admission expired", ErrAutomaticMoveQualificationInvalid)
	}
	state, err := automaticSourceStateTx(tx, p.JobID, sourceRunID, sourceHost)
	if err != nil {
		return nil, err
	}
	switch state {
	case automaticSourceStarted:
		return nil, fmt.Errorf("job %d source attempt %d: %w", p.JobID, sourceRunID, ErrAutomaticMoveSourceStarted)
	case automaticSourceClosedUnstarted:
		return nil, fmt.Errorf("job %d source attempt %d: %w", p.JobID, sourceRunID, ErrAutomaticMoveSourceNotQueued)
	}
	var requested sql.NullString
	var tombstoned int
	if err := tx.QueryRow(`SELECT requested_status, COALESCE(tombstoned, 0) FROM jobs WHERE id = ?`, p.JobID).Scan(&requested, &tombstoned); err != nil {
		return nil, fmt.Errorf("read automatic move job %d: %w", p.JobID, err)
	}
	switch requested.String {
	case StatusCanceled, StatusKilled, StatusDraft, StatusSkipped:
		return nil, fmt.Errorf("job %d requested %s: %w", p.JobID, requested.String, ErrAutomaticMoveSourceNotQueued)
	}
	if tombstoned != 0 {
		return nil, fmt.Errorf("job %d tombstoned: %w", p.JobID, ErrAutomaticMoveSourceNotQueued)
	}
	var generation int64
	var cordoned int
	err = tx.QueryRow(`SELECT generation, cordoned FROM inventory_host_admission WHERE host = ?`, sourceHost).Scan(&generation, &cordoned)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("source host %q has no cordon policy: %w", sourceHost, ErrAutomaticMovePolicyChanged)
	}
	if err != nil {
		return nil, err
	}
	if cordoned == 0 || generation != opening.SourcePolicyGeneration {
		return nil, fmt.Errorf("source host %q policy generation %d cordoned=%t, bound generation %d: %w",
			sourceHost, generation, cordoned != 0, opening.SourcePolicyGeneration, ErrAutomaticMovePolicyChanged)
	}
	var targetCordoned bool
	if err := tx.QueryRow(`
		SELECT EXISTS(SELECT 1 FROM execution_targets WHERE kind = 'inventory_host' AND host = ? AND cordoned = 1)
		    OR EXISTS(SELECT 1 FROM inventory_host_admission WHERE host = ? AND cordoned = 1)`,
		targetHost, targetHost).Scan(&targetCordoned); err != nil {
		return nil, err
	}
	if targetCordoned {
		return nil, fmt.Errorf("automatic drain target host %q is cordoned", targetHost)
	}
	return opening.Admission.record()
}

// checkAutomaticMoveTargetAdmissionTx admits exactly one queued destination
// attempt on the pinned target host while the handoff is target_pending. It
// reports sourceWon after durably recording source_won when the pinned
// source has DB-visible start evidence; the caller must commit and refuse.
func checkAutomaticMoveTargetAdmissionTx(tx *sql.Tx, intentID int64, host string, cloudInstanceID *int64, status string) (bool, error) {
	h, err := loadAutomaticMoveHandoffTx(tx, intentID)
	if err != nil {
		return false, err
	}
	if h == nil {
		return false, fmt.Errorf("automatic move intent %d has no handoff record", intentID)
	}
	if cloudInstanceID != nil || strings.TrimSpace(host) != h.TargetHost {
		return false, fmt.Errorf("automatic move intent %d admits only its pinned inventory target %q", intentID, h.TargetHost)
	}
	if status != StatusQueued {
		return false, fmt.Errorf("automatic move target attempt must be queued, got %q", status)
	}
	if h.Phase != AutomaticMovePhaseTargetPending || h.TargetRunID != 0 {
		return false, fmt.Errorf("automatic move intent %d already bound target attempt %d (phase %s)", intentID, h.TargetRunID, h.Phase)
	}
	state, err := automaticSourceStateTx(tx, h.JobID, h.SourceRunID, h.SourceHost)
	if err != nil {
		return false, err
	}
	switch state {
	case automaticSourceStarted:
		won, err := automaticSourceWonTx(tx, h, time.Now().Unix(), MoveIntentResolutionAutomaticSourceStarted, nil)
		if err != nil {
			return false, err
		}
		if !won {
			return false, fmt.Errorf("automatic move intent %d changed concurrently", intentID)
		}
		return true, nil
	case automaticSourceClosedUnstarted:
		return false, fmt.Errorf("job %d source attempt %d: %w", h.JobID, h.SourceRunID, ErrAutomaticMoveSourceNotQueued)
	}
	return false, nil
}

// --- transitions ---------------------------------------------------------------

func runAutomaticMoveTx(ctx context.Context, database *sql.DB, op string, fn func(tx *sql.Tx) (AutomaticMoveOutcome, error)) (AutomaticMoveOutcome, error) {
	var out AutomaticMoveOutcome
	err := retryWriteTxOnDatabaseLocked(ctx, database, op, func(tx *sql.Tx) error {
		var err error
		out, err = fn(tx)
		return err
	})
	if err != nil {
		return AutomaticMoveOutcome{}, err
	}
	return out, nil
}

// beginAutomaticMoveTx loads the record and checks the exact binding. A
// non-nil outcome means the caller must return it unchanged.
func beginAutomaticMoveTx(q dbExecer, b AutomaticMoveBinding) (*AutomaticMoveHandoff, *AutomaticMoveOutcome, error) {
	h, err := loadAutomaticMoveHandoffTx(q, b.IntentID)
	if err != nil {
		return nil, nil, err
	}
	if h == nil {
		return nil, nil, fmt.Errorf("move intent %d has no automatic handoff record", b.IntentID)
	}
	if h.Binding() != b {
		out := automaticOutcome(AutomaticMoveStale, h.Phase, "binding does not match the current handoff identity")
		return h, &out, nil
	}
	return h, nil, nil
}

// RecordAutomaticMoveTargetHeld records the receiver's exact held queue
// acceptance (move_admissions{state=held}) for the bound destination attempt:
// target_pending -> target_held. If the pinned source already has DB-visible
// start evidence, source_won is chosen instead. Callers must reobserve the
// source after this returns applied and before arming retirement.
func RecordAutomaticMoveTargetHeld(ctx context.Context, database *sql.DB, binding AutomaticMoveBinding, receipt MoveTargetAdmissionReceipt) (AutomaticMoveOutcome, error) {
	if err := receipt.checkFor(binding, MoveAdmissionHeld); err != nil {
		return AutomaticMoveOutcome{}, err
	}
	at := receipt.ObservedAt.Unix()
	return runAutomaticMoveTx(ctx, database, "record automatic move target held", func(tx *sql.Tx) (AutomaticMoveOutcome, error) {
		h, done, err := beginAutomaticMoveTx(tx, binding)
		if err != nil || done != nil {
			return derefAutomaticOutcome(done), err
		}
		switch h.Phase {
		case AutomaticMovePhaseTargetPending:
		case AutomaticMovePhaseSourceWon, AutomaticMovePhaseCanceled:
			return automaticOutcome(AutomaticMoveStale, h.Phase, "handoff already resolved"), nil
		default:
			return automaticOutcome(AutomaticMoveAlreadyApplied, h.Phase, "held acceptance already recorded"), nil
		}
		if h.IntentState != MoveIntentStateOpen {
			return automaticOutcome(AutomaticMoveStale, h.Phase, "intent no longer open"), nil
		}
		if viable, reason, err := requireAutomaticTargetAttemptTx(tx, h); err != nil {
			return AutomaticMoveOutcome{}, err
		} else if !viable {
			return automaticOutcome(AutomaticMoveConflict, h.Phase, reason), nil
		}
		state, err := automaticSourceStateTx(tx, h.JobID, h.SourceRunID, h.SourceHost)
		if err != nil {
			return AutomaticMoveOutcome{}, err
		}
		if state == automaticSourceStarted {
			won, err := automaticSourceWonTx(tx, h, at, MoveIntentResolutionAutomaticSourceStarted, nil)
			if err != nil || !won {
				return automaticOutcome(AutomaticMoveStale, h.Phase, "handoff changed concurrently"), err
			}
			return automaticOutcome(AutomaticMoveSourceWon, AutomaticMovePhaseSourceWon, "source started before held acceptance was recorded"), nil
		}
		res, err := tx.Exec(`
			UPDATE move_automatic_handoffs
			   SET phase = ?, target_held_at = ?, phase_changed_at = ?
			 WHERE intent_id = ? AND phase = ? AND target_run_id = ?`,
			string(AutomaticMovePhaseTargetHeld), at, at, h.IntentID, string(AutomaticMovePhaseTargetPending), binding.TargetRunID)
		if err != nil {
			return AutomaticMoveOutcome{}, err
		}
		if n, err := res.RowsAffected(); err != nil || n != 1 {
			return automaticOutcome(AutomaticMoveStale, h.Phase, "handoff changed concurrently"), err
		}
		return automaticOutcome(AutomaticMoveApplied, AutomaticMovePhaseTargetHeld, ""), nil
	})
}

func derefAutomaticOutcome(o *AutomaticMoveOutcome) AutomaticMoveOutcome {
	if o == nil {
		return AutomaticMoveOutcome{}
	}
	return *o
}

// RecordAutomaticMoveSourceStarted records positive source-start evidence
// (including recovered ownership or descendants). Before positive retirement
// the source wins durably: intent obsoleted, target abandoned and listed for
// cancellation even if it started. After positive retirement or cutover the
// evidence contradicts the receiver's retirement record: the call reports a
// conflict and changes nothing (the held target is retained).
func RecordAutomaticMoveSourceStarted(ctx context.Context, database *sql.DB, binding AutomaticMoveBinding, evidence AutomaticMoveSourceStartEvidence) (AutomaticMoveOutcome, error) {
	switch evidence.Kind {
	case AutomaticMoveSourceStartObserved, AutomaticMoveSourceStartRecoveredOwnership, AutomaticMoveSourceStartDescendant:
	default:
		return AutomaticMoveOutcome{}, fmt.Errorf("unknown automatic move source start kind %q", evidence.Kind)
	}
	if evidence.ObservedAt.IsZero() || evidence.Host != binding.SourceHost || evidence.JobID != binding.JobID || evidence.RunID != binding.SourceRunID {
		return AutomaticMoveOutcome{}, fmt.Errorf("source start evidence does not carry the bound source identity")
	}
	record, err := json.Marshal(automaticMoveSourceStartRecord{
		Version: automaticMoveRecordVersion, Host: evidence.Host, JobID: evidence.JobID, RunID: evidence.RunID,
		Kind: string(evidence.Kind), ObservedAt: evidence.ObservedAt.Unix(), Detail: evidence.Detail,
	})
	if err != nil {
		return AutomaticMoveOutcome{}, err
	}
	at := evidence.ObservedAt.Unix()
	return runAutomaticMoveTx(ctx, database, "record automatic move source started", func(tx *sql.Tx) (AutomaticMoveOutcome, error) {
		h, done, err := beginAutomaticMoveTx(tx, binding)
		if err != nil || done != nil {
			return derefAutomaticOutcome(done), err
		}
		switch h.Phase {
		case AutomaticMovePhaseTargetPending, AutomaticMovePhaseTargetHeld, AutomaticMovePhaseRetirementArmed, AutomaticMovePhaseSourceUnknown:
			if h.IntentState != MoveIntentStateOpen {
				return automaticOutcome(AutomaticMoveStale, h.Phase, "intent no longer open"), nil
			}
			won, err := automaticSourceWonTx(tx, h, at, MoveIntentResolutionAutomaticSourceStarted+" ("+string(evidence.Kind)+")", record)
			if err != nil || !won {
				return automaticOutcome(AutomaticMoveStale, h.Phase, "handoff changed concurrently"), err
			}
			return automaticOutcome(AutomaticMoveSourceWon, AutomaticMovePhaseSourceWon, string(evidence.Kind)), nil
		case AutomaticMovePhaseSourceWon:
			return automaticOutcome(AutomaticMoveAlreadyApplied, h.Phase, "source already won"), nil
		case AutomaticMovePhaseCanceled:
			return automaticOutcome(AutomaticMoveStale, h.Phase, "handoff canceled; source already authoritative"), nil
		case AutomaticMovePhaseSourceRetired:
			return automaticOutcome(AutomaticMoveConflict, h.Phase, "start evidence contradicts the exact retirement receipt; target retained"), nil
		default:
			return automaticOutcome(AutomaticMoveConflict, h.Phase, "start evidence after cutover"), nil
		}
	})
}

// ArmAutomaticMoveSourceRetirement arms conditional queued-source retirement
// (target_held -> retirement_armed) only on a fresh exact acknowledgment of
// the bound source cordon generation and fresh exact queued custody, with the
// DB-visible source still exact queued. The returned retirement is the exact
// retire_queued_move_source identity to publish. An uncordon or start may
// still race after arming; the receiver condition is what decides.
func ArmAutomaticMoveSourceRetirement(ctx context.Context, database *sql.DB, p ArmAutomaticMoveSourceRetirementParams) (AutomaticMoveOutcome, *AutomaticSourceRetirement, error) {
	b := p.Binding
	if b.TargetRunID <= 0 || p.AdmissionGeneration <= 0 || p.MaxEvidenceAge <= 0 || p.Now.IsZero() {
		return AutomaticMoveOutcome{}, nil, fmt.Errorf("arm automatic source retirement requires a bound target, generation, evidence age and time")
	}
	c := p.Custody
	if c.ObservedAt.IsZero() || c.Host != b.SourceHost || c.JobID != b.JobID || c.RunID != b.SourceRunID {
		return AutomaticMoveOutcome{}, nil, fmt.Errorf("source custody observation does not carry the bound source identity")
	}
	now := p.Now.Unix()
	maxAge := int64(p.MaxEvidenceAge / time.Second)
	if maxAge < 1 {
		maxAge = 1
	}
	fresh := func(at int64) bool { return at <= now && now-at <= maxAge }
	var retirement *AutomaticSourceRetirement
	out, err := runAutomaticMoveTx(ctx, database, "arm automatic move source retirement", func(tx *sql.Tx) (AutomaticMoveOutcome, error) {
		retirement = nil
		h, done, err := beginAutomaticMoveTx(tx, b)
		if err != nil || done != nil {
			return derefAutomaticOutcome(done), err
		}
		switch h.Phase {
		case AutomaticMovePhaseTargetHeld:
		case AutomaticMovePhaseRetirementArmed:
			if h.RetirementGeneration != p.AdmissionGeneration {
				return automaticOutcome(AutomaticMoveStale, h.Phase, "armed for a different generation"), nil
			}
			retirement = automaticRetirementFor(h)
			return automaticOutcome(AutomaticMoveAlreadyApplied, h.Phase, "retirement already armed"), nil
		case AutomaticMovePhaseSourceRetired, AutomaticMovePhaseConfirmed, AutomaticMovePhaseReleased:
			return automaticOutcome(AutomaticMoveAlreadyApplied, h.Phase, "source already retired"), nil
		case AutomaticMovePhaseTargetPending:
			return automaticOutcome(AutomaticMoveHeld, h.Phase, "destination held acceptance not recorded"), nil
		case AutomaticMovePhaseSourceUnknown:
			return automaticOutcome(AutomaticMoveHeld, h.Phase, "receiver reported unknown_attempt; operational wait"), nil
		default:
			return automaticOutcome(AutomaticMoveStale, h.Phase, "handoff already resolved"), nil
		}
		if h.IntentState != MoveIntentStateOpen {
			return automaticOutcome(AutomaticMoveStale, h.Phase, "intent no longer open"), nil
		}
		if p.AdmissionGeneration != h.SourcePolicyGeneration {
			return automaticOutcome(AutomaticMoveHeld, h.Phase, "expected admission generation differs from the bound source policy generation"), nil
		}
		if !c.Queued {
			return automaticOutcome(AutomaticMoveHeld, h.Phase, "receiver custody does not show the exact pending source"), nil
		}
		if !fresh(c.ObservedAt.Unix()) {
			return automaticOutcome(AutomaticMoveHeld, h.Phase, "source custody observation is not fresh"), nil
		}
		var generation, acknowledged int64
		var cordoned int
		var observation string
		var observedAt sql.NullInt64
		err = tx.QueryRow(`
			SELECT generation, cordoned, acknowledged_generation, observation, observed_at
			  FROM inventory_host_admission WHERE host = ?`, h.SourceHost).
			Scan(&generation, &cordoned, &acknowledged, &observation, &observedAt)
		if errors.Is(err, sql.ErrNoRows) {
			return automaticOutcome(AutomaticMoveHeld, h.Phase, "source admission policy changed"), nil
		}
		if err != nil {
			return AutomaticMoveOutcome{}, err
		}
		if cordoned == 0 || generation != h.SourcePolicyGeneration {
			return automaticOutcome(AutomaticMoveHeld, h.Phase, "source admission policy changed"), nil
		}
		if acknowledged != generation || HostAdmissionObservation(observation) != HostAdmissionObservationObserved ||
			!observedAt.Valid || !fresh(observedAt.Int64) {
			return automaticOutcome(AutomaticMoveHeld, h.Phase, "no fresh exact cordon acknowledgment"), nil
		}
		if viable, reason, err := requireAutomaticTargetAttemptTx(tx, h); err != nil {
			return AutomaticMoveOutcome{}, err
		} else if !viable {
			return automaticOutcome(AutomaticMoveConflict, h.Phase, reason), nil
		}
		state, err := automaticSourceStateTx(tx, h.JobID, h.SourceRunID, h.SourceHost)
		if err != nil {
			return AutomaticMoveOutcome{}, err
		}
		switch state {
		case automaticSourceStarted:
			won, err := automaticSourceWonTx(tx, h, now, MoveIntentResolutionAutomaticSourceStarted, nil)
			if err != nil || !won {
				return automaticOutcome(AutomaticMoveStale, h.Phase, "handoff changed concurrently"), err
			}
			return automaticOutcome(AutomaticMoveSourceWon, AutomaticMovePhaseSourceWon, "source started before retirement was armed"), nil
		case automaticSourceClosedUnstarted:
			return automaticOutcome(AutomaticMoveHeld, h.Phase, "source attempt is not exact queued in the database"), nil
		}
		res, err := tx.Exec(`
			UPDATE move_automatic_handoffs
			   SET phase = ?, retirement_generation = ?, retirement_armed_at = ?, phase_changed_at = ?
			 WHERE intent_id = ? AND phase = ?`,
			string(AutomaticMovePhaseRetirementArmed), h.SourcePolicyGeneration, now, now,
			h.IntentID, string(AutomaticMovePhaseTargetHeld))
		if err != nil {
			return AutomaticMoveOutcome{}, err
		}
		if n, err := res.RowsAffected(); err != nil || n != 1 {
			return automaticOutcome(AutomaticMoveStale, h.Phase, "handoff changed concurrently"), err
		}
		h.Phase = AutomaticMovePhaseRetirementArmed
		h.RetirementGeneration = h.SourcePolicyGeneration
		h.RetirementArmedAt = &now
		retirement = automaticRetirementFor(h)
		return automaticOutcome(AutomaticMoveApplied, AutomaticMovePhaseRetirementArmed, ""), nil
	})
	if err != nil {
		return AutomaticMoveOutcome{}, nil, err
	}
	return out, retirement, nil
}

func automaticRetirementFor(h *AutomaticMoveHandoff) *AutomaticSourceRetirement {
	r := &AutomaticSourceRetirement{
		IntentID:            h.IntentID,
		Host:                h.SourceHost,
		JobID:               h.JobID,
		RunID:               h.SourceRunID,
		AdmissionGeneration: h.RetirementGeneration,
		PublishedAt:         h.RetirementPublishedAt,
	}
	if h.RetirementArmedAt != nil {
		r.ArmedAt = *h.RetirementArmedAt
	}
	return r
}

// RecordAutomaticMoveRetirementOutcome consumes the receiver's exact
// move_source_retirements record for the armed identity:
//
//	retired           -> source_retired (only a retired receipt may lead to cutover)
//	source_started    -> source_won (source preserved, target canceled)
//	admission_changed -> canceled (nothing retired; source keeps authority)
//	unknown_attempt   -> source_unknown (operational wait; never cutover)
//
// A missing record has no API and stays unknown. A receipt contradicting a
// recorded outcome is a conflict and changes nothing.
func RecordAutomaticMoveRetirementOutcome(ctx context.Context, database *sql.DB, binding AutomaticMoveBinding, receipt MoveSourceRetirementReceipt) (AutomaticMoveOutcome, error) {
	if !receipt.Outcome.valid() {
		return AutomaticMoveOutcome{}, fmt.Errorf("unknown move source retirement outcome %q", receipt.Outcome)
	}
	if receipt.ObservedAt.IsZero() || receipt.Host != binding.SourceHost || receipt.JobID != binding.JobID ||
		receipt.RunID != binding.SourceRunID || receipt.MoveIntentID != binding.IntentID ||
		receipt.AdmissionGeneration != binding.SourcePolicyGeneration || receipt.AdmissionGeneration <= 0 {
		return AutomaticMoveOutcome{}, fmt.Errorf("move source retirement receipt does not carry the bound source identity and generation")
	}
	at := receipt.ObservedAt.Unix()
	return runAutomaticMoveTx(ctx, database, "record automatic move retirement outcome", func(tx *sql.Tx) (AutomaticMoveOutcome, error) {
		h, done, err := beginAutomaticMoveTx(tx, binding)
		if err != nil || done != nil {
			return derefAutomaticOutcome(done), err
		}
		switch h.Phase {
		case AutomaticMovePhaseRetirementArmed:
		case AutomaticMovePhaseTargetPending, AutomaticMovePhaseTargetHeld:
			return automaticOutcome(AutomaticMoveStale, h.Phase, "retirement not armed"), nil
		default:
			if h.RetirementOutcome == receipt.Outcome ||
				(h.Phase == AutomaticMovePhaseSourceWon && receipt.Outcome == MoveSourceRetirementSourceStarted) {
				return automaticOutcome(AutomaticMoveAlreadyApplied, h.Phase, "outcome already recorded"), nil
			}
			return automaticOutcome(AutomaticMoveConflict, h.Phase, "receipt contradicts the recorded handoff state"), nil
		}
		if h.IntentState != MoveIntentStateOpen || h.RetirementGeneration != receipt.AdmissionGeneration {
			return automaticOutcome(AutomaticMoveStale, h.Phase, "armed retirement changed"), nil
		}
		switch receipt.Outcome {
		case MoveSourceRetirementRetired:
			state, err := automaticSourceStateTx(tx, h.JobID, h.SourceRunID, h.SourceHost)
			if err != nil {
				return AutomaticMoveOutcome{}, err
			}
			if state == automaticSourceStarted {
				return automaticOutcome(AutomaticMoveConflict, h.Phase, "retired receipt contradicts database start evidence"), nil
			}
			res, err := tx.Exec(`
				UPDATE move_automatic_handoffs
				   SET phase = ?, retirement_outcome = ?, retirement_outcome_at = ?, phase_changed_at = ?
				 WHERE intent_id = ? AND phase = ? AND retirement_generation = ?`,
				string(AutomaticMovePhaseSourceRetired), string(receipt.Outcome), at, at,
				h.IntentID, string(AutomaticMovePhaseRetirementArmed), receipt.AdmissionGeneration)
			if err != nil {
				return AutomaticMoveOutcome{}, err
			}
			if n, err := res.RowsAffected(); err != nil || n != 1 {
				return automaticOutcome(AutomaticMoveStale, h.Phase, "handoff changed concurrently"), err
			}
			return automaticOutcome(AutomaticMoveApplied, AutomaticMovePhaseSourceRetired, ""), nil
		case MoveSourceRetirementSourceStarted:
			if _, err := tx.Exec(`
				UPDATE move_automatic_handoffs
				   SET retirement_outcome = ?, retirement_outcome_at = ?
				 WHERE intent_id = ? AND phase = ?`,
				string(receipt.Outcome), at, h.IntentID, string(AutomaticMovePhaseRetirementArmed)); err != nil {
				return AutomaticMoveOutcome{}, err
			}
			won, err := automaticSourceWonTx(tx, h, at, "receiver reported the exact source started; source wins", nil)
			if err != nil || !won {
				return automaticOutcome(AutomaticMoveStale, h.Phase, "handoff changed concurrently"), err
			}
			return automaticOutcome(AutomaticMoveSourceWon, AutomaticMovePhaseSourceWon, "receiver reported source_started"), nil
		case MoveSourceRetirementAdmissionChanged:
			if _, err := tx.Exec(`
				UPDATE move_automatic_handoffs
				   SET retirement_outcome = ?, retirement_outcome_at = ?
				 WHERE intent_id = ? AND phase = ?`,
				string(receipt.Outcome), at, h.IntentID, string(AutomaticMovePhaseRetirementArmed)); err != nil {
				return AutomaticMoveOutcome{}, err
			}
			canceled, err := automaticCancelTx(tx, h, at, "receiver reported admission_changed before retirement; source keeps authority")
			if err != nil || !canceled {
				return automaticOutcome(AutomaticMoveStale, h.Phase, "handoff changed concurrently"), err
			}
			return automaticOutcome(AutomaticMoveCanceled, AutomaticMovePhaseCanceled, "receiver reported admission_changed"), nil
		default: // MoveSourceRetirementUnknownAttempt
			res, err := tx.Exec(`
				UPDATE move_automatic_handoffs
				   SET phase = ?, retirement_outcome = ?, retirement_outcome_at = ?, phase_changed_at = ?
				 WHERE intent_id = ? AND phase = ?`,
				string(AutomaticMovePhaseSourceUnknown), string(receipt.Outcome), at, at,
				h.IntentID, string(AutomaticMovePhaseRetirementArmed))
			if err != nil {
				return AutomaticMoveOutcome{}, err
			}
			if n, err := res.RowsAffected(); err != nil || n != 1 {
				return automaticOutcome(AutomaticMoveStale, h.Phase, "handoff changed concurrently"), err
			}
			return automaticOutcome(AutomaticMoveHeld, AutomaticMovePhaseSourceUnknown, "receiver reported unknown_attempt; operational wait"), nil
		}
	})
}

// ConfirmAutomaticMoveCutover is the only path that makes an automatic
// target authoritative: source_retired -> confirmed, requiring the exact
// binding, an open intent, a current (unexpired, exactly bound) destination
// qualification, no DB-visible source start, and a viable bound target. The
// source attempt is abandoned by this intent in the same transaction; it is
// never stopped with a kill-capable command. The target stays held on the
// receiver until RecordAutomaticMoveTargetReleased.
func ConfirmAutomaticMoveCutover(ctx context.Context, database *sql.DB, binding AutomaticMoveBinding, current AutomaticMoveQualification, now time.Time) (AutomaticMoveOutcome, error) {
	if binding.TargetRunID <= 0 || now.IsZero() {
		return AutomaticMoveOutcome{}, fmt.Errorf("automatic cutover requires a bound target and time")
	}
	at := now.Unix()
	return runAutomaticMoveTx(ctx, database, "confirm automatic move cutover", func(tx *sql.Tx) (AutomaticMoveOutcome, error) {
		h, done, err := beginAutomaticMoveTx(tx, binding)
		if err != nil || done != nil {
			return derefAutomaticOutcome(done), err
		}
		switch h.Phase {
		case AutomaticMovePhaseSourceRetired:
		case AutomaticMovePhaseConfirmed, AutomaticMovePhaseReleased:
			return automaticOutcome(AutomaticMoveAlreadyApplied, h.Phase, "cutover already confirmed"), nil
		case AutomaticMovePhaseSourceWon, AutomaticMovePhaseCanceled:
			return automaticOutcome(AutomaticMoveStale, h.Phase, "handoff already resolved"), nil
		default:
			return automaticOutcome(AutomaticMoveHeld, h.Phase, "cutover requires a positive exact source retirement"), nil
		}
		if h.IntentState != MoveIntentStateOpen {
			return automaticOutcome(AutomaticMoveStale, h.Phase, "intent no longer open"), nil
		}
		expired, err := current.check(h.JobID, h.SourceHost, h.TargetHost, now)
		if err != nil {
			return AutomaticMoveOutcome{}, err
		}
		if expired {
			return automaticOutcome(AutomaticMoveHeld, h.Phase, "current destination qualification expired"), nil
		}
		state, err := automaticSourceStateTx(tx, h.JobID, h.SourceRunID, h.SourceHost)
		if err != nil {
			return AutomaticMoveOutcome{}, err
		}
		if state == automaticSourceStarted {
			return automaticOutcome(AutomaticMoveConflict, h.Phase, "database start evidence contradicts the retirement receipt"), nil
		}
		if viable, reason, err := requireAutomaticTargetAttemptTx(tx, h); err != nil {
			return AutomaticMoveOutcome{}, err
		} else if !viable {
			return automaticOutcome(AutomaticMoveConflict, h.Phase, reason), nil
		}
		record, err := current.record()
		if err != nil {
			return AutomaticMoveOutcome{}, err
		}
		res, err := tx.Exec(`
			UPDATE move_automatic_handoffs
			   SET cutover_evidence = ?, cutover_expires_at = ?
			 WHERE intent_id = ? AND phase = ?`,
			string(record), current.ExpiresAt.Unix(), h.IntentID, string(AutomaticMovePhaseSourceRetired))
		if err != nil {
			return AutomaticMoveOutcome{}, err
		}
		if n, err := res.RowsAffected(); err != nil || n != 1 {
			return automaticOutcome(AutomaticMoveStale, h.Phase, "handoff changed concurrently"), err
		}
		source := sql.NullInt64{Int64: h.SourceRunID, Valid: true}
		if err := confirmMoveTargetAcceptedTx(tx, h.IntentID, source, "automatic drain cutover to host "+h.TargetHost, at); err != nil {
			return AutomaticMoveOutcome{}, err
		}
		if _, err := tx.Exec(`
			UPDATE move_automatic_handoffs
			   SET phase = ?, confirmed_at = ?, phase_changed_at = ?
			 WHERE intent_id = ? AND phase = ?`,
			string(AutomaticMovePhaseConfirmed), at, at, h.IntentID, string(AutomaticMovePhaseSourceRetired)); err != nil {
			return AutomaticMoveOutcome{}, err
		}
		var state2 string
		if err := tx.QueryRow(`SELECT state FROM move_intents WHERE id = ?`, h.IntentID).Scan(&state2); err != nil {
			return AutomaticMoveOutcome{}, err
		}
		if MoveIntentState(state2) != MoveIntentStateConfirmed {
			return AutomaticMoveOutcome{}, fmt.Errorf("automatic move intent %d did not confirm (state %s)", h.IntentID, state2)
		}
		return automaticOutcome(AutomaticMoveApplied, AutomaticMovePhaseConfirmed, ""), nil
	})
}

// RecordAutomaticMoveTargetReleased records the receiver's exact
// move_admissions{state=released} for a confirmed target: confirmed ->
// released. It is idempotent; a release observed before cutover is a
// conflict and records nothing.
func RecordAutomaticMoveTargetReleased(ctx context.Context, database *sql.DB, binding AutomaticMoveBinding, receipt MoveTargetAdmissionReceipt) (AutomaticMoveOutcome, error) {
	if err := receipt.checkFor(binding, MoveAdmissionReleased); err != nil {
		return AutomaticMoveOutcome{}, err
	}
	at := receipt.ObservedAt.Unix()
	return runAutomaticMoveTx(ctx, database, "record automatic move target released", func(tx *sql.Tx) (AutomaticMoveOutcome, error) {
		h, done, err := beginAutomaticMoveTx(tx, binding)
		if err != nil || done != nil {
			return derefAutomaticOutcome(done), err
		}
		switch h.Phase {
		case AutomaticMovePhaseConfirmed:
		case AutomaticMovePhaseReleased:
			return automaticOutcome(AutomaticMoveAlreadyApplied, h.Phase, "release already recorded"), nil
		case AutomaticMovePhaseSourceWon, AutomaticMovePhaseCanceled:
			return automaticOutcome(AutomaticMoveStale, h.Phase, "handoff already resolved"), nil
		default:
			return automaticOutcome(AutomaticMoveConflict, h.Phase, "destination reported released before cutover"), nil
		}
		res, err := tx.Exec(`
			UPDATE move_automatic_handoffs
			   SET phase = ?, target_released_at = ?, phase_changed_at = ?
			 WHERE intent_id = ? AND phase = ?`,
			string(AutomaticMovePhaseReleased), at, at, h.IntentID, string(AutomaticMovePhaseConfirmed))
		if err != nil {
			return AutomaticMoveOutcome{}, err
		}
		if n, err := res.RowsAffected(); err != nil || n != 1 {
			return automaticOutcome(AutomaticMoveStale, h.Phase, "handoff changed concurrently"), err
		}
		return automaticOutcome(AutomaticMoveApplied, AutomaticMovePhaseReleased, ""), nil
	})
}

// CancelAutomaticMoveHandoff abandons a handoff whose phase does not retain
// the target (target_pending, target_held, source_unknown): the held target is
// abandoned and listed for cancellation, the intent is canceled, and the
// source keeps authority. Once retirement is armed or positive, or after
// cutover, the call is a safe hold that changes nothing.
func CancelAutomaticMoveHandoff(ctx context.Context, database *sql.DB, binding AutomaticMoveBinding, reason string, now time.Time) (AutomaticMoveOutcome, error) {
	reason = strings.TrimSpace(reason)
	if reason == "" {
		reason = "automatic handoff canceled before source retirement"
	}
	if now.IsZero() {
		return AutomaticMoveOutcome{}, fmt.Errorf("cancel automatic handoff requires time")
	}
	at := now.Unix()
	return runAutomaticMoveTx(ctx, database, "cancel automatic move handoff", func(tx *sql.Tx) (AutomaticMoveOutcome, error) {
		h, done, err := beginAutomaticMoveTx(tx, binding)
		if err != nil || done != nil {
			return derefAutomaticOutcome(done), err
		}
		switch h.Phase {
		case AutomaticMovePhaseTargetPending, AutomaticMovePhaseTargetHeld, AutomaticMovePhaseSourceUnknown:
		case AutomaticMovePhaseCanceled:
			return automaticOutcome(AutomaticMoveAlreadyApplied, h.Phase, "handoff already canceled"), nil
		case AutomaticMovePhaseSourceWon:
			return automaticOutcome(AutomaticMoveStale, h.Phase, "source already won"), nil
		default:
			return automaticOutcome(AutomaticMoveHeld, h.Phase, ErrAutomaticMoveTargetRetained.Error()), nil
		}
		if h.IntentState != MoveIntentStateOpen {
			return automaticOutcome(AutomaticMoveStale, h.Phase, "intent no longer open"), nil
		}
		canceled, err := automaticCancelTx(tx, h, at, reason)
		if err != nil || !canceled {
			return automaticOutcome(AutomaticMoveStale, h.Phase, "handoff changed concurrently"), err
		}
		return automaticOutcome(AutomaticMoveCanceled, AutomaticMovePhaseCanceled, reason), nil
	})
}
