package orchestration

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/ops"
	"github.com/osteele/weft/internal/placementintent"
	"github.com/osteele/weft/internal/r2"
)

const (
	autoMoveSource = "host-alpha"
	autoMoveTarget = "host-beta"
)

// fakeMoveReceivers models the two protocol-7 receivers. A publication is
// only queued; deliver applies everything published, the way a runner
// consuming its command log would. Observations report exact receipts only
// for the exact identities the receivers hold.
type fakeMoveReceivers struct {
	t *testing.T

	jobID, sourceRun, targetRun, intentID int64

	// Injected observation failures.
	targetErr, sourceErr, retirementErr, refreshErr error

	// Destination receiver.
	heldPublications     int
	heldPublishedRun     int64
	heldPending          bool
	targetHeld           bool
	targetStarted        bool
	targetRejected       bool
	releasePublications  int
	releasePending       bool
	targetReleased       bool
	cancelCalls          int
	cancelPending        bool
	targetFenced         bool
	sourceCancelRequests int

	// Source receiver.
	sourceGeneration       int64
	sourceCordoned         bool
	sourceStarted          bool
	sourceRetiredFence     bool
	retirePublications     int
	retirePending          bool
	retirePendingGen       int64
	retireReceipt          ops.MoveSourceRetirementOutcome
	refreshCalls           int
	retirementObservations int
}

func (r *fakeMoveReceivers) deliver() {
	if r.heldPending {
		r.heldPending, r.targetHeld = false, true
	}
	if r.retirePending {
		r.retirePending = false
		switch {
		case r.sourceStarted:
			r.retireReceipt = ops.MoveSourceRetirementSourceStarted
		case !r.sourceCordoned || r.retirePendingGen != r.sourceGeneration:
			r.retireReceipt = ops.MoveSourceRetirementAdmissionChanged
		default:
			r.retireReceipt = ops.MoveSourceRetirementRetired
			r.sourceRetiredFence = true
		}
	}
	if r.releasePending {
		r.releasePending, r.targetReleased = false, true
	}
	if r.cancelPending {
		r.cancelPending, r.targetFenced = false, true
	}
}

func (r *fakeMoveReceivers) failAll(err error) {
	r.targetErr, r.sourceErr, r.retirementErr, r.refreshErr = err, err, err, err
}

func (r *fakeMoveReceivers) requireTargetHoldProtocol(host string, _ time.Duration) error {
	if host != autoMoveTarget {
		r.t.Errorf("hold protocol required of %s, want only the destination %s", host, autoMoveTarget)
	}
	return r.targetErr
}

func (r *fakeMoveReceivers) observeTarget(host string, jobID, runID, intentID int64, _ time.Duration) (ops.MoveTargetAdmissionObservation, error) {
	observation := ops.MoveTargetAdmissionObservation{Host: host, JobID: jobID, RunID: runID, MoveIntentID: intentID, State: ops.MoveTargetAdmissionUnknown}
	if r.targetErr != nil {
		return observation, r.targetErr
	}
	if host != autoMoveTarget || jobID != r.jobID || runID != r.targetRun {
		return observation, nil
	}
	observation.Started = r.targetStarted
	observation.Canceled = r.targetFenced
	observation.Rejected = r.targetRejected
	observation.Queued = r.targetHeld && !r.targetStarted && !r.targetFenced
	if r.targetHeld && intentID == r.intentID {
		observation.State = ops.MoveTargetAdmissionHeld
		if r.targetReleased {
			observation.State = ops.MoveTargetAdmissionReleased
		}
	}
	return observation, nil
}

func (r *fakeMoveReceivers) observeSource(host string, jobID, runID, intentID int64, _ time.Duration) (ops.MoveTargetAdmissionObservation, error) {
	observation := ops.MoveTargetAdmissionObservation{Host: host, JobID: jobID, RunID: runID, MoveIntentID: intentID, State: ops.MoveTargetAdmissionUnknown}
	if r.sourceErr != nil {
		return observation, r.sourceErr
	}
	if host != autoMoveSource || jobID != r.jobID || runID != r.sourceRun {
		return observation, nil
	}
	observation.Started = r.sourceStarted
	observation.Canceled = r.sourceRetiredFence
	observation.Queued = !r.sourceStarted && !r.sourceRetiredFence
	return observation, nil
}

func (r *fakeMoveReceivers) publishHeld(_ *sql.DB, job *db.Job, intentID int64, _ time.Duration) error {
	if job.LatestRunID == nil {
		r.t.Fatalf("held add for job %d without a destination run", job.ID)
	}
	if r.targetRun == 0 && r.intentID == 0 {
		// A receiver learns the destination identity from the add it accepts.
		r.targetRun, r.intentID = *job.LatestRunID, intentID
	}
	if job.Host != autoMoveTarget || job.LatestRunID == nil || *job.LatestRunID != r.targetRun || intentID != r.intentID {
		r.t.Errorf("held add for host %s run %v intent %d, want %s run %d intent %d", job.Host, job.LatestRunID, intentID, autoMoveTarget, r.targetRun, r.intentID)
	}
	r.heldPublications++
	r.heldPublishedRun = *job.LatestRunID
	if !r.targetHeld {
		r.heldPending = true
	}
	return nil
}

func (r *fakeMoveReceivers) release(host string, jobID, runID, intentID int64, _ time.Duration) error {
	if r.targetErr != nil {
		return r.targetErr
	}
	if host != autoMoveTarget || jobID != r.jobID || runID != r.targetRun || intentID != r.intentID {
		r.t.Errorf("release for %s job %d run %d intent %d does not name the bound destination", host, jobID, runID, intentID)
	}
	r.releasePublications++
	r.releasePending = true
	return nil
}

func (r *fakeMoveReceivers) retire(host string, jobID, runID, intentID, generation int64, _ time.Duration) error {
	if r.retirementErr != nil {
		return r.retirementErr
	}
	if host != autoMoveSource || jobID != r.jobID || runID != r.sourceRun || intentID != r.intentID {
		r.t.Errorf("retirement for %s job %d run %d intent %d does not name the pinned source", host, jobID, runID, intentID)
	}
	if generation != r.sourceGeneration || !r.sourceCordoned {
		return fmt.Errorf("%w: receiver holds generation %d cordoned=%t", ops.ErrMoveSourceRetirementNotArmed, r.sourceGeneration, r.sourceCordoned)
	}
	r.retirePublications++
	r.retirePending, r.retirePendingGen = true, generation
	return nil
}

func (r *fakeMoveReceivers) observeRetirement(host string, jobID, runID, intentID, generation int64, _ time.Duration) (ops.MoveSourceRetirementObservation, error) {
	r.retirementObservations++
	observation := ops.MoveSourceRetirementObservation{
		Host: host, JobID: jobID, RunID: runID, MoveIntentID: intentID, AdmissionGeneration: generation,
		Outcome: ops.MoveSourceRetirementUnknown,
	}
	if r.retirementErr != nil {
		return observation, r.retirementErr
	}
	observation.SourceRunning = r.sourceStarted && r.retireReceipt == ""
	if r.retireReceipt != "" && host == autoMoveSource && runID == r.sourceRun && intentID == r.intentID {
		observation.Outcome = r.retireReceipt
	}
	return observation, nil
}

func (r *fakeMoveReceivers) cancelTarget(ctx context.Context, database *sql.DB, c db.AutomaticMoveTargetCancellation, _ time.Duration) error {
	r.cancelCalls++
	if c.Host != autoMoveTarget || c.RunID != r.targetRun {
		r.sourceCancelRequests++
		r.t.Errorf("cancellation addressed %s run %d, want only the destination %s run %d", c.Host, c.RunID, autoMoveTarget, r.targetRun)
	}
	if r.targetErr != nil {
		return r.targetErr
	}
	if r.targetFenced {
		return db.RecordAutomaticMoveTargetCancelObservation(ctx, database, c, false, true, true, time.Now())
	}
	r.cancelPending = true
	return db.RecordAutomaticMoveTargetCancelObservation(ctx, database, c, true, false, false, time.Now())
}

func (r *fakeMoveReceivers) refresh(ctx context.Context, database *sql.DB, host string, _ time.Duration) error {
	r.refreshCalls++
	if r.refreshErr != nil {
		return r.refreshErr
	}
	_, err := db.RecordInventoryHostAdmissionObservation(ctx, database, host, r.sourceGeneration, r.sourceCordoned, time.Now())
	return err
}

// automaticMoveFixture is one queued job on host-alpha with pool authority
// over host-alpha and host-beta, on a real database. Only the receivers, the
// SDK/consumer qualifier and the original-constraint evaluation are fakes;
// the gate, the ledger and the step machine are real. Every manual or
// kill-capable source path is replaced by a counter that must stay zero.
type automaticMoveFixture struct {
	t          *testing.T
	database   *sql.DB
	job        *db.Job
	generation int64
	receivers  *fakeMoveReceivers
	qualifyErr error
	qualified  int
	stops      int
}

func newAutomaticMoveFixture(t *testing.T) *automaticMoveFixture {
	t.Helper()
	return newAutomaticMoveFixtureWith(t, true, true)
}

func newAutomaticMoveFixtureWith(t *testing.T, cordon, acknowledge bool) *automaticMoveFixture {
	t.Helper()
	database := db.SetupTestDB(t)
	job := recordMoveReceiverJob(t, database, autoMoveSource)
	if err := db.UpsertInventoryExecutionTarget(database, autoMoveTarget); err != nil {
		t.Fatalf("register %s: %v", autoMoveTarget, err)
	}
	intent := testPlacementIntent(t)
	intent.Candidates = []string{autoMoveSource, autoMoveTarget}
	intent.CommandSHA256 = placementintent.CommandDigest(poolMoveCommand)
	intent.SDKRequest.Candidate.Host = autoMoveSource
	intent.SDKRequest.Binding.JobID = ids.FormatJobID(job.ID)
	if err := db.AttachHostPlacementIntent(context.Background(), database, job.ID, intent); err != nil {
		t.Fatalf("attach placement intent: %v", err)
	}
	f := &automaticMoveFixture{t: t, database: database}
	switch {
	case cordon && acknowledge:
		f.generation = cordonAndAcknowledge(t, database, autoMoveSource)
	case cordon:
		if err := db.SetInventoryExecutionTargetCordoned(database, autoMoveSource, true, "drain"); err != nil {
			t.Fatal(err)
		}
		admission, err := db.GetInventoryHostAdmission(context.Background(), database, autoMoveSource)
		if err != nil || admission == nil {
			t.Fatalf("cordon policy = %+v, %v", admission, err)
		}
		f.generation = admission.Generation
	}
	reloaded, err := db.GetJobByID(database, job.ID)
	if err != nil || reloaded == nil || reloaded.LatestRunID == nil {
		t.Fatalf("reload job: %+v, %v", reloaded, err)
	}
	f.job = reloaded
	f.receivers = &fakeMoveReceivers{
		t: t, jobID: job.ID, sourceRun: *reloaded.LatestRunID,
		sourceGeneration: f.generation, sourceCordoned: cordon,
	}

	previousQualifier, previousConstraints := DefaultPlacementQualifier, poolMoveConstraints
	previousStops, previousCancel, previousQueue := deliverMoveInventorySourceStops, sendMoveCancelAttempts, queueHostMoveJob
	previousAbsence := sourceAbsenceObserver
	t.Cleanup(func() {
		DefaultPlacementQualifier, poolMoveConstraints = previousQualifier, previousConstraints
		deliverMoveInventorySourceStops, sendMoveCancelAttempts, queueHostMoveJob = previousStops, previousCancel, previousQueue
		sourceAbsenceObserver = previousAbsence
	})
	// Source absence is not proven unless a test says so: the real observer
	// reads a live runner.
	sourceAbsenceObserver = func(string, int64, time.Duration) (bool, error) { return false, nil }
	DefaultPlacementQualifier = f.qualify
	poolMoveConstraints = func(context.Context, *sql.DB, *config.Config, *db.Job) map[string]hostConstraintVerdict {
		return f.constraints()
	}
	deliverMoveInventorySourceStops = func(*sql.DB, string, time.Duration) error {
		f.stops++
		return nil
	}
	sendMoveCancelAttempts = func(context.Context, *r2.Client, int64, []int64) error {
		f.stops++
		return nil
	}
	queueHostMoveJob = func(*sql.DB, *db.Job, time.Duration) error {
		f.stops++
		return nil
	}
	return f
}

func (f *automaticMoveFixture) constraints() map[string]hostConstraintVerdict {
	return map[string]hostConstraintVerdict{
		autoMoveSource: {Decision: PlacementAdmit},
		autoMoveTarget: {Decision: PlacementAdmit},
	}
}

func (f *automaticMoveFixture) qualify(_ context.Context, intent *placementintent.Intent, jobID, _, host string) (*placementintent.Qualification, error) {
	f.qualified++
	if f.qualifyErr != nil {
		return nil, f.qualifyErr
	}
	request, err := intent.RequestFor(jobID, host)
	if err != nil {
		return nil, err
	}
	return &placementintent.Qualification{
		Binding:       request.Binding,
		Host:          host,
		RequestSHA256: strings.Repeat("a", 64),
		ValidUntil:    time.Now().Add(10 * time.Minute),
	}, nil
}

func (f *automaticMoveFixture) deps() AutomaticMoveDeps {
	r := f.receivers
	return AutomaticMoveDeps{
		DB:                            f.database,
		Now:                           time.Now,
		ReceiverTimeout:               time.Second,
		MaxEvidenceAge:                time.Minute,
		RepublishAfter:                time.Hour,
		WaitBound:                     time.Hour,
		RequireMoveTargetHoldProtocol: r.requireTargetHoldProtocol,
		ObserveMoveTargetAdmission:    r.observeTarget,
		ReleaseMoveTarget:             r.release,
		RetireQueuedMoveSource:        r.retire,
		ObserveMoveSourceRetirement:   r.observeRetirement,
		ObserveSourceCustody:          r.observeSource,
		PublishHeldMoveTarget:         r.publishHeld,
		CancelMoveTarget:              r.cancelTarget,
		RefreshSourceAdmission:        r.refresh,
		HostAdmission:                 db.GetInventoryHostAdmission,
		LoadJob:                       db.GetJobByID,
		Qualify:                       f.qualify,
		Constraints: func(context.Context, *db.Job) map[string]hostConstraintVerdict {
			return f.constraints()
		},
	}
}

// open opens the handoff through the production ExecuteAutomaticPoolMove.
func (f *automaticMoveFixture) open() *db.AutomaticMoveHandoff {
	f.t.Helper()
	host, err := ExecuteAutomaticPoolMove(context.Background(), f.database, nil, nil, f.job.ID)
	if err != nil || host != autoMoveTarget {
		f.t.Fatalf("ExecuteAutomaticPoolMove = %q, %v; want %s", host, err, autoMoveTarget)
	}
	intent, err := db.GetOpenMoveIntent(f.database, f.job.ID)
	if err != nil || intent == nil || intent.CutoverPolicy != db.MoveCutoverAutomaticDrain {
		f.t.Fatalf("open automatic intent = %+v, %v", intent, err)
	}
	h := f.handoff(intent.ID)
	if h.Phase != db.AutomaticMovePhaseTargetPending || h.TargetRunID <= 0 || h.SourcePolicyGeneration != f.generation ||
		h.SourceRunID != f.receivers.sourceRun || h.TargetHost != autoMoveTarget {
		f.t.Fatalf("opened handoff = %+v; want target_pending bound to generation %d and source run %d", h, f.generation, f.receivers.sourceRun)
	}
	f.receivers.targetRun, f.receivers.intentID = h.TargetRunID, h.IntentID
	return h
}

func (f *automaticMoveFixture) handoff(intentID int64) *db.AutomaticMoveHandoff {
	f.t.Helper()
	h, err := db.GetAutomaticMoveHandoff(context.Background(), f.database, intentID)
	if err != nil || h == nil {
		f.t.Fatalf("automatic handoff %d = %+v, %v", intentID, h, err)
	}
	return h
}

func (f *automaticMoveFixture) advance(intentID int64) AutomaticMoveStep {
	f.t.Helper()
	step, err := AdvanceAutomaticMove(context.Background(), f.deps(), intentID)
	if err != nil {
		f.t.Fatalf("AdvanceAutomaticMove(%d): %v", intentID, err)
	}
	return step
}

func (f *automaticMoveFixture) expectStep(step AutomaticMoveStep, kind AutomaticMoveStepKind, phase db.AutomaticMovePhase) {
	f.t.Helper()
	if step.Kind != kind || step.Phase != phase {
		f.t.Fatalf("step = %s at %s (%s: %s), want %s at %s", step.Kind, step.Phase, step.Action, step.Reason, kind, phase)
	}
	if durable := f.handoff(step.IntentID).Phase; durable != phase {
		f.t.Fatalf("durable phase = %s, step reported %s", durable, phase)
	}
}

// driveTo advances with receiver deliveries until the handoff reaches phase.
func (f *automaticMoveFixture) driveTo(intentID int64, phase db.AutomaticMovePhase) {
	f.t.Helper()
	for i := 0; i < 20; i++ {
		if f.handoff(intentID).Phase == phase {
			return
		}
		step := f.advance(intentID)
		switch step.Kind {
		case AutomaticMoveStepConflict, AutomaticMoveStepTerminal:
			f.t.Fatalf("handoff %d stopped at %s (%s) before %s", intentID, step.Phase, step.Reason, phase)
		case AutomaticMoveStepPending:
			f.receivers.deliver()
		}
	}
	f.t.Fatalf("handoff %d did not reach %s", intentID, phase)
}

// complete advances with receiver deliveries until a terminal step.
func (f *automaticMoveFixture) complete(intentID int64) {
	f.t.Helper()
	for i := 0; i < 30; i++ {
		step := f.advance(intentID)
		switch step.Kind {
		case AutomaticMoveStepTerminal:
			return
		case AutomaticMoveStepConflict:
			f.t.Fatalf("handoff %d conflicted at %s: %s", intentID, step.Phase, step.Reason)
		case AutomaticMoveStepPending:
			f.receivers.deliver()
		}
	}
	f.t.Fatalf("handoff %d did not terminate", intentID)
}

func (f *automaticMoveFixture) requireNoStop() {
	f.t.Helper()
	if f.stops != 0 || f.receivers.sourceCancelRequests != 0 {
		f.t.Fatalf("a manual or kill-capable source path ran %d times (source cancellations %d)", f.stops, f.receivers.sourceCancelRequests)
	}
}

func (f *automaticMoveFixture) abandonedReason(attemptID int64) string {
	f.t.Helper()
	var reason string
	if err := f.database.QueryRow(`SELECT COALESCE(abandoned_reason, '') FROM job_attempts WHERE id = ?`, attemptID).Scan(&reason); err != nil {
		f.t.Fatal(err)
	}
	return reason
}

func (f *automaticMoveFixture) latestRun() int64 {
	f.t.Helper()
	job, err := db.GetJobByID(f.database, f.job.ID)
	if err != nil || job == nil || job.LatestRunID == nil {
		f.t.Fatalf("reload job: %+v, %v", job, err)
	}
	return *job.LatestRunID
}

func (f *automaticMoveFixture) events(kind string) []db.LifecycleEvent {
	f.t.Helper()
	events, err := db.ListLifecycleEvents(context.Background(), f.database, db.LifecycleEventFilter{Kind: kind, JobID: f.job.ID})
	if err != nil {
		f.t.Fatal(err)
	}
	return events
}

func (f *automaticMoveFixture) cancellations() []db.AutomaticMoveTargetCancellation {
	f.t.Helper()
	cancellations, err := db.ListAutomaticMoveTargetCancellations(context.Background(), f.database, "")
	if err != nil {
		f.t.Fatal(err)
	}
	return cancellations
}

// automaticMoveSnapshot is the identity-free durable state of one handoff,
// comparable across fixtures.
type automaticMoveSnapshot struct {
	Phase               db.AutomaticMovePhase
	IntentState         db.MoveIntentState
	RetirementOutcome   db.MoveSourceRetirementOutcome
	Held                bool
	Armed               bool
	RetirementPublished bool
	Confirmed           bool
	Released            bool
	CancelPublished     bool
	CancelFenced        bool
	CancelAbsent        bool
	SourceAbandoned     string
	TargetAbandoned     string
	TargetAuthoritative bool
}

func (f *automaticMoveFixture) snapshot(intentID int64) automaticMoveSnapshot {
	f.t.Helper()
	h := f.handoff(intentID)
	return automaticMoveSnapshot{
		Phase:               h.Phase,
		IntentState:         h.IntentState,
		RetirementOutcome:   h.RetirementOutcome,
		Held:                h.TargetHeldAt != nil,
		Armed:               h.RetirementArmedAt != nil,
		RetirementPublished: h.RetirementPublishedAt != nil,
		Confirmed:           h.ConfirmedAt != nil,
		Released:            h.TargetReleasedAt != nil,
		CancelPublished:     h.TargetCancelPublishedAt != nil,
		CancelFenced:        h.TargetCancelFencedAt != nil,
		CancelAbsent:        h.TargetCancelRunningAbsentAt != nil,
		SourceAbandoned:     f.abandonedReason(h.SourceRunID),
		TargetAbandoned:     f.abandonedReason(h.TargetRunID),
		TargetAuthoritative: f.latestRun() == h.TargetRunID,
	}
}

func TestAutomaticMoveHoldsRetiresConfirmsAndReleases(t *testing.T) {
	f := newAutomaticMoveFixture(t)
	h := f.open()
	r := f.receivers

	// Publication alone never advances: the held add is re-published while
	// the destination has not applied it, and the source keeps authority.
	for i := 1; i <= 2; i++ {
		step := f.advance(h.IntentID)
		f.expectStep(step, AutomaticMoveStepPending, db.AutomaticMovePhaseTargetPending)
		if step.Action != AutomaticMoveActionPublishHeldTarget || r.heldPublications != i {
			t.Fatalf("step %d = %+v with %d held publications", i, step, r.heldPublications)
		}
		if f.latestRun() != r.sourceRun {
			t.Fatal("the source lost authority before the destination accepted")
		}
	}
	r.deliver()
	f.expectStep(f.advance(h.IntentID), AutomaticMoveStepAdvanced, db.AutomaticMovePhaseTargetHeld)
	if r.retirePublications != 0 {
		t.Fatal("retirement published before arming")
	}
	f.expectStep(f.advance(h.IntentID), AutomaticMoveStepAdvanced, db.AutomaticMovePhaseRetirementArmed)
	if r.refreshCalls == 0 {
		t.Fatal("retirement armed without reading the source runner's fresh admission state")
	}
	if armed := f.handoff(h.IntentID); armed.RetirementGeneration != f.generation {
		t.Fatalf("armed generation = %d, want the recorded %d", armed.RetirementGeneration, f.generation)
	}

	step := f.advance(h.IntentID)
	f.expectStep(step, AutomaticMoveStepPending, db.AutomaticMovePhaseRetirementArmed)
	if step.Action != AutomaticMoveActionPublishRetirement || r.retirePublications != 1 {
		t.Fatalf("retirement step = %+v, publications %d", step, r.retirePublications)
	}
	step = f.advance(h.IntentID)
	f.expectStep(step, AutomaticMoveStepPending, db.AutomaticMovePhaseRetirementArmed)
	if r.retirePublications != 1 {
		t.Fatalf("retirement re-published %d times inside the republish bound", r.retirePublications)
	}
	r.deliver()
	f.expectStep(f.advance(h.IntentID), AutomaticMoveStepAdvanced, db.AutomaticMovePhaseSourceRetired)
	if f.latestRun() != r.sourceRun {
		t.Fatal("authority moved on the retirement receipt alone")
	}
	f.expectStep(f.advance(h.IntentID), AutomaticMoveStepAdvanced, db.AutomaticMovePhaseConfirmed)
	if f.latestRun() != h.TargetRunID {
		t.Fatal("cutover did not make the destination authoritative")
	}
	if reason := f.abandonedReason(r.sourceRun); reason != db.AttemptAbandonedMoveTargetAccepted {
		t.Fatalf("source abandoned as %q", reason)
	}

	step = f.advance(h.IntentID)
	f.expectStep(step, AutomaticMoveStepPending, db.AutomaticMovePhaseConfirmed)
	if step.Action != AutomaticMoveActionPublishRelease || r.releasePublications != 1 {
		t.Fatalf("release step = %+v, publications %d", step, r.releasePublications)
	}
	r.deliver()
	f.expectStep(f.advance(h.IntentID), AutomaticMoveStepAdvanced, db.AutomaticMovePhaseReleased)
	f.expectStep(f.advance(h.IntentID), AutomaticMoveStepTerminal, db.AutomaticMovePhaseReleased)

	final := f.snapshot(h.IntentID)
	if final.IntentState != db.MoveIntentStateConfirmed || final.RetirementOutcome != db.MoveSourceRetirementRetired ||
		!final.Held || !final.Armed || !final.Confirmed || !final.Released || final.TargetAbandoned != "" {
		t.Fatalf("final state = %+v", final)
	}
	if r.cancelCalls != 0 || len(f.cancellations()) != 0 {
		t.Fatal("a completed handoff canceled its destination")
	}
	f.requireNoStop()
}

func TestAutomaticMoveResumesFromEveryPhaseBoundaryToTheSameState(t *testing.T) {
	reference := newAutomaticMoveFixture(t)
	referenceHandoff := reference.open()
	reference.complete(referenceHandoff.IntentID)
	want := reference.snapshot(referenceHandoff.IntentID)
	if want.Phase != db.AutomaticMovePhaseReleased {
		t.Fatalf("reference ended at %s", want.Phase)
	}

	boundaries := []db.AutomaticMovePhase{
		db.AutomaticMovePhaseTargetPending,
		db.AutomaticMovePhaseTargetHeld,
		db.AutomaticMovePhaseRetirementArmed,
		db.AutomaticMovePhaseSourceRetired,
		db.AutomaticMovePhaseConfirmed,
	}
	for _, boundary := range boundaries {
		t.Run(string(boundary), func(t *testing.T) {
			f := newAutomaticMoveFixture(t)
			h := f.open()
			f.driveTo(h.IntentID, boundary)
			// The controller loses every in-memory step here, while the
			// receivers keep applying what was already published.
			f.receivers.deliver()
			for i := 0; i < 12 && f.handoff(h.IntentID).Phase != db.AutomaticMovePhaseReleased; i++ {
				// A restart may re-execute a committed step: run recovery
				// twice from the ledger alone before the receivers act.
				for j := 0; j < 2; j++ {
					report, err := RecoverAutomaticMoves(context.Background(), f.deps())
					if err != nil {
						t.Fatalf("RecoverAutomaticMoves: %v", err)
					}
					if report.Conflicted != 0 {
						t.Fatalf("recovery conflicted: %+v", report.Steps)
					}
				}
				f.receivers.deliver()
			}
			if got := f.snapshot(h.IntentID); got != want {
				t.Fatalf("resumed from %s to %+v, want %+v", boundary, got, want)
			}
			if f.receivers.retirePublications != 1 {
				t.Fatalf("retirement published %d times, want once", f.receivers.retirePublications)
			}
			if !f.receivers.targetHeld || f.receivers.targetFenced {
				t.Fatal("the destination receiver did not keep exactly one held entry")
			}
			f.requireNoStop()
		})
	}
}

func TestAutomaticMoveUnknownObservationsAreOperationalWaits(t *testing.T) {
	unknowns := []struct {
		name     string
		sentinel error
	}{
		{"unreachable", ops.ErrMoveReceiverUnobserved},
		{"stale state", ops.ErrMoveReceiverUnobserved},
		{"malformed state", ops.ErrMoveReceiverMalformed},
		{"old protocol", ops.ErrMoveHandoffUnsupported},
	}
	phases := []db.AutomaticMovePhase{
		db.AutomaticMovePhaseTargetPending,
		db.AutomaticMovePhaseTargetHeld,
		db.AutomaticMovePhaseRetirementArmed,
		db.AutomaticMovePhaseConfirmed,
	}
	for _, unknown := range unknowns {
		for _, phase := range phases {
			t.Run(unknown.name+"/"+string(phase), func(t *testing.T) {
				f := newAutomaticMoveFixture(t)
				h := f.open()
				f.driveTo(h.IntentID, phase)
				r := f.receivers
				before := f.snapshot(h.IntentID)
				published := [3]int{r.heldPublications, r.retirePublications, r.releasePublications}
				r.failAll(fmt.Errorf("%w: %s on the fake receiver", unknown.sentinel, unknown.name))

				for i := 0; i < 2; i++ {
					step := f.advance(h.IntentID)
					f.expectStep(step, AutomaticMoveStepPending, phase)
					if !errors.Is(step.Cause, unknown.sentinel) {
						t.Fatalf("pending cause = %v, want %v", step.Cause, unknown.sentinel)
					}
				}
				if after := f.snapshot(h.IntentID); after != before {
					t.Fatalf("an unknown observation changed durable state: %+v -> %+v", before, after)
				}
				if now := [3]int{r.heldPublications, r.retirePublications, r.releasePublications}; now != published {
					t.Fatalf("an unknown observation published: %v -> %v", published, now)
				}
				f.requireNoStop()

				// Positive control: the same handoff advances once the
				// receivers are observable again.
				r.failAll(nil)
				for i := 0; i < 4 && f.handoff(h.IntentID).Phase == phase; i++ {
					f.advance(h.IntentID)
					r.deliver()
				}
				if f.handoff(h.IntentID).Phase == phase {
					t.Fatalf("handoff never left %s with observable receivers", phase)
				}
			})
		}
	}
}

func TestAutomaticMoveRefusesToArmWithoutFreshSourceRunnerState(t *testing.T) {
	f := newAutomaticMoveFixture(t)
	h := f.open()
	f.driveTo(h.IntentID, db.AutomaticMovePhaseTargetHeld)
	// The persisted acknowledgment from opening is still recent; it is not
	// authority without a fresh read of the source runner.
	f.receivers.refreshErr = fmt.Errorf("%w: source runner unreachable", ops.ErrMoveReceiverUnobserved)
	step := f.advance(h.IntentID)
	f.expectStep(step, AutomaticMoveStepPending, db.AutomaticMovePhaseTargetHeld)
	if !errors.Is(step.Cause, ops.ErrMoveReceiverUnobserved) {
		t.Fatalf("cause = %v", step.Cause)
	}
	// The runner freshly reports another generation: not the bound one.
	f.receivers.refreshErr = nil
	f.receivers.sourceGeneration = f.generation + 1
	f.expectStep(f.advance(h.IntentID), AutomaticMoveStepPending, db.AutomaticMovePhaseTargetHeld)

	f.receivers.sourceGeneration = f.generation
	f.expectStep(f.advance(h.IntentID), AutomaticMoveStepAdvanced, db.AutomaticMovePhaseRetirementArmed)
	f.requireNoStop()
}

func TestAutomaticMoveSourceStartBeforeRetirementWinsAndCancelsTheDestination(t *testing.T) {
	t.Run("observed before arming", func(t *testing.T) {
		f := newAutomaticMoveFixture(t)
		h := f.open()
		f.driveTo(h.IntentID, db.AutomaticMovePhaseTargetHeld)
		f.receivers.sourceStarted = true
		f.expectStep(f.advance(h.IntentID), AutomaticMoveStepAdvanced, db.AutomaticMovePhaseSourceWon)
		f.requireSourceWonAndTargetCanceled(h)
	})
	t.Run("receiver answers source_started", func(t *testing.T) {
		f := newAutomaticMoveFixture(t)
		h := f.open()
		f.driveTo(h.IntentID, db.AutomaticMovePhaseRetirementArmed)
		f.expectStep(f.advance(h.IntentID), AutomaticMoveStepPending, db.AutomaticMovePhaseRetirementArmed)
		f.receivers.sourceStarted = true
		f.receivers.deliver()
		f.expectStep(f.advance(h.IntentID), AutomaticMoveStepAdvanced, db.AutomaticMovePhaseSourceWon)
		if outcome := f.handoff(h.IntentID).RetirementOutcome; outcome != db.MoveSourceRetirementSourceStarted {
			t.Fatalf("retirement outcome = %q", outcome)
		}
		f.requireSourceWonAndTargetCanceled(h)
	})
}

func (f *automaticMoveFixture) requireSourceWonAndTargetCanceled(h *db.AutomaticMoveHandoff) {
	f.t.Helper()
	if state := f.handoff(h.IntentID).IntentState; state != db.MoveIntentStateObsoleted {
		f.t.Fatalf("intent = %s, want obsoleted", state)
	}
	if f.latestRun() != f.receivers.sourceRun || f.abandonedReason(f.receivers.sourceRun) != "" {
		f.t.Fatal("the started source lost authority")
	}
	if reason := f.abandonedReason(h.TargetRunID); reason != db.AttemptAbandonedMoveSourceWon {
		f.t.Fatalf("destination abandoned as %q", reason)
	}
	if cancellations := f.cancellations(); len(cancellations) != 1 || cancellations[0].RunID != h.TargetRunID {
		f.t.Fatalf("cancellations = %+v", cancellations)
	}
	step := f.advance(h.IntentID)
	f.expectStep(step, AutomaticMoveStepPending, db.AutomaticMovePhaseSourceWon)
	if step.Action != AutomaticMoveActionCancelTarget || f.receivers.cancelCalls != 1 {
		f.t.Fatalf("cancellation step = %+v, calls %d", step, f.receivers.cancelCalls)
	}
	f.receivers.deliver()
	f.expectStep(f.advance(h.IntentID), AutomaticMoveStepTerminal, db.AutomaticMovePhaseSourceWon)
	if len(f.cancellations()) != 0 {
		f.t.Fatal("destination cancellation stayed outstanding after the exact fence")
	}
	if f.handoff(h.IntentID).RetirementOutcome == db.MoveSourceRetirementRetired || f.receivers.sourceRetiredFence {
		f.t.Fatal("a started source was retired")
	}
	f.requireNoStop()
}

func TestAutomaticMoveStartEvidenceAfterRetirementConflictsAndKeepsTheTargetHeld(t *testing.T) {
	// Positive control: without start evidence the same phase confirms.
	control := newAutomaticMoveFixture(t)
	controlHandoff := control.open()
	control.driveTo(controlHandoff.IntentID, db.AutomaticMovePhaseSourceRetired)
	control.expectStep(control.advance(controlHandoff.IntentID), AutomaticMoveStepAdvanced, db.AutomaticMovePhaseConfirmed)

	f := newAutomaticMoveFixture(t)
	h := f.open()
	f.driveTo(h.IntentID, db.AutomaticMovePhaseSourceRetired)
	if _, err := f.database.Exec(`UPDATE job_attempts SET start_time = ? WHERE id = ?`, time.Now().Unix(), f.receivers.sourceRun); err != nil {
		t.Fatal(err)
	}
	before := f.snapshot(h.IntentID)
	for i := 0; i < 2; i++ {
		f.expectStep(f.advance(h.IntentID), AutomaticMoveStepConflict, db.AutomaticMovePhaseSourceRetired)
	}
	report, err := RecoverAutomaticMoves(context.Background(), f.deps())
	if err != nil {
		t.Fatal(err)
	}
	if report.Conflicted != 1 || report.Advanced != 0 || report.Waiting != 0 {
		t.Fatalf("recovery report = %+v", report)
	}
	if after := f.snapshot(h.IntentID); after != before {
		t.Fatalf("a conflict changed durable state: %+v -> %+v", before, after)
	}
	if before.IntentState != db.MoveIntentStateOpen || before.TargetAbandoned != "" || len(f.cancellations()) != 0 {
		t.Fatalf("the held destination was not retained: %+v", before)
	}
	events := f.events(automaticMoveConflictEvent)
	if len(events) != 1 || !strings.Contains(events[0].Detail, "operator attention required") {
		t.Fatalf("conflict events = %+v, want exactly one escalation", events)
	}
	f.requireNoStop()
}

func TestAutomaticMoveAdmissionChangedBeforeRetirementKeepsTheSource(t *testing.T) {
	for _, changed := range []bool{false, true} {
		t.Run(fmt.Sprintf("generation changed=%t", changed), func(t *testing.T) {
			f := newAutomaticMoveFixture(t)
			h := f.open()
			f.driveTo(h.IntentID, db.AutomaticMovePhaseRetirementArmed)
			f.expectStep(f.advance(h.IntentID), AutomaticMoveStepPending, db.AutomaticMovePhaseRetirementArmed)
			if changed {
				// The source runner applied an uncordon after the retirement
				// was published and before it was processed.
				f.receivers.sourceCordoned = false
				f.receivers.sourceGeneration = f.generation + 1
			}
			f.receivers.deliver()
			step := f.advance(h.IntentID)
			if !changed {
				// Positive control: the unchanged generation retires.
				f.expectStep(step, AutomaticMoveStepAdvanced, db.AutomaticMovePhaseSourceRetired)
				return
			}
			f.expectStep(step, AutomaticMoveStepAdvanced, db.AutomaticMovePhaseCanceled)
			got := f.handoff(h.IntentID)
			if got.RetirementOutcome != db.MoveSourceRetirementAdmissionChanged || got.IntentState != db.MoveIntentStateCanceled {
				t.Fatalf("handoff = %+v", got)
			}
			if f.receivers.sourceRetiredFence || f.latestRun() != f.receivers.sourceRun || f.abandonedReason(f.receivers.sourceRun) != "" {
				t.Fatal("the source was retired or lost authority on admission_changed")
			}
			if cancellations := f.cancellations(); len(cancellations) != 1 || cancellations[0].RunID != h.TargetRunID {
				t.Fatalf("cancellations = %+v", cancellations)
			}
			f.requireNoStop()
		})
	}
}

func TestAutomaticMoveHoldsTheTargetWhenQualificationIsNotCurrentAtCutover(t *testing.T) {
	f := newAutomaticMoveFixture(t)
	h := f.open()
	f.driveTo(h.IntentID, db.AutomaticMovePhaseSourceRetired)
	f.qualifyErr = errors.New("agent-review placement qualification unavailable")
	before := f.snapshot(h.IntentID)
	for i := 0; i < 2; i++ {
		step := f.advance(h.IntentID)
		f.expectStep(step, AutomaticMoveStepPending, db.AutomaticMovePhaseSourceRetired)
		if step.Action != AutomaticMoveActionQualifyCutover || !strings.Contains(step.Reason, "status unknown") {
			t.Fatalf("step = %+v", step)
		}
	}
	if after := f.snapshot(h.IntentID); after != before || after.TargetAuthoritative || after.TargetAbandoned != "" {
		t.Fatalf("cutover without current qualification: %+v -> %+v", before, after)
	}

	f.qualifyErr = nil
	f.expectStep(f.advance(h.IntentID), AutomaticMoveStepAdvanced, db.AutomaticMovePhaseConfirmed)
	if !f.snapshot(h.IntentID).TargetAuthoritative {
		t.Fatal("current qualification did not cut over")
	}
	f.requireNoStop()
}

func TestAutomaticMoveUserKillWhileArmedResolvesSourceWonAndCancelsTheTarget(t *testing.T) {
	f := newAutomaticMoveFixture(t)
	h := f.open()
	f.driveTo(h.IntentID, db.AutomaticMovePhaseRetirementArmed)
	if len(f.cancellations()) != 0 {
		t.Fatal("an armed handoff already listed its destination for cancellation")
	}
	if err := db.SetKillRequestedStatus(f.database, f.job.ID, "user", "operator kill during drain", time.Now().Unix()); err != nil {
		t.Fatal(err)
	}
	if phase := f.handoff(h.IntentID).Phase; phase != db.AutomaticMovePhaseSourceWon {
		t.Fatalf("phase after user kill = %s, want source_won", phase)
	}
	step := f.advance(h.IntentID)
	f.expectStep(step, AutomaticMoveStepPending, db.AutomaticMovePhaseSourceWon)
	if step.Action != AutomaticMoveActionCancelTarget || f.receivers.cancelCalls != 1 || f.receivers.retirePublications != 0 {
		t.Fatalf("step = %+v, cancels %d, retirements %d", step, f.receivers.cancelCalls, f.receivers.retirePublications)
	}
	surfaced := f.events(automaticMoveTargetCancelEvent)
	if len(surfaced) != 1 || !strings.Contains(surfaced[0].Detail, "killed") {
		t.Fatalf("target cancellation events = %+v", surfaced)
	}
	f.receivers.deliver()
	f.expectStep(f.advance(h.IntentID), AutomaticMoveStepTerminal, db.AutomaticMovePhaseSourceWon)
	f.requireNoStop()
}

func TestAutomaticMoveRefusesToOpenWithoutAPositivelyAcknowledgedCordon(t *testing.T) {
	cases := []struct {
		name      string
		cordon    bool
		misreport bool
	}{
		{name: "not cordoned"},
		{name: "cordon not acknowledged", cordon: true},
		{name: "receiver reports another generation", cordon: true, misreport: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newAutomaticMoveFixtureWith(t, tc.cordon, false)
			if tc.misreport {
				acknowledged, err := db.RecordInventoryHostAdmissionObservation(context.Background(), f.database, autoMoveSource, f.generation+5, true, time.Now())
				if err != nil || acknowledged {
					t.Fatalf("mismatched observation acknowledged=%t, %v", acknowledged, err)
				}
			}
			host, err := ExecuteAutomaticPoolMove(context.Background(), f.database, nil, nil, f.job.ID)
			if !errors.Is(err, ErrSourceDrainNotAcknowledged) || host != "" {
				t.Fatalf("ExecuteAutomaticPoolMove = %q, %v; want ErrSourceDrainNotAcknowledged", host, err)
			}
			if intent, err := db.GetOpenMoveIntent(f.database, f.job.ID); err != nil || intent != nil {
				t.Fatalf("an intent opened without acknowledged source authority: %+v, %v", intent, err)
			}
			if f.qualified != 0 {
				t.Fatalf("qualified %d candidates without source authority", f.qualified)
			}
			if !tc.cordon {
				return
			}
			// Positive control: the exact acknowledgment opens the handoff
			// bound to that generation.
			if acknowledged, err := db.RecordInventoryHostAdmissionObservation(context.Background(), f.database, autoMoveSource, f.generation, true, time.Now()); err != nil || !acknowledged {
				t.Fatalf("exact acknowledgment = %t, %v", acknowledged, err)
			}
			f.open()
			f.requireNoStop()
		})
	}
}

func TestRelocateCordonedPoolJobsOpensOnceAndResumesFromTheLedger(t *testing.T) {
	f := newAutomaticMoveFixture(t)
	report, err := RelocateCordonedPoolJobs(context.Background(), f.deps(), nil, nil, nil)
	if err != nil {
		t.Fatalf("first pass: %v", err)
	}
	if report.DrainingHosts != 1 || report.Attempted != 1 || report.Opened != 1 || report.Progress() != 1 {
		t.Fatalf("first pass report = %+v", report)
	}
	intent, err := db.GetOpenMoveIntent(f.database, f.job.ID)
	if err != nil || intent == nil {
		t.Fatalf("open intent = %+v, %v", intent, err)
	}
	f.receivers.targetRun, f.receivers.intentID = f.handoff(intent.ID).TargetRunID, intent.ID
	if f.receivers.heldPublications != 1 {
		t.Fatalf("held add published %d times in the opening pass, want once", f.receivers.heldPublications)
	}

	f.receivers.deliver()
	report, err = RelocateCordonedPoolJobs(context.Background(), f.deps(), nil, nil, nil)
	if err != nil {
		t.Fatalf("second pass: %v", err)
	}
	if report.Attempted != 0 || report.Recovery.Handoffs != 1 || report.Recovery.Advanced != 1 || report.Recovery.Waiting != 1 {
		t.Fatalf("second pass report = %+v", report)
	}
	if phase := f.handoff(intent.ID).Phase; phase != db.AutomaticMovePhaseRetirementArmed {
		t.Fatalf("phase after resume = %s, want retirement_armed", phase)
	}
	if f.receivers.retirePublications != 1 {
		t.Fatalf("retirement published %d times", f.receivers.retirePublications)
	}
	f.requireNoStop()
}

func TestRelocateCordonedPoolJobsCoolsDownARefusedJob(t *testing.T) {
	f := newAutomaticMoveFixture(t)
	f.qualifyErr = errors.New("destination refused qualification")
	deps := f.deps()

	report, err := RelocateCordonedPoolJobs(context.Background(), deps, nil, nil, nil)
	if err != nil {
		t.Fatalf("first pass: %v", err)
	}
	if report.Attempted != 1 || report.Refused != 1 || report.Opened != 0 {
		t.Fatalf("first pass report = %+v, want one refused attempt", report)
	}
	attempts := f.qualified

	// A refusing destination is not asked again on the next pass.
	report, err = RelocateCordonedPoolJobs(context.Background(), deps, nil, nil, nil)
	if err != nil {
		t.Fatalf("second pass: %v", err)
	}
	if report.Attempted != 0 || f.qualified != attempts {
		t.Fatalf("second pass attempted %d (qualify calls %d -> %d), want none while cooling", report.Attempted, attempts, f.qualified)
	}

	// After the cooldown the job is eligible again.
	later := deps
	later.Now = func() time.Time { return time.Now().Add(automaticPoolMoveFailureCooldown + time.Minute) }
	report, err = RelocateCordonedPoolJobs(context.Background(), later, nil, nil, nil)
	if err != nil {
		t.Fatalf("pass after cooldown: %v", err)
	}
	if report.Attempted != 1 {
		t.Fatalf("pass after cooldown attempted %d, want 1", report.Attempted)
	}
}
