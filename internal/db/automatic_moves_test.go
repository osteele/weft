package db

import (
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"
)

const (
	autoMoveSourceHost = "host-drain-source"
	autoMoveTargetHost = "host-drain-target"
)

// autoMoveFixture is one queued job on a cordoned inventory source host. Every
// step goes through the public DB transitions; receiver observations are the
// typed receipts Main would pass after its own native observation.
type autoMoveFixture struct {
	t        *testing.T
	db       *sql.DB
	jobID    int64
	sourceID int64
	gen      int64
}

func newAutoMoveFixture(t *testing.T, jobID int64) *autoMoveFixture {
	t.Helper()
	database := SetupTestDB(t)
	insertTestJob(t, database, jobID, "python train.py", "/tmp", StatusQueued, withHost(autoMoveSourceHost))
	sourceID, err := GetLatestAttemptID(database, jobID)
	if err != nil || sourceID <= 0 {
		t.Fatalf("source attempt: %d, %v", sourceID, err)
	}
	if err := SetInventoryExecutionTargetCordoned(database, autoMoveSourceHost, true, "drain"); err != nil {
		t.Fatal(err)
	}
	admission, err := GetInventoryHostAdmission(t.Context(), database, autoMoveSourceHost)
	if err != nil || admission == nil || !admission.Cordoned || admission.Generation <= 0 {
		t.Fatalf("source cordon policy = %+v, %v", admission, err)
	}
	return &autoMoveFixture{t: t, db: database, jobID: jobID, sourceID: sourceID, gen: admission.Generation}
}

func (f *autoMoveFixture) qualification(observed time.Time, ttl time.Duration) AutomaticMoveQualification {
	return AutomaticMoveQualification{
		JobID:      f.jobID,
		SourceHost: autoMoveSourceHost,
		TargetHost: autoMoveTargetHost,
		ObservedAt: observed,
		ExpiresAt:  observed.Add(ttl),
		Evidence:   json.RawMessage(`{"fixture":"opaque-validated-native-evidence"}`),
	}
}

func (f *autoMoveFixture) params(admission AutomaticMoveQualification) CreateMoveIntentParams {
	return CreateMoveIntentParams{
		JobID:         f.jobID,
		TargetKind:    MoveTargetExisting,
		TargetHost:    autoMoveTargetHost,
		CutoverPolicy: MoveCutoverAutomaticDrain,
		AutomaticHandoff: &AutomaticHandoffOpening{
			SourcePolicyGeneration: f.gen,
			Admission:              admission,
		},
	}
}

func (f *autoMoveFixture) open() *MoveIntent {
	f.t.Helper()
	intent, err := CreateMoveIntent(f.db, f.params(f.qualification(time.Now().Add(-time.Minute), time.Hour)))
	if err != nil {
		f.t.Fatalf("open automatic move: %v", err)
	}
	return intent
}

func (f *autoMoveFixture) handoff(intentID int64) *AutomaticMoveHandoff {
	f.t.Helper()
	h, err := GetAutomaticMoveHandoff(f.t.Context(), f.db, intentID)
	if err != nil || h == nil {
		f.t.Fatalf("automatic handoff %d = %+v, %v", intentID, h, err)
	}
	return h
}

func (f *autoMoveFixture) createTarget(intentID int64) int64 {
	f.t.Helper()
	id, err := CreateMoveTargetAttempt(f.db, intentID, f.jobID, autoMoveTargetHost, nil, StatusQueued)
	if err != nil || id <= 0 || id == f.sourceID {
		f.t.Fatalf("create held destination attempt: %d, %v", id, err)
	}
	return id
}

func (f *autoMoveFixture) heldReceipt(b AutomaticMoveBinding, state MoveAdmissionState) MoveTargetAdmissionReceipt {
	return MoveTargetAdmissionReceipt{
		Host: autoMoveTargetHost, JobID: f.jobID, RunID: b.TargetRunID, MoveIntentID: b.IntentID,
		State: state, ObservedAt: time.Now(),
	}
}

func (f *autoMoveFixture) ackCordon(at time.Time) {
	f.t.Helper()
	acknowledged, err := RecordInventoryHostAdmissionObservation(f.t.Context(), f.db, autoMoveSourceHost, f.gen, true, at)
	if err != nil || !acknowledged {
		f.t.Fatalf("exact cordon acknowledgment = %t, %v", acknowledged, err)
	}
}

func (f *autoMoveFixture) armParams(b AutomaticMoveBinding, now time.Time) ArmAutomaticMoveSourceRetirementParams {
	return ArmAutomaticMoveSourceRetirementParams{
		Binding:             b,
		AdmissionGeneration: f.gen,
		Custody: AutomaticMoveSourceCustody{
			Host: autoMoveSourceHost, JobID: f.jobID, RunID: f.sourceID, Queued: true, ObservedAt: now,
		},
		MaxEvidenceAge: time.Minute,
		Now:            now,
	}
}

func (f *autoMoveFixture) retirementReceipt(b AutomaticMoveBinding, outcome MoveSourceRetirementOutcome) MoveSourceRetirementReceipt {
	return MoveSourceRetirementReceipt{
		Host: autoMoveSourceHost, JobID: f.jobID, RunID: f.sourceID, MoveIntentID: b.IntentID,
		AdmissionGeneration: f.gen, Outcome: outcome, ObservedAt: time.Now(),
	}
}

// toHeld opens the move, admits the destination and records exact held
// acceptance. It returns the intent and the bound identity.
func (f *autoMoveFixture) toHeld() (*MoveIntent, AutomaticMoveBinding) {
	f.t.Helper()
	intent := f.open()
	targetID := f.createTarget(intent.ID)
	b := f.handoff(intent.ID).Binding()
	if b.TargetRunID != targetID {
		f.t.Fatalf("binding target run = %d, want %d", b.TargetRunID, targetID)
	}
	expectAutomaticOutcome(f.t, "held", AutomaticMoveApplied, AutomaticMovePhaseTargetHeld)(
		RecordAutomaticMoveTargetHeld(f.t.Context(), f.db, b, f.heldReceipt(b, MoveAdmissionHeld)))
	return intent, b
}

func (f *autoMoveFixture) toArmed() (*MoveIntent, AutomaticMoveBinding) {
	f.t.Helper()
	intent, b := f.toHeld()
	now := time.Now()
	f.ackCordon(now)
	out, retirement, err := ArmAutomaticMoveSourceRetirement(f.t.Context(), f.db, f.armParams(b, now))
	if err != nil || out.Result != AutomaticMoveApplied || out.Phase != AutomaticMovePhaseRetirementArmed || retirement == nil {
		f.t.Fatalf("arm = %+v %+v, %v", out, retirement, err)
	}
	return intent, b
}

func (f *autoMoveFixture) toRetired() (*MoveIntent, AutomaticMoveBinding) {
	f.t.Helper()
	intent, b := f.toArmed()
	expectAutomaticOutcome(f.t, "retired", AutomaticMoveApplied, AutomaticMovePhaseSourceRetired)(
		RecordAutomaticMoveRetirementOutcome(f.t.Context(), f.db, b, f.retirementReceipt(b, MoveSourceRetirementRetired)))
	return intent, b
}

func (f *autoMoveFixture) authority() int64 {
	f.t.Helper()
	id, err := GetAuthoritativeAttemptID(f.db, f.jobID)
	if err != nil {
		f.t.Fatal(err)
	}
	return id
}

func (f *autoMoveFixture) abandonedReason(attemptID int64) string {
	f.t.Helper()
	var reason string
	if err := f.db.QueryRow(`SELECT COALESCE(abandoned_reason, '') FROM job_attempts WHERE id = ?`, attemptID).Scan(&reason); err != nil {
		f.t.Fatal(err)
	}
	return reason
}

func (f *autoMoveFixture) intentState(intentID int64) MoveIntentState {
	f.t.Helper()
	intent, err := GetMoveIntent(f.db, intentID)
	if err != nil || intent == nil {
		f.t.Fatalf("intent %d: %+v, %v", intentID, intent, err)
	}
	return intent.State
}

// sourcePreserved is the source-state positive control: the pinned source
// attempt is still the open, unabandoned queued attempt.
func (f *autoMoveFixture) sourcePreserved() {
	f.t.Helper()
	var status string
	var endTime, abandoned sql.NullInt64
	if err := f.db.QueryRow(`SELECT status, end_time, abandoned_at FROM job_attempts WHERE id = ?`, f.sourceID).
		Scan(&status, &endTime, &abandoned); err != nil {
		f.t.Fatal(err)
	}
	if endTime.Valid || abandoned.Valid {
		f.t.Fatalf("source attempt %d closed=%v abandoned=%v; want preserved", f.sourceID, endTime, abandoned)
	}
	if got := f.authority(); got != f.sourceID {
		f.t.Fatalf("authoritative attempt = %d, want source %d", got, f.sourceID)
	}
}

func (f *autoMoveFixture) startSource() {
	f.t.Helper()
	if _, err := f.db.Exec(`UPDATE job_attempts SET start_time = ?, status = ? WHERE id = ?`,
		time.Now().Unix(), StatusRunning, f.sourceID); err != nil {
		f.t.Fatal(err)
	}
}

func (f *autoMoveFixture) cancellations() []AutomaticMoveTargetCancellation {
	f.t.Helper()
	list, err := ListAutomaticMoveTargetCancellations(f.t.Context(), f.db, autoMoveTargetHost)
	if err != nil {
		f.t.Fatal(err)
	}
	return list
}

func expectAutomaticOutcome(t *testing.T, step string, result AutomaticMoveResult, phase AutomaticMovePhase) func(AutomaticMoveOutcome, error) {
	t.Helper()
	return func(out AutomaticMoveOutcome, err error) {
		t.Helper()
		if err != nil || out.Result != result || out.Phase != phase {
			t.Fatalf("%s = %+v, %v; want %s/%s", step, out, err, result, phase)
		}
	}
}

func TestAutomaticDrainCutoverRequiresPositiveRetirementAndCurrentQualification(t *testing.T) {
	f := newAutoMoveFixture(t, 9101)
	ctx := t.Context()
	intent := f.open()
	if intent.CutoverPolicy != MoveCutoverAutomaticDrain || intent.State != MoveIntentStateOpen {
		t.Fatalf("intent = %+v", intent)
	}
	h := f.handoff(intent.ID)
	if h.Phase != AutomaticMovePhaseTargetPending || h.SourceRunID != f.sourceID || h.SourceHost != autoMoveSourceHost ||
		h.TargetHost != autoMoveTargetHost || h.SourcePolicyGeneration != f.gen || h.TargetRunID != 0 {
		t.Fatalf("opened handoff = %+v", h)
	}
	var envelope struct {
		Version  int             `json:"version"`
		JobID    int64           `json:"job_id"`
		Evidence json.RawMessage `json:"evidence"`
	}
	if err := json.Unmarshal(h.AdmissionEvidence, &envelope); err != nil || envelope.Version != 1 || envelope.JobID != f.jobID ||
		!strings.Contains(string(envelope.Evidence), "opaque-validated-native-evidence") {
		t.Fatalf("admission envelope = %s (%v)", h.AdmissionEvidence, err)
	}

	targetID := f.createTarget(intent.ID)
	// Generic destination acceptance is a safe hold for automatic intents.
	if err := ConfirmMoveTargetAccepted(f.db, intent.ID, "destination accepted"); !errors.Is(err, ErrAutomaticMoveCutoverHeld) {
		t.Fatalf("generic confirm err = %v, want ErrAutomaticMoveCutoverHeld", err)
	}
	if err := ResolveMoveIntent(f.db, intent.ID, MoveIntentStateConfirmed, "confirmed"); !errors.Is(err, ErrAutomaticMoveCutoverHeld) {
		t.Fatalf("generic resolve confirmed err = %v", err)
	}
	f.sourcePreserved()

	b := f.handoff(intent.ID).Binding()
	if b.TargetRunID != targetID {
		t.Fatalf("binding = %+v, want target %d", b, targetID)
	}
	expectAutomaticOutcome(t, "held", AutomaticMoveApplied, AutomaticMovePhaseTargetHeld)(
		RecordAutomaticMoveTargetHeld(ctx, f.db, b, f.heldReceipt(b, MoveAdmissionHeld)))
	expectAutomaticOutcome(t, "held replay", AutomaticMoveAlreadyApplied, AutomaticMovePhaseTargetHeld)(
		RecordAutomaticMoveTargetHeld(ctx, f.db, b, f.heldReceipt(b, MoveAdmissionHeld)))

	now := time.Now()
	f.ackCordon(now)
	out, retirement, err := ArmAutomaticMoveSourceRetirement(ctx, f.db, f.armParams(b, now))
	if err != nil || out.Result != AutomaticMoveApplied || retirement == nil {
		t.Fatalf("arm = %+v %+v %v", out, retirement, err)
	}
	if retirement.Host != autoMoveSourceHost || retirement.JobID != f.jobID || retirement.RunID != f.sourceID ||
		retirement.IntentID != intent.ID || retirement.AdmissionGeneration != f.gen {
		t.Fatalf("retirement identity = %+v", retirement)
	}
	armed, err := ListArmedAutomaticMoveSourceRetirements(ctx, f.db, autoMoveSourceHost)
	if err != nil || len(armed) != 1 || armed[0].PublishedAt != nil || armed[0].AdmissionGeneration != f.gen {
		t.Fatalf("armed outbox = %+v, %v", armed, err)
	}
	if ok, err := RecordAutomaticMoveRetirementPublished(ctx, f.db, *retirement, now); err != nil || !ok {
		t.Fatalf("record publication = %t, %v", ok, err)
	}
	// Publication is not application: cutover stays held.
	expectAutomaticOutcome(t, "confirm after publication", AutomaticMoveHeld, AutomaticMovePhaseRetirementArmed)(
		ConfirmAutomaticMoveCutover(ctx, f.db, b, f.qualification(now.Add(-time.Second), time.Hour), now))
	f.sourcePreserved()
	// No manual kill-capable stop is ever generated for an automatic source.
	if stops, err := ListPendingMoveInventorySourceStops(f.db, autoMoveSourceHost); err != nil || len(stops) != 0 {
		t.Fatalf("manual source stops = %+v, %v", stops, err)
	}

	expectAutomaticOutcome(t, "retired", AutomaticMoveApplied, AutomaticMovePhaseSourceRetired)(
		RecordAutomaticMoveRetirementOutcome(ctx, f.db, b, f.retirementReceipt(b, MoveSourceRetirementRetired)))
	if armed, err := ListArmedAutomaticMoveSourceRetirements(ctx, f.db, autoMoveSourceHost); err != nil || len(armed) != 0 {
		t.Fatalf("retired obligation still armed: %+v, %v", armed, err)
	}
	if err := ConfirmMoveTargetAccepted(f.db, intent.ID, "destination accepted"); !errors.Is(err, ErrAutomaticMoveCutoverHeld) {
		t.Fatalf("generic confirm after retirement err = %v", err)
	}
	// An expired current qualification holds; a mis-bound one is refused.
	expectAutomaticOutcome(t, "confirm expired", AutomaticMoveHeld, AutomaticMovePhaseSourceRetired)(
		ConfirmAutomaticMoveCutover(ctx, f.db, b, f.qualification(now.Add(-2*time.Hour), time.Hour), now))
	misbound := f.qualification(now.Add(-time.Second), time.Hour)
	misbound.TargetHost = "host-elsewhere"
	if _, err := ConfirmAutomaticMoveCutover(ctx, f.db, b, misbound, now); !errors.Is(err, ErrAutomaticMoveQualificationInvalid) {
		t.Fatalf("mis-bound qualification err = %v", err)
	}
	if got := f.authority(); got != f.sourceID {
		t.Fatalf("authority before cutover = %d, want source %d", got, f.sourceID)
	}

	expectAutomaticOutcome(t, "confirm", AutomaticMoveApplied, AutomaticMovePhaseConfirmed)(
		ConfirmAutomaticMoveCutover(ctx, f.db, b, f.qualification(now.Add(-time.Second), time.Hour), now))
	if got := f.authority(); got != targetID {
		t.Fatalf("authority after cutover = %d, want target %d", got, targetID)
	}
	if state := f.intentState(intent.ID); state != MoveIntentStateConfirmed {
		t.Fatalf("intent state = %s", state)
	}
	if reason := f.abandonedReason(f.sourceID); reason != AttemptAbandonedMoveTargetAccepted {
		t.Fatalf("source abandon reason = %q", reason)
	}
	if stops, err := ListPendingMoveInventorySourceStops(f.db, autoMoveSourceHost); err != nil || len(stops) != 0 {
		t.Fatalf("confirmed automatic move produced manual source stop: %+v, %v", stops, err)
	}
	unreleased, err := ListConfirmedUnreleasedAutomaticMoveTargets(ctx, f.db, autoMoveTargetHost)
	if err != nil || len(unreleased) != 1 || unreleased[0].TargetRunID != targetID {
		t.Fatalf("unreleased targets = %+v, %v", unreleased, err)
	}
	expectAutomaticOutcome(t, "confirm replay", AutomaticMoveAlreadyApplied, AutomaticMovePhaseConfirmed)(
		ConfirmAutomaticMoveCutover(ctx, f.db, b, f.qualification(now.Add(-time.Second), time.Hour), now))

	expectAutomaticOutcome(t, "released", AutomaticMoveApplied, AutomaticMovePhaseReleased)(
		RecordAutomaticMoveTargetReleased(ctx, f.db, b, f.heldReceipt(b, MoveAdmissionReleased)))
	expectAutomaticOutcome(t, "released replay", AutomaticMoveAlreadyApplied, AutomaticMovePhaseReleased)(
		RecordAutomaticMoveTargetReleased(ctx, f.db, b, f.heldReceipt(b, MoveAdmissionReleased)))
	if unreleased, err := ListConfirmedUnreleasedAutomaticMoveTargets(ctx, f.db, ""); err != nil || len(unreleased) != 0 {
		t.Fatalf("released target still listed: %+v, %v", unreleased, err)
	}
	final := f.handoff(intent.ID)
	if len(final.CutoverEvidence) == 0 || final.TargetReleasedAt == nil || final.ConfirmedAt == nil || final.RetirementOutcome != MoveSourceRetirementRetired {
		t.Fatalf("final handoff = %+v", final)
	}
}

func TestManualHostMoveDestinationFirstUnchanged(t *testing.T) {
	database := SetupTestDB(t)
	insertTestJob(t, database, 9201, "echo manual", "/tmp", StatusQueued, withHost(autoMoveSourceHost))
	sourceID, err := GetLatestAttemptID(database, 9201)
	if err != nil {
		t.Fatal(err)
	}
	intent, err := CreateMoveIntent(database, CreateMoveIntentParams{JobID: 9201, TargetKind: MoveTargetExisting, TargetHost: autoMoveTargetHost})
	if err != nil || intent.CutoverPolicy != MoveCutoverManual {
		t.Fatalf("manual intent = %+v, %v", intent, err)
	}
	if h, err := GetAutomaticMoveHandoff(t.Context(), database, intent.ID); err != nil || h != nil {
		t.Fatalf("manual move has automatic ledger: %+v, %v", h, err)
	}
	targetID, err := CreateMoveTargetAttempt(database, intent.ID, 9201, autoMoveTargetHost, nil, StatusQueued)
	if err != nil {
		t.Fatal(err)
	}
	if err := ConfirmMoveTargetAccepted(database, intent.ID, "moved to host"); err != nil {
		t.Fatalf("manual confirm: %v", err)
	}
	if got, _ := GetAuthoritativeAttemptID(database, 9201); got != targetID {
		t.Fatalf("manual authority = %d, want target %d", got, targetID)
	}
	stops, err := ListPendingMoveInventorySourceStops(database, autoMoveSourceHost)
	if err != nil || len(stops) != 1 || stops[0].RunID != sourceID {
		t.Fatalf("manual exact source stop = %+v, %v", stops, err)
	}
	// Explicit automatic evidence cannot ride on a manual intent.
	insertTestJob(t, database, 9202, "echo manual", "/tmp", StatusQueued, withHost(autoMoveSourceHost))
	_, err = CreateMoveIntent(database, CreateMoveIntentParams{
		JobID: 9202, TargetKind: MoveTargetExisting, TargetHost: autoMoveTargetHost,
		AutomaticHandoff: &AutomaticHandoffOpening{SourcePolicyGeneration: 1},
	})
	if err == nil {
		t.Fatal("manual intent accepted automatic handoff evidence")
	}
	if open, _ := GetOpenMoveIntent(database, 9202); open != nil {
		t.Fatalf("refused manual intent left open: %+v", open)
	}
}

func TestAutomaticDrainOpeningRefusesAllButExactQueuedCordonedSource(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(f *autoMoveFixture, p *CreateMoveIntentParams)
		want   error
	}{
		{"started source wins", func(f *autoMoveFixture, _ *CreateMoveIntentParams) { f.startSource() }, ErrAutomaticMoveSourceStarted},
		{"worker runtime start wins", func(f *autoMoveFixture, _ *CreateMoveIntentParams) {
			if _, err := f.db.Exec(`UPDATE job_attempts SET job_metadata = ? WHERE id = ?`,
				`{"runtime":{"schema_version":1,"start_time":1700000000}}`, f.sourceID); err != nil {
				f.t.Fatal(err)
			}
		}, ErrAutomaticMoveSourceStarted},
		{"source not cordoned", func(f *autoMoveFixture, _ *CreateMoveIntentParams) {
			if err := SetInventoryExecutionTargetCordoned(f.db, autoMoveSourceHost, false, ""); err != nil {
				f.t.Fatal(err)
			}
		}, ErrAutomaticMovePolicyChanged},
		{"stale source generation", func(f *autoMoveFixture, p *CreateMoveIntentParams) {
			p.AutomaticHandoff.SourcePolicyGeneration = f.gen + 1
		}, ErrAutomaticMovePolicyChanged},
		{"expired original admission", func(f *autoMoveFixture, p *CreateMoveIntentParams) {
			p.AutomaticHandoff.Admission = f.qualification(time.Now().Add(-2*time.Hour), time.Hour)
		}, ErrAutomaticMoveQualificationInvalid},
		{"target cordoned", func(f *autoMoveFixture, _ *CreateMoveIntentParams) {
			if err := SetInventoryExecutionTargetCordoned(f.db, autoMoveTargetHost, true, "drain"); err != nil {
				f.t.Fatal(err)
			}
		}, nil},
		{"target is the source", func(f *autoMoveFixture, p *CreateMoveIntentParams) {
			p.TargetHost = autoMoveSourceHost
			p.AutomaticHandoff.Admission.TargetHost = autoMoveSourceHost
		}, nil},
		{"rental target", func(f *autoMoveFixture, p *CreateMoveIntentParams) {
			launch := int64(424242)
			p.TargetHost = ""
			p.TargetLaunchID = &launch
		}, nil},
	}
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newAutoMoveFixture(t, int64(9301+i))
			p := f.params(f.qualification(time.Now().Add(-time.Minute), time.Hour))
			tc.mutate(f, &p)
			intent, err := CreateMoveIntent(f.db, p)
			if err == nil || (tc.want != nil && !errors.Is(err, tc.want)) {
				t.Fatalf("open = %+v, %v; want refusal %v", intent, err, tc.want)
			}
			if open, err := GetOpenMoveIntent(f.db, f.jobID); err != nil || open != nil {
				t.Fatalf("refused automatic move left an intent: %+v, %v", open, err)
			}
		})
	}
	// Positive control: the unmodified fixture opens and preserves the source.
	f := newAutoMoveFixture(t, 9399)
	intent := f.open()
	if f.handoff(intent.ID).Phase != AutomaticMovePhaseTargetPending {
		t.Fatal("positive control did not open")
	}
	f.sourcePreserved()
}

func TestAutomaticDrainSourceStartWinsAtEveryPreRetirementPoint(t *testing.T) {
	t.Run("before destination admission", func(t *testing.T) {
		f := newAutoMoveFixture(t, 9401)
		intent := f.open()
		f.startSource()
		if _, err := CreateMoveTargetAttempt(f.db, intent.ID, f.jobID, autoMoveTargetHost, nil, StatusQueued); !errors.Is(err, ErrAutomaticMoveSourceWon) {
			t.Fatalf("destination admission err = %v, want ErrAutomaticMoveSourceWon", err)
		}
		var targets int
		if err := f.db.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE move_intent_id = ?`, intent.ID).Scan(&targets); err != nil || targets != 0 {
			t.Fatalf("destination attempts = %d, %v", targets, err)
		}
		if state := f.intentState(intent.ID); state != MoveIntentStateObsoleted {
			t.Fatalf("intent = %s, want obsoleted", state)
		}
		if phase := f.handoff(intent.ID).Phase; phase != AutomaticMovePhaseSourceWon {
			t.Fatalf("phase = %s", phase)
		}
		if got := f.authority(); got != f.sourceID {
			t.Fatalf("authority = %d, want running source %d", got, f.sourceID)
		}
	})

	t.Run("after held acceptance", func(t *testing.T) {
		f := newAutoMoveFixture(t, 9402)
		intent, b := f.toHeld()
		out, err := RecordAutomaticMoveSourceStarted(t.Context(), f.db, b, AutomaticMoveSourceStartEvidence{
			Host: autoMoveSourceHost, JobID: f.jobID, RunID: f.sourceID,
			Kind: AutomaticMoveSourceStartRecoveredOwnership, ObservedAt: time.Now(),
		})
		if err != nil || out.Result != AutomaticMoveSourceWon || out.Phase != AutomaticMovePhaseSourceWon {
			t.Fatalf("source start = %+v, %v", out, err)
		}
		f.sourcePreserved()
		if reason := f.abandonedReason(b.TargetRunID); reason != AttemptAbandonedMoveSourceWon {
			t.Fatalf("target abandon reason = %q", reason)
		}
		if state := f.intentState(intent.ID); state != MoveIntentStateObsoleted {
			t.Fatalf("intent = %s", state)
		}
		cancels := f.cancellations()
		if len(cancels) != 1 || cancels[0].RunID != b.TargetRunID || cancels[0].JobID != f.jobID || cancels[0].IntentID != intent.ID {
			t.Fatalf("target cancellations = %+v", cancels)
		}
		if pending, err := ListPendingAutomaticMoveHandoffs(t.Context(), f.db); err != nil || len(pending) != 0 {
			t.Fatalf("resolved handoff still pending: %+v, %v", pending, err)
		}
		now := time.Now()
		f.ackCordon(now)
		out, retirement, err := ArmAutomaticMoveSourceRetirement(t.Context(), f.db, f.armParams(b, now))
		if err != nil || out.Result != AutomaticMoveStale || retirement != nil {
			t.Fatalf("arm after source won = %+v %+v %v", out, retirement, err)
		}
		if len(f.handoff(intent.ID).SourceStartEvidence) == 0 {
			t.Fatal("source start evidence not persisted")
		}
	})

	t.Run("after arming the receiver reports source_started", func(t *testing.T) {
		f := newAutoMoveFixture(t, 9403)
		_, b := f.toArmed()
		expectAutomaticOutcome(t, "source_started", AutomaticMoveSourceWon, AutomaticMovePhaseSourceWon)(
			RecordAutomaticMoveRetirementOutcome(t.Context(), f.db, b, f.retirementReceipt(b, MoveSourceRetirementSourceStarted)))
		f.sourcePreserved()
		if cancels := f.cancellations(); len(cancels) != 1 || cancels[0].RunID != b.TargetRunID {
			t.Fatalf("target cancellations = %+v", cancels)
		}
		expectAutomaticOutcome(t, "late retired", AutomaticMoveConflict, AutomaticMovePhaseSourceWon)(
			RecordAutomaticMoveRetirementOutcome(t.Context(), f.db, b, f.retirementReceipt(b, MoveSourceRetirementRetired)))
	})

	t.Run("database start evidence swept while held", func(t *testing.T) {
		f := newAutoMoveFixture(t, 9404)
		intent, b := f.toHeld()
		f.startSource()
		pruned, err := PruneMoveIntents(f.db, 0)
		if err != nil {
			t.Fatal(err)
		}
		found := false
		for _, p := range pruned {
			if p.ID == intent.ID && p.State == MoveIntentStateObsoleted && strings.HasPrefix(p.Resolution, MoveIntentResolutionAutomaticSourceStarted) {
				found = true
			}
		}
		if !found {
			t.Fatalf("prune = %+v, want source-won repair for %d", pruned, intent.ID)
		}
		if phase := f.handoff(intent.ID).Phase; phase != AutomaticMovePhaseSourceWon {
			t.Fatalf("phase = %s", phase)
		}
		if reason := f.abandonedReason(b.TargetRunID); reason != AttemptAbandonedMoveSourceWon {
			t.Fatalf("target abandon reason = %q", reason)
		}
		if got := f.authority(); got != f.sourceID {
			t.Fatalf("authority = %d", got)
		}
	})

	t.Run("start evidence after positive retirement is a conflict", func(t *testing.T) {
		f := newAutoMoveFixture(t, 9405)
		intent, b := f.toRetired()
		expectAutomaticOutcome(t, "start after retirement", AutomaticMoveConflict, AutomaticMovePhaseSourceRetired)(
			RecordAutomaticMoveSourceStarted(t.Context(), f.db, b, AutomaticMoveSourceStartEvidence{
				Host: autoMoveSourceHost, JobID: f.jobID, RunID: f.sourceID,
				Kind: AutomaticMoveSourceStartObserved, ObservedAt: time.Now(),
			}))
		if reason := f.abandonedReason(b.TargetRunID); reason != "" {
			t.Fatalf("retained target abandoned: %q", reason)
		}
		if state := f.intentState(intent.ID); state != MoveIntentStateOpen {
			t.Fatalf("intent = %s", state)
		}
	})
}

func TestAutomaticDrainSourceCompletionKeepsSourceWins(t *testing.T) {
	f := newAutoMoveFixture(t, 9501)
	intent, b := f.toHeld()
	now := time.Now().Unix()
	if _, err := f.db.Exec(`UPDATE job_attempts SET start_time = ?, end_time = ?, status = ?, exit_code = 0 WHERE id = ?`,
		now-5, now, StatusCompleted, f.sourceID); err != nil {
		t.Fatal(err)
	}
	if state := f.intentState(intent.ID); state != MoveIntentStateObsoleted {
		t.Fatalf("intent = %s, want obsoleted by source result", state)
	}
	if phase := f.handoff(intent.ID).Phase; phase != AutomaticMovePhaseSourceWon {
		t.Fatalf("phase = %s", phase)
	}
	if reason := f.abandonedReason(b.TargetRunID); reason != AttemptAbandonedMoveSourceWon {
		t.Fatalf("target abandon reason = %q", reason)
	}
	if got := f.authority(); got != f.sourceID {
		t.Fatalf("authority = %d, want completed source %d", got, f.sourceID)
	}
	if cancels := f.cancellations(); len(cancels) != 1 || cancels[0].RunID != b.TargetRunID {
		t.Fatalf("target cancellations = %+v", cancels)
	}
}

func TestAutomaticDestinationFinishingFirstNeverCutsOverAndIsCanceledWhenSourceWins(t *testing.T) {
	f := newAutoMoveFixture(t, 9601)
	intent, b := f.toHeld()
	// Counterfactual: the held destination started and finished anyway.
	now := time.Now().Unix()
	if _, err := f.db.Exec(`UPDATE job_attempts SET start_time = ?, end_time = ?, status = ?, exit_code = 0 WHERE id = ?`,
		now-5, now, StatusCompleted, b.TargetRunID); err != nil {
		t.Fatal(err)
	}
	if state := f.intentState(intent.ID); state != MoveIntentStateOpen {
		t.Fatalf("automatic target result confirmed the move: intent %s", state)
	}
	if _, err := PruneMoveIntents(f.db, 0); err != nil {
		t.Fatal(err)
	}
	if state := f.intentState(intent.ID); state != MoveIntentStateOpen {
		t.Fatalf("prune confirmed an automatic move: %s", state)
	}
	f.sourcePreserved()
	expectAutomaticOutcome(t, "source start", AutomaticMoveSourceWon, AutomaticMovePhaseSourceWon)(
		RecordAutomaticMoveSourceStarted(t.Context(), f.db, b, AutomaticMoveSourceStartEvidence{
			Host: autoMoveSourceHost, JobID: f.jobID, RunID: f.sourceID,
			Kind: AutomaticMoveSourceStartDescendant, ObservedAt: time.Now(),
		}))
	cancels := f.cancellations()
	if len(cancels) != 1 || cancels[0].RunID != b.TargetRunID || !cancels[0].TargetStarted {
		t.Fatalf("started destination not selected for cancellation: %+v", cancels)
	}

	// Manual counterpart is unchanged: a target finishing first confirms.
	insertTestJob(t, f.db, 9602, "echo manual", "/tmp", StatusQueued, withHost("host-manual-source"))
	manual, err := CreateMoveIntent(f.db, CreateMoveIntentParams{JobID: 9602, TargetKind: MoveTargetExisting, TargetHost: autoMoveTargetHost})
	if err != nil {
		t.Fatal(err)
	}
	manualTarget, err := CreateMoveTargetAttempt(f.db, manual.ID, 9602, autoMoveTargetHost, nil, StatusQueued)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.db.Exec(`UPDATE job_attempts SET start_time = ?, end_time = ?, status = ?, exit_code = 0 WHERE id = ?`,
		now-5, now, StatusCompleted, manualTarget); err != nil {
		t.Fatal(err)
	}
	if state := f.intentState(manual.ID); state != MoveIntentStateConfirmed {
		t.Fatalf("manual target-first = %s, want confirmed", state)
	}
}

func TestAutomaticDrainRetirementOutcomes(t *testing.T) {
	t.Run("admission_changed cancels before retirement", func(t *testing.T) {
		f := newAutoMoveFixture(t, 9701)
		intent, b := f.toArmed()
		expectAutomaticOutcome(t, "admission_changed", AutomaticMoveCanceled, AutomaticMovePhaseCanceled)(
			RecordAutomaticMoveRetirementOutcome(t.Context(), f.db, b, f.retirementReceipt(b, MoveSourceRetirementAdmissionChanged)))
		f.sourcePreserved()
		if state := f.intentState(intent.ID); state != MoveIntentStateCanceled {
			t.Fatalf("intent = %s", state)
		}
		if reason := f.abandonedReason(b.TargetRunID); reason != AttemptAbandonedMoveDestinationRejected {
			t.Fatalf("target abandon reason = %q", reason)
		}
		if cancels := f.cancellations(); len(cancels) != 1 {
			t.Fatalf("target cancellations = %+v", cancels)
		}
		expectAutomaticOutcome(t, "confirm", AutomaticMoveStale, AutomaticMovePhaseCanceled)(
			ConfirmAutomaticMoveCutover(t.Context(), f.db, b, f.qualification(time.Now().Add(-time.Second), time.Hour), time.Now()))
		expectAutomaticOutcome(t, "replay", AutomaticMoveAlreadyApplied, AutomaticMovePhaseCanceled)(
			RecordAutomaticMoveRetirementOutcome(t.Context(), f.db, b, f.retirementReceipt(b, MoveSourceRetirementAdmissionChanged)))
	})

	t.Run("unknown_attempt holds and never cuts over", func(t *testing.T) {
		f := newAutoMoveFixture(t, 9702)
		intent, b := f.toArmed()
		expectAutomaticOutcome(t, "unknown_attempt", AutomaticMoveHeld, AutomaticMovePhaseSourceUnknown)(
			RecordAutomaticMoveRetirementOutcome(t.Context(), f.db, b, f.retirementReceipt(b, MoveSourceRetirementUnknownAttempt)))
		expectAutomaticOutcome(t, "confirm", AutomaticMoveHeld, AutomaticMovePhaseSourceUnknown)(
			ConfirmAutomaticMoveCutover(t.Context(), f.db, b, f.qualification(time.Now().Add(-time.Second), time.Hour), time.Now()))
		expectAutomaticOutcome(t, "late retired", AutomaticMoveConflict, AutomaticMovePhaseSourceUnknown)(
			RecordAutomaticMoveRetirementOutcome(t.Context(), f.db, b, f.retirementReceipt(b, MoveSourceRetirementRetired)))
		f.sourcePreserved()
		expectAutomaticOutcome(t, "cancel", AutomaticMoveCanceled, AutomaticMovePhaseCanceled)(
			CancelAutomaticMoveHandoff(t.Context(), f.db, b, "operator abandoned unknown handoff", time.Now()))
		if state := f.intentState(intent.ID); state != MoveIntentStateCanceled {
			t.Fatalf("intent = %s", state)
		}
		f.sourcePreserved()
	})

	t.Run("absent receipt stays armed and retains target", func(t *testing.T) {
		f := newAutoMoveFixture(t, 9703)
		intent, b := f.toArmed()
		expectAutomaticOutcome(t, "confirm", AutomaticMoveHeld, AutomaticMovePhaseRetirementArmed)(
			ConfirmAutomaticMoveCutover(t.Context(), f.db, b, f.qualification(time.Now().Add(-time.Second), time.Hour), time.Now()))
		expectAutomaticOutcome(t, "cancel", AutomaticMoveHeld, AutomaticMovePhaseRetirementArmed)(
			CancelAutomaticMoveHandoff(t.Context(), f.db, b, "", time.Now()))
		if err := ResolveMoveIntent(f.db, intent.ID, MoveIntentStateCanceled, "rollback"); !errors.Is(err, ErrAutomaticMoveTargetRetained) {
			t.Fatalf("rollback err = %v, want ErrAutomaticMoveTargetRetained", err)
		}
		if reason := f.abandonedReason(b.TargetRunID); reason != "" {
			t.Fatalf("armed target abandoned: %q", reason)
		}
		armed, err := ListArmedAutomaticMoveSourceRetirements(t.Context(), f.db, autoMoveSourceHost)
		if err != nil || len(armed) != 1 || armed[0].IntentID != intent.ID {
			t.Fatalf("armed retirement must stay listed for retry: %+v, %v", armed, err)
		}
	})

	t.Run("receipt for a different generation is refused", func(t *testing.T) {
		f := newAutoMoveFixture(t, 9704)
		intent, b := f.toArmed()
		receipt := f.retirementReceipt(b, MoveSourceRetirementRetired)
		receipt.AdmissionGeneration = f.gen + 1
		if _, err := RecordAutomaticMoveRetirementOutcome(t.Context(), f.db, b, receipt); err == nil {
			t.Fatal("retirement receipt for another generation accepted")
		}
		if phase := f.handoff(intent.ID).Phase; phase != AutomaticMovePhaseRetirementArmed {
			t.Fatalf("phase = %s", phase)
		}
	})
}

func TestAutomaticDrainRejectsChangedIdentityPolicyAndStaleEvidence(t *testing.T) {
	f := newAutoMoveFixture(t, 9801)
	intent, b := f.toHeld()
	ctx := t.Context()

	wrongIntent := f.heldReceipt(b, MoveAdmissionHeld)
	wrongIntent.MoveIntentID = intent.ID + 1000
	if _, err := RecordAutomaticMoveTargetHeld(ctx, f.db, b, wrongIntent); err == nil {
		t.Fatal("held receipt for another intent accepted")
	}
	changed := b
	changed.SourcePolicyGeneration = f.gen + 1
	now := time.Now()
	f.ackCordon(now)
	out, retirement, err := ArmAutomaticMoveSourceRetirement(ctx, f.db, f.armParams(changed, now))
	if err != nil || out.Result != AutomaticMoveStale || retirement != nil {
		t.Fatalf("arm with changed binding = %+v %+v %v", out, retirement, err)
	}

	notQueued := f.armParams(b, now)
	notQueued.Custody.Queued = false
	if out, _, err := ArmAutomaticMoveSourceRetirement(ctx, f.db, notQueued); err != nil || out.Result != AutomaticMoveHeld {
		t.Fatalf("arm without exact queued custody = %+v %v", out, err)
	}
	staleCustody := f.armParams(b, now)
	staleCustody.Custody.ObservedAt = now.Add(-10 * time.Minute)
	if out, _, err := ArmAutomaticMoveSourceRetirement(ctx, f.db, staleCustody); err != nil || out.Result != AutomaticMoveHeld {
		t.Fatalf("arm with stale custody = %+v %v", out, err)
	}
	f.ackCordon(now.Add(-10 * time.Minute))
	if out, _, err := ArmAutomaticMoveSourceRetirement(ctx, f.db, f.armParams(b, now)); err != nil || out.Result != AutomaticMoveHeld {
		t.Fatalf("arm with stale cordon acknowledgment = %+v %v", out, err)
	}
	// An uncordon raced the controller: never arm.
	f.ackCordon(now)
	if err := SetInventoryExecutionTargetCordoned(f.db, autoMoveSourceHost, false, ""); err != nil {
		t.Fatal(err)
	}
	if out, _, err := ArmAutomaticMoveSourceRetirement(ctx, f.db, f.armParams(b, now)); err != nil || out.Result != AutomaticMoveHeld {
		t.Fatalf("arm after uncordon = %+v %v", out, err)
	}
	// A later re-cordon is a new generation, not the bound drain.
	if err := SetInventoryExecutionTargetCordoned(f.db, autoMoveSourceHost, true, "drain again"); err != nil {
		t.Fatal(err)
	}
	if out, _, err := ArmAutomaticMoveSourceRetirement(ctx, f.db, f.armParams(b, now)); err != nil || out.Result != AutomaticMoveHeld {
		t.Fatalf("arm after re-cordon = %+v %v", out, err)
	}
	if phase := f.handoff(intent.ID).Phase; phase != AutomaticMovePhaseTargetHeld {
		t.Fatalf("phase = %s, want target_held", phase)
	}
	f.sourcePreserved()

	if _, err := f.db.Exec(`UPDATE move_intents SET cutover_policy = 'manual' WHERE id = ?`, intent.ID); err == nil ||
		!strings.Contains(err.Error(), "cutover policy is immutable") {
		t.Fatalf("policy rewrite err = %v", err)
	}
	if _, err := f.db.Exec(`UPDATE move_automatic_handoffs SET source_run_id = ? WHERE intent_id = ?`, b.TargetRunID, intent.ID); err == nil ||
		!strings.Contains(err.Error(), "immutable") {
		t.Fatalf("handoff identity rewrite err = %v", err)
	}
	if _, err := f.db.Exec(`UPDATE move_intents SET state = 'confirmed', resolved_at = 1 WHERE id = ?`, intent.ID); err == nil {
		t.Fatal("raw confirmation of an unretired automatic move succeeded")
	}
}

func TestAutomaticDrainConcurrentTransitionsAreCASGuarded(t *testing.T) {
	f := newAutoMoveFixture(t, 9901)
	ctx := t.Context()
	_, b := f.toHeld()
	now := time.Now()
	f.ackCordon(now)

	results := make([]AutomaticMoveOutcome, 2)
	errs := make([]error, 2)
	var wg sync.WaitGroup
	for i := range results {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			results[i], _, errs[i] = ArmAutomaticMoveSourceRetirement(ctx, f.db, f.armParams(b, now))
		}(i)
	}
	wg.Wait()
	assertOneAppliedOneReplay(t, "arm", results, errs)

	expectAutomaticOutcome(t, "retired", AutomaticMoveApplied, AutomaticMovePhaseSourceRetired)(
		RecordAutomaticMoveRetirementOutcome(ctx, f.db, b, f.retirementReceipt(b, MoveSourceRetirementRetired)))
	for i := range results {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			results[i], errs[i] = ConfirmAutomaticMoveCutover(ctx, f.db, b, f.qualification(now.Add(-time.Second), time.Hour), now)
		}(i)
	}
	wg.Wait()
	assertOneAppliedOneReplay(t, "confirm", results, errs)
	if got := f.authority(); got != b.TargetRunID {
		t.Fatalf("authority = %d, want target %d", got, b.TargetRunID)
	}
}

func assertOneAppliedOneReplay(t *testing.T, step string, results []AutomaticMoveOutcome, errs []error) {
	t.Helper()
	applied, replay := 0, 0
	for i, out := range results {
		if errs[i] != nil {
			t.Fatalf("%s[%d] err = %v", step, i, errs[i])
		}
		switch out.Result {
		case AutomaticMoveApplied:
			applied++
		case AutomaticMoveAlreadyApplied:
			replay++
		}
	}
	if applied != 1 || replay != 1 {
		t.Fatalf("%s outcomes = %+v, want one applied and one replay", step, results)
	}
}

func TestAutomaticDrainNeverLosesTargetAfterPositiveRetirement(t *testing.T) {
	f := newAutoMoveFixture(t, 10001)
	intent, b := f.toRetired()

	if err := ResolveMoveIntent(f.db, intent.ID, MoveIntentStateCanceled, "move failed; restored to source"); !errors.Is(err, ErrAutomaticMoveTargetRetained) {
		t.Fatalf("rollback err = %v", err)
	}
	if err := RequeueByID(f.db, f.jobID); !errors.Is(err, ErrAutomaticMoveTargetRetained) {
		t.Fatalf("requeue err = %v", err)
	}
	if _, err := f.db.Exec(`UPDATE move_intents SET state = 'canceled', resolved_at = 1 WHERE id = ?`, intent.ID); err == nil {
		t.Fatal("raw cancel after positive retirement succeeded")
	}
	if err := AbandonAttempt(f.db, f.sourceID, AttemptAbandonedDuplicateSuperseded, nil); err == nil {
		t.Fatal("foreign source abandonment obsoleted a retired handoff")
	}
	if _, err := PruneMoveIntents(f.db, 0); err != nil {
		t.Fatal(err)
	}
	expectAutomaticOutcome(t, "cancel", AutomaticMoveHeld, AutomaticMovePhaseSourceRetired)(
		CancelAutomaticMoveHandoff(t.Context(), f.db, b, "", time.Now()))
	if state := f.intentState(intent.ID); state != MoveIntentStateOpen {
		t.Fatalf("intent = %s, want open", state)
	}
	if reason := f.abandonedReason(b.TargetRunID); reason != "" {
		t.Fatalf("only accepted target abandoned: %q", reason)
	}
	if reason := f.abandonedReason(f.sourceID); reason != "" {
		t.Fatalf("source abandoned without cutover: %q", reason)
	}
	pending, err := ListPendingAutomaticMoveHandoffs(t.Context(), f.db)
	if err != nil || len(pending) != 1 || pending[0].Phase != AutomaticMovePhaseSourceRetired {
		t.Fatalf("retired handoff must remain reconcilable: %+v, %v", pending, err)
	}

	// An explicit user kill is the only non-cutover exit; it cancels the target.
	if _, err := f.db.Exec(`UPDATE jobs SET requested_status = ? WHERE id = ?`, StatusKilled, f.jobID); err != nil {
		t.Fatalf("user kill: %v", err)
	}
	if phase := f.handoff(intent.ID).Phase; phase != AutomaticMovePhaseSourceWon {
		t.Fatalf("phase after kill = %s", phase)
	}
	if cancels := f.cancellations(); len(cancels) != 1 || cancels[0].RunID != b.TargetRunID {
		t.Fatalf("killed job target cancellations = %+v", cancels)
	}
}

func TestAutomaticDrainPreArmCancelExpiryAndRequeuePreserveSource(t *testing.T) {
	t.Run("explicit cancel and exact target cancellation observations", func(t *testing.T) {
		f := newAutoMoveFixture(t, 10101)
		intent, b := f.toHeld()
		expectAutomaticOutcome(t, "cancel", AutomaticMoveCanceled, AutomaticMovePhaseCanceled)(
			CancelAutomaticMoveHandoff(t.Context(), f.db, b, "destination qualification withdrawn", time.Now()))
		f.sourcePreserved()
		if state := f.intentState(intent.ID); state != MoveIntentStateCanceled {
			t.Fatalf("intent = %s", state)
		}
		cancels := f.cancellations()
		if len(cancels) != 1 || cancels[0].RunID != b.TargetRunID {
			t.Fatalf("cancellations = %+v", cancels)
		}
		now := time.Now()
		if err := RecordAutomaticMoveTargetCancelObservation(t.Context(), f.db, cancels[0], true, false, false, now); err != nil {
			t.Fatal(err)
		}
		if cancels = f.cancellations(); len(cancels) != 1 || cancels[0].PublishedAt == nil || cancels[0].FencedAt != nil {
			t.Fatalf("publication closed the obligation: %+v", cancels)
		}
		if err := RecordAutomaticMoveTargetCancelObservation(t.Context(), f.db, cancels[0], false, true, true, now); err != nil {
			t.Fatal(err)
		}
		if cancels = f.cancellations(); len(cancels) != 0 {
			t.Fatalf("observed fence and absence must close the obligation: %+v", cancels)
		}
	})

	t.Run("original admission expiry before arming", func(t *testing.T) {
		f := newAutoMoveFixture(t, 10102)
		created := time.Now()
		expires := time.Unix(created.Unix()+2, 0)
		admission := f.qualification(created.Add(-time.Minute), 0)
		admission.ExpiresAt = expires
		intent, err := CreateMoveIntent(f.db, f.params(admission))
		if err != nil {
			t.Fatal(err)
		}
		f.createTarget(intent.ID)
		for time.Now().Unix() < expires.Unix() {
			time.Sleep(100 * time.Millisecond)
		}
		pruned, err := PruneMoveIntents(f.db, time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		if len(pruned) != 1 || pruned[0].ID != intent.ID || pruned[0].Resolution != MoveIntentResolutionAutomaticAdmissionExpired {
			t.Fatalf("expiry prune = %+v", pruned)
		}
		if phase := f.handoff(intent.ID).Phase; phase != AutomaticMovePhaseCanceled {
			t.Fatalf("phase = %s", phase)
		}
		f.sourcePreserved()
	})

	t.Run("ordinary requeue before arming cancels the handoff", func(t *testing.T) {
		f := newAutoMoveFixture(t, 10103)
		intent, b := f.toHeld()
		if err := RequeueByID(f.db, f.jobID); err != nil {
			t.Fatalf("requeue before arming: %v", err)
		}
		if state := f.intentState(intent.ID); state != MoveIntentStateCanceled {
			t.Fatalf("intent = %s", state)
		}
		if phase := f.handoff(intent.ID).Phase; phase != AutomaticMovePhaseCanceled {
			t.Fatalf("phase = %s", phase)
		}
		if cancels := f.cancellations(); len(cancels) != 1 || cancels[0].RunID != b.TargetRunID {
			t.Fatalf("cancellations = %+v", cancels)
		}
	})
}

func TestAutomaticDrainCrashRetryResumesFromDurablePhase(t *testing.T) {
	f := newAutoMoveFixture(t, 10201)
	ctx := t.Context()
	intent := f.open()
	targetID := f.createTarget(intent.ID)
	// Crash after destination admission, before held acceptance: the durable
	// phase and bound run are the resume point; no second destination.
	pending, err := ListPendingAutomaticMoveHandoffs(ctx, f.db)
	if err != nil || len(pending) != 1 || pending[0].Phase != AutomaticMovePhaseTargetPending || pending[0].TargetRunID != targetID {
		t.Fatalf("resume set = %+v, %v", pending, err)
	}
	if _, err := CreateMoveTargetAttempt(f.db, intent.ID, f.jobID, autoMoveTargetHost, nil, StatusQueued); err == nil {
		t.Fatal("second destination attempt admitted for one automatic handoff")
	}
	b := pending[0].Binding()
	expectAutomaticOutcome(t, "held", AutomaticMoveApplied, AutomaticMovePhaseTargetHeld)(
		RecordAutomaticMoveTargetHeld(ctx, f.db, b, f.heldReceipt(b, MoveAdmissionHeld)))
	now := time.Now()
	f.ackCordon(now)
	_, first, err := ArmAutomaticMoveSourceRetirement(ctx, f.db, f.armParams(b, now))
	if err != nil || first == nil {
		t.Fatalf("arm: %+v %v", first, err)
	}
	// Crash before publication: arming again returns the identical command.
	out, again, err := ArmAutomaticMoveSourceRetirement(ctx, f.db, f.armParams(b, now))
	if err != nil || out.Result != AutomaticMoveAlreadyApplied || again == nil || *again != *first {
		t.Fatalf("re-arm = %+v %+v %v, want identical %+v", out, again, err, first)
	}
	expectAutomaticOutcome(t, "retired", AutomaticMoveApplied, AutomaticMovePhaseSourceRetired)(
		RecordAutomaticMoveRetirementOutcome(ctx, f.db, b, f.retirementReceipt(b, MoveSourceRetirementRetired)))
	expectAutomaticOutcome(t, "retired replay", AutomaticMoveAlreadyApplied, AutomaticMovePhaseSourceRetired)(
		RecordAutomaticMoveRetirementOutcome(ctx, f.db, b, f.retirementReceipt(b, MoveSourceRetirementRetired)))
	// Release before cutover is a conflict, never a fake release.
	expectAutomaticOutcome(t, "premature release", AutomaticMoveConflict, AutomaticMovePhaseSourceRetired)(
		RecordAutomaticMoveTargetReleased(ctx, f.db, b, f.heldReceipt(b, MoveAdmissionReleased)))
	expectAutomaticOutcome(t, "confirm", AutomaticMoveApplied, AutomaticMovePhaseConfirmed)(
		ConfirmAutomaticMoveCutover(ctx, f.db, b, f.qualification(now.Add(-time.Second), time.Hour), now))
	// Crash before release: the confirmed held target is listed for release,
	// and stays the single destination attempt.
	unreleased, err := ListConfirmedUnreleasedAutomaticMoveTargets(ctx, f.db, autoMoveTargetHost)
	if err != nil || len(unreleased) != 1 || unreleased[0].Binding() != b {
		t.Fatalf("unreleased = %+v, %v", unreleased, err)
	}
	var destinations int
	if err := f.db.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE move_intent_id = ?`, intent.ID).Scan(&destinations); err != nil || destinations != 1 {
		t.Fatalf("destination attempts = %d, %v", destinations, err)
	}
	expectAutomaticOutcome(t, "released", AutomaticMoveApplied, AutomaticMovePhaseReleased)(
		RecordAutomaticMoveTargetReleased(ctx, f.db, b, f.heldReceipt(b, MoveAdmissionReleased)))
}

func TestOriginalHostPlacementIntentIsImmutable(t *testing.T) {
	database := SetupTestDB(t)
	insertTestJob(t, database, 10301, "python train.py", "/tmp", StatusQueued)
	const original = `{"max_spend_cents":900,"host_placement_intent":{"opaque":"original-intent"}}`
	if _, err := database.Exec(`UPDATE jobs SET cli_overrides = ? WHERE id = ?`, original, 10301); err != nil {
		t.Fatalf("first intent write: %v", err)
	}
	// Unrelated overrides stay editable while the intent object is preserved.
	if _, err := database.Exec(`UPDATE jobs SET cli_overrides = ? WHERE id = ?`,
		`{"host_placement_intent":{"opaque":"original-intent"},"max_spend_cents":1200}`, 10301); err != nil {
		t.Fatalf("unrelated override edit: %v", err)
	}
	rejected := []struct {
		name, stmt string
		arg        any
	}{
		{"replace intent", `UPDATE jobs SET cli_overrides = ? WHERE id = 10301`, `{"max_spend_cents":1200,"host_placement_intent":{"opaque":"other-intent"}}`},
		{"drop intent", `UPDATE jobs SET cli_overrides = ? WHERE id = 10301`, `{"max_spend_cents":1200}`},
		{"clear overrides", `UPDATE jobs SET cli_overrides = ? WHERE id = 10301`, nil},
		{"invalid json", `UPDATE jobs SET cli_overrides = ? WHERE id = 10301`, `not json`},
		{"intent not an object", `UPDATE jobs SET cli_overrides = ? WHERE id = 10301`, `{"host_placement_intent":"original-intent"}`},
		{"bound command", `UPDATE jobs SET command = ? WHERE id = 10301`, `python other.py`},
	}
	for _, tc := range rejected {
		if _, err := database.Exec(tc.stmt, tc.arg); err == nil || !strings.Contains(err.Error(), "immutable") {
			t.Fatalf("%s: err = %v, want immutable refusal", tc.name, err)
		}
	}
	var command string
	var intent, spend sql.NullString
	if err := database.QueryRow(`SELECT command, json_extract(cli_overrides, '$.host_placement_intent.opaque'),
		CAST(json_extract(cli_overrides, '$.max_spend_cents') AS TEXT) FROM jobs WHERE id = 10301`).Scan(&command, &intent, &spend); err != nil {
		t.Fatal(err)
	}
	if command != "python train.py" || intent.String != "original-intent" || spend.String != "1200" {
		t.Fatalf("job = %q %v %v", command, intent, spend)
	}

	// Positive control: a job without an intent stays fully editable.
	insertTestJob(t, database, 10302, "python train.py", "/tmp", StatusQueued)
	if _, err := database.Exec(`UPDATE jobs SET command = 'python other.py', cli_overrides = '{"max_spend_cents":5}' WHERE id = 10302`); err != nil {
		t.Fatalf("job without intent refused edit: %v", err)
	}
}
