package orchestration

import (
	"context"
	"database/sql"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/placementintent"
)

const poolMoveCommand = "python train.py"

// poolMoveFixture is a queued job on host-alpha with pool authority over
// host-alpha, host-beta and host-gamma, attached through the production path.
// Only the SDK/consumer qualifier, the original-constraint evaluation and the
// final host move are stubbed; the gate, the policy lookup, the recheck and the
// database are real.
type poolMoveFixture struct {
	t        *testing.T
	database *sql.DB
	job      *db.Job

	qualified       []string
	qualifiedJobs   []string
	qualifiedCmds   []string
	moved           []string
	openings        []db.AutomaticHandoffOpening
	qualifyErr      map[string]error
	qualifyHook     func(host string)
	constraintsFor  map[string]hostConstraintVerdict
	moveErr         error
	qualifyValidFor time.Duration
	// sourceGeneration is host-alpha's acknowledged cordon generation.
	sourceGeneration int64
}

func newPoolMoveFixture(t *testing.T, withIntent bool, inventoryHosts ...string) *poolMoveFixture {
	t.Helper()
	database := db.SetupTestDB(t)
	job := recordMoveReceiverJob(t, database, "host-alpha")
	f := &poolMoveFixture{
		t:               t,
		database:        database,
		qualifyErr:      map[string]error{},
		qualifyValidFor: 10 * time.Minute,
		constraintsFor: map[string]hostConstraintVerdict{
			"host-alpha": {Decision: PlacementAdmit},
			"host-beta":  {Decision: PlacementAdmit},
			"host-gamma": {Decision: PlacementAdmit},
		},
	}
	for _, host := range inventoryHosts {
		if err := db.UpsertInventoryExecutionTarget(database, host); err != nil {
			t.Fatalf("register %s: %v", host, err)
		}
	}
	if withIntent {
		intent := testPlacementIntent(t)
		intent.Candidates = []string{"host-alpha", "host-beta", "host-gamma"}
		intent.CommandSHA256 = placementintent.CommandDigest(poolMoveCommand)
		intent.SDKRequest.Candidate.Host = "host-alpha"
		// Attached to an existing job, the SDK binding names that job; the empty
		// job_id is only valid at the initial weft run.
		intent.SDKRequest.Binding.JobID = ids.FormatJobID(job.ID)
		if err := db.AttachHostPlacementIntent(context.Background(), database, job.ID, intent); err != nil {
			t.Fatalf("attach placement intent: %v", err)
		}
	}
	// Automatic movement needs source-generation authority: the source host
	// is cordoned and its runner positively acknowledged that generation.
	f.sourceGeneration = cordonAndAcknowledge(t, database, "host-alpha")
	reloaded, err := db.GetJobByID(database, job.ID)
	if err != nil || reloaded == nil {
		t.Fatalf("reload job: %v", err)
	}
	f.job = reloaded

	previousQualifier, previousExecutor, previousConstraints := DefaultPlacementQualifier, poolMoveExecutor, poolMoveConstraints
	t.Cleanup(func() {
		DefaultPlacementQualifier, poolMoveExecutor, poolMoveConstraints = previousQualifier, previousExecutor, previousConstraints
	})
	DefaultPlacementQualifier = f.qualify
	poolMoveConstraints = func(context.Context, *sql.DB, *config.Config, *db.Job) map[string]hostConstraintVerdict {
		return f.constraintsFor
	}
	poolMoveExecutor = func(_ context.Context, _ *sql.DB, _ *db.Job, host string, opening db.AutomaticHandoffOpening) (string, error) {
		f.moved = append(f.moved, host)
		f.openings = append(f.openings, opening)
		return host, f.moveErr
	}
	return f
}

// cordonAndAcknowledge cordons host through the native cordon transaction
// and records the runner's exact acknowledgment of the resulting generation.
func cordonAndAcknowledge(t *testing.T, database *sql.DB, host string) int64 {
	t.Helper()
	if err := db.SetInventoryExecutionTargetCordoned(database, host, true, "drain"); err != nil {
		t.Fatalf("cordon %s: %v", host, err)
	}
	admission, err := db.GetInventoryHostAdmission(context.Background(), database, host)
	if err != nil || admission == nil || !admission.Cordoned {
		t.Fatalf("cordon policy for %s = %+v, %v", host, admission, err)
	}
	acknowledged, err := db.RecordInventoryHostAdmissionObservation(context.Background(), database, host, admission.Generation, true, time.Now())
	if err != nil || !acknowledged {
		t.Fatalf("acknowledge cordon generation %d on %s = %t, %v", admission.Generation, host, acknowledged, err)
	}
	return admission.Generation
}

func (f *poolMoveFixture) qualify(_ context.Context, intent *placementintent.Intent, jobID, command, host string) (*placementintent.Qualification, error) {
	f.qualified = append(f.qualified, host)
	f.qualifiedJobs = append(f.qualifiedJobs, jobID)
	f.qualifiedCmds = append(f.qualifiedCmds, command)
	if f.qualifyHook != nil {
		f.qualifyHook(host)
	}
	if err := f.qualifyErr[host]; err != nil {
		return nil, err
	}
	request, err := intent.RequestFor(jobID, host)
	if err != nil {
		return nil, err
	}
	return &placementintent.Qualification{
		Binding:       request.Binding,
		Host:          host,
		RequestSHA256: strings.Repeat("a", 64),
		ValidUntil:    time.Now().Add(f.qualifyValidFor),
	}, nil
}

func (f *poolMoveFixture) run() (string, error) {
	f.t.Helper()
	return ExecuteAutomaticPoolMove(context.Background(), f.database, nil, nil, f.job.ID)
}

func (f *poolMoveFixture) requireUntouched() {
	f.t.Helper()
	if len(f.qualified) != 0 || len(f.moved) != 0 {
		f.t.Fatalf("qualified %v and moved %v, want neither", f.qualified, f.moved)
	}
}

func TestAutomaticPoolMoveNeverWidensAPinWithoutIntent(t *testing.T) {
	f := newPoolMoveFixture(t, false, "host-beta", "host-gamma")
	host, err := f.run()
	if !errors.Is(err, ErrPlacementGateNotApplicable) {
		t.Fatalf("err = %v, want ErrPlacementGateNotApplicable", err)
	}
	if host != "" {
		t.Fatalf("moved to %q without pool authority", host)
	}
	f.requireUntouched()
}

func TestAutomaticPoolMoveAdmitsFirstUsableCandidateAndSkipsCurrentHost(t *testing.T) {
	f := newPoolMoveFixture(t, true, "host-alpha", "host-beta", "host-gamma")
	host, err := f.run()
	if err != nil {
		t.Fatalf("ExecuteAutomaticPoolMove: %v", err)
	}
	if host != "host-beta" || !reflect.DeepEqual(f.moved, []string{"host-beta"}) {
		t.Fatalf("host = %q, moved = %v, want host-beta only", host, f.moved)
	}
	// The source's own host is never a destination and is not even qualified.
	if !reflect.DeepEqual(f.qualified, []string{"host-beta"}) {
		t.Fatalf("qualified %v, want only host-beta", f.qualified)
	}
	displayID := ids.FormatJobID(f.job.ID)
	if f.qualifiedJobs[0] != displayID || f.qualifiedCmds[0] != poolMoveCommand {
		t.Fatalf("qualification got job %q command %q, want %q and %q", f.qualifiedJobs[0], f.qualifiedCmds[0], displayID, poolMoveCommand)
	}
}

func TestAutomaticPoolMoveSkipsCordonedAndUnobservedHostsWithoutQualifying(t *testing.T) {
	// host-beta is cordoned; host-gamma has no execution-target row at all, so
	// its cordon state is unknown and must not be read as "not cordoned".
	f := newPoolMoveFixture(t, true, "host-alpha", "host-beta")
	if err := db.SetInventoryExecutionTargetCordoned(f.database, "host-beta", true, "scheduled drain"); err != nil {
		t.Fatal(err)
	}
	host, err := f.run()
	if !errors.Is(err, ErrNoPlacementAdmitted) || host != "" {
		t.Fatalf("host = %q, err = %v, want ErrNoPlacementAdmitted", host, err)
	}
	for _, want := range []string{"host-beta refuse", "scheduled drain", "host-gamma unknown", "status unknown"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("error %q does not mention %q", err, want)
		}
	}
	f.requireUntouched()
}

func TestAutomaticPoolMoveRefusesHostsFailingOriginalConstraints(t *testing.T) {
	f := newPoolMoveFixture(t, true, "host-alpha", "host-beta", "host-gamma")
	f.constraintsFor["host-beta"] = hostConstraintVerdict{Decision: PlacementRefuse, Reasons: []string{"needs A100"}}
	f.constraintsFor["host-gamma"] = hostConstraintVerdict{Decision: PlacementUnknown, Reasons: []string{"host state stale"}}
	_, err := f.run()
	if !errors.Is(err, ErrNoPlacementAdmitted) {
		t.Fatalf("err = %v, want ErrNoPlacementAdmitted", err)
	}
	for _, want := range []string{"host-beta refuse", "needs A100", "host-gamma unknown", "host state stale"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("error %q does not mention %q", err, want)
		}
	}
	f.requireUntouched()
}

func TestAutomaticPoolMoveHoldsWhenQualificationIsUnavailable(t *testing.T) {
	f := newPoolMoveFixture(t, true, "host-alpha", "host-beta", "host-gamma")
	f.qualifyErr["host-beta"] = errors.New("agent-review placement qualification unavailable")
	f.qualifyErr["host-gamma"] = errors.New("agent-execution placement qualification unavailable")
	_, err := f.run()
	if !errors.Is(err, ErrNoPlacementAdmitted) {
		t.Fatalf("err = %v, want ErrNoPlacementAdmitted", err)
	}
	if !strings.Contains(err.Error(), "host-beta unknown") || !strings.Contains(err.Error(), "status unknown") {
		t.Fatalf("error %q does not report an operational hold", err)
	}
	if len(f.moved) != 0 {
		t.Fatalf("moved %v without an admission", f.moved)
	}
}

func TestAutomaticPoolMoveFallsThroughToNextCandidateWhenDestinationCordonsDuringQualification(t *testing.T) {
	f := newPoolMoveFixture(t, true, "host-alpha", "host-beta", "host-gamma")
	f.qualifyHook = func(host string) {
		if host == "host-beta" {
			if err := db.SetInventoryExecutionTargetCordoned(f.database, "host-beta", true, "cordon raced qualification"); err != nil {
				t.Fatal(err)
			}
		}
	}
	host, err := f.run()
	if err != nil {
		t.Fatalf("ExecuteAutomaticPoolMove: %v", err)
	}
	if host != "host-gamma" || !reflect.DeepEqual(f.moved, []string{"host-gamma"}) {
		t.Fatalf("host = %q, moved = %v, want host-gamma only", host, f.moved)
	}
	if !reflect.DeepEqual(f.qualified, []string{"host-beta", "host-gamma"}) {
		t.Fatalf("qualified %v, want host-beta then host-gamma", f.qualified)
	}
}

func TestAutomaticPoolMoveRefusesWhenSourceStartsDuringQualification(t *testing.T) {
	f := newPoolMoveFixture(t, true, "host-alpha", "host-beta", "host-gamma")
	f.qualifyHook = func(string) {
		f.startSource()
	}
	_, err := f.run()
	if !errors.Is(err, ErrNoPlacementAdmitted) {
		t.Fatalf("err = %v, want ErrNoPlacementAdmitted", err)
	}
	if !strings.Contains(err.Error(), "source generation changed") {
		t.Fatalf("error %q does not name the source change", err)
	}
	if len(f.moved) != 0 {
		t.Fatalf("moved %v after the source started", f.moved)
	}
}

func TestAutomaticPoolMoveRefusesWhenAnotherMoveOpensDuringQualification(t *testing.T) {
	f := newPoolMoveFixture(t, true, "host-alpha", "host-beta", "host-gamma")
	opened := false
	f.qualifyHook = func(string) {
		if opened {
			return
		}
		opened = true
		if _, err := db.CreateMoveIntent(f.database, db.CreateMoveIntentParams{
			JobID: f.job.ID, TargetKind: db.MoveTargetExisting, TargetHost: "host-elsewhere",
		}); err != nil {
			t.Fatal(err)
		}
	}
	_, err := f.run()
	if !errors.Is(err, ErrNoPlacementAdmitted) {
		t.Fatalf("err = %v, want ErrNoPlacementAdmitted", err)
	}
	if !strings.Contains(err.Error(), "another move intent is already open") {
		t.Fatalf("error %q does not name the open move intent", err)
	}
	if len(f.moved) != 0 {
		t.Fatalf("moved %v while another move was open", f.moved)
	}
}

func TestAutomaticPoolMoveLeavesAStartedSourceAlone(t *testing.T) {
	f := newPoolMoveFixture(t, true, "host-alpha", "host-beta", "host-gamma")
	f.startSource()
	_, err := f.run()
	if err == nil || !strings.Contains(err.Error(), "not queued") {
		t.Fatalf("err = %v, want a refusal that the job is not queued", err)
	}
	f.requireUntouched()
}

func TestAutomaticPoolMoveReportsAMoveFailureAndNamesTheHost(t *testing.T) {
	f := newPoolMoveFixture(t, true, "host-alpha", "host-beta", "host-gamma")
	f.moveErr = errors.New("source receiver is protocol five")
	host, err := f.run()
	if err == nil || host != "" {
		t.Fatalf("host = %q, err = %v, want the move failure", host, err)
	}
	if !strings.Contains(err.Error(), "host-beta") || !strings.Contains(err.Error(), "protocol five") {
		t.Fatalf("error %q does not name the host and the cause", err)
	}
	if !reflect.DeepEqual(f.moved, []string{"host-beta"}) {
		t.Fatalf("moved %v, want a single attempt on host-beta and no fallback to another host", f.moved)
	}
}

// startSource marks the source attempt running the way an observed start does,
// then checks the job really reads as started: a setup that silently did nothing
// would turn every "left alone" assertion into a test of an untouched job.
func (f *poolMoveFixture) startSource() {
	f.t.Helper()
	if _, err := f.database.Exec(`UPDATE job_attempts SET status = ?, start_time = ? WHERE job_id = ? AND end_time IS NULL`,
		db.StatusRunning, time.Now().Unix(), f.job.ID); err != nil {
		f.t.Fatalf("start source: %v", err)
	}
	started, err := db.GetJobByID(f.database, f.job.ID)
	if err != nil || started == nil {
		f.t.Fatalf("reload started job: %v", err)
	}
	if started.EffectiveStatus() != db.StatusRunning {
		f.t.Fatalf("job reads %q after start, want running", started.EffectiveStatus())
	}
}

func TestAutomaticPoolMoveLeavesASourceWithAPendingStartAlone(t *testing.T) {
	f := newPoolMoveFixture(t, true, "host-alpha", "host-beta", "host-gamma")
	if err := db.SetPendingStatus(f.database, f.job.ID, db.StatusRunning); err != nil {
		t.Fatal(err)
	}
	pending, err := db.GetJobByID(f.database, f.job.ID)
	if err != nil || pending == nil || pending.EffectiveStatus() != db.StatusRunning {
		t.Fatalf("job does not read as running with a pending start: %+v, %v", pending, err)
	}
	if _, err := f.run(); err == nil || !strings.Contains(err.Error(), "not queued") {
		t.Fatalf("err = %v, want a refusal that the job is not queued", err)
	}
	f.requireUntouched()
}

func TestAutomaticPoolMoveRefusesWhenAStartIsObservedDuringQualification(t *testing.T) {
	f := newPoolMoveFixture(t, true, "host-alpha", "host-beta", "host-gamma")
	f.qualifyHook = func(string) {
		if err := db.SetPendingStatus(f.database, f.job.ID, db.StatusRunning); err != nil {
			t.Fatal(err)
		}
	}
	_, err := f.run()
	if !errors.Is(err, ErrNoPlacementAdmitted) || !strings.Contains(err.Error(), "source generation changed: status queued -> running") {
		t.Fatalf("err = %v, want a source-generation refusal for queued -> running", err)
	}
	if len(f.moved) != 0 {
		t.Fatalf("moved %v after a start was observed", f.moved)
	}
}
