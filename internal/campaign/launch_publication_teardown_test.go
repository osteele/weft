package campaign

import (
	"database/sql"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/instanceintent"
)

// Consumer-visible regressions for wb301: a completed command is not
// safe-to-destroy evidence. These tests drive the real pipeline — fixture DB,
// real launch/outcome queries, the shared SyncedState.CheckParams collector
// path, and Reconciler.CheckInstance — and reference only pre-existing API
// surface, so they compile and run against the unfixed baseline too. On the
// baseline every deferred-teardown case below fails red: rule 6 issues
// ActionSelfDestructFailed and destroys the provider under the still-draining
// upload.

// publicationFixtureLaunch creates a running launch whose single job
// completed on it: the attempt started and exited 0 at endAge before now.
// It mirrors the wb301 incident shape — a completed command with teardown
// still pending — without touching R2.
func publicationFixtureLaunch(t *testing.T, database *sql.DB, endAge time.Duration, jobID int64) (launchID, attemptID int64, ci *db.Launch) {
	t.Helper()
	launchID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := db.SetLaunchProviderID(database, launchID, "prov-pub-1"); err != nil {
		t.Fatalf("SetLaunchProviderID: %v", err)
	}
	if _, err := database.Exec(`INSERT INTO jobs (id, working_dir, command, tombstoned) VALUES (?, '/tmp', 'python train.py', 0)`, jobID); err != nil {
		t.Fatalf("create job %d: %v", jobID, err)
	}
	attemptID, err = db.CreateAttempt(database, jobID, "", &launchID, db.StatusCompleted)
	if err != nil {
		t.Fatalf("CreateAttempt: %v", err)
	}
	end := time.Now().Add(-endAge).Unix()
	if _, err := database.Exec(
		`UPDATE job_attempts SET start_time = ?, end_time = ?, exit_code = 0, cloud_outcome = ? WHERE id = ?`,
		end-60, end, db.AttemptOutcomeCompleted, attemptID,
	); err != nil {
		t.Fatalf("close attempt %d: %v", attemptID, err)
	}
	ci, err = db.GetLaunch(database, launchID)
	if err != nil || ci == nil {
		t.Fatalf("GetLaunch: %v, %v", ci, err)
	}
	return launchID, attemptID, ci
}

// publicationFixtureUpsert records an agent publication report for the
// attempt through the canonical DB API.
func publicationFixtureUpsert(t *testing.T, database *sql.DB, jobID, attemptID int64, required, drain string, mutate func(*db.AttemptPublicationState)) {
	t.Helper()
	state := &db.AttemptPublicationState{
		AttemptID:              attemptID,
		JobID:                  jobID,
		Sequence:               1,
		ObservedAt:             time.Now().Unix(),
		ExecutionState:         db.PublicationExecutionComplete,
		RequiredArtifactsState: required,
		DrainState:             drain,
	}
	if mutate != nil {
		mutate(state)
	}
	if _, err := db.UpsertAttemptPublicationState(database, state); err != nil {
		t.Fatalf("UpsertAttemptPublicationState: %v", err)
	}
}

// publicationFixtureJobs loads the launch's jobs, outcomes, and job state the
// way both reconcile and the watcher do.
func publicationFixtureJobs(t *testing.T, database *sql.DB, ci *db.Launch) ([]*db.Job, map[int64]string, JobState) {
	t.Helper()
	jobs, err := db.GetLaunchJobsIncludingAttempts(database, ci.ID)
	if err != nil {
		t.Fatalf("GetLaunchJobsIncludingAttempts: %v", err)
	}
	outcomes, err := db.GetAttemptOutcomesByLaunch(database, ci.ID)
	if err != nil {
		t.Fatalf("GetAttemptOutcomesByLaunch: %v", err)
	}
	return jobs, outcomes, ComputeJobState(jobs, outcomes)
}

// publicationFixtureSyncedState is the agent-side observation during the
// incident: sequence phase ready_for_next_job behind a fresh, live worker.
func publicationFixtureSyncedState() *SyncedState {
	alive := true
	return &SyncedState{
		RawInstancePhase: "ready_for_next_job",
		Heartbeat:        &HeartbeatSample{Phase: "ready_for_next_job", AgentAlive: &alive},
		HeartbeatAge:     10 * time.Second,
	}
}

// publicationFixtureParams runs the real shared collector path.
func publicationFixtureParams(t *testing.T, database *sql.DB, ci *db.Launch, now time.Time) CheckInstanceParams {
	t.Helper()
	jobs, outcomes, jobState := publicationFixtureJobs(t, database, ci)
	return publicationFixtureSyncedState().CheckParams(database, ci, nil, jobs, outcomes, jobState,
		NewProviderObservation(&cloud.Instance{ProviderID: ci.EffectiveProviderID(), Status: cloud.ProviderStatusRunning}, nil, 0),
		NewSurvivalThresholds(nil, nil), now)
}

// Failing-before property (wb301): a completed command well past the
// 2-minute linger threshold, phase ready_for_next_job behind a fresh live
// worker, and an exact-attempt publication still pending with the incident's
// 1 GiB in-flight output must NOT issue DestroyProvider. On the unfixed
// baseline this exact combination returned ActionSelfDestructFailed and tore
// the rental down under the upload.
func TestCheckInstance_PendingPublicationWithInflightOutputBlocksSelfDestructCleanup(t *testing.T) {
	database := setupTestDB(t)
	now := time.Now()
	_, attemptID, ci := publicationFixtureLaunch(t, database, 3*time.Minute+32*time.Second, 1001)
	inflightItems := 1
	inflightBytes := int64(1052038832)
	workersBusy := 1
	publicationFixtureUpsert(t, database, 1001, attemptID, db.PublicationStatePending, db.PublicationStatePending, func(s *db.AttemptPublicationState) {
		s.InflightItems = &inflightItems
		s.InflightBytes = &inflightBytes
		s.WorkersBusy = &workersBusy
	})

	action := NewReconciler().CheckInstance(publicationFixtureParams(t, database, ci, now))
	if action.Kind == ActionSelfDestructFailed {
		t.Fatalf("pending publication with in-flight output authorized self-destruct cleanup: %+v", action)
	}
	if action.DestroyProvider {
		t.Fatalf("DestroyProvider = true under pending publication: %+v", action)
	}
	if action.Kind != ActionDisplayOnly {
		t.Fatalf("action.Kind = %s (%q), want a display-only deferral", action.Kind, action.StallMessage)
	}
	if !strings.Contains(action.StallMessage, "wj1001") || !strings.Contains(action.StallMessage, "1052038832") {
		t.Fatalf("deferral diagnostic = %q, want the unsettled attempt and its in-flight bytes named", action.StallMessage)
	}
}

// Either publication facet pending defers independently: required-artifacts
// and drain are separate barriers and neither may be presumed from the other.
func TestCheckInstance_PendingPublicationFacetsDeferIndependently(t *testing.T) {
	for _, tc := range []struct {
		name     string
		required string
		drain    string
	}{
		{"required pending, drain ready", db.PublicationStatePending, db.PublicationStateReady},
		{"required ready, drain pending", db.PublicationStateReady, db.PublicationStatePending},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := setupTestDB(t)
			_, attemptID, ci := publicationFixtureLaunch(t, database, 4*time.Minute, 1002)
			publicationFixtureUpsert(t, database, 1002, attemptID, tc.required, tc.drain, nil)

			action := NewReconciler().CheckInstance(publicationFixtureParams(t, database, ci, time.Now()))
			if action.Kind == ActionSelfDestructFailed || action.DestroyProvider {
				t.Fatalf("half-settled publication (%s/%s) authorized cleanup: %+v", tc.required, tc.drain, action)
			}
			if action.Kind != ActionDisplayOnly {
				t.Fatalf("action = %+v (%q), want a deferral naming the unsettled facet", action, action.StallMessage)
			}
		})
	}
}

// A terminal attempt whose publication report never arrived derives an
// explicit legacy unknown. That unknown must defer the cleanup rather than
// count as readiness.
func TestCheckInstance_LegacyUnknownPublicationDefers(t *testing.T) {
	database := setupTestDB(t)
	_, _, ci := publicationFixtureLaunch(t, database, 5*time.Minute, 1003)

	action := NewReconciler().CheckInstance(publicationFixtureParams(t, database, ci, time.Now()))
	if action.Kind == ActionSelfDestructFailed || action.DestroyProvider {
		t.Fatalf("legacy unknown publication authorized cleanup: %+v", action)
	}
	if action.Kind != ActionDisplayOnly {
		t.Fatalf("action = %+v, want a display-only diagnostic", action)
	}
}

// Unreadable publication evidence must defer: the shared collector path runs
// against a database whose publication lookups now fail, and the shortcut
// still must not fire.
func TestCheckInstance_PublicationLookupFailureDefers(t *testing.T) {
	database := setupTestDB(t)
	_, attemptID, ci := publicationFixtureLaunch(t, database, 5*time.Minute, 1004)
	publicationFixtureUpsert(t, database, 1004, attemptID, db.PublicationStatePending, db.PublicationStatePending, nil)

	jobs, outcomes, jobState := publicationFixtureJobs(t, database, ci)
	database.Close() // publication evidence becomes unreadable

	params := publicationFixtureSyncedState().CheckParams(database, ci, nil, jobs, outcomes, jobState,
		NewProviderObservation(&cloud.Instance{ProviderID: ci.EffectiveProviderID(), Status: cloud.ProviderStatusRunning}, nil, 0),
		NewSurvivalThresholds(nil, nil), time.Now())
	action := NewReconciler().CheckInstance(params)
	if action.Kind == ActionSelfDestructFailed || action.DestroyProvider {
		t.Fatalf("failed publication lookup authorized cleanup: %+v", action)
	}
	if action.Kind != ActionDisplayOnly {
		t.Fatalf("action = %+v (%q), want a deferral diagnostic", action, action.StallMessage)
	}
}

// Positive all-settled evidence keeps the normal cleanup: timing and outcome
// are unchanged when every deciding attempt reported ready.
func TestCheckInstance_SettledPublicationPermitsSelfDestructCleanup(t *testing.T) {
	database := setupTestDB(t)
	_, attemptID, ci := publicationFixtureLaunch(t, database, 3*time.Minute+32*time.Second, 1005)
	publicationFixtureUpsert(t, database, 1005, attemptID, db.PublicationStateReady, db.PublicationStateReady, nil)

	action := NewReconciler().CheckInstance(publicationFixtureParams(t, database, ci, time.Now()))
	if action.Kind != ActionSelfDestructFailed {
		t.Fatalf("action.Kind = %s (%q), want ActionSelfDestructFailed for a settled publication", action.Kind, action.StallMessage)
	}
	if !action.DestroyProvider {
		t.Fatal("DestroyProvider = false, want true for settled cleanup")
	}
	if action.TerminalStatus != db.LaunchStatusCompleted {
		t.Fatalf("TerminalStatus = %q, want completed", action.TerminalStatus)
	}
}

// A genuinely terminal failed publication is different from pending: cleanup
// stays bounded (no unbounded rental leak) but the failure stays explicit
// instead of being claimed as success.
func TestCheckInstance_TerminalFailedPublicationStaysBounded(t *testing.T) {
	database := setupTestDB(t)
	_, attemptID, ci := publicationFixtureLaunch(t, database, 4*time.Minute, 1006)
	publicationFixtureUpsert(t, database, 1006, attemptID, db.PublicationStateReady, db.PublicationStateFailed, func(s *db.AttemptPublicationState) {
		s.Detail = "rclone drain failed: connection reset"
	})

	action := NewReconciler().CheckInstance(publicationFixtureParams(t, database, ci, time.Now()))
	if action.Kind != ActionSelfDestructFailed {
		t.Fatalf("action.Kind = %s (%q), want the bounded ActionSelfDestructFailed disposition", action.Kind, action.StallMessage)
	}
	if !action.DestroyProvider {
		t.Fatal("DestroyProvider = false, want the bounded cleanup to proceed")
	}
}

// One settled job cannot authorize cleanup while a sibling job on the same
// launch is still unsettled.
func TestCheckInstance_MultipleJobsOneUnsettledDefers(t *testing.T) {
	database := setupTestDB(t)
	now := time.Now()
	launchID, _, ci := publicationFixtureLaunch(t, database, 4*time.Minute, 1007)

	// Second job on the same launch, settled ready.
	if _, err := database.Exec(`INSERT INTO jobs (id, working_dir, command, tombstoned) VALUES (1008, '/tmp', 'python eval.py', 0)`); err != nil {
		t.Fatalf("create job 1008: %v", err)
	}
	attemptB, err := db.CreateAttempt(database, 1008, "", &launchID, db.StatusCompleted)
	if err != nil {
		t.Fatalf("CreateAttempt: %v", err)
	}
	end := now.Add(-4 * time.Minute).Unix()
	if _, err := database.Exec(
		`UPDATE job_attempts SET start_time = ?, end_time = ?, exit_code = 0, cloud_outcome = ? WHERE id = ?`,
		end-30, end, db.AttemptOutcomeCompleted, attemptB,
	); err != nil {
		t.Fatalf("close attempt %d: %v", attemptB, err)
	}
	publicationFixtureUpsert(t, database, 1008, attemptB, db.PublicationStateReady, db.PublicationStateReady, nil)
	// First job stays pending.
	var attemptA int64
	if err := database.QueryRow(`SELECT id FROM job_attempts WHERE job_id = 1007 AND launch_id = ?`, launchID).Scan(&attemptA); err != nil {
		t.Fatalf("find job 1007 attempt: %v", err)
	}
	publicationFixtureUpsert(t, database, 1007, attemptA, db.PublicationStatePending, db.PublicationStatePending, nil)

	action := NewReconciler().CheckInstance(publicationFixtureParams(t, database, ci, now))
	if action.Kind == ActionSelfDestructFailed || action.DestroyProvider {
		t.Fatalf("one unsettled sibling authorized cleanup: %+v", action)
	}
	if !strings.Contains(action.StallMessage, "wj1007") {
		t.Fatalf("deferral diagnostic = %q, want the unsettled job named", action.StallMessage)
	}
}

// A newer attempt of the same job on a different rental must not authorize
// this launch's cleanup: the ready report belongs to the newer attempt's
// launch, and this launch's own pending attempt still defers.
func TestCheckInstance_NewerAttemptElsewhereCannotAuthorizeLaunch(t *testing.T) {
	database := setupTestDB(t)
	now := time.Now()
	_, attemptA, ci := publicationFixtureLaunch(t, database, 4*time.Minute, 1009)
	publicationFixtureUpsert(t, database, 1009, attemptA, db.PublicationStatePending, db.PublicationStatePending, nil)

	// The job's newer attempt runs on another rental and reports ready.
	newerLaunchID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch newer: %v", err)
	}
	attemptB, err := db.CreateAttempt(database, 1009, "", &newerLaunchID, db.StatusCompleted)
	if err != nil {
		t.Fatalf("CreateAttempt newer: %v", err)
	}
	if _, err := database.Exec(`UPDATE job_attempts SET attempt_number = 2, start_time = ?, end_time = ?, exit_code = 0, cloud_outcome = ? WHERE id = ?`,
		now.Add(-time.Minute).Unix(), now.Add(-30*time.Second).Unix(), db.AttemptOutcomeCompleted, attemptB); err != nil {
		t.Fatalf("close newer attempt: %v", err)
	}
	publicationFixtureUpsert(t, database, 1009, attemptB, db.PublicationStateReady, db.PublicationStateReady, nil)

	action := NewReconciler().CheckInstance(publicationFixtureParams(t, database, ci, now))
	if action.Kind == ActionSelfDestructFailed || action.DestroyProvider {
		t.Fatalf("another launch's ready publication authorized this teardown: %+v", action)
	}
	if action.Kind != ActionDisplayOnly {
		t.Fatalf("action = %+v (%q), want a deferral diagnostic", action, action.StallMessage)
	}
}

// Superseded attempts stay terminal-neutral: a launch whose only attempt was
// requeued away still reaps (the spec's vacuous-completed case) without any
// publication evidence.
func TestCheckInstance_SupersededOnlyLaunchStillReaps(t *testing.T) {
	database := setupTestDB(t)
	now := time.Now()
	_, attemptID, ci := publicationFixtureLaunch(t, database, 4*time.Minute, 1010)
	if _, err := database.Exec(`UPDATE job_attempts SET cloud_outcome = ? WHERE id = ?`, db.AttemptOutcomeSuperseded, attemptID); err != nil {
		t.Fatalf("mark superseded: %v", err)
	}

	action := NewReconciler().CheckInstance(publicationFixtureParams(t, database, ci, now))
	if action.Kind != ActionSelfDestructFailed || !action.DestroyProvider {
		t.Fatalf("action = %+v, want the superseded-only launch to keep reaping", action)
	}
}

// The guard is scoped to rule 6. An independent spend ceiling still destroys
// even while publication evidence is unsettled (zero-value evidence here is
// exactly the unsettled verdict).
func TestCheckInstance_SpendCapStillDestroysWithUnsettledPublication(t *testing.T) {
	now := time.Now()
	launchedAt := now.Add(-2 * time.Hour).Unix()
	action := NewReconciler().CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                 42,
			Status:             db.LaunchStatusRunning,
			MaxSpendCents:      100,
			ActualSpendCents:   200,
			ProviderInstanceID: "prov-1",
			LaunchedAt:         &launchedAt,
		},
		ProviderInst: &cloud.Instance{ProviderID: "prov-1", Status: cloud.ProviderStatusRunning},
		JobState:     JobState{HasStartedJob: true, AllJobsTerminal: true, AllJobsCompleted: true},
		Now:          now,
	})
	if action.Kind != ActionSpendCapReached || !action.DestroyProvider {
		t.Fatalf("action = %+v, want the spend ceiling to stay operational under unsettled publication", action)
	}
}

// Provider-death evidence outranks the publication deferral: when the
// provider confirms the rental gone, teardown proceeds even though this
// launch's own publication is still pending.
func TestCheckInstance_ProviderDeathStillTerminatesWithUnsettledPublication(t *testing.T) {
	database := setupTestDB(t)
	_, attemptID, ci := publicationFixtureLaunch(t, database, 30*time.Minute, 1011)
	publicationFixtureUpsert(t, database, 1011, attemptID, db.PublicationStatePending, db.PublicationStatePending, nil)

	params := publicationFixtureParams(t, database, ci, time.Now())
	// The provider is now confirmed gone; the dead-confirm hysteresis is
	// disabled the way the liveness tests do.
	r := NewReconciler()
	r.deadConfirmTime = -1
	params.ProviderInst = &cloud.Instance{ProviderID: ci.EffectiveProviderID(), Status: cloud.ProviderStatusExited}

	action := r.CheckInstance(params)
	if action.Kind != ActionProviderDead {
		t.Fatalf("action = %+v (%q), want provider death to stay operational under unsettled publication", action, action.StallMessage)
	}
	if !action.DestroyProvider {
		t.Fatal("DestroyProvider = false for confirmed provider death")
	}
}

// Authenticated termination intent still wins over the publication deferral.
func TestCheckInstance_TerminationIntentStillHonoredWithUnsettledPublication(t *testing.T) {
	database := setupTestDB(t)
	_, attemptID, ci := publicationFixtureLaunch(t, database, 10*time.Minute, 1012)
	publicationFixtureUpsert(t, database, 1012, attemptID, db.PublicationStatePending, db.PublicationStatePending, nil)

	params := publicationFixtureParams(t, database, ci, time.Now())
	params.TerminationIntent = &instanceintent.Marker{
		TerminalStatus:    db.LaunchStatusFailed,
		TerminationReason: db.TerminationReasonJobFailure,
		RequestedAtUnix:   time.Now().Unix(),
	}

	action := NewReconciler().CheckInstance(params)
	if action.Kind != ActionTerminationIntent {
		t.Fatalf("action = %+v (%q), want termination intent honored under unsettled publication", action, action.StallMessage)
	}
	if !action.DestroyProvider {
		t.Fatal("DestroyProvider = false for authenticated termination intent")
	}
}

func TestCheckInstance_AbandonedOnlyPublicationDoesNotHoldRental(t *testing.T) {
	database := setupTestDB(t)
	_, attemptID, ci := publicationFixtureLaunch(t, database, 4*time.Minute, 2011)
	if _, err := database.Exec(`UPDATE job_attempts SET abandoned_at = ?, abandoned_reason = ? WHERE id = ?`,
		time.Now().Unix(), db.AttemptAbandonedMoveTargetAccepted, attemptID); err != nil {
		t.Fatal(err)
	}
	action := NewReconciler().CheckInstance(publicationFixtureParams(t, database, ci, time.Now()))
	if action.Kind != ActionSelfDestructFailed || !action.DestroyProvider {
		t.Fatalf("positively abandoned attempt held normal cleanup: %+v", action)
	}
}

func TestCheckInstance_UnselectedHedgePublicationDoesNotHoldRental(t *testing.T) {
	database := setupTestDB(t)
	var launches []int64
	for range 2 {
		id, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai", GPUSpec: "RTX_4090"})
		if err != nil {
			t.Fatal(err)
		}
		launches = append(launches, id)
	}
	jobID, err := db.RecordQueuedWithGPU(database, "", t.TempDir(), "python eval.py", "wb301 hedge publication fixture", "")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.RegisterHedgeCohort(database, launches[0], launches, 2, time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	if _, err := db.CreateHedgeAttempt(database, jobID, launches[0], launches[0]); err != nil {
		t.Fatal(err)
	}
	loser, err := db.CreateHedgeAttempt(database, jobID, launches[1], launches[0])
	if err != nil {
		t.Fatal(err)
	}
	end := time.Now().Add(-4 * time.Minute).Unix()
	if _, err := database.Exec(`UPDATE job_attempts SET status = ?, start_time = ?, end_time = ?, exit_code = 1, cloud_outcome = ? WHERE id = ?`,
		db.StatusCanceled, end-30, end, db.AttemptOutcomeCancelled, loser); err != nil {
		t.Fatal(err)
	}
	ci, err := db.GetLaunch(database, launches[1])
	if err != nil {
		t.Fatal(err)
	}
	action := NewReconciler().CheckInstance(publicationFixtureParams(t, database, ci, time.Now()))
	if action.Kind != ActionSelfDestructFailed || !action.DestroyProvider {
		t.Fatalf("positively unselected hedge held normal cleanup: %+v", action)
	}
}

func TestCheckInstance_AbandonedReadyAttemptCannotHidePendingPublication(t *testing.T) {
	database := setupTestDB(t)
	launchID, owning, ci := publicationFixtureLaunch(t, database, 4*time.Minute, 2013)
	publicationFixtureUpsert(t, database, 2013, owning, db.PublicationStatePending, db.PublicationStatePending, nil)
	abandoned, err := db.CreateAttempt(database, 2013, "", &launchID, db.StatusCompleted)
	if err != nil {
		t.Fatal(err)
	}
	end := time.Now().Add(-4 * time.Minute).Unix()
	if _, err := database.Exec(`UPDATE job_attempts SET start_time = ?, end_time = ?, exit_code = 0, cloud_outcome = ?, abandoned_at = ?, abandoned_reason = ? WHERE id = ?`,
		end-30, end, db.AttemptOutcomeCompleted, end, db.AttemptAbandonedMoveDestinationRejected, abandoned); err != nil {
		t.Fatal(err)
	}
	publicationFixtureUpsert(t, database, 2013, abandoned, db.PublicationStateReady, db.PublicationStateReady, nil)
	action := NewReconciler().CheckInstance(publicationFixtureParams(t, database, ci, time.Now()))
	if action.DestroyProvider || action.Kind != ActionDisplayOnly {
		t.Fatalf("abandoned ready report hid an owning pending publication: %+v", action)
	}
}
