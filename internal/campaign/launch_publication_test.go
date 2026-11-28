package campaign

import (
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
)

// Collector-contract tests for the shared exact-attempt publication evidence
// (wb301). These exercise collectLaunchPublicationEvidence directly and
// reference the repaired API, so they belong to the repaired tree; the
// baseline-compatible consumer regressions live in
// launch_publication_teardown_test.go.

// settledReadyPublication is the positive all-settled evidence fixture for
// direct CheckInstance tests: every deciding attempt reported its required
// artifacts and drain ready.
func settledReadyPublication() LaunchPublicationEvidence {
	return LaunchPublicationEvidence{
		Verdict: LaunchPublicationReady,
		Detail:  "fixture: required artifacts and drain ready",
	}
}

func TestCollectLaunchPublicationEvidence_FacetVerdicts(t *testing.T) {
	for _, tc := range []struct {
		name        string
		required    string
		drain       string
		upsert      bool
		wantVerdict LaunchPublicationVerdict
	}{
		{
			name: "both pending", required: db.PublicationStatePending, drain: db.PublicationStatePending, upsert: true,
			wantVerdict: LaunchPublicationUnsettled,
		},
		{
			name: "required pending, drain ready", required: db.PublicationStatePending, drain: db.PublicationStateReady, upsert: true,
			wantVerdict: LaunchPublicationUnsettled,
		},
		{
			name: "required ready, drain pending", required: db.PublicationStateReady, drain: db.PublicationStatePending, upsert: true,
			wantVerdict: LaunchPublicationUnsettled,
		},
		{
			name: "explicit unknown defers", required: db.PublicationStateUnknown, drain: db.PublicationStateUnknown, upsert: true,
			wantVerdict: LaunchPublicationUnsettled,
		},
		{
			name: "no report derives legacy unknown", upsert: false,
			wantVerdict: LaunchPublicationUnsettled,
		},
		{
			name: "both ready", required: db.PublicationStateReady, drain: db.PublicationStateReady, upsert: true,
			wantVerdict: LaunchPublicationReady,
		},
		{
			name: "drain terminally failed", required: db.PublicationStateReady, drain: db.PublicationStateFailed, upsert: true,
			wantVerdict: LaunchPublicationFailed,
		},
		{
			name: "required terminally failed", required: db.PublicationStateFailed, drain: db.PublicationStateReady, upsert: true,
			wantVerdict: LaunchPublicationFailed,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := setupTestDB(t)
			_, attemptID, ci := publicationFixtureLaunch(t, database, 4*time.Minute, 2001)
			if tc.upsert {
				publicationFixtureUpsert(t, database, 2001, attemptID, tc.required, tc.drain, nil)
			}

			evidence := collectLaunchPublicationEvidence(database, ci.ID)
			if evidence.Verdict != tc.wantVerdict {
				t.Fatalf("verdict = %s (%q), want %s", evidence.Verdict, evidence.Detail, tc.wantVerdict)
			}
		})
	}
}

func TestCollectLaunchPublicationEvidence_AggregationPrecedence(t *testing.T) {
	for _, tc := range []struct {
		name        string
		first       [2]string
		second      [2]string
		wantVerdict LaunchPublicationVerdict
	}{
		{"one pending defers the settled sibling", [2]string{db.PublicationStateReady, db.PublicationStateReady}, [2]string{db.PublicationStatePending, db.PublicationStateReady}, LaunchPublicationUnsettled},
		{"one failed keeps cleanup bounded", [2]string{db.PublicationStateReady, db.PublicationStateReady}, [2]string{db.PublicationStateReady, db.PublicationStateFailed}, LaunchPublicationFailed},
		{"two failed stay bounded", [2]string{db.PublicationStateFailed, db.PublicationStateFailed}, [2]string{db.PublicationStateReady, db.PublicationStateFailed}, LaunchPublicationFailed},
		{"pending overrides a failed sibling", [2]string{db.PublicationStateFailed, db.PublicationStateReady}, [2]string{db.PublicationStatePending, db.PublicationStateReady}, LaunchPublicationUnsettled},
		{"failed sibling cannot override pending", [2]string{db.PublicationStatePending, db.PublicationStateReady}, [2]string{db.PublicationStateFailed, db.PublicationStateReady}, LaunchPublicationUnsettled},
		{"all ready settles", [2]string{db.PublicationStateReady, db.PublicationStateReady}, [2]string{db.PublicationStateReady, db.PublicationStateReady}, LaunchPublicationReady},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := setupTestDB(t)
			now := time.Now()
			launchID, _, ci := publicationFixtureLaunch(t, database, 4*time.Minute, 2002)

			if _, err := database.Exec(`INSERT INTO jobs (id, working_dir, command, tombstoned) VALUES (2003, '/tmp', 'python eval.py', 0)`); err != nil {
				t.Fatalf("create job 2003: %v", err)
			}
			attemptB, err := db.CreateAttempt(database, 2003, "", &launchID, db.StatusCompleted)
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

			attemptA := publicationAttemptOnLaunch(t, database, launchID, 2002)
			publicationFixtureUpsert(t, database, 2002, attemptA, tc.first[0], tc.first[1], nil)
			publicationFixtureUpsert(t, database, 2003, attemptB, tc.second[0], tc.second[1], nil)

			evidence := collectLaunchPublicationEvidence(database, ci.ID)
			if evidence.Verdict != tc.wantVerdict {
				t.Fatalf("verdict = %s (%q), want %s", evidence.Verdict, evidence.Detail, tc.wantVerdict)
			}
		})
	}
}

// The evidence is launch-scoped: a newer attempt of the same job on another
// rental reports ready without changing this launch's verdict.
func TestCollectLaunchPublicationEvidence_IsLaunchScoped(t *testing.T) {
	database := setupTestDB(t)
	now := time.Now()
	_, attemptA, ci := publicationFixtureLaunch(t, database, 4*time.Minute, 2004)
	publicationFixtureUpsert(t, database, 2004, attemptA, db.PublicationStatePending, db.PublicationStatePending, nil)

	newerLaunchID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch newer: %v", err)
	}
	attemptB, err := db.CreateAttempt(database, 2004, "", &newerLaunchID, db.StatusCompleted)
	if err != nil {
		t.Fatalf("CreateAttempt newer: %v", err)
	}
	if _, err := database.Exec(`UPDATE job_attempts SET attempt_number = 2, start_time = ?, end_time = ?, exit_code = 0, cloud_outcome = ? WHERE id = ?`,
		now.Add(-time.Minute).Unix(), now.Add(-30*time.Second).Unix(), db.AttemptOutcomeCompleted, attemptB); err != nil {
		t.Fatalf("close newer attempt: %v", err)
	}
	publicationFixtureUpsert(t, database, 2004, attemptB, db.PublicationStateReady, db.PublicationStateReady, nil)

	oldEvidence := collectLaunchPublicationEvidence(database, ci.ID)
	if oldEvidence.Verdict != LaunchPublicationUnsettled {
		t.Fatalf("older launch verdict = %s (%q), want unsettled despite the newer attempt's ready report", oldEvidence.Verdict, oldEvidence.Detail)
	}
	if strings.Contains(oldEvidence.Detail, fmt.Sprintf("attempt %d", attemptB)) {
		t.Fatalf("older launch detail = %q, must not cite the newer attempt", oldEvidence.Detail)
	}

	newEvidence := collectLaunchPublicationEvidence(database, newerLaunchID)
	if newEvidence.Verdict != LaunchPublicationReady {
		t.Fatalf("newer launch verdict = %s (%q), want ready", newEvidence.Verdict, newEvidence.Detail)
	}
}

// The collector's failures are explicit: an unreadable database produces the
// unsettled verdict with a diagnostic, never absence or readiness.
func TestCollectLaunchPublicationEvidence_LookupFailureIsUnsettled(t *testing.T) {
	database := setupTestDB(t)
	_, _, ci := publicationFixtureLaunch(t, database, 4*time.Minute, 2005)
	database.Close()

	evidence := collectLaunchPublicationEvidence(database, ci.ID)
	if evidence.Verdict != LaunchPublicationUnsettled {
		t.Fatalf("verdict = %s (%q), want unsettled on lookup failure", evidence.Verdict, evidence.Detail)
	}
}

// The launch's cached execution observation cannot authorize destruction if
// its physical attempt disappears before publication evidence is collected.
func TestCheckInstance_MissingAttemptIdentityDefersPublicationCleanup(t *testing.T) {
	database := setupTestDB(t)
	_, attemptID, ci := publicationFixtureLaunch(t, database, 4*time.Minute, 2006)
	jobs, outcomes, jobState := publicationFixtureJobs(t, database, ci)
	provider := publicationFixtureParams(t, database, ci, time.Now()).ProviderInst
	if _, err := database.Exec(`DELETE FROM job_attempts WHERE id = ?`, attemptID); err != nil {
		t.Fatal(err)
	}

	params := publicationFixtureSyncedState().CheckParams(database, ci, nil, jobs, outcomes, jobState,
		NewProviderObservation(provider, nil, 0), NewSurvivalThresholds(nil, nil), time.Now())
	action := NewReconciler().CheckInstance(params)
	if action.DestroyProvider || action.Kind != ActionDisplayOnly {
		t.Fatalf("missing physical attempt evidence authorized cleanup: %+v", action)
	}
}

func publicationAttemptOnLaunch(t *testing.T, database *sql.DB, launchID, jobID int64) int64 {
	t.Helper()
	var attemptID int64
	if err := database.QueryRow(`SELECT id FROM job_attempts WHERE job_id = ? AND launch_id = ?`, jobID, launchID).Scan(&attemptID); err != nil {
		t.Fatalf("find attempt for job %d on launch %d: %v", jobID, launchID, err)
	}
	return attemptID
}
