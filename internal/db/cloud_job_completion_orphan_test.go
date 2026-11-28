package db

import (
	"context"
	"database/sql"
	"errors"
	"reflect"
	"testing"
	"time"
)

func seedPublishedOrphan(t *testing.T) (*sql.DB, int64, int64, int64, int64) {
	t.Helper()
	database := SetupTestDB(t)
	jobID, runID, launchID := seedRentalAttempt(t, database)
	closedAt := time.Now().Unix()
	if _, err := database.Exec(`UPDATE launches SET status='completed',ended_at=? WHERE id=?`, closedAt, launchID); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`UPDATE job_attempts SET status='canceled',start_time=NULL,end_time=?,exit_code=NULL,cloud_outcome='orphaned',last_synced_status=NULL,failure_reason='synthetic controller orphan' WHERE id=?`, closedAt, runID); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`INSERT INTO attempt_publication_state (attempt_id,sequence,observed_at,execution_state,required_artifacts_state,drain_state) VALUES (?,3,?,'complete','ready','ready')`, runID, closedAt); err != nil {
		t.Fatal(err)
	}
	return database, jobID, runID, launchID, closedAt
}

func TestPublishedOrphanCompletionReplacesOnlySyntheticChronology(t *testing.T) {
	database, jobID, runID, launchID, closedAt := seedPublishedOrphan(t)
	if err := SetRequestedStatus(database, jobID, StatusDraft); err != nil {
		t.Fatal(err)
	}
	candidates, err := FindStuckJobsOnCompletedLaunches(context.Background(), database)
	if err != nil || len(candidates) != 1 || candidates[0].AttemptID != runID {
		t.Fatalf("published exact orphan not recoverable: %+v %v", candidates, err)
	}
	workerStart, workerEnd := closedAt+7200, closedAt+7380
	result, err := RecordCloudJobCompletionWithTransition(database, jobID, 0, workerStart, workerEnd, "", "", time.Now(), runID)
	if err != nil || !result.StopEvidenceApplied || result.Transitioned || result.LaunchID != launchID {
		t.Fatalf("exact worker completion rejected against synthetic controller end: %+v %v", result, err)
	}
	actual := readStopAttemptFacts(t, database, runID)
	if actual.status != StatusCompleted || actual.startTime != validInt(workerStart) || actual.endTime != validInt(workerEnd) || actual.exitCode != validInt(0) || actual.outcome.String != AttemptOutcomeCompleted {
		t.Fatalf("physical evidence was clamped, omitted or misattributed: %+v", actual)
	}
	var failure sql.NullString
	if err := database.QueryRow(`SELECT failure_reason FROM job_attempts WHERE id=?`, runID).Scan(&failure); err != nil || failure.Valid {
		t.Fatalf("successful physical result retained synthetic failure: %+v %v", failure, err)
	}
	var requested string
	if err := database.QueryRow(`SELECT requested_status FROM jobs WHERE id=?`, jobID).Scan(&requested); err != nil || requested != StatusDraft {
		t.Fatalf("recovery erased owner hold: %q %v", requested, err)
	}
	job, err := GetJobByID(database, jobID)
	if err != nil || job.IsUnplacedQueued() {
		t.Fatalf("recovery made held science dispatchable: %+v %v", job, err)
	}
	repeated, err := RecordCloudJobCompletionWithTransition(database, jobID, 0, workerStart, workerEnd, "", "", time.Now(), runID)
	if err != nil || repeated.StopEvidenceApplied || repeated.Transitioned || !reflect.DeepEqual(actual, readStopAttemptFacts(t, database, runID)) {
		t.Fatalf("repeat changed actual physical facts: %+v %v", repeated, err)
	}
	candidates, err = FindStuckJobsOnCompletedLaunches(context.Background(), database)
	if err != nil || len(candidates) != 0 {
		t.Fatalf("completed correction remains a candidate: %+v %v", candidates, err)
	}
}

func TestPublishedOrphanNonzeroExitRemainsPhysicalFailure(t *testing.T) {
	database, jobID, runID, _, closedAt := seedPublishedOrphan(t)
	if err := SetRequestedStatus(database, jobID, StatusDraft); err != nil {
		t.Fatal(err)
	}
	result, err := RecordCloudJobCompletionWithTransition(database, jobID, 23, closedAt+7200, closedAt+7380, "actual command failed", "", time.Now(), runID)
	if err != nil || !result.StopEvidenceApplied || result.Transitioned {
		t.Fatalf("failed completion rejected or redispatched terminal hooks: %+v %v", result, err)
	}
	actual := readStopAttemptFacts(t, database, runID)
	if actual.status != StatusFailed || actual.outcome.String != AttemptOutcomeFailed || actual.exitCode != validInt(23) {
		t.Fatalf("physical command failure was relabeled as infrastructure cancellation: %+v", actual)
	}
	var requested string
	if err := database.QueryRow(`SELECT requested_status FROM jobs WHERE id=?`, jobID).Scan(&requested); err != nil || requested != StatusDraft {
		t.Fatalf("physical failure erased owner hold: %q %v", requested, err)
	}
}

func TestPublishedOrphanCompletionKeepsEvidenceAndAuthorityFences(t *testing.T) {
	for _, name := range []string{"publication unknown", "publication failed", "observed exit", "observed start", "superseded", "newer attempt", "user canceled", "unscoped"} {
		t.Run(name, func(t *testing.T) {
			database, jobID, runID, _, closedAt := seedPublishedOrphan(t)
			selected := runID
			var err error
			switch name {
			case "publication unknown":
				_, err = database.Exec(`DELETE FROM attempt_publication_state WHERE attempt_id=?`, runID)
			case "publication failed":
				_, err = database.Exec(`UPDATE attempt_publication_state SET required_artifacts_state='failed' WHERE attempt_id=?`, runID)
			case "observed exit":
				_, err = database.Exec(`UPDATE job_attempts SET exit_code=137 WHERE id=?`, runID)
			case "observed start":
				_, err = database.Exec(`UPDATE job_attempts SET start_time=? WHERE id=?`, closedAt-60, runID)
			case "superseded":
				_, err = database.Exec(`UPDATE job_attempts SET cloud_outcome='superseded' WHERE id=?`, runID)
			case "newer attempt":
				_, err = database.Exec(`INSERT INTO job_attempts (job_id,attempt_number,status) VALUES (?,2,'queued')`, jobID)
			case "user canceled":
				err = SetRequestedStatus(database, jobID, StatusCanceled)
			case "unscoped":
				selected = 0
			}
			if err != nil {
				t.Fatal(err)
			}
			before := readStopAttemptFacts(t, database, runID)
			result, err := RecordCloudJobCompletionWithTransition(database, jobID, 0, closedAt+7200, closedAt+7380, "", "", time.Now(), selected)
			if err == nil || result.StopEvidenceApplied || !reflect.DeepEqual(before, readStopAttemptFacts(t, database, runID)) {
				t.Fatalf("unsafe completion crossed %s fence: %+v %v", name, result, err)
			}
		})
	}
}

func TestPublishedOrphanCompletionRechecksPhysicalExitInsideWrite(t *testing.T) {
	database, jobID, runID, _, closedAt := seedPublishedOrphan(t)
	original := recordCloudCompletionPreWriteHook
	t.Cleanup(func() { recordCloudCompletionPreWriteHook = original })
	recordCloudCompletionPreWriteHook = func(database *sql.DB, _, selected int64) {
		if _, err := database.Exec(`UPDATE job_attempts SET exit_code=137 WHERE id=?`, selected); err != nil {
			t.Fatal(err)
		}
	}
	result, err := RecordCloudJobCompletionWithTransition(database, jobID, 0, closedAt+7200, closedAt+7380, "", "", time.Now(), runID)
	if !errors.Is(err, ErrCloudCompletionChronologyConflict) || result.StopEvidenceApplied || readStopAttemptFacts(t, database, runID).exitCode != validInt(137) {
		t.Fatalf("write-side predicate erased concurrent observed exit: %+v %v", result, err)
	}
}
