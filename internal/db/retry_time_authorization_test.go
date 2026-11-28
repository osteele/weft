package db

import (
	"testing"
)

func TestRetryTimeAuthorizationExpiresOnPlacementAndCannotAuthorizeSuccessor(t *testing.T) {
	database := setupTestDB(t)
	insertTestJob(t, database, 1, "echo scientific-command", "/tmp", StatusQueued)
	insertTestJob(t, database, 2, "echo unrelated", "/tmp", StatusQueued)
	job, err := GetJobByID(database, 1)
	if err != nil || job == nil || job.LatestRunID == nil {
		t.Fatalf("queued job: job=%v err=%v", job, err)
	}
	attemptID := *job.LatestRunID
	if err := AuthorizeRetryTime(database, 1, attemptID, "operator decision"); err != nil {
		t.Fatal(err)
	}
	if err := AuthorizeRetryTime(database, 1, attemptID, "operator decision"); err != nil {
		t.Fatalf("idempotent grant: %v", err)
	}
	if active, err := HasRetryTimeAuthorization(database, 1, attemptID); err != nil || !active {
		t.Fatalf("authorized queued attempt: active=%v err=%v", active, err)
	}
	if active, err := HasRetryTimeAuthorization(database, 2, attemptID); err != nil || active {
		t.Fatalf("grant crossed jobs: active=%v err=%v", active, err)
	}
	launchID, err := CreateLaunch(database, &Launch{Status: LaunchStatusRunning, Provider: "vastai"})
	if err != nil {
		t.Fatal(err)
	}
	if err := ClaimJobWithRetryTimeAuthorization(database, 1, launchID, attemptID); err != nil {
		t.Fatal(err)
	}
	if active, err := HasRetryTimeAuthorization(database, 1, attemptID); err != nil || active {
		t.Fatalf("placement did not expire authorization: active=%v err=%v", active, err)
	}
	if _, err := ResetLaunchJobs(database, launchID, AttemptOutcomeOrphaned); err != nil {
		t.Fatal(err)
	}
	job, err = GetJobByID(database, 1)
	if err != nil || job.LatestRunID == nil {
		t.Fatalf("successor: job=%v err=%v", job, err)
	}
	if active, err := HasRetryTimeAuthorization(database, 1, *job.LatestRunID); err != nil || active {
		t.Fatalf("grant leaked to successor: active=%v err=%v", active, err)
	}
	if err := AuthorizeRetryTime(database, 1, attemptID, "operator decision"); err == nil {
		t.Fatal("stale expected attempt was authorized")
	}
	var recordedReason string
	if err := database.QueryRow(`SELECT reason FROM retry_time_authorizations WHERE attempt_id = ?`, attemptID).Scan(&recordedReason); err != nil || recordedReason != "operator decision" {
		t.Fatalf("historical audit changed: reason=%q err=%v", recordedReason, err)
	}
}

func TestRetryTimeAuthorizationRejectsStartedCanceledAndStaleAttempts(t *testing.T) {
	for _, transition := range []string{"started", "canceled", "successor"} {
		t.Run(transition, func(t *testing.T) {
			database := setupTestDB(t)
			insertTestJob(t, database, 1, "echo original", "/tmp", StatusQueued)
			job, err := GetJobByID(database, 1)
			if err != nil || job.LatestRunID == nil {
				t.Fatalf("queued attempt: %v", err)
			}
			attemptID := *job.LatestRunID
			if err := AuthorizeRetryTime(database, 1, attemptID, "operator decision"); err != nil {
				t.Fatal(err)
			}
			switch transition {
			case "started":
				_, err = database.Exec(`UPDATE job_attempts SET start_time = 100, status = 'running' WHERE id = ?`, attemptID)
			case "canceled":
				err = SetRequestedStatus(database, 1, StatusCanceled)
			case "successor":
				_, err = CreateAttempt(database, 1, "", nil, StatusQueued)
			}
			if err != nil {
				t.Fatal(err)
			}
			if active, err := HasRetryTimeAuthorization(database, 1, attemptID); err != nil || active {
				t.Fatalf("%s grant remains active=%v err=%v", transition, active, err)
			}
			if err := AuthorizeRetryTime(database, 1, attemptID, "operator decision"); err == nil {
				t.Fatalf("%s attempt accepted another grant", transition)
			}
			launchID, err := CreateLaunch(database, &Launch{Status: LaunchStatusRunning, Provider: "vastai"})
			if err != nil {
				t.Fatal(err)
			}
			if err := ClaimJobWithRetryTimeAuthorization(database, 1, launchID, attemptID); err == nil {
				t.Fatalf("%s stale admission claimed a successor", transition)
			}
			var assigned int
			if err := database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE job_id = 1 AND launch_id = ?`, launchID).Scan(&assigned); err != nil || assigned != 0 {
				t.Fatalf("stale authorization created a placement: count=%d err=%v", assigned, err)
			}
		})
	}
}

func TestRetryTimeAuthorizationAcceptsLegacyOpenEndTime(t *testing.T) {
	database := setupTestDB(t)
	insertTestJob(t, database, 1, "echo preserved-science", "/tmp", StatusQueued)
	job, err := GetJobByID(database, 1)
	if err != nil || job.LatestRunID == nil {
		t.Fatalf("queued attempt: %v", err)
	}
	attemptID := *job.LatestRunID
	if _, err := database.Exec(`UPDATE job_attempts SET end_time = 0 WHERE id = ?`, attemptID); err != nil {
		t.Fatal(err)
	}
	if err := AuthorizeRetryTime(database, 1, attemptID, "operator decision"); err != nil {
		t.Fatal(err)
	}
	entries, err := ListRetryTimeAuthorizations(database, 1)
	if err != nil || len(entries) != 1 || entries[0].AttemptID != attemptID || !entries[0].Active {
		t.Fatalf("legacy open attempt audit: entries=%+v err=%v", entries, err)
	}
	launchID, err := CreateLaunch(database, &Launch{Status: LaunchStatusRunning, Provider: "vastai"})
	if err != nil {
		t.Fatal(err)
	}
	if err := ClaimJobWithRetryTimeAuthorization(database, 1, launchID, attemptID); err != nil {
		t.Fatal(err)
	}
	entries, err = ListRetryTimeAuthorizations(database, 1)
	if err != nil || len(entries) != 1 || entries[0].Active {
		t.Fatalf("placed legacy grant audit: entries=%+v err=%v", entries, err)
	}
	current, err := GetJobByID(database, 1)
	if err != nil {
		t.Fatal(err)
	}
	var placements int
	if err := database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE job_id = 1 AND launch_id = ?`, launchID).Scan(&placements); err != nil {
		t.Fatal(err)
	}
	if placements != 1 || current.LatestRunID == nil || *current.LatestRunID == attemptID || current.LaunchID == nil || *current.LaunchID != launchID {
		t.Fatalf("legacy authorization did not create exactly one successor placement: count=%d latest=%v launch=%v", placements, current.LatestRunID, current.LaunchID)
	}
}
