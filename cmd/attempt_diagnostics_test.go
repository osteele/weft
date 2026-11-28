package cmd

import (
	"database/sql"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
)

func createUnstartedRetryWithFailedCloudAttempt(t *testing.T, database *sql.DB) (*db.Job, db.JobAttempt) {
	t.Helper()
	jobID, err := db.RecordQueuedWithGPU(database, "", "/tmp/project", "python train.py", "test", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	launchID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusFailed,
		Provider: "vastai",
		GPUSpec:  "A100",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, launchID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	if err := db.UpdateQueuedToRunning(database, jobID); err != nil {
		t.Fatalf("UpdateQueuedToRunning: %v", err)
	}
	exitCode := 1
	if err := db.CloseAttempt(database, jobID, db.StatusFailed, &exitCode, time.Now().Unix()); err != nil {
		t.Fatalf("CloseAttempt: %v", err)
	}
	if err := db.CloseLaunchAttempt(database, jobID, db.AttemptOutcomeFailed); err != nil {
		t.Fatalf("CloseLaunchAttempt: %v", err)
	}
	if _, err := database.Exec(`UPDATE jobs SET requested_status = ? WHERE id = ?`, db.StatusQueued, jobID); err != nil {
		t.Fatalf("set requested_status queued: %v", err)
	}

	attempts, err := db.ListAttempts(database, jobID)
	if err != nil {
		t.Fatalf("ListAttempts: %v", err)
	}
	failed := attempts[0]
	if failed.StartTime == nil {
		t.Fatal("failed cloud attempt has no start time")
	}
	if _, err := db.CreateAttempt(database, jobID, "", nil, db.StatusQueued); err != nil {
		t.Fatalf("CreateAttempt queued retry: %v", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	return job, failed
}

func TestAttemptDisplayProvenanceFindsLatestStartedAttempt(t *testing.T) {
	database := db.SetupTestDB(t)
	job, failed := createUnstartedRetryWithFailedCloudAttempt(t, database)

	provenance, err := loadAttemptDisplayProvenance(database, job)
	if err != nil {
		t.Fatalf("loadAttemptDisplayProvenance: %v", err)
	}
	if !provenance.currentUnstarted {
		t.Fatal("currentUnstarted = false, want true")
	}
	if provenance.latestStarted == nil || provenance.latestStarted.ID != failed.ID {
		t.Fatalf("latestStarted = %#v, want attempt ID %d", provenance.latestStarted, failed.ID)
	}
}

func TestAttemptProvenanceSurfacesExplicitLogCommand(t *testing.T) {
	database := db.SetupTestDB(t)
	job, failed := createUnstartedRetryWithFailedCloudAttempt(t, database)

	statusOut := captureStdout(t, func() {
		printJobStatus(t.Context(), database, job, false)
	})
	if !strings.Contains(statusOut, "Attempt:  current retry has not started") {
		t.Fatalf("status output = %q, want current-attempt provenance", statusOut)
	}
	if !strings.Contains(statusOut, fmt.Sprintf("Evidence: #%d failed", failed.AttemptNumber)) {
		t.Fatalf("status output = %q, want evidence-attempt provenance", statusOut)
	}

	infoOut := captureStdout(t, func() {
		printAttemptsSection(os.Stdout, os.Stderr, database, job)
	})
	wantLogCommand := fmt.Sprintf("weft log wj%d --attempt %d", job.ID, failed.AttemptNumber)
	if !strings.Contains(infoOut, wantLogCommand) {
		t.Fatalf("attempt output = %q, want %q", infoOut, wantLogCommand)
	}
}

func TestHedgeAttemptProvenanceUsesAuthorityInsteadOfNewerSibling(t *testing.T) {
	database, job, siblingID := setupHedgedArtifactJob(t)
	selectedID := *job.LatestRunID
	if _, err := database.Exec(`UPDATE job_attempts SET status = ?, start_time = 100, end_time = 130, exit_code = 0 WHERE id = ?`, db.StatusCompleted, selectedID); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`UPDATE job_attempts SET status = ?, start_time = 101, end_time = 120, exit_code = 1 WHERE id = ?`, db.StatusCanceled, siblingID); err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, job.ID)
	if err != nil {
		t.Fatal(err)
	}
	provenance, err := loadAttemptDisplayProvenance(database, job)
	if err != nil {
		t.Fatal(err)
	}
	if provenance.latest == nil || provenance.latest.ID != selectedID || provenance.latestStarted == nil || provenance.latestStarted.ID != selectedID {
		t.Fatalf("completed winner %d was replaced by sibling %d in diagnostic provenance: %+v", selectedID, siblingID, provenance)
	}
}
