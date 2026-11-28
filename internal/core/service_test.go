package core

import (
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ops"
)

func TestKillJobKillsQueuedHostlessJob(t *testing.T) {
	// A hostless job has no attempt and shows as queued from requested_status.
	// Killing it records a killed terminal state rather than cancellation.
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "", "/tmp", "sleep 100", "test")
	if err != nil {
		t.Fatalf("RecordQueued: %v", err)
	}

	service := NewServiceWithDB(database)
	result, err := service.KillJob(jobID, ops.TimeoutFast, ops.StopAttribution{})
	if err != nil {
		t.Fatalf("KillJob: %v", err)
	}
	if !result.Outcome.Success {
		t.Fatalf("expected success outcome, got %+v", result.Outcome)
	}

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job.EffectiveStatus() != db.StatusKilled {
		t.Fatalf("effective status = %q, want %q", job.EffectiveStatus(), db.StatusKilled)
	}
}

func TestKillJobRefusesFinishedRentalWithoutMutation(t *testing.T) {
	for _, exitCode := range []int{0, 1} {
		t.Run(fmt.Sprintf("exit_%d", exitCode), func(t *testing.T) {
			database := db.SetupTestDB(t)
			launchID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai"})
			if err != nil {
				t.Fatal(err)
			}
			jobID, err := db.RecordQueued(database, "", t.TempDir(), "true", "finished rental")
			if err != nil {
				t.Fatal(err)
			}
			if err := db.SetJobLaunchID(database, jobID, launchID); err != nil {
				t.Fatal(err)
			}
			runID, err := db.GetLatestAttemptID(database, jobID)
			if err != nil {
				t.Fatal(err)
			}
			now := time.Now()
			if _, err := db.RecordCloudJobCompletion(database, jobID, exitCode, now.Add(-time.Minute).Unix(), now.Unix(), "", "", now, runID); err != nil {
				t.Fatal(err)
			}
			if err := db.UpdateLaunchStatus(database, launchID, db.LaunchStatusCompleted); err != nil {
				t.Fatal(err)
			}
			expectedStatus := db.StatusCompleted
			if exitCode != 0 {
				expectedStatus = db.StatusFailed
			}
			before, err := db.GetJobByID(database, jobID)
			if err != nil || before == nil || before.EffectiveStatus() != expectedStatus {
				t.Fatalf("terminal fixture: %+v, %v; want %s", before, err, expectedStatus)
			}
			var requestedBefore, requestedAfter sql.NullString
			if err := database.QueryRow(`SELECT requested_status FROM jobs WHERE id = ?`, jobID).Scan(&requestedBefore); err != nil {
				t.Fatal(err)
			}
			_, killErr := NewServiceWithDB(database).KillJob(jobID, ops.TimeoutFast, ops.StopAttribution{})
			after, err := db.GetJobByID(database, jobID)
			if err != nil || after == nil {
				t.Fatalf("read finished job: %+v, %v", after, err)
			}
			if err := database.QueryRow(`SELECT requested_status FROM jobs WHERE id = ?`, jobID).Scan(&requestedAfter); err != nil {
				t.Fatal(err)
			}
			if after.EffectiveStatus() != before.EffectiveStatus() || requestedAfter != requestedBefore {
				t.Fatalf("kill rewrote finished rental: status %q -> %q, requested %v -> %v",
					before.EffectiveStatus(), after.EffectiveStatus(), requestedBefore, requestedAfter)
			}
			if killErr == nil {
				t.Fatal("finished rental accepted a new kill request")
			}
		})
	}
}

func TestKillJobRepeatsUnresolvedRentalStopWithoutClosingAttempt(t *testing.T) {
	for _, requested := range []string{db.StatusKilled, db.StatusCanceled} {
		t.Run(requested, func(t *testing.T) {
			database := db.SetupTestDB(t)
			// A terminal launch is not the worker's completion observation.
			// This fixture also avoids any live provider or R2 operation.
			launchID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusCompleted, Provider: "vastai"})
			if err != nil {
				t.Fatal(err)
			}
			jobID, err := db.RecordQueued(database, "", t.TempDir(), "true", "unresolved rental stop")
			if err != nil {
				t.Fatal(err)
			}
			if err := db.SetJobLaunchID(database, jobID, launchID); err != nil {
				t.Fatal(err)
			}
			runID, err := db.GetLatestAttemptID(database, jobID)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := database.Exec(`UPDATE job_attempts SET status=?,start_time=100,end_time=0,exit_code=NULL WHERE id=?`, db.StatusRunning, runID); err != nil {
				t.Fatal(err)
			}
			if err := db.RecordStopIntent(database, jobID, requested, "fixture", "initial stop", 200); err != nil {
				t.Fatal(err)
			}
			result, err := NewServiceWithDB(database).KillJob(jobID, ops.TimeoutFast, ops.StopAttribution{})
			if err != nil {
				t.Fatal(err)
			}
			job, err := db.GetJobByID(database, jobID)
			if err != nil {
				t.Fatal(err)
			}
			var status string
			var started, ended int64
			var exitCode sql.NullInt64
			if err := database.QueryRow(`SELECT status,start_time,end_time,exit_code FROM job_attempts WHERE id=?`, runID).Scan(&status, &started, &ended, &exitCode); err != nil {
				t.Fatal(err)
			}
			if !result.Outcome.Success || job.EffectiveStatus() != db.StatusKilled {
				t.Fatalf("repeat rental stop was not accepted: result=%+v job=%+v", result, job)
			}
			if job.LatestRunID == nil || *job.LatestRunID != runID || status != db.StatusRunning || started != 100 || ended != 0 || exitCode.Valid {
				t.Fatalf("repeat stop rewrote unresolved physical custody: job=%+v status=%s start=%d end=%d exit=%v", job, status, started, ended, exitCode)
			}
		})
	}
}

func TestLocalExecutionControlsRejectExternalJobsWithoutMutation(t *testing.T) {
	controls := []struct {
		name string
		run  func(*Service, int64) error
	}{
		{name: "kill", run: func(s *Service, id int64) error {
			_, err := s.KillJob(id, ops.TimeoutFast, ops.StopAttribution{})
			return err
		}},
		{name: "draft", run: func(s *Service, id int64) error { _, err := s.DraftJob(id, ops.TimeoutFast); return err }},
		{name: "pause", run: func(s *Service, id int64) error { _, err := s.PauseJob(id, ops.TimeoutFast); return err }},
		{name: "resume", run: func(s *Service, id int64) error { _, err := s.ResumeJob(id, ops.TimeoutFast); return err }},
		{name: "request status", run: func(s *Service, id int64) error {
			_, err := s.RequestStatus(id, db.StatusDraft, ops.TimeoutFast)
			return err
		}},
	}
	for _, tc := range controls {
		t.Run(tc.name, func(t *testing.T) {
			database := db.SetupTestDB(t)
			binding, _, err := db.UpsertExternalJobFromObservation(database, db.ExternalJobObservation{
				Executor: db.ExternalExecutorSkyPilot, ExternalJobID: "42",
				RawStatus: "RUNNING", NormalizedStatus: db.StatusRunning, Command: "python train.py",
			})
			if err != nil {
				t.Fatalf("create external job: %v", err)
			}
			service := NewServiceWithDB(database)
			if err := tc.run(service, binding.JobID); err == nil {
				t.Fatalf("external control was accepted")
			}
			job, err := db.GetJobByID(database, binding.JobID)
			if err != nil {
				t.Fatalf("get job: %v", err)
			}
			var requested sql.NullString
			if err := database.QueryRow(`SELECT requested_status FROM jobs WHERE id = ?`, binding.JobID).Scan(&requested); err != nil {
				t.Fatalf("read requested status: %v", err)
			}
			if job.Status != db.StatusRunning || requested.Valid {
				t.Fatalf("control mutated external job: status=%q requested=%v", job.Status, requested)
			}
		})
	}
}
