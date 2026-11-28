package campaign

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/r2keys"
	"github.com/osteele/weft/internal/status"
)

func seedPublishedOrphanRecovery(t *testing.T) (*sql.DB, int64, int64, int64) {
	t.Helper()
	database := setupTestDB(t)
	t.Cleanup(func() { _ = database.Close() })
	launchID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusCompleted, Provider: "vastai"})
	if err != nil {
		t.Fatal(err)
	}
	jobID, err := db.RecordQueuedWithGPU(database, "", "/tmp/published-orphan", "true", "exact original", "")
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
	closedAt := time.Now().Unix()
	if _, err := database.Exec(`UPDATE job_attempts SET status='canceled',cloud_outcome='orphaned',start_time=NULL,exit_code=NULL,end_time=?,last_synced_status=NULL WHERE id=?`, closedAt, runID); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`INSERT INTO attempt_publication_state (attempt_id,sequence,observed_at,execution_state,required_artifacts_state,drain_state) VALUES (?,3,?,'complete','ready','ready')`, runID, closedAt); err != nil {
		t.Fatal(err)
	}
	if err := db.SetRequestedStatus(database, jobID, db.StatusDraft); err != nil {
		t.Fatal(err)
	}
	return database, jobID, runID, closedAt
}

func TestFinalizePublishedOrphanMissingMarkerDoesNotInventProgress(t *testing.T) {
	database, jobID, runID, closedAt := seedPublishedOrphanRecovery(t)
	client, _ := newHedgeReconcileTestR2(t)
	for pass := range 2 {
		repaired, err := FinalizeStuckJobsWithR2Check(t.Context(), database, client)
		if err != nil || len(repaired) != 0 {
			t.Fatalf("missing physical evidence invented completion progress on pass %d: %v %v", pass, repaired, err)
		}
	}
	var status, outcome, intent string
	var started, exited sql.NullInt64
	var ended int64
	if err := database.QueryRow(`SELECT ja.status,ja.cloud_outcome,ja.start_time,ja.end_time,ja.exit_code,j.requested_status FROM job_attempts ja JOIN jobs j ON j.id=ja.job_id WHERE ja.id=? AND ja.job_id=?`, runID, jobID).Scan(&status, &outcome, &started, &ended, &exited, &intent); err != nil {
		t.Fatal(err)
	}
	if status != db.StatusCanceled || outcome != db.AttemptOutcomeOrphaned || started.Valid || exited.Valid || ended != closedAt || intent != db.StatusDraft {
		t.Fatalf("missing marker changed physical evidence or owner intent: %q %q %v %d %v %q", status, outcome, started, ended, exited, intent)
	}
}

func TestFinalizePublishedOrphanRecoversExactProcessedCompletionWithoutReplay(t *testing.T) {
	database, jobID, runID, closedAt := seedPublishedOrphanRecovery(t)
	client, _ := newHedgeReconcileTestR2(t)
	started, ended := closedAt+7200, closedAt+7380
	marker, err := db.EncodeJobCompletionMarker(db.CompletionMarker{RunID: runID, ExitCode: 0, StartTime: started, EndTime: ended})
	if err != nil {
		t.Fatal(err)
	}
	putHedgeTestObject(t, client, r2keys.JobAttemptComplete(jobID, runID), marker)
	putHedgeTestObject(t, client, r2keys.JobAttemptProcessed(jobID, runID), []byte("processed"))
	repaired, err := FinalizeStuckJobsWithR2Check(t.Context(), database, client)
	if err != nil || len(repaired) != 1 || repaired[0] != jobID {
		t.Fatalf("exact original recovery failed: %v %v", repaired, err)
	}
	var status, intent string
	var actualStart, actualEnd, exit int64
	if err := database.QueryRow(`SELECT ja.status,ja.start_time,ja.end_time,ja.exit_code,j.requested_status FROM job_attempts ja JOIN jobs j ON j.id=ja.job_id WHERE ja.id=?`, runID).Scan(&status, &actualStart, &actualEnd, &exit, &intent); err != nil {
		t.Fatal(err)
	}
	if status != db.StatusCompleted || actualStart != started || actualEnd != ended || exit != 0 || intent != db.StatusDraft {
		t.Fatalf("physical clocks or owner hold changed: %q %d %d %d %q", status, actualStart, actualEnd, exit, intent)
	}
	again, err := FinalizeStuckJobsWithR2Check(t.Context(), database, client)
	if err != nil || len(again) != 0 {
		t.Fatalf("same original recovery was not idempotent: %v %v", again, err)
	}
}

func TestFinalizeStuckJobsWithR2Check_ConfirmedAbsentMarker(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	// Create a completed launch.
	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusCompleted,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("create launch: %v", err)
	}

	// Create a job with a non-terminal attempt on the completed launch.
	if _, err := database.Exec(`INSERT INTO jobs (id, working_dir, command, tombstoned) VALUES (?, '/tmp', 'python train.py', 0)`, 1); err != nil {
		t.Fatalf("create job: %v", err)
	}
	db.CreateAttempt(database, 1, "", &instanceID, db.StatusRunning)
	database.Exec(`UPDATE job_attempts SET start_time = ? WHERE job_id = 1 AND end_time IS NULL`, time.Now().Unix())

	client, _ := newHedgeReconcileTestR2(t)
	repaired, err := FinalizeStuckJobsWithR2Check(t.Context(), database, client)
	if err != nil {
		t.Fatalf("FinalizeStuckJobsWithR2Check: %v", err)
	}
	if len(repaired) != 1 || repaired[0] != 1 {
		t.Errorf("repaired = %v, want [1]", repaired)
	}

	// The job should be dead (no R2 completion data available).
	var status string
	database.QueryRow(`SELECT status FROM job_attempts WHERE job_id = 1 ORDER BY id DESC LIMIT 1`).Scan(&status)
	if status != string(db.StatusDead) {
		t.Errorf("job status = %q, want %q (should be marked dead when R2 has no data)", status, db.StatusDead)
	}
}

func TestFinalizeStuckJobsWithR2Check_UnknownObserverPreservesAttempt(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	// Create a completed launch.
	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusCompleted,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("create launch: %v", err)
	}

	// Create a job with a non-terminal attempt on the completed launch.
	if _, err := database.Exec(`INSERT INTO jobs (id, working_dir, command, tombstoned) VALUES (?, '/tmp', 'python train.py', 0)`, 1); err != nil {
		t.Fatalf("create job: %v", err)
	}
	db.CreateAttempt(database, 1, "", &instanceID, db.StatusRunning)
	database.Exec(`UPDATE job_attempts SET start_time = ? WHERE job_id = 1 AND end_time IS NULL`, time.Now().Unix())

	repaired, err := FinalizeStuckJobsWithR2Check(t.Context(), database, nil)
	if err == nil {
		t.Fatal("unavailable completion observation was presented as confirmed absence")
	}
	if len(repaired) != 0 {
		t.Fatalf("unknown observation finalized attempts: %v", repaired)
	}

	var status string
	database.QueryRow(`SELECT status FROM job_attempts WHERE job_id = 1 ORDER BY id DESC LIMIT 1`).Scan(&status)
	if status != string(db.StatusRunning) {
		t.Errorf("unknown observation changed active attempt to %q", status)
	}
}

func TestFinalizeStuckJobsWithR2Check_IgnoresQueuedAttemptOnCompletedLaunch(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusCompleted,
		Provider: "vastai",
		GPUSpec:  "RTX_3090",
	})
	if err != nil {
		t.Fatalf("create launch: %v", err)
	}

	if _, err := database.Exec(`INSERT INTO jobs (id, working_dir, command, tombstoned) VALUES (?, '/tmp', 'python train.py', 0)`, 1); err != nil {
		t.Fatalf("create job: %v", err)
	}
	db.CreateAttempt(database, 1, "", &instanceID, db.StatusQueued)

	repaired, err := FinalizeStuckJobsWithR2Check(t.Context(), database, &r2.Client{})
	if err != nil {
		t.Fatalf("FinalizeStuckJobsWithR2Check: %v", err)
	}
	if len(repaired) != 0 {
		t.Fatalf("repaired = %v, want none for queued attempt", repaired)
	}

	var status string
	if err := database.QueryRow(`SELECT status FROM job_attempts WHERE job_id = 1 ORDER BY id DESC LIMIT 1`).Scan(&status); err != nil {
		t.Fatalf("read attempt status: %v", err)
	}
	if status != string(db.StatusQueued) {
		t.Fatalf("job status = %q, want %q", status, db.StatusQueued)
	}
}

func TestSyncJobCompletionsFromR2_BackfillsTerminalLaunchAttempt(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	jobID, err := db.RecordQueuedWithGPU(database, "", "/tmp", "python train.py", "test", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	completedLaunchID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusCompleted,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("create completed launch: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, completedLaunchID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	completedRunID, err := db.GetLatestAttemptID(database, jobID)
	if err != nil {
		t.Fatalf("GetLatestAttemptID completed: %v", err)
	}
	if _, err := database.Exec(
		`UPDATE job_attempts SET status = ?, cloud_outcome = ?, start_time = ?, end_time = ? WHERE id = ?`,
		db.StatusCanceled, db.AttemptOutcomeOrphaned, int64(100), int64(180), completedRunID,
	); err != nil {
		t.Fatalf("seed orphaned attempt: %v", err)
	}
	retryLaunchID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("create retry launch: %v", err)
	}
	if _, err := db.CreateAttempt(database, jobID, "", &retryLaunchID, db.StatusQueued); err != nil {
		t.Fatalf("CreateAttempt retry: %v", err)
	}

	origSync := reconcileCheckAndSyncJobCompleteRun
	t.Cleanup(func() { reconcileCheckAndSyncJobCompleteRun = origSync })
	var gotRunID int64
	reconcileCheckAndSyncJobCompleteRun = func(_ context.Context, _ *r2.Client, dbConn *sql.DB, gotJobID, runID int64) (bool, error) {
		gotRunID = runID
		if gotJobID != jobID {
			t.Fatalf("jobID = %d, want %d", gotJobID, jobID)
		}
		if _, err := db.RecordCloudJobCompletion(dbConn, gotJobID, 0, 100, 200, "", "", time.Time{}, runID); err != nil {
			t.Fatalf("RecordCloudJobCompletion: %v", err)
		}
		return true, nil
	}

	syncJobCompletionsFromR2(database, &r2.Client{}, completedLaunchID)

	if gotRunID != completedRunID {
		t.Fatalf("synced runID = %d, want %d", gotRunID, completedRunID)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job.Status != db.StatusQueued || job.ExitCode != nil || job.EndTime != nil {
		t.Fatalf("historical backfill changed the current retry: %+v", job)
	}
	attempts, err := db.ListAttempts(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if len(attempts) != 2 || attempts[1].ID != completedRunID || attempts[1].Status != db.StatusCompleted || attempts[1].ExitCode == nil || *attempts[1].ExitCode != 0 {
		t.Fatalf("historical attempt was not backfilled independently: %+v", attempts)
	}
}

func TestNonTerminalCompletionFallbackAllowedUsesLivePhase(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	launchID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai"})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	const jobID = int64(1881)
	if nonTerminalCompletionFallbackAllowed(database, db.StatusRunning, sql.NullInt64{Int64: launchID, Valid: true}, jobID) {
		t.Fatal("fallback without live phase = true, want false")
	}
	if _, err := db.UpsertLaunchLiveState(database, db.LaunchLiveState{
		LaunchID:      launchID,
		InstancePhase: "running:1881",
		UpdatedAt:     time.Now().Unix(),
	}); err != nil {
		t.Fatalf("UpsertLaunchLiveState running same job: %v", err)
	}
	if nonTerminalCompletionFallbackAllowed(database, db.StatusRunning, sql.NullInt64{Int64: launchID, Valid: true}, jobID) {
		t.Fatal("fallback should be false while live phase is running the same job")
	}
	if _, err := db.UpsertLaunchLiveState(database, db.LaunchLiveState{
		LaunchID:      launchID,
		InstancePhase: "running:1884",
		UpdatedAt:     time.Now().Unix(),
	}); err != nil {
		t.Fatalf("UpsertLaunchLiveState running other job: %v", err)
	}
	if !nonTerminalCompletionFallbackAllowed(database, db.StatusRunning, sql.NullInt64{Int64: launchID, Valid: true}, jobID) {
		t.Fatal("fallback should be true when live phase is running a different job")
	}
	if nonTerminalCompletionFallbackAllowed(database, db.StatusQueued, sql.NullInt64{Int64: launchID, Valid: true}, jobID) {
		t.Fatal("queued job fallback = true, want false")
	}
}

type fakeMarkerWriter struct {
	keys []string
}

func (f *fakeMarkerWriter) PutMarker(_ context.Context, key string) error {
	f.keys = append(f.keys, key)
	return nil
}

// TestMarkRejectedCompletionProcessed_TransitionRejectionWritesMarker is a
// regression test for completions rejected by transition validation being
// re-fetched and re-rejected on every reconcile pass: the .processed marker
// must be written so the .complete marker is not reprocessed.
func TestMarkRejectedCompletionProcessed_TransitionRejectionWritesMarker(t *testing.T) {
	w := &fakeMarkerWriter{}
	rejection := fmt.Errorf("record completion: %w", &status.InvalidTransitionError{
		From:   status.Completed,
		To:     status.Failed,
		Reason: "no rule exists for this transition",
	})

	if !MarkRejectedCompletionProcessed(context.Background(), w, 42, 7, rejection) {
		t.Fatal("MarkRejectedCompletionProcessed = false, want true for transition-validation rejection")
	}
	want := r2keys.JobAttemptProcessed(42, 7)
	if len(w.keys) != 1 || w.keys[0] != want {
		t.Fatalf("PutMarker keys = %v, want [%s]", w.keys, want)
	}
}

func TestMarkRejectedCompletionProcessed_ChronologyConflictKeepsScopedMarker(t *testing.T) {
	w := &fakeMarkerWriter{}
	rejection := fmt.Errorf("record completion: %w", db.ErrCloudCompletionChronologyConflict)
	if MarkRejectedCompletionProcessed(context.Background(), w, 42, 7, rejection) {
		t.Fatal("scoped chronology conflict was marked processed")
	}
	if len(w.keys) != 0 {
		t.Fatalf("scoped chronology conflict wrote markers %v", w.keys)
	}
	if !MarkRejectedCompletionProcessed(context.Background(), w, 42, 0, rejection) {
		t.Fatal("identity-less chronology conflict was not settled")
	}
	want := r2keys.JobAttemptProcessed(42, 0)
	if len(w.keys) != 1 || w.keys[0] != want {
		t.Fatalf("PutMarker keys = %v, want [%s]", w.keys, want)
	}
}

func TestMarkRejectedCompletionProcessed_AbandonedAttemptWritesMarker(t *testing.T) {
	w := &fakeMarkerWriter{}
	rejection := fmt.Errorf("record completion: %w", db.ErrCloudCompletionAttemptAbandoned)

	if !MarkRejectedCompletionProcessed(context.Background(), w, 42, 7, rejection) {
		t.Fatal("MarkRejectedCompletionProcessed = false, want true for abandoned-attempt completion")
	}
	want := r2keys.JobAttemptProcessed(42, 7)
	if len(w.keys) != 1 || w.keys[0] != want {
		t.Fatalf("PutMarker keys = %v, want [%s]", w.keys, want)
	}
}

// TestMarkRejectedCompletionProcessed_TransientErrorLeavesMarkerUnprocessed
// verifies that transient errors (DB I/O, etc.) do NOT mark the completion
// processed, so a later reconcile pass can retry ingestion.
func TestMarkRejectedCompletionProcessed_TransientErrorLeavesMarkerUnprocessed(t *testing.T) {
	w := &fakeMarkerWriter{}
	if MarkRejectedCompletionProcessed(context.Background(), w, 42, 7, errors.New("database is locked")) {
		t.Fatal("MarkRejectedCompletionProcessed = true, want false for transient error")
	}
	if len(w.keys) != 0 {
		t.Fatalf("PutMarker keys = %v, want none", w.keys)
	}
}

func TestFinalizeStuckJobsCancellationReleasesPoolWaitWithoutTerminalizing(t *testing.T) {
	database := setupTestDB(t)
	instanceID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusCompleted, Provider: "vastai"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`INSERT INTO jobs (id, working_dir, command, tombstoned) VALUES (1, '/tmp', 'true', 0)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.CreateAttempt(database, 1, "", &instanceID, db.StatusRunning); err != nil {
		t.Fatal(err)
	}
	database.SetMaxOpenConns(1)
	connection, err := database.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = connection.Close() })
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	type result struct {
		repaired []int64
		err      error
	}
	done := make(chan result, 1)
	go func() {
		repaired, err := FinalizeStuckJobsWithR2Check(ctx, database, nil)
		done <- result{repaired: repaired, err: err}
	}()
	select {
	case got := <-done:
		if !errors.Is(got.err, context.Canceled) || len(got.repaired) != 0 {
			t.Fatalf("canceled finalization did not preserve unknown state: %+v", got)
		}
	case <-time.After(time.Second):
		t.Fatal("completion recovery ignored cancellation while waiting for a database connection")
	}
	if err := connection.Close(); err != nil {
		t.Fatal(err)
	}
	var got string
	if err := database.QueryRow(`SELECT status FROM job_attempts WHERE job_id = 1`).Scan(&got); err != nil {
		t.Fatal(err)
	}
	if got != db.StatusRunning {
		t.Fatalf("canceled observation terminalized the active attempt: %q", got)
	}
}

func TestFinalizeStuckJobsUnknownProbeDoesNotStarveVerifiedCompletion(t *testing.T) {
	database := setupTestDB(t)
	instanceID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusCompleted, Provider: "vastai"})
	if err != nil {
		t.Fatal(err)
	}
	attempts := make(map[int64]int64)
	for _, jobID := range []int64{1, 2} {
		if _, err := database.Exec(`INSERT INTO jobs (id, working_dir, command, tombstoned) VALUES (?, '/tmp', 'true', 0)`, jobID); err != nil {
			t.Fatal(err)
		}
		attemptID, err := db.CreateAttempt(database, jobID, "", &instanceID, db.StatusRunning)
		if err != nil {
			t.Fatal(err)
		}
		attempts[jobID] = attemptID
	}
	client, _ := newHedgeReconcileTestR2(t)
	putHedgeTestObject(t, client, r2keys.JobAttemptComplete(1, attempts[1]), []byte("{"))
	now := time.Now().Unix()
	marker, err := db.EncodeJobCompletionMarker(db.CompletionMarker{
		RunID: attempts[2], ExitCode: 0, StartTime: now - 2, EndTime: now - 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	putHedgeTestObject(t, client, r2keys.JobAttemptComplete(2, attempts[2]), marker)
	repaired, err := FinalizeStuckJobsWithR2Check(t.Context(), database, client)
	var syntaxError *json.SyntaxError
	if !errors.As(err, &syntaxError) || len(repaired) != 1 || repaired[0] != 2 {
		t.Fatalf("one unknown observation hid an independently verified completion: repaired=%v err=%v", repaired, err)
	}
	for jobID, want := range map[int64]string{1: db.StatusRunning, 2: db.StatusCompleted} {
		var got string
		if err := database.QueryRow(`SELECT status FROM job_attempts WHERE job_id = ?`, jobID).Scan(&got); err != nil {
			t.Fatal(err)
		}
		if got != want {
			t.Fatalf("job %d state=%q want=%q", jobID, got, want)
		}
	}
}

func TestFinalizeStuckJobsProcessedMarkers(t *testing.T) {
	for _, withdrawn := range []bool{false, true} {
		t.Run(fmt.Sprintf("withdrawn=%v", withdrawn), func(t *testing.T) {
			database := setupTestDB(t)
			instanceID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusCompleted, Provider: "vastai"})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := database.Exec(`INSERT INTO jobs (id, working_dir, command, tombstoned) VALUES (1, '/tmp', 'true', 0)`); err != nil {
				t.Fatal(err)
			}
			attemptID, err := db.CreateAttempt(database, 1, "", &instanceID, db.StatusRunning)
			if err != nil {
				t.Fatal(err)
			}
			if withdrawn {
				if err := db.AbandonAttempt(database, attemptID, "superseded fixture attempt", nil); err != nil {
					t.Fatal(err)
				}
			}
			client, _ := newHedgeReconcileTestR2(t)
			now := time.Now().Unix()
			marker, err := db.EncodeJobCompletionMarker(db.CompletionMarker{
				RunID: attemptID, ExitCode: 0, StartTime: now - 2, EndTime: now - 1,
			})
			if err != nil {
				t.Fatal(err)
			}
			putHedgeTestObject(t, client, r2keys.JobAttemptComplete(1, attemptID), marker)
			putHedgeTestObject(t, client, r2keys.JobAttemptProcessed(1, attemptID), []byte("processed"))
			repaired, err := FinalizeStuckJobsWithR2Check(t.Context(), database, client)
			if err != nil {
				t.Fatalf("processed evidence was misclassified as unknown: %v", err)
			}
			if len(repaired) != 1 || repaired[0] != 1 {
				t.Fatalf("exact stuck attempt was not settled: %v", repaired)
			}
			var got string
			var exitCode sql.NullInt64
			if err := database.QueryRow(`SELECT status, exit_code FROM job_attempts WHERE id = ?`, attemptID).Scan(&got, &exitCode); err != nil {
				t.Fatal(err)
			}
			if withdrawn {
				if got != db.StatusDead || exitCode.Valid {
					t.Fatalf("withdrawn attempt must settle without ingesting its rejected success: status=%q exit=%v", got, exitCode)
				}
			} else if got != db.StatusCompleted || !exitCode.Valid || exitCode.Int64 != 0 {
				t.Fatalf("processed completion must recover its actual result, not become dead: status=%q exit=%v", got, exitCode)
			}
		})
	}
}

func TestSyncProcessedCompletionDoesNotDownloadResults(t *testing.T) {
	database := setupTestDB(t)
	instanceID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusCompleted, Provider: "vastai"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`INSERT INTO jobs (id, working_dir, command, tombstoned) VALUES (1, '/tmp', 'true', 0)`); err != nil {
		t.Fatal(err)
	}
	attemptID, err := db.CreateAttempt(database, 1, "", &instanceID, db.StatusRunning)
	if err != nil {
		t.Fatal(err)
	}
	client, objects := newHedgeReconcileTestR2(t)
	now := time.Now().Unix()
	marker, err := db.EncodeJobCompletionMarker(db.CompletionMarker{
		RunID: attemptID, ExitCode: 0, StartTime: now - 2, EndTime: now - 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	completeKey := r2keys.JobAttemptComplete(1, attemptID)
	resultsPrefix := r2keys.JobAttemptResultsPrefix(1, attemptID)
	payloadKey := resultsPrefix + "retained-payload.bin"
	putHedgeTestObject(t, client, completeKey, marker)
	putHedgeTestObject(t, client, r2keys.JobAttemptProcessed(1, attemptID), []byte("processed"))
	putHedgeTestObject(t, client, payloadKey, []byte("retained result bytes"))
	syncJobCompletionsFromR2(database, client, instanceID)
	syncJobCompletionsFromR2(database, client, instanceID)
	objects.mu.Lock()
	markerReads, payloadReads, resultLists := objects.gets[completeKey], objects.gets[payloadKey], objects.lists[resultsPrefix]
	objects.mu.Unlock()
	if payloadReads != 0 || resultLists != 0 {
		t.Fatalf("ordinary sync downloaded processed results: payload reads=%d result listings=%d", payloadReads, resultLists)
	}
	if markerReads != 2 {
		t.Fatalf("instrument did not observe both ordinary sync passes: marker reads=%d", markerReads)
	}
	if err := db.AbandonAttempt(database, attemptID, "superseded fixture attempt", nil); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if recorded, err := CheckAndSyncJobCompleteRun(t.Context(), client, database, 1, attemptID); recorded || err == nil {
			t.Fatalf("ordinary exact probe must skip the acknowledged withdrawn completion: recorded=%v err=%v", recorded, err)
		}
	}
	objects.mu.Lock()
	markerReads, payloadReads, resultLists = objects.gets[completeKey], objects.gets[payloadKey], objects.lists[resultsPrefix]
	objects.mu.Unlock()
	if markerReads != 4 || payloadReads != 0 || resultLists != 0 {
		t.Fatalf("ordinary withdrawn probes repeated result transfer: marker reads=%d payload reads=%d result listings=%d", markerReads, payloadReads, resultLists)
	}
	if _, err := FinalizeStuckJobsWithR2Check(t.Context(), database, client); err != nil {
		t.Fatal(err)
	}
	objects.mu.Lock()
	payloadReads, resultLists = objects.gets[payloadKey], objects.lists[resultsPrefix]
	objects.mu.Unlock()
	if payloadReads == 0 || resultLists == 0 {
		t.Fatalf("positive recovery control did not exercise the result-transfer instrument: payload reads=%d result listings=%d", payloadReads, resultLists)
	}
	var got string
	var exitCode sql.NullInt64
	if err := database.QueryRow(`SELECT status, exit_code FROM job_attempts WHERE id = ?`, attemptID).Scan(&got, &exitCode); err != nil {
		t.Fatal(err)
	}
	if got != db.StatusDead || exitCode.Valid {
		t.Fatalf("exact orphan recovery credited rejected science: status=%q exit=%v", got, exitCode)
	}
}
