package db

import (
	"database/sql"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/osteele/weft/internal/status"
)

func TestStartupRepairPreservesCompletionWithoutStartTime(t *testing.T) {
	for _, hasCompletionTime := range []bool{false, true} {
		name := "marker-only"
		if hasCompletionTime {
			name = "completion-record"
		}
		t.Run(name, func(t *testing.T) {
			database := SetupTestDB(t)
			jobID, err := RecordQueuedWithGPU(database, "", t.TempDir(), "echo done", "completion repair", "")
			if err != nil {
				t.Fatal(err)
			}
			launchID, err := CreateLaunch(database, &Launch{Status: LaunchStatusCompleted, Provider: "vastai"})
			if err != nil {
				t.Fatal(err)
			}
			if err := SetJobLaunchID(database, jobID, launchID); err != nil {
				t.Fatal(err)
			}
			runID, err := GetLatestAttemptID(database, jobID)
			if err != nil {
				t.Fatal(err)
			}
			markerTime := time.Now().Add(-time.Minute).Truncate(time.Second)
			endTime := int64(0)
			if hasCompletionTime {
				endTime = markerTime.Unix()
			}
			if _, err := RecordCloudJobCompletion(database, jobID, 0, 0, endTime, "", "", markerTime, runID); err != nil {
				t.Fatal(err)
			}
			before, err := ListAttempts(database, jobID)
			if err != nil {
				t.Fatal(err)
			}
			if err := startupRepair(database); err != nil {
				t.Fatal(err)
			}
			after, err := ListAttempts(database, jobID)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(before, after) {
				t.Fatalf("startup repair rewrote completed history or scheduled another attempt:\nbefore: %+v\nafter: %+v", before, after)
			}
			job, err := GetJobByID(database, jobID)
			if err != nil {
				t.Fatal(err)
			}
			if job.Status != StatusCompleted || job.ExitCode == nil || *job.ExitCode != 0 {
				t.Fatalf("recorded completion became eligible for execution: %+v", job)
			}
			if needed, err := NeedsCloudCompletionBackfill(database, jobID); err != nil || !needed {
				t.Fatalf("missing start time should remain backfill-eligible: needed=%v err=%v", needed, err)
			}
		})
	}
}

func TestCloudCompletionLeavesNewerAttemptsUntouched(t *testing.T) {
	for _, sameLaunch := range []bool{false, true} {
		for _, laterStatus := range []string{StatusQueued, StatusRunning} {
			name := "different-launch/" + laterStatus
			if sameLaunch {
				name = "same-launch/" + laterStatus
			}
			t.Run(name, func(t *testing.T) {
				database := SetupTestDB(t)
				jobID, err := RecordQueuedWithGPU(database, "", t.TempDir(), "echo done", "attempt attribution", "")
				if err != nil {
					t.Fatal(err)
				}
				firstLaunch, err := CreateLaunch(database, &Launch{Status: LaunchStatusRunning, Provider: "vastai"})
				if err != nil {
					t.Fatal(err)
				}
				if err := SetJobLaunchID(database, jobID, firstLaunch); err != nil {
					t.Fatal(err)
				}
				firstRun, err := GetLatestAttemptID(database, jobID)
				if err != nil {
					t.Fatal(err)
				}
				laterLaunch := firstLaunch
				if !sameLaunch {
					laterLaunch, err = CreateLaunch(database, &Launch{Status: LaunchStatusRunning, Provider: "vastai"})
					if err != nil {
						t.Fatal(err)
					}
				}
				laterRun, err := CreateAttempt(database, jobID, "", &laterLaunch, laterStatus)
				if err != nil {
					t.Fatal(err)
				}
				if laterStatus == StatusRunning {
					if _, err := database.Exec("UPDATE job_attempts SET start_time = 300 WHERE id = ?", laterRun); err != nil {
						t.Fatal(err)
					}
				}
				before, err := ListAttempts(database, jobID)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := RecordCloudJobCompletion(database, jobID, 0, 100, 200, "", "", time.Time{}, firstRun); err != nil {
					t.Fatal(err)
				}
				after, err := ListAttempts(database, jobID)
				if err != nil {
					t.Fatal(err)
				}
				if len(after) != 2 || after[0].ID != laterRun || !reflect.DeepEqual(before[0], after[0]) {
					t.Fatalf("historical completion overwrote the newer attempt:\nbefore: %+v\nafter: %+v", before, after)
				}
				if after[1].ID != firstRun || after[1].Status != StatusCompleted || after[1].ExitCode == nil || *after[1].ExitCode != 0 || after[1].EndTime == nil || *after[1].EndTime != 200 {
					t.Fatalf("completion was not recorded against its own attempt: %+v", after[1])
				}
			})
		}
	}
}

// TestRecordCloudJobCompletion_RetriesTransientLock proves the completion write
// is retried on SQLITE_BUSY rather than dropped. Before the retry wrapper was
// added, a lock burst surfaced as an error the caller logged and abandoned,
// leaving a finished job stuck in "running". The lock hook injects two transient
// busy responses; the write must still land and drive the job terminal.
func TestRecordCloudJobCompletion_RetriesTransientLock(t *testing.T) {
	database := SetupTestDB(t)

	jobID, err := RecordQueuedWithGPU(database, "", "/tmp", "echo hi", "test", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	launchID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := SetJobLaunchID(database, jobID, launchID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}

	busyLeft := 2
	recordCloudCompletionLockHook = func() error {
		if busyLeft > 0 {
			busyLeft--
			return busyErr()
		}
		return nil
	}
	t.Cleanup(func() { recordCloudCompletionLockHook = nil })

	gotLaunch, err := RecordCloudJobCompletion(database, jobID, 0, 100, 200, "", "", time.Time{}, 0)
	if err != nil {
		t.Fatalf("RecordCloudJobCompletion returned %v, want nil (transient lock must be retried, not dropped)", err)
	}
	if busyLeft != 0 {
		t.Fatalf("busyLeft = %d, want 0 (retry loop should have consumed both busy responses)", busyLeft)
	}
	if gotLaunch != launchID {
		t.Fatalf("launch id = %d, want %d", gotLaunch, launchID)
	}
	if !JobIsTerminal(database, jobID) {
		t.Fatal("job not terminal after completion; a dropped completion would leave it running")
	}
}

func TestRecordCloudJobCompletionWithTransitionReportsOnlyFirstTerminalWrite(t *testing.T) {
	database := SetupTestDB(t)

	jobID, err := RecordQueuedWithGPU(database, "", "/tmp", "echo hi", "test", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	launchID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := SetJobLaunchID(database, jobID, launchID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}

	result, err := RecordCloudJobCompletionWithTransition(database, jobID, 0, 100, 200, "", "", time.Time{}, 0)
	if err != nil {
		t.Fatalf("RecordCloudJobCompletionWithTransition: %v", err)
	}
	if result.LaunchID != launchID {
		t.Fatalf("launch id = %d, want %d", result.LaunchID, launchID)
	}
	if !result.Transitioned {
		t.Fatal("transitioned = false, want true")
	}

	result, err = RecordCloudJobCompletionWithTransition(database, jobID, 0, 100, 200, "", "", time.Time{}, 0)
	if err != nil {
		t.Fatalf("RecordCloudJobCompletionWithTransition repeat: %v", err)
	}
	if result.Transitioned {
		t.Fatal("repeat transitioned = true, want false")
	}
}

func TestNeedsCloudCompletionBackfill_TerminalIncomplete(t *testing.T) {
	database := SetupTestDB(t)

	jobID, err := RecordQueuedWithGPU(database, "", "/tmp", "echo hi", "test", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	launchID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusFailed,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := SetJobLaunchID(database, jobID, launchID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	if _, err := database.Exec(
		`UPDATE job_attempts
		 SET status = ?, start_time = ?, end_time = ?, exit_code = NULL, last_synced_status = ?
		 WHERE job_id = ? AND end_time IS NULL`,
		StatusFailed, int64(100), int64(200), StatusRunning, jobID,
	); err != nil {
		t.Fatalf("seed terminal incomplete attempt: %v", err)
	}

	needs, err := NeedsCloudCompletionBackfill(database, jobID)
	if err != nil {
		t.Fatalf("NeedsCloudCompletionBackfill: %v", err)
	}
	if !needs {
		t.Fatal("needs backfill = false, want true")
	}
}

func TestNeedsCloudCompletionBackfill_TerminalComplete(t *testing.T) {
	database := SetupTestDB(t)

	jobID, err := RecordQueuedWithGPU(database, "", "/tmp", "echo hi", "test", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	launchID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := SetJobLaunchID(database, jobID, launchID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	if _, err := RecordCloudJobCompletion(database, jobID, 1, 100, 200, "exit_1", "", time.Time{}, 0); err != nil {
		t.Fatalf("RecordCloudJobCompletion: %v", err)
	}

	needs, err := NeedsCloudCompletionBackfill(database, jobID)
	if err != nil {
		t.Fatalf("NeedsCloudCompletionBackfill: %v", err)
	}
	if needs {
		t.Fatal("needs backfill = true, want false")
	}
}

func TestNeedsCloudCompletionBackfill_NonTerminal(t *testing.T) {
	database := SetupTestDB(t)

	jobID, err := RecordQueuedWithGPU(database, "", "/tmp", "echo hi", "test", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	launchID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := SetJobLaunchID(database, jobID, launchID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	if _, err := database.Exec(
		`UPDATE job_attempts SET status = ?, start_time = ? WHERE job_id = ? AND end_time IS NULL`,
		StatusRunning, int64(100), jobID,
	); err != nil {
		t.Fatalf("seed running attempt: %v", err)
	}

	needs, err := NeedsCloudCompletionBackfill(database, jobID)
	if err != nil {
		t.Fatalf("NeedsCloudCompletionBackfill: %v", err)
	}
	if needs {
		t.Fatal("needs backfill = true, want false")
	}
}

// TestRecordCloudJobCompletion_StoredZeroTimesRemainUnknown verifies that a
// stored 0 start or end time is treated as "unknown", never as chronology
// evidence: the completion still lands, and the terminal metadata (status,
// exit, both times, outcome, sync stamp) is actually written so the attempt
// is complete rather than left backfill-eligible.
func TestRecordCloudJobCompletion_StoredZeroTimesRemainUnknown(t *testing.T) {
	for _, tc := range []struct {
		name  string
		start int64
		end   int64
	}{
		{name: "zero-start", start: 0},
		{name: "zero-end", start: 100, end: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := SetupTestDB(t)
			jobID, err := RecordQueuedWithGPU(database, "", "/tmp", "echo hi", "zero chronology", "")
			if err != nil {
				t.Fatal(err)
			}
			launchID, err := CreateLaunch(database, &Launch{Status: LaunchStatusRunning, Provider: "vastai"})
			if err != nil {
				t.Fatal(err)
			}
			if err := SetJobLaunchID(database, jobID, launchID); err != nil {
				t.Fatal(err)
			}
			runID, err := GetLatestAttemptID(database, jobID)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := database.Exec(`UPDATE job_attempts SET start_time = ?, end_time = ?, status = ? WHERE id = ?`, tc.start, tc.end, StatusRunning, runID); err != nil {
				t.Fatal(err)
			}
			res, err := RecordCloudJobCompletionWithTransition(database, jobID, 0, 200, 300, "", "", time.Time{}, runID)
			if err != nil {
				t.Fatalf("zero stored timestamp was treated as chronology evidence: %v", err)
			}
			if !res.Transitioned {
				t.Fatal("completion over stored zero times reported no transition")
			}
			assertAttemptFacts(t, database, runID, attemptFactExpectations{
				status:     StatusCompleted,
				startTime:  sql.NullInt64{Int64: 200, Valid: true},
				endTime:    sql.NullInt64{Int64: 300, Valid: true},
				exitCode:   sql.NullInt64{Int64: 0, Valid: true},
				outcome:    sql.NullString{String: AttemptOutcomeCompleted, Valid: true},
				lastSynced: sql.NullString{String: StatusCompleted, Valid: true},
			})
			needs, err := NeedsCloudCompletionBackfill(database, jobID)
			if err != nil {
				t.Fatalf("NeedsCloudCompletionBackfill: %v", err)
			}
			if needs {
				t.Fatal("needs backfill = true, want false (terminal metadata landed)")
			}
		})
	}
}

func TestRecordCloudJobCompletion_ZeroEndTimeUsesMarkerLastModified(t *testing.T) {
	database := SetupTestDB(t)

	jobID, err := RecordQueuedWithGPU(database, "", "/tmp", "echo hi", "test", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	launchID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := SetJobLaunchID(database, jobID, launchID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}

	markerTime := time.Unix(1700000000, 0)
	if _, err := RecordCloudJobCompletion(database, jobID, 0, 0, 0, "", "", markerTime, 0); err != nil {
		t.Fatalf("RecordCloudJobCompletion: %v", err)
	}

	var endTime, startTime sql.NullInt64
	var lastSynced sql.NullString
	if err := database.QueryRow(
		`SELECT start_time, end_time, last_synced_status FROM job_attempts WHERE job_id = ? ORDER BY attempt_number DESC LIMIT 1`,
		jobID,
	).Scan(&startTime, &endTime, &lastSynced); err != nil {
		t.Fatalf("query attempt: %v", err)
	}
	if !endTime.Valid || endTime.Int64 != markerTime.Unix() {
		t.Fatalf("end_time = %v, want %d (marker LastModified)", endTime, markerTime.Unix())
	}
	if startTime.Valid && startTime.Int64 != 0 {
		t.Fatalf("start_time = %v, want NULL", startTime)
	}
	if lastSynced.Valid {
		t.Fatalf("last_synced_status = %q, want NULL (so backfill stays armed)", lastSynced.String)
	}

	needs, err := NeedsCloudCompletionBackfill(database, jobID)
	if err != nil {
		t.Fatalf("NeedsCloudCompletionBackfill: %v", err)
	}
	if !needs {
		t.Fatal("needs backfill = false, want true (marker-only path)")
	}
}

// TestRecordCloudJobCompletion_ZeroEndTimeNoMarker verifies that when no
// authoritative time source is available, end_time stays NULL rather than
// being silently substituted with wall-clock time.Now().
func TestRecordCloudJobCompletion_ZeroEndTimeNoMarker(t *testing.T) {
	database := SetupTestDB(t)

	jobID, err := RecordQueuedWithGPU(database, "", "/tmp", "echo hi", "test", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	launchID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := SetJobLaunchID(database, jobID, launchID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}

	if _, err := RecordCloudJobCompletion(database, jobID, 0, 0, 0, "", "", time.Time{}, 0); err != nil {
		t.Fatalf("RecordCloudJobCompletion: %v", err)
	}

	var endTime sql.NullInt64
	if err := database.QueryRow(
		`SELECT end_time FROM job_attempts WHERE job_id = ? ORDER BY attempt_number DESC LIMIT 1`,
		jobID,
	).Scan(&endTime); err != nil {
		t.Fatalf("query end_time: %v", err)
	}
	if endTime.Valid {
		t.Fatalf("end_time = %d, want NULL", endTime.Int64)
	}

	needs, err := NeedsCloudCompletionBackfill(database, jobID)
	if err != nil {
		t.Fatalf("NeedsCloudCompletionBackfill: %v", err)
	}
	if !needs {
		t.Fatal("needs backfill = false, want true")
	}
}

func TestRecordCloudJobCompletion_UsesRunIDInsteadOfLatestAttempt(t *testing.T) {
	database := SetupTestDB(t)

	jobID, err := RecordQueuedWithGPU(database, "", "/tmp", "echo hi", "test", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	firstLaunchID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch first: %v", err)
	}
	if err := SetJobLaunchID(database, jobID, firstLaunchID); err != nil {
		t.Fatalf("SetJobLaunchID first: %v", err)
	}
	firstRunID, err := GetLatestAttemptID(database, jobID)
	if err != nil {
		t.Fatalf("GetLatestAttemptID first: %v", err)
	}
	if _, err := database.Exec(
		`UPDATE job_attempts SET status = ?, start_time = ? WHERE id = ?`,
		StatusRunning, int64(100), firstRunID,
	); err != nil {
		t.Fatalf("seed first running attempt: %v", err)
	}

	now := time.Now().Unix()
	if _, err := database.Exec(
		`UPDATE job_attempts SET status = ?, cloud_outcome = ?, end_time = ? WHERE id = ?`,
		StatusCanceled, AttemptOutcomeSuperseded, now, firstRunID,
	); err != nil {
		t.Fatalf("supersede first attempt: %v", err)
	}
	secondLaunchID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusFailed,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch second: %v", err)
	}
	if _, err := CreateAttempt(database, jobID, "", &secondLaunchID, StatusQueued); err != nil {
		t.Fatalf("CreateAttempt second: %v", err)
	}
	secondRunID, err := GetLatestAttemptID(database, jobID)
	if err != nil {
		t.Fatalf("GetLatestAttemptID second: %v", err)
	}

	if _, err := RecordCloudJobCompletion(database, jobID, 1, 100, 200, "exit_1", "", time.Time{}, firstRunID); err != nil {
		t.Fatalf("RecordCloudJobCompletion: %v", err)
	}

	var firstStatus, firstOutcome string
	var firstExit sql.NullInt64
	if err := database.QueryRow(
		`SELECT status, cloud_outcome, exit_code FROM job_attempts WHERE id = ?`,
		firstRunID,
	).Scan(&firstStatus, &firstOutcome, &firstExit); err != nil {
		t.Fatalf("query first attempt: %v", err)
	}
	if firstStatus != StatusFailed || firstOutcome != AttemptOutcomeFailed || !firstExit.Valid || firstExit.Int64 != 1 {
		t.Fatalf("first attempt = status %q outcome %q exit %v, want failed/failed/1", firstStatus, firstOutcome, firstExit)
	}

	var secondStatus string
	var secondOutcome sql.NullString
	var secondExit sql.NullInt64
	if err := database.QueryRow(
		`SELECT status, cloud_outcome, exit_code FROM job_attempts WHERE id = ?`,
		secondRunID,
	).Scan(&secondStatus, &secondOutcome, &secondExit); err != nil {
		t.Fatalf("query second attempt: %v", err)
	}
	if secondStatus != StatusQueued {
		t.Fatalf("second status = %q, want %q", secondStatus, StatusQueued)
	}
	if secondOutcome.Valid {
		t.Fatalf("second cloud_outcome = %q, want NULL", secondOutcome.String)
	}
	if secondExit.Valid {
		t.Fatalf("second exit_code = %d, want NULL", secondExit.Int64)
	}
}

func TestRecordCloudJobCompletion_IgnoresAbandonedMoveTargetAttempt(t *testing.T) {
	database := SetupTestDB(t)

	jobID, err := RecordQueuedWithGPU(database, "", "/tmp", "echo hi", "test", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	sourceLaunchID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch source: %v", err)
	}
	if err := SetJobLaunchID(database, jobID, sourceLaunchID); err != nil {
		t.Fatalf("SetJobLaunchID source: %v", err)
	}
	sourceRunID, err := GetLatestAttemptID(database, jobID)
	if err != nil {
		t.Fatalf("GetLatestAttemptID source: %v", err)
	}
	targetLaunchID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch target: %v", err)
	}
	dst := targetLaunchID
	intent, err := CreateMoveIntent(database, CreateMoveIntentParams{
		JobID:          jobID,
		TargetKind:     MoveTargetExisting,
		TargetLaunchID: &dst,
	})
	if err != nil {
		t.Fatalf("CreateMoveIntent: %v", err)
	}
	targetRunID, err := CreateMoveTargetAttempt(database, intent.ID, jobID, "", &targetLaunchID, StatusQueued)
	if err != nil {
		t.Fatalf("CreateMoveTargetAttempt: %v", err)
	}
	if err := AbandonMoveLoser(database, intent.ID, targetRunID, AttemptAbandonedMoveSourceWon); err != nil {
		t.Fatalf("AbandonMoveLoser: %v", err)
	}

	gotLaunch, err := RecordCloudJobCompletion(database, jobID, 0, 100, 200, "", "", time.Time{}, targetRunID)
	if !errors.Is(err, ErrCloudCompletionAttemptAbandoned) {
		t.Fatalf("RecordCloudJobCompletion abandoned target error = %v, want ErrCloudCompletionAttemptAbandoned", err)
	}
	if gotLaunch != 0 {
		t.Fatalf("abandoned completion launch id = %d, want 0", gotLaunch)
	}

	var targetStatus string
	var targetExit sql.NullInt64
	if err := database.QueryRow(
		`SELECT status, exit_code FROM job_attempts WHERE id = ?`,
		targetRunID,
	).Scan(&targetStatus, &targetExit); err != nil {
		t.Fatalf("query target attempt: %v", err)
	}
	if targetStatus != StatusQueued || targetExit.Valid {
		t.Fatalf("target attempt = status %q exit %v, want queued/NULL after ignored completion", targetStatus, targetExit)
	}

	gotLaunch, err = RecordCloudJobCompletion(database, jobID, 0, 100, 200, "", "", time.Time{}, 0)
	if err != nil {
		t.Fatalf("RecordCloudJobCompletion authoritative: %v", err)
	}
	if gotLaunch != sourceLaunchID {
		t.Fatalf("authoritative completion launch id = %d, want source launch %d", gotLaunch, sourceLaunchID)
	}

	var sourceStatus string
	var sourceExit sql.NullInt64
	if err := database.QueryRow(
		`SELECT status, exit_code FROM job_attempts WHERE id = ?`,
		sourceRunID,
	).Scan(&sourceStatus, &sourceExit); err != nil {
		t.Fatalf("query source attempt: %v", err)
	}
	if sourceStatus != StatusCompleted || !sourceExit.Valid || sourceExit.Int64 != 0 {
		t.Fatalf("source attempt = status %q exit %v, want completed/0", sourceStatus, sourceExit)
	}
	if err := database.QueryRow(
		`SELECT status, exit_code FROM job_attempts WHERE id = ?`,
		targetRunID,
	).Scan(&targetStatus, &targetExit); err != nil {
		t.Fatalf("query target attempt after authoritative completion: %v", err)
	}
	if targetStatus != StatusQueued || targetExit.Valid {
		t.Fatalf("target attempt after authoritative completion = status %q exit %v, want queued/NULL", targetStatus, targetExit)
	}
}

func TestRepairOrphanedCompletedAttemptsSkipsAbandonedAttempts(t *testing.T) {
	database := SetupTestDB(t)

	sourceLaunchID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusCompleted,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch source: %v", err)
	}
	inferredLaunchID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusCompleted,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch inferred: %v", err)
	}

	jobID, err := RecordQueuedWithGPU(database, "", "/tmp", "echo hi", "test", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU job: %v", err)
	}
	if err := SetJobLaunchID(database, jobID, sourceLaunchID); err != nil {
		t.Fatalf("SetJobLaunchID job: %v", err)
	}
	peerJobID, err := RecordQueuedWithGPU(database, "", "/tmp", "echo peer", "peer", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU peer: %v", err)
	}
	if err := SetJobLaunchID(database, peerJobID, sourceLaunchID); err != nil {
		t.Fatalf("SetJobLaunchID peer: %v", err)
	}
	if _, err := CreateAttempt(database, peerJobID, "", &inferredLaunchID, StatusCompleted); err != nil {
		t.Fatalf("CreateAttempt peer inferred: %v", err)
	}

	orphanAttemptID, err := CreateAttempt(database, jobID, "", nil, StatusCompleted)
	if err != nil {
		t.Fatalf("CreateAttempt abandoned orphan: %v", err)
	}
	if _, err := database.Exec(
		`UPDATE job_attempts
		 SET host = '', launch_id = NULL, abandoned_at = ?, abandoned_reason = ?
		 WHERE id = ?`,
		time.Now().Unix(), AttemptAbandonedMoveSourceWon, orphanAttemptID,
	); err != nil {
		t.Fatalf("seed abandoned orphan: %v", err)
	}

	if err := repairOrphanedCompletedAttempts(database); err != nil {
		t.Fatalf("repairOrphanedCompletedAttempts: %v", err)
	}

	var launchID sql.NullInt64
	if err := database.QueryRow(
		`SELECT launch_id FROM job_attempts WHERE id = ?`,
		orphanAttemptID,
	).Scan(&launchID); err != nil {
		t.Fatalf("query orphan attempt: %v", err)
	}
	if launchID.Valid {
		t.Fatalf("abandoned orphan launch_id = %d, want NULL", launchID.Int64)
	}
}

// TestNeedsCloudCompletionBackfill_StartTimeZero is a regression guard for the
// case where an earlier marker-only sync wrote start_time=0 alongside a
// fabricated end_time. NeedsCloudCompletionBackfill must still return true so
// a later sync that finds the JSON can rewrite the row.
func TestNeedsCloudCompletionBackfill_StartTimeZero(t *testing.T) {
	database := SetupTestDB(t)

	jobID, err := RecordQueuedWithGPU(database, "", "/tmp", "echo hi", "test", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	launchID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := SetJobLaunchID(database, jobID, launchID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	if _, err := database.Exec(
		`UPDATE job_attempts
		 SET status = ?, start_time = 0, end_time = ?, exit_code = 0, last_synced_status = ?
		 WHERE id = (SELECT id FROM job_attempts WHERE job_id = ? ORDER BY attempt_number DESC LIMIT 1)`,
		StatusCompleted, int64(1700000000), StatusCompleted, jobID,
	); err != nil {
		t.Fatalf("seed start_time=0 row: %v", err)
	}

	needs, err := NeedsCloudCompletionBackfill(database, jobID)
	if err != nil {
		t.Fatalf("NeedsCloudCompletionBackfill: %v", err)
	}
	if !needs {
		t.Fatal("needs backfill = false, want true (start_time=0 is unknown)")
	}
}

// TestRecordCloudJobCompletion_FailedOverridesOrphanRecoveryGuess is a
// regression test for failed R2 completions being dropped: the agent's
// .complete marker is ground truth about the job's outcome, while orphan
// recovery's dead/killed is a guess. A non-zero-exit completion arriving after
// the attempt was already closed as dead or killed must override that guess.
func TestRecordCloudJobCompletion_FailedOverridesOrphanRecoveryGuess(t *testing.T) {
	for _, priorStatus := range []string{StatusDead, StatusKilled} {
		t.Run(priorStatus, func(t *testing.T) {
			database := SetupTestDB(t)

			jobID, err := RecordQueuedWithGPU(database, "", "/tmp", "echo hi", "test", "")
			if err != nil {
				t.Fatalf("RecordQueuedWithGPU: %v", err)
			}
			launchID, err := CreateLaunch(database, &Launch{
				Status:   LaunchStatusCompleted,
				Provider: "vastai",
				GPUSpec:  "RTX_4090",
			})
			if err != nil {
				t.Fatalf("CreateLaunch: %v", err)
			}
			if err := SetJobLaunchID(database, jobID, launchID); err != nil {
				t.Fatalf("SetJobLaunchID: %v", err)
			}
			// Orphan recovery won the race and closed the attempt.
			if _, err := database.Exec(
				`UPDATE job_attempts
				 SET status = ?, start_time = ?, end_time = ?, cloud_outcome = ?
				 WHERE job_id = ? AND end_time IS NULL`,
				priorStatus, int64(100), int64(150), AttemptOutcomeOrphaned, jobID,
			); err != nil {
				t.Fatalf("seed orphan-recovered attempt: %v", err)
			}

			if _, err := RecordCloudJobCompletion(database, jobID, 3, 100, 200, "exit_3", "", time.Time{}, 0); err != nil {
				t.Fatalf("RecordCloudJobCompletion: %v", err)
			}

			var gotStatus, gotOutcome string
			var gotExit, gotEnd sql.NullInt64
			if err := database.QueryRow(
				`SELECT status, cloud_outcome, exit_code, end_time
				 FROM job_attempts WHERE job_id = ? ORDER BY attempt_number DESC LIMIT 1`,
				jobID,
			).Scan(&gotStatus, &gotOutcome, &gotExit, &gotEnd); err != nil {
				t.Fatalf("query attempt: %v", err)
			}
			if gotStatus != StatusFailed {
				t.Fatalf("status = %q, want %q", gotStatus, StatusFailed)
			}
			if gotOutcome != AttemptOutcomeFailed {
				t.Fatalf("cloud_outcome = %q, want %q", gotOutcome, AttemptOutcomeFailed)
			}
			if !gotExit.Valid || gotExit.Int64 != 3 {
				t.Fatalf("exit_code = %v, want 3 (marker's exit code)", gotExit)
			}
			if !gotEnd.Valid || gotEnd.Int64 != 200 {
				t.Fatalf("end_time = %v, want 200", gotEnd)
			}
		})
	}
}

// TestRecordCloudJobCompletion_StaleFailedDoesNotOverrideCompleted verifies
// the deliberate asymmetry in the authority rule: a stale failed .complete
// marker must never overwrite an attempt that already reached authoritative
// completed. The rejection error is a transition-validation error, which the
// sync layer treats as permanent (writes the .processed marker).
func TestRecordCloudJobCompletion_StaleFailedDoesNotOverrideCompleted(t *testing.T) {
	database := SetupTestDB(t)

	jobID, err := RecordQueuedWithGPU(database, "", "/tmp", "echo hi", "test", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	launchID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusCompleted,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := SetJobLaunchID(database, jobID, launchID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	if _, err := RecordCloudJobCompletion(database, jobID, 0, 100, 200, "", "", time.Time{}, 0); err != nil {
		t.Fatalf("RecordCloudJobCompletion (completed): %v", err)
	}

	_, err = RecordCloudJobCompletion(database, jobID, 1, 100, 200, "exit_1", "", time.Time{}, 0)
	if err == nil {
		t.Fatal("stale failed completion accepted over authoritative completed, want rejection")
	}
	var ite *status.InvalidTransitionError
	if !errors.As(err, &ite) {
		t.Fatalf("error = %v (%T), want *status.InvalidTransitionError", err, err)
	}

	var gotStatus string
	var gotExit sql.NullInt64
	if err := database.QueryRow(
		`SELECT status, exit_code FROM job_attempts WHERE job_id = ? ORDER BY attempt_number DESC LIMIT 1`,
		jobID,
	).Scan(&gotStatus, &gotExit); err != nil {
		t.Fatalf("query attempt: %v", err)
	}
	if gotStatus != StatusCompleted || !gotExit.Valid || gotExit.Int64 != 0 {
		t.Fatalf("attempt = status %q exit %v, want completed/0 (unchanged)", gotStatus, gotExit)
	}
}

// TestRecordCloudJobCompletion_UserKillPreservesStopIntent verifies that a
// completion whose kill_reason is user_kill — i.e. the non-zero exit was
// produced by weft's own kill signal — backfills metadata without rewriting
// the user's killed/canceled status as failed. (The CLI stamps killed or
// canceled immediately when the user stops a cloud job; the agent's marker
// arrives later with the kill's exit code.)
func TestRecordCloudJobCompletion_UserKillPreservesStopIntent(t *testing.T) {
	for _, priorStatus := range []string{StatusKilled, StatusCanceled} {
		t.Run(priorStatus, func(t *testing.T) {
			database := SetupTestDB(t)

			jobID, err := RecordQueuedWithGPU(database, "", "/tmp", "echo hi", "test", "")
			if err != nil {
				t.Fatalf("RecordQueuedWithGPU: %v", err)
			}
			launchID, err := CreateLaunch(database, &Launch{
				Status:   LaunchStatusRunning,
				Provider: "vastai",
				GPUSpec:  "RTX_4090",
			})
			if err != nil {
				t.Fatalf("CreateLaunch: %v", err)
			}
			if err := SetJobLaunchID(database, jobID, launchID); err != nil {
				t.Fatalf("SetJobLaunchID: %v", err)
			}
			// The CLI stamped the user's stop; exit metadata is not yet known.
			if _, err := database.Exec(
				`UPDATE job_attempts
				 SET status = ?, start_time = ?, end_time = ?, exit_code = NULL
				 WHERE job_id = ? AND end_time IS NULL`,
				priorStatus, int64(100), int64(150), jobID,
			); err != nil {
				t.Fatalf("seed user-stopped attempt: %v", err)
			}

			if _, err := RecordCloudJobCompletion(database, jobID, 143, 100, 200, "", KillReasonUserKill, time.Time{}, 0); err != nil {
				t.Fatalf("RecordCloudJobCompletion: %v", err)
			}

			var gotStatus, gotOutcome string
			var gotExit sql.NullInt64
			if err := database.QueryRow(
				`SELECT status, cloud_outcome, exit_code
				 FROM job_attempts WHERE job_id = ? ORDER BY attempt_number DESC LIMIT 1`,
				jobID,
			).Scan(&gotStatus, &gotOutcome, &gotExit); err != nil {
				t.Fatalf("query attempt: %v", err)
			}
			if gotStatus != priorStatus {
				t.Fatalf("status = %q, want %q (user stop intent preserved)", gotStatus, priorStatus)
			}
			if gotOutcome != AttemptOutcomeCancelled {
				t.Fatalf("cloud_outcome = %q, want %q", gotOutcome, AttemptOutcomeCancelled)
			}
			if !gotExit.Valid || gotExit.Int64 != 143 {
				t.Fatalf("exit_code = %v, want 143 (backfilled from marker)", gotExit)
			}
		})
	}
}

// TestRecordCloudJobCompletion_UserKillOnOpenAttemptRecordsKilled verifies
// that a user_kill completion arriving while the attempt is still open
// (the CLI's status write was lost or raced) closes it as killed, not failed.
func TestRecordCloudJobCompletion_UserKillOnOpenAttemptRecordsKilled(t *testing.T) {
	database := SetupTestDB(t)

	jobID, err := RecordQueuedWithGPU(database, "", "/tmp", "echo hi", "test", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	launchID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := SetJobLaunchID(database, jobID, launchID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	if _, err := database.Exec(
		`UPDATE job_attempts SET status = ?, start_time = ? WHERE job_id = ? AND end_time IS NULL`,
		StatusRunning, int64(100), jobID,
	); err != nil {
		t.Fatalf("seed running attempt: %v", err)
	}

	if _, err := RecordCloudJobCompletion(database, jobID, 137, 100, 200, "", KillReasonUserKill, time.Time{}, 0); err != nil {
		t.Fatalf("RecordCloudJobCompletion: %v", err)
	}

	var gotStatus string
	if err := database.QueryRow(
		`SELECT status FROM job_attempts WHERE job_id = ? ORDER BY attempt_number DESC LIMIT 1`,
		jobID,
	).Scan(&gotStatus); err != nil {
		t.Fatalf("query attempt: %v", err)
	}
	if gotStatus != StatusKilled {
		t.Fatalf("status = %q, want %q", gotStatus, StatusKilled)
	}
}

// TestMarkStuckJobDead_DoesNotOverwriteTerminalStatus pins the from-status
// guard on the stuck-job fallback. FindStuckJobsOnCompletedLaunches selects
// attempts in an execution status, but a completion can land between that
// find and MarkStuckJobDead's write; the dead write must not stomp it
// (completed -> dead has no transition edge).
func TestMarkStuckJobDead_DoesNotOverwriteTerminalStatus(t *testing.T) {
	database := SetupTestDB(t)

	jobID, err := RecordQueuedWithGPU(database, "", "/tmp", "echo hi", "test", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	launchID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusCompleted,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := SetJobLaunchID(database, jobID, launchID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	if _, err := database.Exec(
		`UPDATE job_attempts SET status = ? WHERE job_id = ? AND end_time IS NULL`,
		StatusRunning, jobID,
	); err != nil {
		t.Fatalf("seed running attempt: %v", err)
	}
	attemptID, err := GetLatestAttemptID(database, jobID)
	if err != nil || attemptID == 0 {
		t.Fatalf("GetLatestAttemptID = %d, %v", attemptID, err)
	}

	if changed, err := MarkStuckJobDead(t.Context(), database, attemptID); err != nil || !changed {
		t.Fatalf("MarkStuckJobDead on running attempt: changed=%v err=%v", changed, err)
	}
	var got, failureReason string
	if err := database.QueryRow(`SELECT status, COALESCE(failure_reason, '') FROM job_attempts WHERE id = ?`, attemptID).Scan(&got, &failureReason); err != nil {
		t.Fatalf("query attempt: %v", err)
	}
	if got != StatusDead {
		t.Fatalf("status after stuck-job dead = %q, want %q", got, StatusDead)
	}
	if failureReason != FailureReasonR2ResultsNotSynced {
		t.Fatalf("failure reason = %q, want %q", failureReason, FailureReasonR2ResultsNotSynced)
	}

	// A late completion lands on the same attempt; the fallback must not
	// overwrite it.
	if _, err := database.Exec(
		`UPDATE job_attempts
		 SET status = ?, exit_code = 0, end_time = 500, last_synced_status = ?
		 WHERE id = ?`,
		StatusCompleted, StatusCompleted, attemptID,
	); err != nil {
		t.Fatalf("seed completed attempt: %v", err)
	}
	if changed, err := MarkStuckJobDead(t.Context(), database, attemptID); err != nil || changed {
		t.Fatalf("MarkStuckJobDead on completed attempt: changed=%v err=%v", changed, err)
	}
	if err := database.QueryRow(`SELECT status FROM job_attempts WHERE id = ?`, attemptID).Scan(&got); err != nil {
		t.Fatalf("query attempt: %v", err)
	}
	if got != StatusCompleted {
		t.Fatalf("status after second stuck-job dead = %q, want %q (completed must survive)", got, StatusCompleted)
	}
}

func TestCloudCompletionPersistsSemanticFailureAndLegacyCannotEraseIt(t *testing.T) {
	database := SetupTestDB(t)
	jobID, err := RecordQueuedWithGPU(database, "", t.TempDir(), "echo done", "semantic failure", "")
	if err != nil {
		t.Fatal(err)
	}
	launchID, err := CreateLaunch(database, &Launch{Status: LaunchStatusRunning, Provider: "vastai"})
	if err != nil {
		t.Fatal(err)
	}
	if err := SetJobLaunchID(database, jobID, launchID); err != nil {
		t.Fatal(err)
	}
	runID, err := GetLatestAttemptID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	semantic := &CompletionSemanticOutcome{
		SchemaVersion: AgentExecutionWorkerResultSchema,
		Status:        WorkerResultStatusHarnessFailed,
		Failure:       "worker harness failed",
	}
	if _, err := RecordCloudJobCompletion(database, jobID, 0, 10, 20, "", "", time.Now(), runID); err != nil {
		t.Fatal(err)
	}
	refined, err := RecordCloudJobCompletionWithTransition(database, jobID, 0, 10, 20, "", "", time.Now(), runID, semantic)
	if err != nil {
		t.Fatal(err)
	}
	if !refined.Transitioned {
		t.Fatal("semantic worker failure did not report completed-to-failed refinement")
	}
	if _, err := RecordCloudJobCompletion(database, jobID, 0, 10, 20, "", "", time.Now(), runID); err != nil {
		t.Fatal(err)
	}
	var status, reason string
	var exitCode int
	if err := database.QueryRow(`SELECT status, failure_reason, exit_code FROM job_attempts WHERE id = ?`, runID).Scan(&status, &reason, &exitCode); err != nil {
		t.Fatal(err)
	}
	if status != StatusFailed || reason != FailureReasonWorkerHarnessFailed || exitCode != 0 {
		t.Fatalf("attempt = status %q, reason %q, exit %d; want failed, worker_harness_failed, 0", status, reason, exitCode)
	}
}

func TestCloudCompletionWithUnknownTimesPreservesKnownAttemptTimes(t *testing.T) {
	database := SetupTestDB(t)
	jobID, err := RecordQueuedWithGPU(database, "", t.TempDir(), "echo done", "completion timing", "")
	if err != nil {
		t.Fatal(err)
	}
	launchID, err := CreateLaunch(database, &Launch{Status: LaunchStatusCompleted, Provider: "vastai"})
	if err != nil {
		t.Fatal(err)
	}
	if err := SetJobLaunchID(database, jobID, launchID); err != nil {
		t.Fatal(err)
	}
	runID, err := GetLatestAttemptID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`UPDATE job_attempts SET status=?, exit_code=0, start_time=100, end_time=200, last_synced_status=? WHERE id=?`, StatusCompleted, StatusCompleted, runID); err != nil {
		t.Fatal(err)
	}
	if _, err := RecordCloudJobCompletion(database, jobID, 0, 0, 0, "", "", time.Time{}, runID); err != nil {
		t.Fatal(err)
	}
	var startTime, endTime sql.NullInt64
	var lastSynced sql.NullString
	if err := database.QueryRow(`SELECT start_time, end_time, last_synced_status FROM job_attempts WHERE id=?`, runID).Scan(&startTime, &endTime, &lastSynced); err != nil {
		t.Fatal(err)
	}
	if !startTime.Valid || startTime.Int64 != 100 || !endTime.Valid || endTime.Int64 != 200 {
		t.Fatalf("attempt times = start %v end %v; want known values preserved", startTime, endTime)
	}
	if lastSynced.Valid {
		t.Fatalf("last_synced_status = %q; want NULL while exact timing backfill remains armed", lastSynced.String)
	}
}

// seedSupersededRetryJob builds the incident shape: attempt firstRun holds the
// prior successful attempt's valid completed publication; a later attempt
// firstRetry was launched afterwards, carries its own positive start time, and
// was marked superseded by an internal sweep while still running.
func seedSupersededRetryJob(t *testing.T, database *sql.DB) (jobID, firstRun, firstRetry int64) {
	t.Helper()
	var err error
	jobID, err = RecordQueuedWithGPU(database, "", "/tmp", "echo hi", "predecessor attribution", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	priorLaunch, err := CreateLaunch(database, &Launch{Status: LaunchStatusRunning, Provider: "vastai"})
	if err != nil {
		t.Fatalf("CreateLaunch prior: %v", err)
	}
	if err := SetJobLaunchID(database, jobID, priorLaunch); err != nil {
		t.Fatalf("SetJobLaunchID prior: %v", err)
	}
	firstRun, err = GetLatestAttemptID(database, jobID)
	if err != nil {
		t.Fatalf("GetLatestAttemptID prior: %v", err)
	}
	// The prior attempt completed validly and its publication is settled.
	if _, err := database.Exec(
		`UPDATE job_attempts
		 SET status = ?, exit_code = 0, start_time = 100, end_time = 200,
		     last_synced_status = ?, cloud_outcome = ?
		 WHERE id = ?`,
		StatusCompleted, StatusCompleted, AttemptOutcomeCompleted, firstRun,
	); err != nil {
		t.Fatalf("seed prior completed attempt: %v", err)
	}
	retryLaunch, err := CreateLaunch(database, &Launch{Status: LaunchStatusRunning, Provider: "vastai"})
	if err != nil {
		t.Fatalf("CreateLaunch retry: %v", err)
	}
	firstRetry, err = CreateAttempt(database, jobID, "", &retryLaunch, StatusRunning)
	if err != nil {
		t.Fatalf("CreateAttempt retry: %v", err)
	}
	// The later attempt has its own positive start and a superseded outcome,
	// the shape the instance sweep leaves behind (status untouched).
	if _, err := database.Exec(
		`UPDATE job_attempts SET start_time = 300, cloud_outcome = ? WHERE id = ?`,
		AttemptOutcomeSuperseded, firstRetry,
	); err != nil {
		t.Fatalf("seed superseded retry attempt: %v", err)
	}
	return jobID, firstRun, firstRetry
}

// assertAttemptFacts reads one attempt row and compares the consumer-visible
// completion fields against want (zero value = must stay unset/NULL).
type attemptFactExpectations struct {
	status     string
	startTime  sql.NullInt64
	endTime    sql.NullInt64
	exitCode   sql.NullInt64
	outcome    sql.NullString
	lastSynced sql.NullString
}

func assertAttemptFacts(t *testing.T, database *sql.DB, runID int64, want attemptFactExpectations) {
	t.Helper()
	var got attemptFactExpectations
	if err := database.QueryRow(
		`SELECT status, start_time, end_time, exit_code, cloud_outcome, last_synced_status
		 FROM job_attempts WHERE id = ?`, runID,
	).Scan(&got.status, &got.startTime, &got.endTime, &got.exitCode, &got.outcome, &got.lastSynced); err != nil {
		t.Fatalf("query attempt %d: %v", runID, err)
	}
	if got != want {
		t.Fatalf("attempt %d = %+v, want %+v", runID, got, want)
	}
}

// TestRecordCloudJobCompletion_RejectsPredecessorEndOnLaterSupersededAttempt is
// the regression test for the recorded incident: a later attempt marked
// superseded (start 02:11 in production) was stamped with the prior successful
// attempt's earlier completion end (00:30:30), leaving a row that ended before
// it began. A completion whose end precedes the selected attempt's positive
// start must be refused on both the run-scoped and the legacy unscoped path,
// and the prior attempt's valid completed publication must stay untouched.
func TestRecordCloudJobCompletion_RejectsPredecessorEndOnLaterSupersededAttempt(t *testing.T) {
	for _, tc := range []struct {
		name  string
		runID func(firstRun, firstRetry int64) int64
	}{
		{"run-scoped", func(_, firstRetry int64) int64 { return firstRetry }},
		{"unscoped-legacy", func(_, _ int64) int64 { return 0 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := SetupTestDB(t)
			jobID, firstRun, firstRetry := seedSupersededRetryJob(t, database)

			res, err := RecordCloudJobCompletionWithTransition(database, jobID, 0, 0, 200, "", "", time.Time{}, tc.runID(firstRun, firstRetry))
			if !errors.Is(err, ErrCloudCompletionChronologyConflict) {
				t.Fatalf("error = %v, want ErrCloudCompletionChronologyConflict (report end 200 precedes retry start 300)", err)
			}
			if res.Transitioned {
				t.Fatal("conflicting completion reported a transition")
			}

			// The superseded retry keeps its own positive facts; nothing about
			// its status, exit, end, outcome, or sync state was stamped.
			assertAttemptFacts(t, database, firstRetry, attemptFactExpectations{
				status:    StatusRunning,
				startTime: sql.NullInt64{Int64: 300, Valid: true},
				outcome:   sql.NullString{String: AttemptOutcomeSuperseded, Valid: true},
			})
			// The prior attempt's valid completed publication is untouched:
			// historical authority stays exactly as it was.
			assertAttemptFacts(t, database, firstRun, attemptFactExpectations{
				status:     StatusCompleted,
				startTime:  sql.NullInt64{Int64: 100, Valid: true},
				endTime:    sql.NullInt64{Int64: 200, Valid: true},
				exitCode:   sql.NullInt64{Int64: 0, Valid: true},
				outcome:    sql.NullString{String: AttemptOutcomeCompleted, Valid: true},
				lastSynced: sql.NullString{String: StatusCompleted, Valid: true},
			})
		})
	}
}

// TestRecordCloudJobCompletion_RejectsStartAfterSelectedAttemptEnd pins the
// mirror bound: a report that begins after the selected attempt's recorded end
// describes a different generation of the job and must not stamp it, even
// though the status transition itself (failed -> completed) would be allowed.
func TestRecordCloudJobCompletion_RejectsStartAfterSelectedAttemptEnd(t *testing.T) {
	database := SetupTestDB(t)
	jobID, firstRun, firstRetry := seedSupersededRetryJob(t, database)

	// Reconcile-style force-close gives the selected retry a positive end.
	if _, err := database.Exec(
		`UPDATE job_attempts SET status = ?, start_time = 250, end_time = 260 WHERE id = ?`,
		StatusFailed, firstRetry,
	); err != nil {
		t.Fatalf("force-close selected attempt: %v", err)
	}

	if _, err := RecordCloudJobCompletion(database, jobID, 0, 400, 500, "", "", time.Time{}, 0); !errors.Is(err, ErrCloudCompletionChronologyConflict) {
		t.Fatalf("error = %v, want ErrCloudCompletionChronologyConflict (report start 400 follows selected end 260)", err)
	}

	assertAttemptFacts(t, database, firstRetry, attemptFactExpectations{
		status:    StatusFailed,
		startTime: sql.NullInt64{Int64: 250, Valid: true},
		endTime:   sql.NullInt64{Int64: 260, Valid: true},
		outcome:   sql.NullString{String: AttemptOutcomeSuperseded, Valid: true},
	})
	assertAttemptFacts(t, database, firstRun, attemptFactExpectations{
		status:     StatusCompleted,
		startTime:  sql.NullInt64{Int64: 100, Valid: true},
		endTime:    sql.NullInt64{Int64: 200, Valid: true},
		exitCode:   sql.NullInt64{Int64: 0, Valid: true},
		outcome:    sql.NullString{String: AttemptOutcomeCompleted, Valid: true},
		lastSynced: sql.NullString{String: StatusCompleted, Valid: true},
	})
}

// TestRecordCloudJobCompletion_UnscopedAttributionBoundaries pins the legacy
// unscoped boundary: an identity-less report is attributed to the current
// authoritative attempt only when its chronology is consistent with that
// attempt's own positive facts. Contradicting predecessor data is refused;
// consistent delayed data still backfills.
func TestRecordCloudJobCompletion_UnscopedAttributionBoundaries(t *testing.T) {
	t.Run("predecessor-end-conflicts", func(t *testing.T) {
		database := SetupTestDB(t)
		jobID, _, firstRetry := seedSupersededRetryJob(t, database)

		if _, err := RecordCloudJobCompletion(database, jobID, 0, 0, 200, "", "", time.Time{}, 0); !errors.Is(err, ErrCloudCompletionChronologyConflict) {
			t.Fatalf("error = %v, want ErrCloudCompletionChronologyConflict", err)
		}
		assertAttemptFacts(t, database, firstRetry, attemptFactExpectations{
			status:    StatusRunning,
			startTime: sql.NullInt64{Int64: 300, Valid: true},
			outcome:   sql.NullString{String: AttemptOutcomeSuperseded, Valid: true},
		})
	})
	t.Run("consistent-evidence-backfills", func(t *testing.T) {
		database := SetupTestDB(t)
		jobID, firstRun, firstRetry := seedSupersededRetryJob(t, database)

		if _, err := RecordCloudJobCompletion(database, jobID, 0, 0, 350, "", "", time.Time{}, 0); err != nil {
			t.Fatalf("consistent unscoped completion: %v", err)
		}
		assertAttemptFacts(t, database, firstRetry, attemptFactExpectations{
			status:     StatusCompleted,
			startTime:  sql.NullInt64{Int64: 300, Valid: true},
			endTime:    sql.NullInt64{Int64: 350, Valid: true},
			exitCode:   sql.NullInt64{Int64: 0, Valid: true},
			outcome:    sql.NullString{String: AttemptOutcomeCompleted, Valid: true},
			lastSynced: sql.NullString{String: StatusCompleted, Valid: true},
		})
		// The older attempt's settled publication is not disturbed.
		assertAttemptFacts(t, database, firstRun, attemptFactExpectations{
			status:     StatusCompleted,
			startTime:  sql.NullInt64{Int64: 100, Valid: true},
			endTime:    sql.NullInt64{Int64: 200, Valid: true},
			exitCode:   sql.NullInt64{Int64: 0, Valid: true},
			outcome:    sql.NullString{String: AttemptOutcomeCompleted, Valid: true},
			lastSynced: sql.NullString{String: StatusCompleted, Valid: true},
		})
	})
}

// TestRecordCloudJobCompletion_FactlessCompletionCannotReviveSupersededAttempt
// pins the revival fence: a report with no positive times of its own must not
// flip an attempt whose decisive outcome is already superseded, on either
// path. The same superseded row still accepts a completion that carries
// consistent observed times — the refusal is about missing facts, not about
// superseding per se.
func TestRecordCloudJobCompletion_FactlessCompletionCannotReviveSupersededAttempt(t *testing.T) {
	for _, tc := range []struct {
		name  string
		runID func(firstRetry int64) int64
	}{
		{"run-scoped", func(firstRetry int64) int64 { return firstRetry }},
		{"unscoped-legacy", func(_ int64) int64 { return 0 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := SetupTestDB(t)
			jobID, _, firstRetry := seedSupersededRetryJob(t, database)
			// Cleanup-style supersede: decisive outcome plus a closed row.
			if _, err := database.Exec(
				`UPDATE job_attempts SET status = ?, end_time = 400 WHERE id = ?`,
				StatusCanceled, firstRetry,
			); err != nil {
				t.Fatalf("close superseded attempt: %v", err)
			}

			if _, err := RecordCloudJobCompletion(database, jobID, 0, 0, 0, "", "", time.Time{}, tc.runID(firstRetry)); !errors.Is(err, ErrCloudCompletionChronologyConflict) {
				t.Fatalf("error = %v, want ErrCloudCompletionChronologyConflict (fact-less revival)", err)
			}
			assertAttemptFacts(t, database, firstRetry, attemptFactExpectations{
				status:    StatusCanceled,
				startTime: sql.NullInt64{Int64: 300, Valid: true},
				endTime:   sql.NullInt64{Int64: 400, Valid: true},
				outcome:   sql.NullString{String: AttemptOutcomeSuperseded, Valid: true},
			})

			// A report with its own observed end time still backfills the row.
			if _, err := RecordCloudJobCompletion(database, jobID, 0, 0, 450, "", "", time.Time{}, tc.runID(firstRetry)); err != nil {
				t.Fatalf("consistent timed completion onto superseded row: %v", err)
			}
			assertAttemptFacts(t, database, firstRetry, attemptFactExpectations{
				status:     StatusCompleted,
				startTime:  sql.NullInt64{Int64: 300, Valid: true},
				endTime:    sql.NullInt64{Int64: 450, Valid: true},
				exitCode:   sql.NullInt64{Int64: 0, Valid: true},
				outcome:    sql.NullString{String: AttemptOutcomeCompleted, Valid: true},
				lastSynced: sql.NullString{String: StatusCompleted, Valid: true},
			})
		})
	}
}

// TestRecordCloudJobCompletion_PreWriteSupersedeRaceDoesNotStampAttempt stages
// the read-to-write race: a move/supersede abandons the selected attempt
// between the writer's validation and its UPDATE. The fenced writes must
// match zero rows, the abandoned attempt must not be stamped or revived, and
// the authoritative sibling must not absorb the payload either.
func TestRecordCloudJobCompletion_PreWriteSupersedeRaceDoesNotStampAttempt(t *testing.T) {
	database := SetupTestDB(t)
	jobID, firstRun, firstRetry := seedSupersededRetryJob(t, database)

	previousHook := recordCloudCompletionPreWriteHook
	recordCloudCompletionPreWriteHook = func(hookDB *sql.DB, hookJobID, hookRunID int64) {
		if hookJobID != jobID || hookRunID != firstRetry {
			t.Errorf("pre-write hook target = job %d run %d, want job %d run %d", hookJobID, hookRunID, jobID, firstRetry)
		}
		if err := AbandonAttempt(hookDB, firstRetry, "move superseded by sibling", nil); err != nil {
			t.Errorf("abandon mid-flight: %v", err)
		}
	}
	t.Cleanup(func() { recordCloudCompletionPreWriteHook = previousHook })

	res, err := RecordCloudJobCompletionWithTransition(database, jobID, 0, 0, 400, "", "", time.Time{}, firstRetry)
	if !errors.Is(err, ErrCloudCompletionAttemptAbandoned) {
		t.Fatalf("fenced race completion error = %v, want ErrCloudCompletionAttemptAbandoned", err)
	}
	if res.Transitioned {
		t.Fatal("race-lost completion reported a transition")
	}
	var abandonedAt sql.NullInt64
	if err := database.QueryRow(`SELECT abandoned_at FROM job_attempts WHERE id = ?`, firstRetry).Scan(&abandonedAt); err != nil {
		t.Fatal(err)
	}
	if !abandonedAt.Valid {
		t.Fatal("pre-condition: mid-flight abandon did not land")
	}
	assertAttemptFacts(t, database, firstRetry, attemptFactExpectations{
		status:    StatusRunning,
		startTime: sql.NullInt64{Int64: 300, Valid: true},
		outcome:   sql.NullString{String: AttemptOutcomeSuperseded, Valid: true},
	})
	// The authoritative sibling must not absorb the racing payload.
	assertAttemptFacts(t, database, firstRun, attemptFactExpectations{
		status:     StatusCompleted,
		startTime:  sql.NullInt64{Int64: 100, Valid: true},
		endTime:    sql.NullInt64{Int64: 200, Valid: true},
		exitCode:   sql.NullInt64{Int64: 0, Valid: true},
		outcome:    sql.NullString{String: AttemptOutcomeCompleted, Valid: true},
		lastSynced: sql.NullString{String: StatusCompleted, Valid: true},
	})
}

// TestRecordCloudJobCompletion_PreWriteChronologyRaceIsFenced stages a
// concurrent authoritative time change: after the writer validated against
// start=300, the row's start moves to 500 (e.g. a started-marker stamp from a
// re-marked attempt). The UPDATE's own chronology bound must refuse to stamp
// end=400 into a row that now started at 500 — the exact incident row shape.
func TestRecordCloudJobCompletion_PreWriteChronologyRaceIsFenced(t *testing.T) {
	database := SetupTestDB(t)
	jobID, firstRun, firstRetry := seedSupersededRetryJob(t, database)

	// The fixture already gave the retry attempt its own launch attribution,
	// so the invariant under test is that a refused payload leaves the
	// existing attribution unchanged — not that the column is NULL.
	var launchBefore sql.NullInt64
	var hostBefore sql.NullString
	if err := database.QueryRow(`SELECT launch_id, host FROM job_attempts WHERE id = ?`, firstRetry).Scan(&launchBefore, &hostBefore); err != nil {
		t.Fatal(err)
	}
	if !launchBefore.Valid {
		t.Fatal("pre-condition: seeded retry attempt carries no launch attribution to preserve")
	}

	previousHook := recordCloudCompletionPreWriteHook
	recordCloudCompletionPreWriteHook = func(hookDB *sql.DB, hookJobID, hookRunID int64) {
		if hookRunID != firstRetry {
			t.Errorf("pre-write hook target run = %d, want %d", hookRunID, firstRetry)
		}
		if _, err := hookDB.Exec(`UPDATE job_attempts SET start_time = 500 WHERE id = ?`, firstRetry); err != nil {
			t.Errorf("concurrent start stamp: %v", err)
		}
	}
	t.Cleanup(func() { recordCloudCompletionPreWriteHook = previousHook })

	res, err := RecordCloudJobCompletionWithTransition(database, jobID, 0, 0, 400, "", "", time.Time{}, firstRetry)
	if !errors.Is(err, ErrCloudCompletionChronologyConflict) {
		t.Fatalf("fenced race completion error = %v, want ErrCloudCompletionChronologyConflict", err)
	}
	if res.Transitioned {
		t.Fatal("fenced completion reported a transition")
	}
	assertAttemptFacts(t, database, firstRetry, attemptFactExpectations{
		status:    StatusRunning,
		startTime: sql.NullInt64{Int64: 500, Valid: true},
		outcome:   sql.NullString{String: AttemptOutcomeSuperseded, Valid: true},
	})
	assertAttemptFacts(t, database, firstRun, attemptFactExpectations{
		status:     StatusCompleted,
		startTime:  sql.NullInt64{Int64: 100, Valid: true},
		endTime:    sql.NullInt64{Int64: 200, Valid: true},
		exitCode:   sql.NullInt64{Int64: 0, Valid: true},
		outcome:    sql.NullString{String: AttemptOutcomeCompleted, Valid: true},
		lastSynced: sql.NullString{String: StatusCompleted, Valid: true},
	})
	var launchAfter sql.NullInt64
	var hostAfter sql.NullString
	if err := database.QueryRow(`SELECT launch_id, host FROM job_attempts WHERE id = ?`, firstRetry).Scan(&launchAfter, &hostAfter); err != nil {
		t.Fatal(err)
	}
	if launchAfter != launchBefore || hostAfter != hostBefore {
		t.Fatalf("refused completion changed attribution: launch %v->%v host %v->%v", launchBefore, launchAfter, hostBefore, hostAfter)
	}
}

// seedLaunchlessAttemptWithInferableSibling creates a running replacement
// without launch attribution and a completed peer on the replacement launch.
func seedLaunchlessAttemptWithInferableSibling(t *testing.T, database *sql.DB, host string) (jobID, priorRun, launchlessRun, siblingLaunch int64) {
	t.Helper()
	priorLaunch, err := CreateLaunch(database, &Launch{Status: LaunchStatusCompleted, Provider: "vastai", GPUClass: "A100", GPUSpec: "A100"})
	if err != nil {
		t.Fatalf("CreateLaunch prior: %v", err)
	}
	jobID, err = RecordQueuedWithGPU(database, "", "/tmp", "echo hi", "launch inference", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	if err := SetJobLaunchID(database, jobID, priorLaunch); err != nil {
		t.Fatalf("SetJobLaunchID prior: %v", err)
	}
	priorRun, err = GetLatestAttemptID(database, jobID)
	if err != nil {
		t.Fatalf("GetLatestAttemptID prior: %v", err)
	}
	if _, err := database.Exec(
		`UPDATE job_attempts
		 SET status = ?, exit_code = 0, start_time = 100, end_time = 200,
		     last_synced_status = ?, cloud_outcome = ?
		 WHERE id = ?`,
		StatusCompleted, StatusCompleted, AttemptOutcomeCompleted, priorRun,
	); err != nil {
		t.Fatalf("seed prior completed attempt: %v", err)
	}
	// A peer job from the same original launch is re-run to completion on the
	// replacement launch: the evidence sibling inference matches on.
	peerJobID, err := RecordQueuedWithGPU(database, "", "/tmp", "echo peer", "launch inference peer", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU peer: %v", err)
	}
	if err := SetJobLaunchID(database, peerJobID, priorLaunch); err != nil {
		t.Fatalf("SetJobLaunchID peer: %v", err)
	}
	siblingLaunch, err = CreateLaunch(database, &Launch{Status: LaunchStatusCompleted, Provider: "vastai", GPUClass: "A100", GPUSpec: "A100"})
	if err != nil {
		t.Fatalf("CreateLaunch sibling: %v", err)
	}
	if _, err := CreateAttempt(database, peerJobID, "", &siblingLaunch, StatusCompleted); err != nil {
		t.Fatalf("CreateAttempt sibling: %v", err)
	}
	// Keep rental attribution absent on the current physical attempt.
	launchlessRun, err = CreateAttempt(database, jobID, host, nil, StatusRunning)
	if err != nil {
		t.Fatalf("CreateAttempt launchless: %v", err)
	}
	if _, err := database.Exec(`UPDATE job_attempts SET start_time = 300 WHERE id = ?`, launchlessRun); err != nil {
		t.Fatalf("seed launchless attempt start: %v", err)
	}
	return jobID, priorRun, launchlessRun, siblingLaunch
}

// Both scoped and legacy completion reports can restore missing attribution
// from a completed sibling without changing the prior attempt's settled facts.
func TestRecordCloudJobCompletion_InfersMissingLaunchFromCompletedSibling(t *testing.T) {
	for _, tc := range []struct {
		name  string
		runID func(launchlessRun int64) int64
	}{
		{"run-scoped", func(launchlessRun int64) int64 { return launchlessRun }},
		{"unscoped-legacy", func(_ int64) int64 { return 0 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := SetupTestDB(t)
			jobID, priorRun, launchlessRun, siblingLaunch := seedLaunchlessAttemptWithInferableSibling(t, database, "")

			assertAttemptFacts(t, database, launchlessRun, attemptFactExpectations{
				status:    StatusRunning,
				startTime: sql.NullInt64{Int64: 300, Valid: true},
			})

			res, err := RecordCloudJobCompletionWithTransition(database, jobID, 0, 0, 450, "", "", time.Time{}, tc.runID(launchlessRun))
			if err != nil {
				t.Fatalf("completion with inferable sibling: %v", err)
			}
			if !res.Transitioned {
				t.Fatal("completion reported no transition")
			}
			if res.LaunchID != siblingLaunch {
				t.Fatalf("inferred launch = %d, want sibling launch %d", res.LaunchID, siblingLaunch)
			}
			assertAttemptFacts(t, database, launchlessRun, attemptFactExpectations{
				status:     StatusCompleted,
				startTime:  sql.NullInt64{Int64: 300, Valid: true},
				endTime:    sql.NullInt64{Int64: 450, Valid: true},
				exitCode:   sql.NullInt64{Int64: 0, Valid: true},
				outcome:    sql.NullString{String: AttemptOutcomeCompleted, Valid: true},
				lastSynced: sql.NullString{String: StatusCompleted, Valid: true},
			})
			var launchID sql.NullInt64
			var host sql.NullString
			if err := database.QueryRow(`SELECT launch_id, host FROM job_attempts WHERE id = ?`, launchlessRun).Scan(&launchID, &host); err != nil {
				t.Fatal(err)
			}
			if !launchID.Valid || launchID.Int64 != siblingLaunch {
				t.Fatalf("launch_id = %v, want inferred sibling %d", launchID, siblingLaunch)
			}
			if !host.Valid || host.String != LaunchHost(siblingLaunch) {
				t.Fatalf("host = %v, want %q", host, LaunchHost(siblingLaunch))
			}
			// The prior attempt's settled publication is untouched.
			assertAttemptFacts(t, database, priorRun, attemptFactExpectations{
				status:     StatusCompleted,
				startTime:  sql.NullInt64{Int64: 100, Valid: true},
				endTime:    sql.NullInt64{Int64: 200, Valid: true},
				exitCode:   sql.NullInt64{Int64: 0, Valid: true},
				outcome:    sql.NullString{String: AttemptOutcomeCompleted, Valid: true},
				lastSynced: sql.NullString{String: StatusCompleted, Valid: true},
			})
		})
	}
}

func TestRecordCloudJobCompletion_RetainsInventoryTargetDespiteSiblingRental(t *testing.T) {
	for _, scoped := range []bool{true, false} {
		t.Run(fmt.Sprintf("scoped=%t", scoped), func(t *testing.T) {
			database := SetupTestDB(t)
			jobID, priorRun, inventoryRun, _ := seedLaunchlessAttemptWithInferableSibling(t, database, "host-alpha")
			before, err := GetJobByID(database, jobID)
			if err != nil || before == nil {
				t.Fatalf("read inventory attempt: %v", err)
			}
			if !before.HasInventoryHost() || before.LaunchID != nil {
				t.Fatalf("fixture lacks explicit inventory custody: %+v", before)
			}
			runID := int64(0)
			if scoped {
				runID = inventoryRun
			}
			result, err := RecordCloudJobCompletionWithTransition(database, jobID, 0, 0, 450, "", "", time.Time{}, runID)
			if err != nil {
				t.Fatal(err)
			}
			if result.LaunchID != 0 {
				t.Fatalf("inventory completion borrowed rental %d from sibling history", result.LaunchID)
			}
			after, err := GetJobByID(database, jobID)
			if err != nil || after == nil {
				t.Fatalf("read completed inventory attempt: %v", err)
			}
			if after.Status != StatusCompleted || after.LaunchID != nil ||
				!after.HasInventoryHost() || after.Host != "host-alpha" || after.Command != before.Command {
				t.Fatalf("R2 completion changed inventory custody or job intent: %+v", after)
			}
			assertAttemptFacts(t, database, inventoryRun, attemptFactExpectations{
				status:     StatusCompleted,
				startTime:  sql.NullInt64{Int64: 300, Valid: true},
				endTime:    sql.NullInt64{Int64: 450, Valid: true},
				exitCode:   sql.NullInt64{Int64: 0, Valid: true},
				outcome:    sql.NullString{String: AttemptOutcomeCompleted, Valid: true},
				lastSynced: sql.NullString{String: StatusCompleted, Valid: true},
			})
			assertAttemptFacts(t, database, priorRun, attemptFactExpectations{
				status:     StatusCompleted,
				startTime:  sql.NullInt64{Int64: 100, Valid: true},
				endTime:    sql.NullInt64{Int64: 200, Valid: true},
				exitCode:   sql.NullInt64{Int64: 0, Valid: true},
				outcome:    sql.NullString{String: AttemptOutcomeCompleted, Valid: true},
				lastSynced: sql.NullString{String: StatusCompleted, Valid: true},
			})
		})
	}
}

// TestRecordCloudJobCompletion_RefusedRaceDoesNotInferAttribution stages the
// incident on the inference-capable shape: after the writer validated against
// start=300, a concurrent started-marker stamp moves the row's start to 500,
// every fenced completion UPDATE matches zero rows, and the report is refused.
// The attempt was inferable the whole time — a completed sibling exists — yet
// the refused payload must not gain launch/host attribution through the
// inference branch, and the refusal must surface as a chronology conflict so
// attempt-scoped marker custody is retained.
func TestRecordCloudJobCompletion_RefusedRaceDoesNotInferAttribution(t *testing.T) {
	for _, tc := range []struct {
		name  string
		runID func(launchlessRun int64) int64
	}{
		{"run-scoped", func(launchlessRun int64) int64 { return launchlessRun }},
		{"unscoped-legacy", func(_ int64) int64 { return 0 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := SetupTestDB(t)
			jobID, _, launchlessRun, siblingLaunch := seedLaunchlessAttemptWithInferableSibling(t, database, "")

			previousHook := recordCloudCompletionPreWriteHook
			recordCloudCompletionPreWriteHook = func(hookDB *sql.DB, hookJobID, hookRunID int64) {
				if hookRunID != launchlessRun {
					t.Errorf("pre-write hook target run = %d, want %d", hookRunID, launchlessRun)
				}
				if _, err := hookDB.Exec(`UPDATE job_attempts SET start_time = 500 WHERE id = ?`, launchlessRun); err != nil {
					t.Errorf("concurrent start stamp: %v", err)
				}
			}
			t.Cleanup(func() { recordCloudCompletionPreWriteHook = previousHook })

			res, err := RecordCloudJobCompletionWithTransition(database, jobID, 0, 0, 400, "", "", time.Time{}, tc.runID(launchlessRun))
			if !errors.Is(err, ErrCloudCompletionChronologyConflict) {
				t.Fatalf("fenced race completion error = %v, want ErrCloudCompletionChronologyConflict", err)
			}
			if res.Transitioned {
				t.Fatal("fenced completion reported a transition")
			}
			if res.LaunchID != 0 {
				t.Fatalf("refused completion inferred launch %d, want 0", res.LaunchID)
			}
			// Nothing was stamped and no attribution was added, despite the
			// inferable sibling: launch and host stay missing.
			assertAttemptFacts(t, database, launchlessRun, attemptFactExpectations{
				status:    StatusRunning,
				startTime: sql.NullInt64{Int64: 500, Valid: true},
			})
			var launchID sql.NullInt64
			var host sql.NullString
			if err := database.QueryRow(`SELECT launch_id, host FROM job_attempts WHERE id = ?`, launchlessRun).Scan(&launchID, &host); err != nil {
				t.Fatal(err)
			}
			if launchID.Valid || host.Valid && host.String != "" {
				t.Fatalf("refused completion added launch/host attribution: launch=%v host=%v", launchID, host)
			}
			// A later correct completion at the same attempt still succeeds,
			// proving the refusal did not consume the attempt's own payload.
			if _, err := RecordCloudJobCompletionWithTransition(database, jobID, 0, 0, 550, "", "", time.Time{}, launchlessRun); err != nil {
				t.Fatalf("correct completion after refusal: %v", err)
			}
			assertAttemptFacts(t, database, launchlessRun, attemptFactExpectations{
				status:     StatusCompleted,
				startTime:  sql.NullInt64{Int64: 500, Valid: true},
				endTime:    sql.NullInt64{Int64: 550, Valid: true},
				exitCode:   sql.NullInt64{Int64: 0, Valid: true},
				outcome:    sql.NullString{String: AttemptOutcomeCompleted, Valid: true},
				lastSynced: sql.NullString{String: StatusCompleted, Valid: true},
			})
			var launchAfter sql.NullInt64
			if err := database.QueryRow(`SELECT launch_id FROM job_attempts WHERE id = ?`, launchlessRun).Scan(&launchAfter); err != nil {
				t.Fatal(err)
			}
			if !launchAfter.Valid || launchAfter.Int64 != siblingLaunch {
				t.Fatalf("post-refusal completion launch = %v, want inferred sibling %d", launchAfter, siblingLaunch)
			}
		})
	}
}

// TestRecordCloudJobCompletion_PreWriteAttemptRemovalIsClassifiedMissing
// stages a concurrent cleanupStaleAttempts-style removal between validation
// and the UPDATEs: every fenced write matches zero rows and the pinned row no
// longer exists. Missing physical identity is not a successful observation —
// the writer must return the typed missing-attempt refusal instead of falling
// through to launch inference and reporting a consumed completion.
func TestRecordCloudJobCompletion_PreWriteAttemptRemovalIsClassifiedMissing(t *testing.T) {
	database := SetupTestDB(t)
	jobID, _, launchlessRun, _ := seedLaunchlessAttemptWithInferableSibling(t, database, "")

	previousHook := recordCloudCompletionPreWriteHook
	recordCloudCompletionPreWriteHook = func(hookDB *sql.DB, hookJobID, hookRunID int64) {
		if hookRunID != launchlessRun {
			t.Errorf("pre-write hook target run = %d, want %d", hookRunID, launchlessRun)
		}
		if _, err := hookDB.Exec(`DELETE FROM job_attempts WHERE id = ?`, launchlessRun); err != nil {
			t.Errorf("concurrent attempt removal: %v", err)
		}
	}
	t.Cleanup(func() { recordCloudCompletionPreWriteHook = previousHook })

	res, err := RecordCloudJobCompletionWithTransition(database, jobID, 0, 0, 450, "", "", time.Time{}, launchlessRun)
	if !errors.Is(err, ErrCloudCompletionAttemptNotFound) {
		t.Fatalf("removed-attempt completion error = %v, want ErrCloudCompletionAttemptNotFound", err)
	}
	if res.Transitioned {
		t.Fatal("completion for a removed attempt reported a transition")
	}
	if res.LaunchID != 0 {
		t.Fatalf("completion for a removed attempt inferred launch %d, want 0", res.LaunchID)
	}
	var remaining int
	if err := database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE id = ?`, launchlessRun).Scan(&remaining); err != nil {
		t.Fatal(err)
	}
	if remaining != 0 {
		t.Fatal("removed attempt row reappeared")
	}
}

// TestRecordCloudJobCompletion_UnscopedPinsValidatedAttempt pins the selector
// fence: an unscoped completion is attributed to the exact row it was
// validated against, even when a newer attempt appears between that
// validation and the UPDATE. Redirecting to the newest row would hand
// predecessor data to an attempt that never produced it.
func TestRecordCloudJobCompletion_UnscopedPinsValidatedAttempt(t *testing.T) {
	database := SetupTestDB(t)

	jobID, err := RecordQueuedWithGPU(database, "", "/tmp", "echo hi", "unscoped pinning", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	launchID, err := CreateLaunch(database, &Launch{Status: LaunchStatusRunning, Provider: "vastai"})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := SetJobLaunchID(database, jobID, launchID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	validatedRun, err := GetLatestAttemptID(database, jobID)
	if err != nil {
		t.Fatalf("GetLatestAttemptID: %v", err)
	}
	if _, err := database.Exec(`UPDATE job_attempts SET status = ?, start_time = 100 WHERE id = ?`, StatusRunning, validatedRun); err != nil {
		t.Fatalf("seed running attempt: %v", err)
	}

	previousHook := recordCloudCompletionPreWriteHook
	var retryRun int64
	recordCloudCompletionPreWriteHook = func(hookDB *sql.DB, hookJobID, hookRunID int64) {
		if hookRunID != validatedRun {
			t.Errorf("pre-write hook target run = %d, want validated run %d", hookRunID, validatedRun)
		}
		retryRun, err = CreateAttempt(hookDB, hookJobID, "", nil, StatusQueued)
		if err != nil {
			t.Errorf("mid-flight retry attempt: %v", err)
		}
	}
	t.Cleanup(func() { recordCloudCompletionPreWriteHook = previousHook })

	if _, err := RecordCloudJobCompletion(database, jobID, 0, 100, 200, "", "", time.Time{}, 0); err != nil {
		t.Fatalf("unscoped completion: %v", err)
	}
	if retryRun == 0 {
		t.Fatal("pre-condition: mid-flight retry attempt was not created")
	}
	// The report landed on the validated attempt, never on the newer one.
	assertAttemptFacts(t, database, validatedRun, attemptFactExpectations{
		status:     StatusCompleted,
		startTime:  sql.NullInt64{Int64: 100, Valid: true},
		endTime:    sql.NullInt64{Int64: 200, Valid: true},
		exitCode:   sql.NullInt64{Int64: 0, Valid: true},
		outcome:    sql.NullString{String: AttemptOutcomeCompleted, Valid: true},
		lastSynced: sql.NullString{String: StatusCompleted, Valid: true},
	})
	assertAttemptFacts(t, database, retryRun, attemptFactExpectations{
		status: StatusQueued,
	})
}

// TestRecordCloudJobCompletion_UnscopedLaunchPinnedToValidatedAttempt stages
// the launch half of the pinning race: a retry attempt carrying its own launch
// lands after the unscoped report validated its target attempt but before the
// write path uses launch attribution. The completion must keep stamping the
// validated attempt and must report that attempt's launch — never the newer
// attempt's launch, which the historical job_status fallback would have
// returned for host observations and settlement, and never a missing launch
// reinterpreted as the newer one.
func TestRecordCloudJobCompletion_UnscopedLaunchPinnedToValidatedAttempt(t *testing.T) {
	database := SetupTestDB(t)

	jobID, err := RecordQueuedWithGPU(database, "", "/tmp", "echo hi", "unscoped launch pinning", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	validatedLaunch, err := CreateLaunch(database, &Launch{Status: LaunchStatusRunning, Provider: "vastai"})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := SetJobLaunchID(database, jobID, validatedLaunch); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	validatedRun, err := GetLatestAttemptID(database, jobID)
	if err != nil {
		t.Fatalf("GetLatestAttemptID: %v", err)
	}
	if _, err := database.Exec(`UPDATE job_attempts SET status = ?, start_time = 100 WHERE id = ?`, StatusRunning, validatedRun); err != nil {
		t.Fatalf("seed running attempt: %v", err)
	}

	previousHook := recordCloudCompletionPostValidationHook
	var retryRun, retryLaunch int64
	recordCloudCompletionPostValidationHook = func(hookDB *sql.DB, hookJobID, hookRunID int64) {
		if hookJobID != jobID || hookRunID != validatedRun {
			t.Errorf("post-validation hook target = job %d run %d, want job %d run %d", hookJobID, hookRunID, jobID, validatedRun)
		}
		retryLaunch, err = CreateLaunch(hookDB, &Launch{Status: LaunchStatusRunning, Provider: "vastai"})
		if err != nil {
			t.Errorf("mid-flight retry launch: %v", err)
		}
		// The retry claims the job onto its own launch: the job-level pointer
		// that launch loading used to read instead of the validated attempt.
		retryRun, err = CreateAttempt(hookDB, hookJobID, "", &retryLaunch, StatusQueued)
		if err != nil {
			t.Errorf("mid-flight retry attempt: %v", err)
		}
	}
	t.Cleanup(func() { recordCloudCompletionPostValidationHook = previousHook })

	res, err := RecordCloudJobCompletionWithTransition(database, jobID, 0, 100, 200, "", "", time.Time{}, 0)
	if err != nil {
		t.Fatalf("unscoped completion: %v", err)
	}
	if retryRun == 0 || retryLaunch == 0 {
		t.Fatal("pre-condition: mid-flight retry attempt and launch did not land")
	}
	if !res.Transitioned {
		t.Fatal("completion reported no transition")
	}
	if res.LaunchID != validatedLaunch {
		t.Fatalf("returned launch = %d, want the validated attempt's launch %d (retry launch %d must not leak)", res.LaunchID, validatedLaunch, retryLaunch)
	}
	// The report landed on the validated attempt, never on the newer one.
	assertAttemptFacts(t, database, validatedRun, attemptFactExpectations{
		status:     StatusCompleted,
		startTime:  sql.NullInt64{Int64: 100, Valid: true},
		endTime:    sql.NullInt64{Int64: 200, Valid: true},
		exitCode:   sql.NullInt64{Int64: 0, Valid: true},
		outcome:    sql.NullString{String: AttemptOutcomeCompleted, Valid: true},
		lastSynced: sql.NullString{String: StatusCompleted, Valid: true},
	})
	assertAttemptFacts(t, database, retryRun, attemptFactExpectations{
		status: StatusQueued,
	})
	var retryLaunchAfter int64
	if err := database.QueryRow(`SELECT launch_id FROM job_attempts WHERE id = ?`, retryRun).Scan(&retryLaunchAfter); err != nil {
		t.Fatal(err)
	}
	if retryLaunchAfter != retryLaunch {
		t.Fatalf("retry attempt launch = %d, want its own %d (newer attempt untouched)", retryLaunchAfter, retryLaunch)
	}
}

func TestRecordCloudJobCompletion_AttributionUsesWriteTimeChronology(t *testing.T) {
	for _, scoped := range []bool{true, false} {
		t.Run(fmt.Sprintf("scoped=%t", scoped), func(t *testing.T) {
			database := SetupTestDB(t)
			jobID, _, runID, _ := seedLaunchlessAttemptWithInferableSibling(t, database, "")
			// Model a started observation that lands after the completion
			// statement but before the separate attribution statement.
			if _, err := database.Exec(fmt.Sprintf(`
				CREATE TRIGGER later_start_after_completion
				AFTER UPDATE OF status ON job_attempts
				WHEN NEW.id = %d AND NEW.status = 'completed'
				BEGIN
					UPDATE job_attempts SET start_time = 500 WHERE id = NEW.id;
				END`, runID)); err != nil {
				t.Fatal(err)
			}
			reportRun := int64(0)
			if scoped {
				reportRun = runID
			}
			result, err := RecordCloudJobCompletionWithTransition(database, jobID, 0, 0, 450, "", "", time.Time{}, reportRun)
			if err != nil || !result.Transitioned {
				t.Fatalf("accepted completion was reported refused after a later observation: result=%+v err=%v", result, err)
			}
			if result.LaunchID != 0 {
				t.Fatalf("inference stamped contradictory chronology: launch=%d", result.LaunchID)
			}
			var launchID sql.NullInt64
			var host string
			if err := database.QueryRow(`SELECT launch_id, COALESCE(host, '') FROM job_attempts WHERE id = ?`, runID).Scan(&launchID, &host); err != nil {
				t.Fatal(err)
			}
			if launchID.Valid || host != "" {
				t.Fatalf("later contradictory facts gained attribution: launch=%v host=%q", launchID, host)
			}
			assertAttemptFacts(t, database, runID, attemptFactExpectations{
				status:     StatusCompleted,
				startTime:  sql.NullInt64{Int64: 500, Valid: true},
				endTime:    sql.NullInt64{Int64: 450, Valid: true},
				exitCode:   sql.NullInt64{Int64: 0, Valid: true},
				outcome:    sql.NullString{String: AttemptOutcomeCompleted, Valid: true},
				lastSynced: sql.NullString{String: StatusCompleted, Valid: true},
			})
		})
	}
}
