package ops

import (
	"database/sql"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
)

// wb303: wj19048/wj19049 read queued locally, were removed with `weft queue
// remove`, and were recorded canceled with a local end time — while the
// rental had in fact started them, and their interrupted partial runs were
// later visible in cloud evidence. These tests pin the cancel as intent
// against a rental whose physical state is unknown, and the instance's later
// reports as facts that still land on the same attempt.

type rentalAttemptFacts struct {
	status    string
	startTime sql.NullInt64
	endTime   sql.NullInt64
	exitCode  sql.NullInt64
	launchID  sql.NullInt64
}

func readRentalAttemptFacts(t *testing.T, database *sql.DB, runID int64) rentalAttemptFacts {
	t.Helper()
	var got rentalAttemptFacts
	if err := database.QueryRow(
		`SELECT status, start_time, end_time, exit_code, launch_id FROM job_attempts WHERE id = ?`, runID,
	).Scan(&got.status, &got.startTime, &got.endTime, &got.exitCode, &got.launchID); err != nil {
		t.Fatalf("read attempt %d: %v", runID, err)
	}
	return got
}

// seedQueuedOnRental returns a job whose open attempt is assigned to a rental
// launch in launchStatus, as the local DB last observed it: queued, unstarted.
func seedQueuedOnRental(t *testing.T, database *sql.DB, launchStatus string) (jobID, runID, launchID int64) {
	t.Helper()
	launchID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai", GPUSpec: "RTX_4090"})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	jobID, err = db.RecordQueuedWithGPU(database, "", "/tmp/project", "python train.py", "test", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, launchID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	if launchStatus != db.LaunchStatusRunning {
		if err := db.UpdateLaunchStatus(database, launchID, launchStatus); err != nil {
			t.Fatalf("UpdateLaunchStatus(%s): %v", launchStatus, err)
		}
	}
	runID, err = db.GetLatestAttemptID(database, jobID)
	if err != nil {
		t.Fatalf("GetLatestAttemptID: %v", err)
	}
	return jobID, runID, launchID
}

func loadQueuedRentalJob(t *testing.T, database *sql.DB, jobID int64) *db.Job {
	t.Helper()
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if !job.IsRentalJob() || job.HasInventoryHost() || job.EffectiveStatus() != db.StatusQueued {
		t.Fatalf("seed: target=%s status=%s, want a queued rental job", job.TargetKind(), job.EffectiveStatus())
	}
	return job
}

// refuseRemoteCommands fails the test if the cancel reaches for SSH: a rental
// has no host queue to edit, and nothing it said would be evidence anyway.
func refuseRemoteCommands(t *testing.T) {
	t.Helper()
	mockSSHFunc(t, func(host, command string) (string, string, int) {
		t.Errorf("unexpected remote command on %s: %s", host, command)
		return "", "refused by test", 255
	})
}

func cancelTime(t *testing.T, database *sql.DB, jobID int64) int64 {
	t.Helper()
	at, ok, err := db.CancelRequestedAt(database, jobID)
	if err != nil || !ok {
		t.Fatalf("cancel time: recorded=%v err=%v", ok, err)
	}
	return at.Unix()
}

func TestCancelQueuedJob_AssignedRentalRecordsIntentAndLeavesAttemptOpen(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, runID, launchID := seedQueuedOnRental(t, database, db.LaunchStatusRunning)
	job := loadQueuedRentalJob(t, database, jobID)
	refuseRemoteCommands(t)

	result, err := CancelQueuedJob(database, job, DefaultOptions())
	if err != nil {
		t.Fatalf("CancelQueuedJob: %v", err)
	}
	if !result.Success || !result.Deferred {
		t.Fatalf("result = %+v, want a successful cancel whose remote effect is not yet known (Deferred)", result)
	}

	updated, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if updated.EffectiveStatus() != db.StatusCanceled || updated.IsUnplacedQueued() {
		t.Fatalf("job status = %s (unplaced queued=%v), want canceled and not dispatchable",
			updated.EffectiveStatus(), updated.IsUnplacedQueued())
	}
	cancelTime(t, database, jobID)

	// The local request is not a physical end: the attempt stays open on its
	// launch with no start, end, or exit invented for it.
	want := rentalAttemptFacts{
		status:   db.StatusQueued,
		launchID: sql.NullInt64{Int64: launchID, Valid: true},
	}
	if got := readRentalAttemptFacts(t, database, runID); got != want {
		t.Fatalf("attempt facts = %+v, want %+v", got, want)
	}

	// Until the instance reports an exit, the job's completion is still owed.
	needs, err := db.NeedsCloudCompletionBackfill(database, jobID)
	if err != nil || !needs {
		t.Fatalf("NeedsCloudCompletionBackfill = %v (err %v), want true while the rental has not reported", needs, err)
	}
}

// A start the instance reports after the cancel must reach the stop sweep,
// which only considers open attempts. Closing the attempt at cancel time hid
// exactly these starts from it.
func TestCancelQueuedJob_AssignedRentalPostCancelStartIsSweepable(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, runID, launchID := seedQueuedOnRental(t, database, db.LaunchStatusRunning)
	job := loadQueuedRentalJob(t, database, jobID)
	refuseRemoteCommands(t)

	if _, err := CancelQueuedJob(database, job, DefaultOptions()); err != nil {
		t.Fatalf("CancelQueuedJob: %v", err)
	}
	cancelAt := cancelTime(t, database, jobID)

	// The instance's .started marker lands on the exact attempt.
	if err := db.MarkQueuedJobRunning(database, jobID); err != nil {
		t.Fatalf("MarkQueuedJobRunning: %v", err)
	}
	if _, err := database.Exec(`UPDATE job_attempts SET start_time = ? WHERE id = ?`, cancelAt+60, runID); err != nil {
		t.Fatalf("stamp observed start: %v", err)
	}

	starts, err := db.JobsStartedAfterCancel(database)
	if err != nil {
		t.Fatalf("JobsStartedAfterCancel: %v", err)
	}
	var found *db.CancelledJobStart
	for i := range starts {
		if starts[i].JobID == jobID {
			found = &starts[i]
		}
	}
	if found == nil {
		t.Fatalf("post-cancel start of job %d not selectable by the stop sweep: %+v", jobID, starts)
	}
	if found.AttemptID != runID || found.LaunchID == nil || *found.LaunchID != launchID {
		t.Fatalf("sweep selection = %+v, want attempt %d on launch %d", *found, runID, launchID)
	}
}

// The instance's later interrupted completion is recorded on the attempt the
// cancel left open — whether the run began before the local cancel (the stale
// queued observation) or after it — and the operator's cancel survives it.
func TestCancelQueuedJob_AssignedRentalKeepsInterruptedPartialExecution(t *testing.T) {
	for _, tc := range []struct {
		name       string
		startDelta int64
		endDelta   int64
	}{
		{name: "started before the local cancel", startDelta: -120, endDelta: 30},
		{name: "started after the local cancel", startDelta: 60, endDelta: 90},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := db.SetupTestDB(t)
			jobID, runID, launchID := seedQueuedOnRental(t, database, db.LaunchStatusRunning)
			job := loadQueuedRentalJob(t, database, jobID)
			refuseRemoteCommands(t)

			if _, err := CancelQueuedJob(database, job, DefaultOptions()); err != nil {
				t.Fatalf("CancelQueuedJob: %v", err)
			}
			cancelAt := cancelTime(t, database, jobID)
			start, end := cancelAt+tc.startDelta, cancelAt+tc.endDelta

			if _, err := db.RecordCloudJobCompletion(database, jobID, 143, start, end, "", "", time.Time{}, runID); err != nil {
				t.Fatalf("RecordCloudJobCompletion: %v", err)
			}

			got := readRentalAttemptFacts(t, database, runID)
			if got.startTime != (sql.NullInt64{Int64: start, Valid: true}) ||
				got.endTime != (sql.NullInt64{Int64: end, Valid: true}) ||
				got.exitCode != (sql.NullInt64{Int64: 143, Valid: true}) ||
				got.launchID != (sql.NullInt64{Int64: launchID, Valid: true}) {
				t.Fatalf("attempt facts = %+v, want start %d end %d exit 143 on launch %d", got, start, end, launchID)
			}
			if got.status == db.StatusCompleted {
				t.Fatalf("interrupted run recorded as %s", got.status)
			}

			updated, err := db.GetJobByID(database, jobID)
			if err != nil {
				t.Fatalf("GetJobByID: %v", err)
			}
			if updated.EffectiveStatus() != db.StatusCanceled || updated.IsUnplacedQueued() {
				t.Fatalf("job status = %s (unplaced queued=%v), want canceled and not dispatchable",
					updated.EffectiveStatus(), updated.IsUnplacedQueued())
			}
			if updated.StartTime != start || updated.ExitCode == nil || *updated.ExitCode != 143 {
				t.Fatalf("job view start=%d exit=%v, want the observed partial run (start %d, exit 143)",
					updated.StartTime, updated.ExitCode, start)
			}
			if after := cancelTime(t, database, jobID); after != cancelAt {
				t.Fatalf("cancel time = %d, want the original request %d", after, cancelAt)
			}
			if needs, err := db.NeedsCloudCompletionBackfill(database, jobID); err != nil || needs {
				t.Fatalf("NeedsCloudCompletionBackfill = %v (err %v), want false once the exit is recorded", needs, err)
			}
		})
	}
}

// A job no instance holds was never dispatched: the cancel is final locally.
func TestCancelQueuedJob_HostlessNeverDispatchedIsLocalTerminal(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueuedWithGPU(database, "", "/tmp/project", "python train.py", "test", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job.TargetKind() != db.JobTargetUnplaced {
		t.Fatalf("seed target = %s, want unplaced", job.TargetKind())
	}
	refuseRemoteCommands(t)

	result, err := CancelQueuedJob(database, job, DefaultOptions())
	if err != nil {
		t.Fatalf("CancelQueuedJob: %v", err)
	}
	if !result.Success || result.Deferred {
		t.Fatalf("result = %+v, want a completed local cancel", result)
	}
	updated, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if updated.Status != db.StatusCanceled || updated.EffectiveStatus() != db.StatusCanceled {
		t.Fatalf("job status = %s / effective %s, want canceled", updated.Status, updated.EffectiveStatus())
	}
	var open int
	if err := database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE job_id = ? AND end_time IS NULL`, jobID).Scan(&open); err != nil {
		t.Fatalf("count open attempts: %v", err)
	}
	if open != 0 {
		t.Fatalf("%d attempt(s) left open after a hostless cancel", open)
	}
	if needs, err := db.NeedsCloudCompletionBackfill(database, jobID); err != nil || needs {
		t.Fatalf("NeedsCloudCompletionBackfill = %v (err %v), want false for a job no instance held", needs, err)
	}
}

// An ended or unknown launch observation is not evidence the attempt never
// ran: the rental may have started it before ending, and a launch row that is
// gone says nothing about the instance. The cancel stays intent; the attempt
// keeps no invented end, and its own later completion — even one starting
// after the cancel — lands on it.
func TestCancelQueuedJob_EndedOrMissingRentalKeepsAttemptOpen(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status string
		forget bool
	}{
		{name: "completed launch", status: db.LaunchStatusCompleted},
		{name: "missing launch row", status: db.LaunchStatusRunning, forget: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := db.SetupTestDB(t)
			jobID, runID, launchID := seedQueuedOnRental(t, database, tc.status)
			if tc.forget {
				db.ForgetLaunchRowForTest(t, database, launchID)
			}
			job, err := db.GetJobByID(database, jobID)
			if err != nil || job.EffectiveStatus() != db.StatusQueued || job.HasInventoryHost() {
				t.Fatalf("seed job = %+v (err %v), want queued off-inventory", job, err)
			}
			refuseRemoteCommands(t)
			before := readRentalAttemptFacts(t, database, runID)

			result, err := CancelQueuedJob(database, job, DefaultOptions())
			if err != nil {
				t.Fatalf("CancelQueuedJob: %v", err)
			}
			if !result.Success || !result.Deferred {
				t.Fatalf("result = %+v, want a recorded cancel whose physical effect is unknown (Deferred)", result)
			}
			if got := readRentalAttemptFacts(t, database, runID); got != before {
				t.Fatalf("attempt facts = %+v, want untouched %+v: a launch observation is not a physical end", got, before)
			}
			updated, err := db.GetJobByID(database, jobID)
			if err != nil {
				t.Fatalf("GetJobByID: %v", err)
			}
			if updated.EffectiveStatus() != db.StatusCanceled || updated.IsUnplacedQueued() {
				t.Fatalf("job status = %s (unplaced queued=%v), want canceled", updated.EffectiveStatus(), updated.IsUnplacedQueued())
			}
			cancelAt := cancelTime(t, database, jobID)
			if needs, err := db.NeedsCloudCompletionBackfill(database, jobID); err != nil || !needs {
				t.Fatalf("NeedsCloudCompletionBackfill = %v (err %v), want true until the attempt reports", needs, err)
			}

			start, end := cancelAt+45, cancelAt+80
			if _, err := db.RecordCloudJobCompletion(database, jobID, 143, start, end, "", "", time.Time{}, runID); err != nil {
				t.Fatalf("RecordCloudJobCompletion: %v", err)
			}
			got := readRentalAttemptFacts(t, database, runID)
			if got.startTime != (sql.NullInt64{Int64: start, Valid: true}) ||
				got.endTime != (sql.NullInt64{Int64: end, Valid: true}) ||
				got.exitCode != (sql.NullInt64{Int64: 143, Valid: true}) ||
				got.launchID != (sql.NullInt64{Int64: launchID, Valid: true}) {
				t.Fatalf("attempt facts = %+v, want the reported start %d end %d exit 143", got, start, end)
			}
			if got.status == db.StatusCompleted {
				t.Fatalf("interrupted run recorded as %s", got.status)
			}
			if after := cancelTime(t, database, jobID); after != cancelAt {
				t.Fatalf("cancel time = %d, want the original request %d", after, cancelAt)
			}
		})
	}
}

// Kill takes the same boundary as cancel: attribution is recorded and the
// rental attempt keeps its physical facts.
func TestKillQueuedJob_AssignedRentalRecordsIntentOnly(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, runID, launchID := seedQueuedOnRental(t, database, db.LaunchStatusRunning)
	job := loadQueuedRentalJob(t, database, jobID)
	refuseRemoteCommands(t)
	before := readRentalAttemptFacts(t, database, runID)
	requestedAt := time.Unix(1_760_000_000, 0)

	result, err := KillQueuedJob(database, job, ExecuteOptions{StopAttribution: StopAttribution{
		Actor: "session:test", Reason: "obsolete", RequestedAt: requestedAt,
	}})
	if err != nil {
		t.Fatalf("KillQueuedJob: %v", err)
	}
	if !result.Success || !result.Deferred {
		t.Fatalf("result = %+v, want recorded kill intent (Deferred)", result)
	}
	if got := readRentalAttemptFacts(t, database, runID); got != before {
		t.Fatalf("attempt facts = %+v, want untouched %+v on launch %d", got, before, launchID)
	}
	updated, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if updated.EffectiveStatus() != db.StatusKilled {
		t.Fatalf("job status = %s, want killed", updated.EffectiveStatus())
	}
	attribution, err := db.JobKillAttributionForJob(database, jobID)
	if err != nil || attribution.KilledAt == nil || *attribution.KilledAt != requestedAt.Unix() || attribution.Actor != "session:test" {
		t.Fatalf("kill attribution = %+v (err %v)", attribution, err)
	}
}

// A running rental job stopped through ops never reaches remote
// reconciliation (which would apply the stop as if a probe had observed it):
// the stop is intent and the running attempt stays open.
func TestStopJob_RunningRentalRecordsIntentOnly(t *testing.T) {
	for _, target := range []string{db.StatusCanceled, db.StatusKilled} {
		t.Run(target, func(t *testing.T) {
			database := db.SetupTestDB(t)
			jobID, runID, _ := seedQueuedOnRental(t, database, db.LaunchStatusRunning)
			if err := db.MarkQueuedJobRunning(database, jobID); err != nil {
				t.Fatalf("MarkQueuedJobRunning: %v", err)
			}
			started := time.Now().Add(-10 * time.Minute).Unix()
			if _, err := database.Exec(`UPDATE job_attempts SET start_time = ? WHERE id = ?`, started, runID); err != nil {
				t.Fatalf("stamp observed start: %v", err)
			}
			job, err := db.GetJobByID(database, jobID)
			if err != nil {
				t.Fatalf("GetJobByID: %v", err)
			}
			refuseRemoteCommands(t)
			before := readRentalAttemptFacts(t, database, runID)

			result, err := StopJob(database, job, target, DefaultOptions())
			if err != nil {
				t.Fatalf("StopJob: %v", err)
			}
			if !result.Success || !result.Deferred {
				t.Fatalf("result = %+v, want recorded intent (Deferred)", result)
			}
			if got := readRentalAttemptFacts(t, database, runID); got != before {
				t.Fatalf("attempt facts = %+v, want running attempt untouched %+v", got, before)
			}
			var events int
			if err := database.QueryRow(
				`SELECT COUNT(*) FROM job_lifecycle_events WHERE job_id = ? AND attempt_id = ? AND event_kind = 'job.terminal'`,
				jobID, runID).Scan(&events); err != nil {
				t.Fatalf("count terminal events: %v", err)
			}
			if events != 0 {
				t.Fatalf("%d terminal event(s) emitted by a stop request; the physical end has not been observed", events)
			}
			updated, err := db.GetJobByID(database, jobID)
			if err != nil {
				t.Fatalf("GetJobByID: %v", err)
			}
			if updated.EffectiveStatus() != target {
				t.Fatalf("job status = %s, want %s", updated.EffectiveStatus(), target)
			}
		})
	}
}
