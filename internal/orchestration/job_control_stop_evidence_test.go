package orchestration

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ops"
)

// wb303 at the canonical cloud stop route. KillOrCancelCloudJob is reached by
// `weft cancel`, `weft kill`, `weft queue remove`, the edge control inbox, the
// watch/dashboard TUIs and core.Service.KillJob; a user request through any of
// them is intent, and no launch observation — live, terminal, or missing —
// licenses it to write a physical end on an attempt an instance may hold.

type stopRouteAttemptFacts struct {
	status    string
	startTime sql.NullInt64
	endTime   sql.NullInt64
	exitCode  sql.NullInt64
	launchID  sql.NullInt64
}

func readStopRouteAttempt(t *testing.T, database *sql.DB, runID int64) stopRouteAttemptFacts {
	t.Helper()
	var got stopRouteAttemptFacts
	if err := database.QueryRow(
		`SELECT status, start_time, end_time, exit_code, launch_id FROM job_attempts WHERE id = ?`, runID,
	).Scan(&got.status, &got.startTime, &got.endTime, &got.exitCode, &got.launchID); err != nil {
		t.Fatalf("read attempt %d: %v", runID, err)
	}
	return got
}

func attemptTerminalEvents(t *testing.T, database *sql.DB, jobID, runID int64) int {
	t.Helper()
	var n int
	if err := database.QueryRow(
		`SELECT COUNT(*) FROM job_lifecycle_events WHERE job_id = ? AND attempt_id = ? AND event_kind = 'job.terminal'`,
		jobID, runID).Scan(&n); err != nil {
		t.Fatalf("count terminal events: %v", err)
	}
	return n
}

// seedRentalJob places a queued job on a launch created in launchStatus and,
// when started, records the instance's observed start on its attempt.
func seedRentalJob(t *testing.T, database *sql.DB, launchID int64, started bool) (jobID, runID int64) {
	t.Helper()
	jobID, err := db.RecordQueuedWithGPU(database, "", t.TempDir(), "python train.py", "wb303", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, launchID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	runID, err = db.GetLatestAttemptID(database, jobID)
	if err != nil || runID == 0 {
		t.Fatalf("GetLatestAttemptID = %d, %v", runID, err)
	}
	if started {
		if err := db.MarkQueuedJobRunning(database, jobID); err != nil {
			t.Fatalf("MarkQueuedJobRunning: %v", err)
		}
		if _, err := database.Exec(`UPDATE job_attempts SET start_time = ? WHERE id = ?`,
			time.Now().Add(-15*time.Minute).Unix(), runID); err != nil {
			t.Fatalf("stamp observed start: %v", err)
		}
	}
	return jobID, runID
}

func stubKillSignal(t *testing.T) *[]int64 {
	t.Helper()
	var signaled []int64
	previous := signalCloudJobKillForControl
	signalCloudJobKillForControl = func(_ context.Context, jobID, launchID int64, targetStatus string) (string, error) {
		signaled = append(signaled, jobID)
		return "kill signal sent", nil
	}
	t.Cleanup(func() { signalCloudJobKillForControl = previous })
	return &signaled
}

// Every launch observation, both attempt shapes (local "queued" that may be
// running, and observed running), both stop intents: the request records
// intent, leaves the attempt's physical facts exactly as observed, and emits
// no attempt terminal event.
func TestKillOrCancelCloudJob_NeverInventsPhysicalEnd(t *testing.T) {
	observations := []struct {
		name         string
		launchStatus string
		forget       bool
		busy         bool // keep the launch non-empty so the kill marker path runs
	}{
		{name: "live launch", launchStatus: db.LaunchStatusRunning, busy: true},
		{name: "live launch emptied", launchStatus: db.LaunchStatusRunning},
		{name: "launching", launchStatus: db.LaunchStatusLaunching},
		{name: "completed launch", launchStatus: db.LaunchStatusCompleted},
		{name: "failed launch", launchStatus: db.LaunchStatusFailed},
		{name: "canceled launch", launchStatus: db.LaunchStatusCancelled},
		{name: "missing launch row", launchStatus: db.LaunchStatusRunning, forget: true},
	}
	for _, obs := range observations {
		for _, started := range []bool{false, true} {
			for _, target := range []string{db.StatusCanceled, db.StatusKilled} {
				shape := "queued locally"
				if started {
					shape = "observed running"
				}
				t.Run(obs.name+"/"+shape+"/"+target, func(t *testing.T) {
					database := db.SetupTestDB(t)
					launchID, err := db.CreateLaunch(database, &db.Launch{Status: obs.launchStatus, Provider: "vastai"})
					if err != nil {
						t.Fatalf("CreateLaunch: %v", err)
					}
					jobID, runID := seedRentalJob(t, database, launchID, started)
					if obs.busy {
						seedRentalJob(t, database, launchID, true)
					}
					if obs.forget {
						db.ForgetLaunchRowForTest(t, database, launchID)
					}
					signaled := stubKillSignal(t)
					before := readStopRouteAttempt(t, database, runID)
					events := attemptTerminalEvents(t, database, jobID, runID)

					message, err := KillOrCancelCloudJob(database, jobID, target, ops.StopAttribution{Actor: "session:test"})
					if err != nil {
						t.Fatalf("KillOrCancelCloudJob: %v", err)
					}
					if message == "" {
						t.Fatal("rental-bound job was not handled by the cloud route")
					}
					if got := readStopRouteAttempt(t, database, runID); got != before {
						t.Fatalf("attempt facts = %+v, want untouched %+v", got, before)
					}
					if after := attemptTerminalEvents(t, database, jobID, runID); after != events {
						t.Fatalf("terminal events %d -> %d: a stop request is not a physical end", events, after)
					}
					job, err := db.GetJobByID(database, jobID)
					if err != nil {
						t.Fatalf("GetJobByID: %v", err)
					}
					if job.EffectiveStatus() != target || job.IsUnplacedQueued() {
						t.Fatalf("job status = %s (unplaced queued=%v), want %s", job.EffectiveStatus(), job.IsUnplacedQueued(), target)
					}
					if needs, err := db.NeedsCloudCompletionBackfill(database, jobID); err != nil || !needs {
						t.Fatalf("NeedsCloudCompletionBackfill = %v (err %v), want true: no exit has been observed", needs, err)
					}
					if obs.busy && (len(*signaled) != 1 || (*signaled)[0] != jobID) {
						t.Fatalf("kill markers = %v, want one for job %d on its live rental", *signaled, jobID)
					}
				})
			}
		}
	}
}

// A truly undispatched job (no rental binding, no observed start) still
// closes locally through the public route — nothing else would close it.
func TestKillOrCancelJob_UndispatchedAttemptClosesLocally(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueuedWithGPU(database, "", t.TempDir(), "python train.py", "undispatched", "")
	if err != nil {
		t.Fatal(err)
	}
	runID, err := db.CreateAttempt(database, jobID, "", nil, db.StatusQueued)
	if err != nil {
		t.Fatal(err)
	}
	stubKillSignal(t)

	result, err := KillOrCancelJob(database, jobID, db.StatusCanceled, ops.TimeoutFast, ops.StopAttribution{})
	if err != nil {
		t.Fatalf("KillOrCancelJob: %v", err)
	}
	if !result.Success {
		t.Fatalf("result = %+v", result)
	}
	got := readStopRouteAttempt(t, database, runID)
	if got.status != db.StatusCanceled || !got.endTime.Valid || got.startTime.Valid || got.exitCode.Valid || got.launchID.Valid {
		t.Fatalf("attempt facts = %+v, want closed locally as canceled with no start/exit", got)
	}
	if needs, err := db.NeedsCloudCompletionBackfill(database, jobID); err != nil || needs {
		t.Fatalf("NeedsCloudCompletionBackfill = %v (err %v), want false for a never-dispatched job", needs, err)
	}
}

// Finished worker outcomes are not new stop intent. Both primary CLI routes
// preserve the logical result, the physical attempt, and its terminal event.
func TestKillOrCancelJobRefusesFinishedRentalWithoutMutation(t *testing.T) {
	for _, exitCode := range []int{0, 1} {
		for _, target := range []string{db.StatusKilled, db.StatusCanceled} {
			t.Run(fmt.Sprintf("exit_%d_%s", exitCode, target), func(t *testing.T) {
				database := db.SetupTestDB(t)
				launchID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai"})
				if err != nil {
					t.Fatal(err)
				}
				jobID, runID := seedRentalJob(t, database, launchID, true)
				start := readStopRouteAttempt(t, database, runID).startTime.Int64
				if _, err := db.RecordCloudJobCompletion(database, jobID, exitCode, start, start+300, "", "", time.Time{}, runID); err != nil {
					t.Fatal(err)
				}
				if err := db.UpdateLaunchStatus(database, launchID, db.LaunchStatusCompleted); err != nil {
					t.Fatal(err)
				}
				before, err := db.GetJobByID(database, jobID)
				if err != nil || before == nil {
					t.Fatalf("finished fixture: %+v, %v", before, err)
				}
				expected := db.StatusCompleted
				if exitCode != 0 {
					expected = db.StatusFailed
				}
				if before.EffectiveStatus() != expected {
					t.Fatalf("fixture status = %q, want %q", before.EffectiveStatus(), expected)
				}
				physical := readStopRouteAttempt(t, database, runID)
				events := attemptTerminalEvents(t, database, jobID, runID)
				_, stopErr := KillOrCancelJob(database, jobID, target, ops.TimeoutFast, ops.StopAttribution{Actor: "session:test"})
				after, err := db.GetJobByID(database, jobID)
				if err != nil || after == nil || after.EffectiveStatus() != expected {
					t.Fatalf("finished job relabeled by %s: %+v, %v", target, after, err)
				}
				if got := readStopRouteAttempt(t, database, runID); got != physical {
					t.Fatalf("physical outcome rewritten: %+v -> %+v", physical, got)
				}
				if got := attemptTerminalEvents(t, database, jobID, runID); got != events {
					t.Fatalf("new terminal event on refused stop: %d -> %d", events, got)
				}
				if stopErr == nil {
					t.Fatal("finished rental accepted stop intent")
				}
			})
		}
	}
}

// Hooks: the request emits no terminal event, the attempt's own completion
// emits exactly one, and a duplicate completion emits none.
func TestCancelThenCompletionEmitsOneTerminalEvent(t *testing.T) {
	database := db.SetupTestDB(t)
	launchID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai"})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	jobID, runID := seedRentalJob(t, database, launchID, true)
	seedRentalJob(t, database, launchID, true)
	stubKillSignal(t)

	if _, err := KillOrCancelCloudJob(database, jobID, db.StatusCanceled, ops.StopAttribution{}); err != nil {
		t.Fatalf("KillOrCancelCloudJob: %v", err)
	}
	if n := attemptTerminalEvents(t, database, jobID, runID); n != 0 {
		t.Fatalf("terminal events after cancel request = %d, want 0", n)
	}
	start := readStopRouteAttempt(t, database, runID).startTime.Int64
	end := time.Now().Unix() + 5
	for i := 0; i < 2; i++ {
		if _, err := db.RecordCloudJobCompletion(database, jobID, 143, start, end, "", db.KillReasonUserKill, time.Time{}, runID); err != nil {
			t.Fatalf("RecordCloudJobCompletion #%d: %v", i+1, err)
		}
		if n := attemptTerminalEvents(t, database, jobID, runID); n != 1 {
			t.Fatalf("terminal events after completion #%d = %d, want exactly 1", i+1, n)
		}
	}
	got := readStopRouteAttempt(t, database, runID)
	if got.status != db.StatusCanceled || got.endTime != (sql.NullInt64{Int64: end, Valid: true}) ||
		got.exitCode != (sql.NullInt64{Int64: 143, Valid: true}) {
		t.Fatalf("attempt facts = %+v, want canceled with the observed end %d and exit 143", got, end)
	}
}
