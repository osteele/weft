package db

import (
	"database/sql"
	"errors"
	"testing"
	"time"
)

// wb303: a user cancel/kill is intent; the attempt's own completion is
// execution evidence. These tests drive the canonical completion writer over
// the stop/teardown bookkeeping shapes that real cancel routes produced, and
// pin both the narrow correction and every refusal around it.

type stopAttemptFacts struct {
	status     string
	startTime  sql.NullInt64
	endTime    sql.NullInt64
	exitCode   sql.NullInt64
	outcome    sql.NullString
	lastSynced sql.NullString
	launchID   sql.NullInt64
}

func readStopAttemptFacts(t *testing.T, database *sql.DB, runID int64) stopAttemptFacts {
	t.Helper()
	var got stopAttemptFacts
	if err := database.QueryRow(
		`SELECT status, start_time, end_time, exit_code, cloud_outcome, last_synced_status, launch_id
		 FROM job_attempts WHERE id = ?`, runID,
	).Scan(&got.status, &got.startTime, &got.endTime, &got.exitCode, &got.outcome, &got.lastSynced, &got.launchID); err != nil {
		t.Fatalf("read attempt %d: %v", runID, err)
	}
	return got
}

func validInt(v int64) sql.NullInt64 { return sql.NullInt64{Int64: v, Valid: true} }

// seedRentalAttempt returns a queued job whose open attempt is bound to a
// live rental launch.
func seedRentalAttempt(t *testing.T, database *sql.DB) (jobID, runID, launchID int64) {
	t.Helper()
	launchID, err := CreateLaunch(database, &Launch{Status: LaunchStatusRunning, Provider: "vastai", GPUSpec: "RTX_4090"})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	jobID, err = RecordQueuedWithGPU(database, "", "/tmp/project", "python train.py", "wb303", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	if err := SetJobLaunchID(database, jobID, launchID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	runID, err = GetLatestAttemptID(database, jobID)
	if err != nil || runID == 0 {
		t.Fatalf("GetLatestAttemptID = %d, %v", runID, err)
	}
	return jobID, runID, launchID
}

func requestedCancelAt(t *testing.T, database *sql.DB, jobID int64) int64 {
	t.Helper()
	if err := SetRequestedStatus(database, jobID, StatusCanceled); err != nil {
		t.Fatalf("SetRequestedStatus(canceled): %v", err)
	}
	at, ok, err := CancelRequestedAt(database, jobID)
	if err != nil || !ok {
		t.Fatalf("CancelRequestedAt = %v, %v, %v", at, ok, err)
	}
	return at.Unix()
}

// closeWithHistoricalCancelBookkeeping reproduces what the pre-fix cancel
// routes wrote: the canceled status with a request-time end and no exit.
func closeWithHistoricalCancelBookkeeping(t *testing.T, database *sql.DB, jobID int64, status string) {
	t.Helper()
	if err := UpdateStatusAndLastSynced(database, jobID, status); err != nil {
		t.Fatalf("UpdateStatusAndLastSynced(%s): %v", status, err)
	}
}

func requireJobReads(t *testing.T, database *sql.DB, jobID int64, want string) *Job {
	t.Helper()
	job, err := GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job.EffectiveStatus() != want || job.IsUnplacedQueued() {
		t.Fatalf("job status = %s (unplaced queued=%v), want %s and not dispatchable", job.EffectiveStatus(), job.IsUnplacedQueued(), want)
	}
	return job
}

func terminalEventCount(t *testing.T, database *sql.DB, jobID, runID int64) int {
	t.Helper()
	var n int
	if err := database.QueryRow(
		`SELECT COUNT(*) FROM job_lifecycle_events WHERE job_id = ? AND attempt_id = ? AND event_kind = 'job.terminal'`,
		jobID, runID).Scan(&n); err != nil {
		t.Fatalf("count terminal events: %v", err)
	}
	return n
}

func TestCanceledMarkerOnlyCompletionKeepsAuthoritativeBackfillEligible(t *testing.T) {
	database := SetupTestDB(t)
	jobID, runID, _ := seedRentalAttempt(t, database)
	cancelAt := requestedCancelAt(t, database, jobID)
	closeWithHistoricalCancelBookkeeping(t, database, jobID, StatusCanceled)
	events := terminalEventCount(t, database, jobID, runID)
	if _, err := RecordCloudJobCompletionWithTransition(database, jobID, 143, 0, 0, "", "", time.Time{}, runID); err != nil {
		t.Fatalf("marker-only completion: %v", err)
	}
	marker := readStopAttemptFacts(t, database, runID)
	if !marker.exitCode.Valid || marker.exitCode.Int64 != 143 || marker.lastSynced.Valid {
		t.Fatalf("marker-only evidence = %+v", marker)
	}
	if needed, err := NeedsCloudCompletionBackfill(database, jobID); err != nil || !needed {
		t.Fatalf("marker-only cancellation was settled before its authoritative times: needed=%v err=%v", needed, err)
	}
	start, end := cancelAt+60, cancelAt+95
	if _, err := RecordCloudJobCompletionWithTransition(database, jobID, 137, start, end, "", "", time.Time{}, runID); !errors.Is(err, ErrCloudCompletionChronologyConflict) {
		t.Fatalf("conflicting marker exit was accepted: %v", err)
	}
	if conflicting := readStopAttemptFacts(t, database, runID); conflicting != marker {
		t.Fatalf("conflicting exit changed the attempt: before=%+v after=%+v", marker, conflicting)
	}
	if _, err := RecordCloudJobCompletionWithTransition(database, jobID, 143, start, end, "", "", time.Time{}, runID); err != nil {
		t.Fatalf("authoritative completion after the marker: %v", err)
	}
	observed := readStopAttemptFacts(t, database, runID)
	if observed.status != StatusCanceled || observed.startTime != validInt(start) ||
		observed.endTime != validInt(end) || observed.exitCode != validInt(143) ||
		observed.lastSynced != (sql.NullString{String: StatusCanceled, Valid: true}) {
		t.Fatalf("authoritative canceled execution evidence = %+v", observed)
	}
	if needed, err := NeedsCloudCompletionBackfill(database, jobID); err != nil || needed {
		t.Fatalf("authoritative times did not settle the backfill: needed=%v err=%v", needed, err)
	}
	if after := terminalEventCount(t, database, jobID, runID); after != events {
		t.Fatalf("metadata backfill emitted a second terminal transition: before=%d after=%d", events, after)
	}
}

// The original WB303 shape: a request-time end written by cancel
// bookkeeping, and the instance's start after it. The canonical writer used
// to refuse that report (start after recorded end); it now records the
// attempt's own start, interrupted exit and real end while the cancel stays
// the job's authoritative intent.
func TestRecordCloudJobCompletion_ReplacesHistoricalSyntheticCancelEnd(t *testing.T) {
	database := SetupTestDB(t)
	jobID, runID, launchID := seedRentalAttempt(t, database)
	cancelAt := requestedCancelAt(t, database, jobID)
	closeWithHistoricalCancelBookkeeping(t, database, jobID, StatusCanceled)
	before := readStopAttemptFacts(t, database, runID)
	if before.status != StatusCanceled || !before.endTime.Valid || before.exitCode.Valid {
		t.Fatalf("seed = %+v, want historical synthetic cancel end", before)
	}
	events := terminalEventCount(t, database, jobID, runID)
	if needs, err := NeedsCloudCompletionBackfill(database, jobID); err != nil || !needs {
		t.Fatalf("NeedsCloudCompletionBackfill = %v (err %v), want true for bookkeeping with no exit", needs, err)
	}

	start, end := before.endTime.Int64+60, before.endTime.Int64+95
	res, err := RecordCloudJobCompletionWithTransition(database, jobID, 143, start, end, "", "", time.Time{}, runID)
	if err != nil {
		t.Fatalf("RecordCloudJobCompletion: %v", err)
	}
	if !res.StopEvidenceApplied || res.Transitioned || res.LaunchID != launchID {
		t.Fatalf("result = %+v, want stop evidence applied on launch %d without a terminal transition", res, launchID)
	}
	got := readStopAttemptFacts(t, database, runID)
	want := stopAttemptFacts{
		status:     StatusCanceled,
		startTime:  validInt(start),
		endTime:    validInt(end),
		exitCode:   validInt(143),
		outcome:    sql.NullString{String: AttemptOutcomeCancelled, Valid: true},
		lastSynced: sql.NullString{String: StatusCanceled, Valid: true},
		launchID:   validInt(launchID),
	}
	if got != want {
		t.Fatalf("attempt facts = %+v, want %+v", got, want)
	}
	job := requireJobReads(t, database, jobID, StatusCanceled)
	if job.StartTime != start || job.ExitCode == nil || *job.ExitCode != 143 {
		t.Fatalf("job view start=%d exit=%v, want the reported interrupted run", job.StartTime, job.ExitCode)
	}
	if at, ok, _ := CancelRequestedAt(database, jobID); !ok || at.Unix() != cancelAt {
		t.Fatalf("cancel time = %v (ok=%v), want original %d", at, ok, cancelAt)
	}
	if needs, err := NeedsCloudCompletionBackfill(database, jobID); err != nil || needs {
		t.Fatalf("NeedsCloudCompletionBackfill = %v (err %v), want false once the exit is recorded", needs, err)
	}
	if after := terminalEventCount(t, database, jobID, runID); after != events {
		t.Fatalf("terminal events = %d, want %d: correcting bookkeeping is not a second terminal transition", after, events)
	}

	// Duplicate completion: a replay of the same report is a same-status
	// no-op, neither re-applied as a correction nor re-statused failed.
	res, err = RecordCloudJobCompletionWithTransition(database, jobID, 143, start, end, "", "", time.Time{}, runID)
	if err != nil {
		t.Fatalf("replayed completion: %v", err)
	}
	if res.StopEvidenceApplied || res.Transitioned {
		t.Fatalf("replay result = %+v, want neither a correction nor a transition", res)
	}
	if replayed := readStopAttemptFacts(t, database, runID); replayed != want {
		t.Fatalf("replay changed attempt facts = %+v, want %+v", replayed, want)
	}
	if after := terminalEventCount(t, database, jobID, runID); after != events {
		t.Fatalf("terminal events after replay = %d, want %d", after, events)
	}
}

// Running before the local cancel observation: the start precedes the
// request, the bookkeeping end follows it, the real end follows that.
func TestRecordCloudJobCompletion_ReplacesSyntheticEndForRunStartedBeforeCancel(t *testing.T) {
	database := SetupTestDB(t)
	jobID, runID, _ := seedRentalAttempt(t, database)
	requestedCancelAt(t, database, jobID)
	closeWithHistoricalCancelBookkeeping(t, database, jobID, StatusCanceled)
	synthetic := readStopAttemptFacts(t, database, runID).endTime.Int64

	start, end := synthetic-600, synthetic+20
	res, err := RecordCloudJobCompletionWithTransition(database, jobID, 143, start, end, "", "", time.Time{}, runID)
	if err != nil {
		t.Fatalf("RecordCloudJobCompletion: %v", err)
	}
	if !res.StopEvidenceApplied {
		t.Fatalf("result = %+v, want the bookkeeping replaced", res)
	}
	got := readStopAttemptFacts(t, database, runID)
	if got.status != StatusCanceled || got.startTime != validInt(start) || got.endTime != validInt(end) || got.exitCode != validInt(143) {
		t.Fatalf("attempt facts = %+v, want canceled with start %d end %d exit 143", got, start, end)
	}
	requireJobReads(t, database, jobID, StatusCanceled)
}

// Launch teardown closed the canceled attempt with its own clock; the
// interrupted completion that arrives later is the attempt's real end.
func TestRecordCloudJobCompletion_ReplacesTeardownClosedCanceledAttempt(t *testing.T) {
	database := SetupTestDB(t)
	jobID, runID, launchID := seedRentalAttempt(t, database)
	requestedCancelAt(t, database, jobID)
	if _, err := ApplyLaunchTerminalTransition(database, launchID, LaunchTerminalTransition{
		Status:            LaunchStatusCancelled,
		TerminationReason: TerminationReasonCancelled,
		ResetJobs:         true,
		AttemptOutcome:    AttemptOutcomeCancelled,
	}); err != nil {
		t.Fatalf("ApplyLaunchTerminalTransition: %v", err)
	}
	closed := readStopAttemptFacts(t, database, runID)
	if closed.status != StatusCanceled || !closed.endTime.Valid || closed.exitCode.Valid ||
		closed.outcome != (sql.NullString{String: AttemptOutcomeCancelled, Valid: true}) {
		t.Fatalf("teardown seed = %+v, want canceled teardown closure with no exit", closed)
	}

	start, end := closed.endTime.Int64+5, closed.endTime.Int64+40
	res, err := RecordCloudJobCompletionWithTransition(database, jobID, 143, start, end, "", "", time.Time{}, runID)
	if err != nil {
		t.Fatalf("RecordCloudJobCompletion: %v", err)
	}
	if !res.StopEvidenceApplied || res.LaunchID != launchID {
		t.Fatalf("result = %+v, want stop evidence applied on launch %d", res, launchID)
	}
	got := readStopAttemptFacts(t, database, runID)
	if got.status != StatusCanceled || got.startTime != validInt(start) || got.endTime != validInt(end) || got.exitCode != validInt(143) {
		t.Fatalf("attempt facts = %+v, want canceled with start %d end %d exit 143", got, start, end)
	}
	requireJobReads(t, database, jobID, StatusCanceled)
}

// Kill intent carries its own request time; bookkeeping at or after it is
// replaceable, and the killed status survives the interrupted exit.
func TestRecordCloudJobCompletion_ReplacesKillBookkeeping(t *testing.T) {
	database := SetupTestDB(t)
	jobID, runID, _ := seedRentalAttempt(t, database)
	killedAt := time.Now().Add(-time.Minute).Unix()
	if err := SetKillRequestedStatus(database, jobID, "session:test", "stalled", killedAt); err != nil {
		t.Fatalf("SetKillRequestedStatus: %v", err)
	}
	closeWithHistoricalCancelBookkeeping(t, database, jobID, StatusKilled)
	synthetic := readStopAttemptFacts(t, database, runID).endTime.Int64

	start, end := synthetic+30, synthetic+31
	res, err := RecordCloudJobCompletionWithTransition(database, jobID, 137, start, end, "", "", time.Time{}, runID)
	if err != nil {
		t.Fatalf("RecordCloudJobCompletion: %v", err)
	}
	if !res.StopEvidenceApplied {
		t.Fatalf("result = %+v, want the kill bookkeeping replaced", res)
	}
	got := readStopAttemptFacts(t, database, runID)
	if got.status != StatusKilled || got.endTime != validInt(end) || got.exitCode != validInt(137) ||
		got.lastSynced != (sql.NullString{String: StatusKilled, Valid: true}) {
		t.Fatalf("attempt facts = %+v, want killed with end %d exit 137", got, end)
	}
	requireJobReads(t, database, jobID, StatusKilled)
	attribution, err := JobKillAttributionForJob(database, jobID)
	if err != nil || attribution.KilledAt == nil || *attribution.KilledAt != killedAt || attribution.Actor != "session:test" {
		t.Fatalf("kill attribution = %+v (err %v), want the original request", attribution, err)
	}
	if needs, err := NeedsCloudCompletionBackfill(database, jobID); err != nil || needs {
		t.Fatalf("NeedsCloudCompletionBackfill = %v (err %v), want false", needs, err)
	}
}

// A run that actually finished records its observed success on the attempt;
// the job still reads canceled because the cancel is the user's intent.
func TestRecordCloudJobCompletion_SuccessfulRunOverCancelBookkeepingKeepsIntent(t *testing.T) {
	database := SetupTestDB(t)
	jobID, runID, _ := seedRentalAttempt(t, database)
	requestedCancelAt(t, database, jobID)
	closeWithHistoricalCancelBookkeeping(t, database, jobID, StatusCanceled)
	synthetic := readStopAttemptFacts(t, database, runID).endTime.Int64

	start, end := synthetic+10, synthetic+70
	res, err := RecordCloudJobCompletionWithTransition(database, jobID, 0, start, end, "", "", time.Time{}, runID)
	if err != nil {
		t.Fatalf("RecordCloudJobCompletion: %v", err)
	}
	if !res.StopEvidenceApplied || res.Transitioned {
		t.Fatalf("result = %+v, want correction without a terminal transition", res)
	}
	got := readStopAttemptFacts(t, database, runID)
	if got.status != StatusCompleted || got.exitCode != validInt(0) || got.endTime != validInt(end) ||
		got.outcome != (sql.NullString{String: AttemptOutcomeCompleted, Valid: true}) {
		t.Fatalf("attempt facts = %+v, want the observed completion", got)
	}
	requireJobReads(t, database, jobID, StatusCanceled)

	// Duplicate completion stays consistent.
	if _, err := RecordCloudJobCompletionWithTransition(database, jobID, 0, start, end, "", "", time.Time{}, runID); err != nil {
		t.Fatalf("replayed completion: %v", err)
	}
	if replayed := readStopAttemptFacts(t, database, runID); replayed != got {
		t.Fatalf("replay changed facts = %+v, want %+v", replayed, got)
	}
}

// Every refusal around the correction: identity, provenance, an observed
// exit, and the report's own chronology. The general chronology refusal still
// applies and nothing is stamped.
func TestRecordCloudJobCompletion_StopCorrectionRefusals(t *testing.T) {
	type seeded struct {
		jobID, runID int64
		end          int64
	}
	for _, tc := range []struct {
		name string
		seed func(t *testing.T, database *sql.DB) seeded
		// report returns the completion to apply and the runID to address.
		report  func(s seeded) (runID int64, exit int, start, end int64)
		wantErr error
	}{
		{
			name: "no stop intent",
			seed: func(t *testing.T, database *sql.DB) seeded {
				jobID, runID, _ := seedRentalAttempt(t, database)
				closeWithHistoricalCancelBookkeeping(t, database, jobID, StatusCanceled)
				return seeded{jobID, runID, readStopAttemptFacts(t, database, runID).endTime.Int64}
			},
			report:  func(s seeded) (int64, int, int64, int64) { return s.runID, 143, s.end + 60, s.end + 90 },
			wantErr: ErrCloudCompletionChronologyConflict,
		},
		{
			name: "recorded end precedes the cancel request",
			seed: func(t *testing.T, database *sql.DB) seeded {
				jobID, runID, _ := seedRentalAttempt(t, database)
				cancelAt := requestedCancelAt(t, database, jobID)
				if _, err := database.Exec(`UPDATE job_attempts SET status = ?, end_time = ? WHERE id = ?`,
					StatusCanceled, cancelAt-3600, runID); err != nil {
					t.Fatalf("seed earlier end: %v", err)
				}
				return seeded{jobID, runID, cancelAt - 3600}
			},
			report:  func(s seeded) (int64, int, int64, int64) { return s.runID, 143, s.end + 60, s.end + 90 },
			wantErr: ErrCloudCompletionChronologyConflict,
		},
		{
			name: "genuinely observed exit",
			seed: func(t *testing.T, database *sql.DB) seeded {
				jobID, runID, _ := seedRentalAttempt(t, database)
				cancelAt := requestedCancelAt(t, database, jobID)
				if _, err := RecordCloudJobCompletion(database, jobID, 143, cancelAt-100, cancelAt+5, "", KillReasonUserKill, time.Time{}, runID); err != nil {
					t.Fatalf("observe exit: %v", err)
				}
				return seeded{jobID, runID, cancelAt + 5}
			},
			report:  func(s seeded) (int64, int, int64, int64) { return s.runID, 1, s.end + 60, s.end + 90 },
			wantErr: ErrCloudCompletionChronologyConflict,
		},
		{
			name: "superseded decision is not stop bookkeeping",
			seed: func(t *testing.T, database *sql.DB) seeded {
				jobID, runID, _ := seedRentalAttempt(t, database)
				requestedCancelAt(t, database, jobID)
				closeWithHistoricalCancelBookkeeping(t, database, jobID, StatusCanceled)
				if _, err := database.Exec(`UPDATE job_attempts SET cloud_outcome = ? WHERE id = ?`, AttemptOutcomeSuperseded, runID); err != nil {
					t.Fatalf("seed superseded: %v", err)
				}
				return seeded{jobID, runID, readStopAttemptFacts(t, database, runID).endTime.Int64}
			},
			report:  func(s seeded) (int64, int, int64, int64) { return s.runID, 143, s.end + 60, s.end + 90 },
			wantErr: ErrCloudCompletionChronologyConflict,
		},
		{
			name: "report ends before it starts",
			seed: func(t *testing.T, database *sql.DB) seeded {
				jobID, runID, _ := seedRentalAttempt(t, database)
				requestedCancelAt(t, database, jobID)
				closeWithHistoricalCancelBookkeeping(t, database, jobID, StatusCanceled)
				return seeded{jobID, runID, readStopAttemptFacts(t, database, runID).endTime.Int64}
			},
			report:  func(s seeded) (int64, int, int64, int64) { return s.runID, 143, s.end + 90, s.end + 60 },
			wantErr: ErrCloudCompletionChronologyConflict,
		},
		{
			name: "report ends before the attempt's observed start",
			seed: func(t *testing.T, database *sql.DB) seeded {
				jobID, runID, _ := seedRentalAttempt(t, database)
				requestedCancelAt(t, database, jobID)
				closeWithHistoricalCancelBookkeeping(t, database, jobID, StatusCanceled)
				end := readStopAttemptFacts(t, database, runID).endTime.Int64
				if _, err := database.Exec(`UPDATE job_attempts SET start_time = ? WHERE id = ?`, end+100, runID); err != nil {
					t.Fatalf("seed observed start: %v", err)
				}
				return seeded{jobID, runID, end}
			},
			report:  func(s seeded) (int64, int, int64, int64) { return s.runID, 143, s.end + 10, s.end + 50 },
			wantErr: ErrCloudCompletionChronologyConflict,
		},
		{
			name: "wrong run",
			seed: func(t *testing.T, database *sql.DB) seeded {
				jobID, runID, _ := seedRentalAttempt(t, database)
				requestedCancelAt(t, database, jobID)
				closeWithHistoricalCancelBookkeeping(t, database, jobID, StatusCanceled)
				return seeded{jobID, runID, readStopAttemptFacts(t, database, runID).endTime.Int64}
			},
			// A run id that is not this job's attempt.
			report:  func(s seeded) (int64, int, int64, int64) { return s.runID + 1000, 143, s.end + 60, s.end + 90 },
			wantErr: ErrCloudCompletionAttemptNotFound,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := SetupTestDB(t)
			s := tc.seed(t, database)
			before := readStopAttemptFacts(t, database, s.runID)
			runID, exit, start, end := tc.report(s)
			res, err := RecordCloudJobCompletionWithTransition(database, s.jobID, exit, start, end, "", "", time.Time{}, runID)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("error = %v, want %v", err, tc.wantErr)
			}
			if res.StopEvidenceApplied {
				t.Fatalf("result = %+v, want no correction", res)
			}
			if after := readStopAttemptFacts(t, database, s.runID); after != before {
				t.Fatalf("attempt facts changed:\nbefore %+v\nafter  %+v", before, after)
			}
		})
	}
}

// Evidence for another job's attempt never lands on this attempt, even when
// both carry identical stop bookkeeping.
func TestRecordCloudJobCompletion_StopCorrectionBindsOnlyToExactAttempt(t *testing.T) {
	database := SetupTestDB(t)
	jobA, runA, _ := seedRentalAttempt(t, database)
	jobB, runB, _ := seedRentalAttempt(t, database)
	for _, jobID := range []int64{jobA, jobB} {
		requestedCancelAt(t, database, jobID)
		closeWithHistoricalCancelBookkeeping(t, database, jobID, StatusCanceled)
	}
	beforeB := readStopAttemptFacts(t, database, runB)
	end := readStopAttemptFacts(t, database, runA).endTime.Int64

	// B's run id under A's job id is not an attempt of A.
	if _, err := RecordCloudJobCompletion(database, jobA, 143, end+60, end+90, "", "", time.Time{}, runB); !errors.Is(err, ErrCloudCompletionAttemptNotFound) {
		t.Fatalf("cross-job completion error = %v, want ErrCloudCompletionAttemptNotFound", err)
	}
	if got := readStopAttemptFacts(t, database, runB); got != beforeB {
		t.Fatalf("job B attempt changed by job A's report: %+v", got)
	}
	if got := readStopAttemptFacts(t, database, runA); got.exitCode.Valid {
		t.Fatalf("job A attempt stamped by a mis-addressed report: %+v", got)
	}
}

// The undispatched local close is fenced on custody inside the write: once an
// instance holds the attempt, a stop cannot close it.
func TestCloseUndispatchedAttemptForStop_RefusesRentalCustody(t *testing.T) {
	database := SetupTestDB(t)
	jobID, runID, launchID := seedRentalAttempt(t, database)
	custody, err := StopCustodyForJob(database, jobID)
	if err != nil {
		t.Fatalf("StopCustodyForJob: %v", err)
	}
	if custody.AttemptID != runID || custody.LaunchID != launchID || !custody.MayHaveExecuted() {
		t.Fatalf("custody = %+v, want attempt %d on launch %d", custody, runID, launchID)
	}
	before := readStopAttemptFacts(t, database, runID)
	if err := CloseUndispatchedAttemptForStop(database, jobID, StatusCanceled); !errors.Is(err, ErrStopNotUndispatched) {
		t.Fatalf("CloseUndispatchedAttemptForStop error = %v, want ErrStopNotUndispatched", err)
	}
	if after := readStopAttemptFacts(t, database, runID); after != before {
		t.Fatalf("attempt facts changed: %+v -> %+v", before, after)
	}

	// The same holds for an observed start without any launch binding.
	if _, err := database.Exec(`UPDATE job_attempts SET launch_id = NULL, start_time = ? WHERE id = ?`, time.Now().Unix(), runID); err != nil {
		t.Fatalf("rebind as started hostless: %v", err)
	}
	if custody, err := StopCustodyForJob(database, jobID); err != nil || !custody.Started || custody.LaunchID != launchID || !custody.MayHaveExecuted() {
		t.Fatalf("custody = %+v (err %v), want the observed start and retained rental target", custody, err)
	}
	if err := CloseUndispatchedAttemptForStop(database, jobID, StatusKilled); !errors.Is(err, ErrStopNotUndispatched) {
		t.Fatalf("started attempt close error = %v, want ErrStopNotUndispatched", err)
	}

	// A separate attempt that was never assigned or started closes locally.
	undispatchedJob, err := RecordQueued(database, "", t.TempDir(), "echo pending", "undispatched")
	if err != nil {
		t.Fatal(err)
	}
	undispatchedRun, err := CreateAttempt(database, undispatchedJob, "", nil, StatusQueued)
	if err != nil {
		t.Fatal(err)
	}
	if err := CloseUndispatchedAttemptForStop(database, undispatchedJob, StatusCanceled); err != nil {
		t.Fatalf("undispatched close: %v", err)
	}
	closed := readStopAttemptFacts(t, database, undispatchedRun)
	if closed.status != StatusCanceled || !closed.endTime.Valid || closed.startTime.Valid || closed.exitCode.Valid {
		t.Fatalf("undispatched attempt = %+v, want closed canceled with no start/exit", closed)
	}
}
