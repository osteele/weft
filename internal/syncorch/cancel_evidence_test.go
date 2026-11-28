package syncorch

import (
	"database/sql"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/r2keys"
)

// wb303 at the sync boundary: a cancel recorded against a rental is operator
// intent, and what the instance later reports about the same attempt —
// start, exit, end — must be read onto that attempt rather than settled away
// because the job already reads canceled.

// cancelEvidenceR2 is an in-memory S3 endpoint holding the objects a rental
// agent would have uploaded.
type cancelEvidenceR2 struct {
	objects map[string][]byte
}

func newCancelEvidenceR2(t *testing.T) (*cancelEvidenceR2, *r2.Client) {
	t.Helper()
	store := &cancelEvidenceR2{objects: map[string][]byte{}}
	modified := time.Now().UTC()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.Method == http.MethodGet && req.URL.Query().Get("list-type") == "2":
			w.Header().Set("Content-Type", "application/xml")
			fmt.Fprint(w, `<?xml version="1.0" encoding="UTF-8"?><ListBucketResult><Name>test-bucket</Name><IsTruncated>false</IsTruncated>`)
			prefix := "/test-bucket/" + req.URL.Query().Get("prefix")
			for key, body := range store.objects {
				if !strings.HasPrefix(key, prefix) {
					continue
				}
				fmt.Fprintf(w, "<Contents><Key>%s</Key><Size>%d</Size><LastModified>%s</LastModified></Contents>",
					strings.TrimPrefix(key, "/test-bucket/"), len(body), modified.Format(time.RFC3339))
			}
			fmt.Fprint(w, "</ListBucketResult>")
		case req.Method == http.MethodHead:
			if _, ok := store.objects[req.URL.Path]; ok {
				w.Header().Set("ETag", `"present"`)
				w.Header().Set("Content-Length", "0")
				w.WriteHeader(http.StatusOK)
				return
			}
			http.NotFound(w, req)
		case req.Method == http.MethodGet && store.objects[req.URL.Path] != nil:
			body := store.objects[req.URL.Path]
			w.Header().Set("Content-Length", strconv.Itoa(len(body)))
			w.Header().Set("Last-Modified", modified.Format(http.TimeFormat))
			_, _ = w.Write(body)
		case req.Method == http.MethodPut:
			store.objects[req.URL.Path] = []byte{}
			w.Header().Set("ETag", `"put"`)
			w.WriteHeader(http.StatusOK)
		case req.Method == http.MethodDelete:
			delete(store.objects, req.URL.Path)
			w.WriteHeader(http.StatusNoContent)
		default:
			http.NotFound(w, req)
		}
	}))
	t.Cleanup(server.Close)
	client, err := r2.New(r2.Config{Endpoint: server.URL, Bucket: "test-bucket", AccessKeyID: "access", SecretAccessKey: "secret"})
	if err != nil {
		t.Fatal(err)
	}
	return store, client
}

func (s *cancelEvidenceR2) put(key string, body []byte) {
	s.objects["/test-bucket/"+key] = body
}

func (s *cancelEvidenceR2) putCompletion(t *testing.T, jobID, runID int64, marker db.CompletionMarker) {
	t.Helper()
	marker.RunID = runID
	body, err := db.EncodeJobCompletionMarker(marker)
	if err != nil {
		t.Fatalf("EncodeJobCompletionMarker: %v", err)
	}
	s.put(r2keys.JobAttemptComplete(jobID, runID), body)
}

type canceledAttemptFacts struct {
	status    string
	startTime sql.NullInt64
	endTime   sql.NullInt64
	exitCode  sql.NullInt64
}

func readCanceledAttemptFacts(t *testing.T, database *sql.DB, runID int64) canceledAttemptFacts {
	t.Helper()
	var got canceledAttemptFacts
	if err := database.QueryRow(
		`SELECT status, start_time, end_time, exit_code FROM job_attempts WHERE id = ?`, runID,
	).Scan(&got.status, &got.startTime, &got.endTime, &got.exitCode); err != nil {
		t.Fatalf("read attempt %d: %v", runID, err)
	}
	return got
}

// cancelQueuedRentalJob records the cancel the way ops.CancelQueuedJob does
// for a job on a live rental: intent only, attempt untouched.
func cancelQueuedRentalJob(t *testing.T, database *sql.DB, jobID int64) int64 {
	t.Helper()
	if err := db.SetRequestedStatus(database, jobID, db.StatusCanceled); err != nil {
		t.Fatalf("SetRequestedStatus: %v", err)
	}
	at, ok, err := db.CancelRequestedAt(database, jobID)
	if err != nil || !ok {
		t.Fatalf("cancel time: recorded=%v err=%v", ok, err)
	}
	return at.Unix()
}

func requireJobStillCanceled(t *testing.T, database *sql.DB, jobID, cancelAt int64) {
	t.Helper()
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job.EffectiveStatus() != db.StatusCanceled || job.IsUnplacedQueued() {
		t.Fatalf("job status = %s (unplaced queued=%v), want canceled and not dispatchable",
			job.EffectiveStatus(), job.IsUnplacedQueued())
	}
	at, ok, err := db.CancelRequestedAt(database, jobID)
	if err != nil || !ok || at.Unix() != cancelAt {
		t.Fatalf("cancel time = %v (recorded=%v err=%v), want original %d", at, ok, err, cancelAt)
	}
}

// The incident shape: the rental had already started the job the local DB
// still showed as queued; removing it emptied the launch, the launch was torn
// down, and the agent's interrupted completion landed in R2 afterwards. A
// targeted sync must record that partial run on the canceled attempt instead
// of settling the marker and draining its results unread.
func TestTargetedSyncReadsInterruptedCompletionAfterCancelTeardown(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, runID := createPlacedCloudJob(t, database, db.LaunchStatusRunning)
	job, err := db.GetJobByID(database, jobID)
	if err != nil || job.LaunchID == nil {
		t.Fatalf("seed job: %+v err=%v", job, err)
	}
	launchID := *job.LaunchID
	cancelAt := cancelQueuedRentalJob(t, database, jobID)

	if _, err := db.ApplyLaunchTerminalTransition(database, launchID, db.LaunchTerminalTransition{
		Status:            db.LaunchStatusCancelled,
		TerminationReason: db.TerminationReasonCancelled,
		ResetJobs:         true,
		AttemptOutcome:    db.AttemptOutcomeCancelled,
	}); err != nil {
		t.Fatalf("ApplyLaunchTerminalTransition: %v", err)
	}
	if closed := readCanceledAttemptFacts(t, database, runID); closed.status != db.StatusCanceled || closed.exitCode.Valid {
		t.Fatalf("teardown left attempt %+v, want canceled with no exit", closed)
	}

	store, client := newCancelEvidenceR2(t)
	start, end := cancelAt-300, cancelAt+1
	store.putCompletion(t, jobID, runID, db.CompletionMarker{ExitCode: 143, StartTime: start, EndTime: end})

	if updated := SyncTargetedCloudJobResultsWithClient(t.Context(), database, client, []int64{jobID}, false); updated != 1 {
		t.Fatalf("targeted sync updated %d jobs, want the canceled job's completion read", updated)
	}
	got := readCanceledAttemptFacts(t, database, runID)
	if got.startTime != (sql.NullInt64{Int64: start, Valid: true}) ||
		got.endTime != (sql.NullInt64{Int64: end, Valid: true}) ||
		got.exitCode != (sql.NullInt64{Int64: 143, Valid: true}) {
		t.Fatalf("attempt facts = %+v, want the reported start %d end %d exit 143", got, start, end)
	}
	if got.status == db.StatusCompleted {
		t.Fatalf("interrupted run recorded as %s", got.status)
	}
	requireJobStillCanceled(t, database, jobID, cancelAt)
}

// While the cancel is outstanding on a live rental, the routine sync keeps
// reading the exact attempt: a post-cancel start reaches the stop sweep, and
// the stop's completion closes the attempt with its own facts.
func TestRoutineSyncReadsStartAndCompletionOfOpenCanceledRentalAttempt(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, runID := createPlacedCloudJob(t, database, db.LaunchStatusRunning)
	cancelAt := cancelQueuedRentalJob(t, database, jobID)

	candidates, err := listCloudAttemptSyncCandidates(database, time.Now())
	if err != nil {
		t.Fatalf("listCloudAttemptSyncCandidates: %v", err)
	}
	var candidate *cloudAttemptSyncCandidate
	for i := range candidates {
		if candidates[i].JobID == jobID {
			candidate = &candidates[i]
		}
	}
	if candidate == nil || candidate.RunID != runID || !candidate.awaitsStartedMarker() {
		t.Fatalf("routine candidate for open canceled attempt = %+v, want run %d awaiting its start", candidate, runID)
	}

	store, client := newCancelEvidenceR2(t)
	start := cancelAt + 60
	store.put(r2keys.JobAttemptStarted(jobID, runID), []byte(strconv.FormatInt(start, 10)))

	if updated, _ := syncCurrentCloudJobResults(t.Context(), database, client, false); updated != 1 {
		t.Fatalf("start sweep updated %d jobs, want 1", updated)
	}
	if got := readCanceledAttemptFacts(t, database, runID); got.startTime != (sql.NullInt64{Int64: start, Valid: true}) || got.endTime.Valid {
		t.Fatalf("attempt facts after start = %+v, want open with start %d", got, start)
	}
	requireJobStillCanceled(t, database, jobID, cancelAt)
	starts, err := db.JobsStartedAfterCancel(database)
	if err != nil {
		t.Fatalf("JobsStartedAfterCancel: %v", err)
	}
	sweepable := false
	for _, s := range starts {
		sweepable = sweepable || (s.JobID == jobID && s.AttemptID == runID)
	}
	if !sweepable {
		t.Fatalf("observed post-cancel start of job %d not visible to the stop sweep: %+v", jobID, starts)
	}

	end := start + 30
	store.putCompletion(t, jobID, runID, db.CompletionMarker{ExitCode: 143, StartTime: start, EndTime: end, KillReason: db.KillReasonUserKill})
	if updated, _ := syncCurrentCloudJobResults(t.Context(), database, client, false); updated != 1 {
		t.Fatalf("completion sweep updated %d jobs, want 1", updated)
	}
	got := readCanceledAttemptFacts(t, database, runID)
	if got.startTime != (sql.NullInt64{Int64: start, Valid: true}) ||
		got.endTime != (sql.NullInt64{Int64: end, Valid: true}) ||
		got.exitCode != (sql.NullInt64{Int64: 143, Valid: true}) {
		t.Fatalf("attempt facts after completion = %+v, want start %d end %d exit 143", got, start, end)
	}
	if got.status == db.StatusCompleted {
		t.Fatalf("stopped run recorded as %s", got.status)
	}
	requireJobStillCanceled(t, database, jobID, cancelAt)

	candidates, err = listCloudAttemptSyncCandidates(database, time.Now())
	if err != nil {
		t.Fatalf("listCloudAttemptSyncCandidates: %v", err)
	}
	for _, c := range candidates {
		if c.JobID == jobID {
			t.Fatalf("closed canceled attempt still a routine candidate: %+v", c)
		}
	}
}

// closeWithCancelBookkeeping reproduces the pre-fix cancel routes: canceled
// attempt status with a request-time end and no exit.
func closeWithCancelBookkeeping(t *testing.T, database *sql.DB, jobID int64) int64 {
	t.Helper()
	if err := db.UpdateStatusAndLastSynced(database, jobID, db.StatusCanceled); err != nil {
		t.Fatalf("UpdateStatusAndLastSynced(canceled): %v", err)
	}
	var end int64
	if err := database.QueryRow(
		`SELECT end_time FROM job_attempts WHERE job_id = ? AND status = ? ORDER BY id DESC LIMIT 1`,
		jobID, db.StatusCanceled).Scan(&end); err != nil {
		t.Fatalf("read bookkeeping end: %v", err)
	}
	return end
}

func routineCandidate(t *testing.T, database *sql.DB, jobID int64) *cloudAttemptSyncCandidate {
	t.Helper()
	candidates, err := listCloudAttemptSyncCandidates(database, time.Now())
	if err != nil {
		t.Fatalf("listCloudAttemptSyncCandidates: %v", err)
	}
	for i := range candidates {
		if candidates[i].JobID == jobID {
			return &candidates[i]
		}
	}
	return nil
}

// Canceled attempts that still owe their own exit — open on an ended rental,
// closed by request-time bookkeeping, or closed by teardown (whose launch the
// view hides) — stay routine candidates within the routine lookback. A
// recorded exit settles them, and rows outside the lookback are left to the
// explicit repair and targeted syncs rather than swept every pass.
func TestRoutineSyncCandidatesTrackCanceledAttemptsAwaitingEvidence(t *testing.T) {
	database := db.SetupTestDB(t)

	syntheticID, syntheticRun := createPlacedCloudJob(t, database, db.LaunchStatusRunning)
	cancelQueuedRentalJob(t, database, syntheticID)
	closeWithCancelBookkeeping(t, database, syntheticID)

	teardownID, teardownRun := createPlacedCloudJob(t, database, db.LaunchStatusRunning)
	cancelQueuedRentalJob(t, database, teardownID)
	teardownJob, err := db.GetJobByID(database, teardownID)
	if err != nil || teardownJob.LaunchID == nil {
		t.Fatalf("seed teardown job: %+v err=%v", teardownJob, err)
	}
	if _, err := db.ApplyLaunchTerminalTransition(database, *teardownJob.LaunchID, db.LaunchTerminalTransition{
		Status: db.LaunchStatusCancelled, TerminationReason: db.TerminationReasonCancelled,
		ResetJobs: true, AttemptOutcome: db.AttemptOutcomeCancelled,
	}); err != nil {
		t.Fatalf("ApplyLaunchTerminalTransition: %v", err)
	}

	endedOpenID, endedOpenRun := createPlacedCloudJob(t, database, db.LaunchStatusCompleted)
	cancelQueuedRentalJob(t, database, endedOpenID)

	recordedID, recordedRun := createPlacedCloudJob(t, database, db.LaunchStatusRunning)
	recordedCancel := cancelQueuedRentalJob(t, database, recordedID)
	if _, err := db.RecordCloudJobCompletion(database, recordedID, 143, recordedCancel-60, recordedCancel+1, "", db.KillReasonUserKill, time.Time{}, recordedRun); err != nil {
		t.Fatalf("record observed exit: %v", err)
	}

	staleID, staleRun := createPlacedCloudJob(t, database, db.LaunchStatusCompleted)
	cancelQueuedRentalJob(t, database, staleID)
	closeWithCancelBookkeeping(t, database, staleID)
	old := time.Now().Add(-3 * routineCompletionBackfillLookback).Unix()
	var staleLaunchID int64
	if err := database.QueryRow(`SELECT launch_id FROM job_attempts WHERE id = ?`, staleRun).Scan(&staleLaunchID); err != nil || staleLaunchID <= 0 {
		t.Fatalf("seed stale attempt rental custody: launch=%d err=%v", staleLaunchID, err)
	}
	for _, stmt := range []struct {
		sql  string
		args []any
	}{
		{`UPDATE job_attempts SET end_time = ? WHERE id = ?`, []any{old, staleRun}},
		{`UPDATE jobs SET cancel_requested_at = ? WHERE id = ?`, []any{old - 10, staleID}},
		{`UPDATE launches SET created_at = ?, ended_at = ? WHERE id = ?`, []any{old - 100, old, staleLaunchID}},
	} {
		if _, err := database.Exec(stmt.sql, stmt.args...); err != nil {
			t.Fatalf("age stale row: %v", err)
		}
	}

	for _, want := range []struct {
		name         string
		jobID, runID int64
	}{
		{"request-time bookkeeping", syntheticID, syntheticRun},
		{"teardown closure", teardownID, teardownRun},
		{"open on ended rental", endedOpenID, endedOpenRun},
	} {
		c := routineCandidate(t, database, want.jobID)
		if c == nil || c.RunID != want.runID {
			t.Fatalf("%s: candidate = %+v, want run %d", want.name, c, want.runID)
		}
	}
	if c := routineCandidate(t, database, recordedID); c != nil {
		t.Fatalf("canceled attempt with a recorded exit is still a candidate: %+v", c)
	}
	if c := routineCandidate(t, database, staleID); c != nil {
		t.Fatalf("bookkeeping outside the routine lookback is a routine candidate: %+v", c)
	}
}

// The original wb303 shape through native routine sync: the cancel wrote a
// request-time end, the instance's start came after it, and the interrupted
// completion was settled unread. The exact attempt's own .complete marker is
// read again and replaces the bookkeeping; the cancel stays the job's intent.
func TestRoutineSyncReplacesHistoricalCancelEndFromSettledCompletion(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, runID := createPlacedCloudJob(t, database, db.LaunchStatusRunning)
	cancelAt := cancelQueuedRentalJob(t, database, jobID)
	synthetic := closeWithCancelBookkeeping(t, database, jobID)

	store, client := newCancelEvidenceR2(t)
	start, end := synthetic+60, synthetic+95
	store.putCompletion(t, jobID, runID, db.CompletionMarker{ExitCode: 143, StartTime: start, EndTime: end})
	store.put(r2keys.JobAttemptProcessed(jobID, runID), []byte{})

	if c := routineCandidate(t, database, jobID); c == nil || c.RunID != runID {
		t.Fatalf("candidate = %+v, want run %d", c, runID)
	}
	if updated, _ := syncCurrentCloudJobResults(t.Context(), database, client, false); updated != 1 {
		t.Fatalf("routine sync updated %d jobs, want the settled-unread completion read", updated)
	}
	got := readCanceledAttemptFacts(t, database, runID)
	want := canceledAttemptFacts{
		status:    db.StatusCanceled,
		startTime: sql.NullInt64{Int64: start, Valid: true},
		endTime:   sql.NullInt64{Int64: end, Valid: true},
		exitCode:  sql.NullInt64{Int64: 143, Valid: true},
	}
	if got != want {
		t.Fatalf("attempt facts = %+v, want %+v", got, want)
	}
	requireJobStillCanceled(t, database, jobID, cancelAt)

	// Settled now that the exit is recorded: no longer a candidate, and a
	// second pass changes nothing.
	if c := routineCandidate(t, database, jobID); c != nil {
		t.Fatalf("repaired attempt still a routine candidate: %+v", c)
	}
	if updated, _ := syncCurrentCloudJobResults(t.Context(), database, client, false); updated != 0 {
		t.Fatalf("second routine pass updated %d jobs, want 0", updated)
	}
	if again := readCanceledAttemptFacts(t, database, runID); again != want {
		t.Fatalf("second pass changed facts = %+v", again)
	}
}

// Targeted sync (the per-job display path) reaches a teardown-closed canceled
// attempt whose completion was settled unread, without any broad R2 sweep.
func TestTargetedSyncReadsSettledUnreadCompletionOfTeardownClosedAttempt(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, runID := createPlacedCloudJob(t, database, db.LaunchStatusRunning)
	job, err := db.GetJobByID(database, jobID)
	if err != nil || job.LaunchID == nil {
		t.Fatalf("seed job: %+v err=%v", job, err)
	}
	cancelAt := cancelQueuedRentalJob(t, database, jobID)
	if _, err := db.ApplyLaunchTerminalTransition(database, *job.LaunchID, db.LaunchTerminalTransition{
		Status: db.LaunchStatusCancelled, TerminationReason: db.TerminationReasonCancelled,
		ResetJobs: true, AttemptOutcome: db.AttemptOutcomeCancelled,
	}); err != nil {
		t.Fatalf("ApplyLaunchTerminalTransition: %v", err)
	}
	teardownEnd := readCanceledAttemptFacts(t, database, runID).endTime.Int64

	store, client := newCancelEvidenceR2(t)
	start, end := teardownEnd+3, teardownEnd+30 // started after the teardown clock
	store.putCompletion(t, jobID, runID, db.CompletionMarker{ExitCode: 143, StartTime: start, EndTime: end})
	store.put(r2keys.JobAttemptProcessed(jobID, runID), []byte{})

	if updated := SyncTargetedCloudJobResultsWithClient(t.Context(), database, client, []int64{jobID}, false); updated != 1 {
		t.Fatalf("targeted sync updated %d jobs, want 1", updated)
	}
	got := readCanceledAttemptFacts(t, database, runID)
	if got.status != db.StatusCanceled || got.startTime != (sql.NullInt64{Int64: start, Valid: true}) ||
		got.endTime != (sql.NullInt64{Int64: end, Valid: true}) || got.exitCode != (sql.NullInt64{Int64: 143, Valid: true}) {
		t.Fatalf("attempt facts = %+v, want canceled with start %d end %d exit 143", got, start, end)
	}
	requireJobStillCanceled(t, database, jobID, cancelAt)
}

// Evidence binds only to its own attempt: a marker at this attempt's key
// whose body names another run, and another run's marker, are both refused.
func TestSyncDoesNotBindStopEvidenceToAnotherRun(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, runID := createPlacedCloudJob(t, database, db.LaunchStatusRunning)
	cancelAt := cancelQueuedRentalJob(t, database, jobID)
	synthetic := closeWithCancelBookkeeping(t, database, jobID)
	before := readCanceledAttemptFacts(t, database, runID)

	store, client := newCancelEvidenceR2(t)
	otherRun := runID + 7
	mislabeled, err := db.EncodeJobCompletionMarker(db.CompletionMarker{
		RunID: otherRun, ExitCode: 143, StartTime: synthetic + 60, EndTime: synthetic + 90,
	})
	if err != nil {
		t.Fatalf("EncodeJobCompletionMarker: %v", err)
	}
	store.put(r2keys.JobAttemptComplete(jobID, runID), mislabeled)
	store.putCompletion(t, jobID, otherRun, db.CompletionMarker{ExitCode: 143, StartTime: synthetic + 60, EndTime: synthetic + 90})

	if updated, _ := syncCurrentCloudJobResults(t.Context(), database, client, false); updated != 0 {
		t.Fatalf("routine sync updated %d jobs from another run's evidence", updated)
	}
	if updated := SyncTargetedCloudJobResultsWithClient(t.Context(), database, client, []int64{jobID}, false); updated != 0 {
		t.Fatalf("targeted sync updated %d jobs from another run's evidence", updated)
	}
	if got := readCanceledAttemptFacts(t, database, runID); got != before {
		t.Fatalf("attempt facts = %+v, want untouched %+v", got, before)
	}
	requireJobStillCanceled(t, database, jobID, cancelAt)
}

// Once the attempt's own exit is recorded, a settled marker stays settled:
// the re-read exception is for attempts that still owe evidence only.
func TestSettledCompletionStaysSettledOnceExitRecorded(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, runID := createPlacedCloudJob(t, database, db.LaunchStatusRunning)
	cancelAt := cancelQueuedRentalJob(t, database, jobID)
	if _, err := db.RecordCloudJobCompletion(database, jobID, 143, cancelAt-60, cancelAt+2, "", db.KillReasonUserKill, time.Time{}, runID); err != nil {
		t.Fatalf("record observed exit: %v", err)
	}
	observed := readCanceledAttemptFacts(t, database, runID)

	store, client := newCancelEvidenceR2(t)
	store.putCompletion(t, jobID, runID, db.CompletionMarker{ExitCode: 0, StartTime: cancelAt + 100, EndTime: cancelAt + 200})
	store.put(r2keys.JobAttemptProcessed(jobID, runID), []byte{})

	if updated, _ := syncCurrentCloudJobResults(t.Context(), database, client, false); updated != 0 {
		t.Fatalf("routine sync updated %d jobs over a recorded exit", updated)
	}
	if updated := SyncTargetedCloudJobResultsWithClient(t.Context(), database, client, []int64{jobID}, false); updated != 0 {
		t.Fatalf("targeted sync updated %d jobs over a recorded exit", updated)
	}
	if got := readCanceledAttemptFacts(t, database, runID); got != observed {
		t.Fatalf("observed outcome rewritten: %+v -> %+v", observed, got)
	}
}
