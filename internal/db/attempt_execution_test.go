package db

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"
)

// TestPopulateAttemptExecutionsUsesSelectedPhysicalAttempt checks the
// consumer-visible projection: the worker-reported hostname and producer
// clocks surface only from the selected attempt's own runtime evidence —
// never from the requested placement target, the display host, or raw
// attempt columns — and a retry stays unknown until its own worker reports.
func TestPopulateAttemptExecutionsUsesSelectedPhysicalAttempt(t *testing.T) {
	database := setupTestDB(t)
	jobID, err := RecordQueued(database, "host-alpha", "/tmp/source", "true", "")
	if err != nil {
		t.Fatal(err)
	}
	attemptID, err := GetAuthoritativeAttemptID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	// The executing worker reports its own hostname; it is not the requested
	// inventory target ("host-alpha") and not the display host.
	const start, end int64 = 1700000000, 1700000019
	if ok, err := RecordAttemptRuntimeObservation(t.Context(), database, jobID, attemptID, AttemptRuntimeObservation{
		SchemaVersion: 1, Host: "gpu-worker-7.internal", StartTime: start, EndTime: end,
	}); err != nil || !ok {
		t.Fatalf("record worker runtime evidence: ok=%v err=%v", ok, err)
	}
	job := &Job{ID: jobID, LatestRunID: &attemptID, Host: "display-target-is-not-executor", StartTime: 123}
	if err := PopulateAttemptExecutions(t.Context(), database, []*Job{job}); err != nil {
		t.Fatal(err)
	}
	execution := job.AttemptExecution
	if execution == nil || execution.AttemptID != attemptID || execution.ExecutionHost == nil ||
		*execution.ExecutionHost != "gpu-worker-7.internal" || execution.StartTime == nil ||
		*execution.StartTime != start || execution.EndTime == nil || *execution.EndTime != end {
		t.Fatalf("wrong worker-observed execution facts: %+v", execution)
	}

	newID, err := CreateAttempt(database, jobID, "host-beta", nil, StatusQueued)
	if err != nil {
		t.Fatal(err)
	}
	// The retry path optimistically stamps a raw admission clock before any
	// worker has reported. Raw attempt columns and the prior attempt's
	// evidence must not become this attempt's runtime facts.
	if err := UpdateAttemptRunning(database, jobID); err != nil {
		t.Fatal(err)
	}
	job.LatestRunID = &newID
	if err := PopulateAttemptExecutions(t.Context(), database, []*Job{job}); err != nil {
		t.Fatal(err)
	}
	execution = job.AttemptExecution
	if execution == nil || execution.AttemptID != newID || execution.ExecutionHost != nil || execution.StartTime != nil || execution.EndTime != nil {
		t.Fatalf("unreported retry inherited runtime evidence: %+v", execution)
	}
	// The retry's own worker then reports; only its producer clock surfaces.
	if ok, err := RecordAttemptRuntimeObservation(t.Context(), database, jobID, newID, AttemptRuntimeObservation{
		SchemaVersion: 1, Host: "gpu-worker-8.internal", StartTime: start + 100,
	}); err != nil || !ok {
		t.Fatalf("record retry runtime evidence: ok=%v err=%v", ok, err)
	}
	if err := PopulateAttemptExecutions(t.Context(), database, []*Job{job}); err != nil {
		t.Fatal(err)
	}
	execution = job.AttemptExecution
	if execution.ExecutionHost == nil || *execution.ExecutionHost != "gpu-worker-8.internal" ||
		execution.StartTime == nil || *execution.StartTime != start+100 || execution.EndTime != nil {
		t.Fatalf("running retry did not use its own producer evidence: %+v", execution)
	}
}

// TestPopulateAttemptExecutionsRejectsAdmissionOnlyClock keeps the recorded
// regression: RecordJobStarting stamps a controller-side admission clock, and
// source verification does not turn that clock or the requested placement
// into worker-observed runtime. The projection stays unknown through the real
// state transition — until the worker itself reports its runtime — and then
// exposes only the producer values.
func TestPopulateAttemptExecutionsRejectsAdmissionOnlyClock(t *testing.T) {
	database := setupTestDB(t)
	jobID, err := RecordJobStarting(database, "host-alpha", "/tmp/source", "true", "")
	if err != nil {
		t.Fatal(err)
	}
	attemptID, err := GetAuthoritativeAttemptID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	var admissionStart int64
	if err := database.QueryRow(`SELECT start_time FROM job_attempts WHERE id=?`, attemptID).Scan(&admissionStart); err != nil {
		t.Fatal(err)
	}
	if admissionStart <= 0 {
		t.Fatalf("RecordJobStarting did not stamp the admission clock: %d", admissionStart)
	}
	// A later source verification does not promote the admission clock or the
	// requested placement host into worker-observed runtime evidence.
	recordNativeExecutionSource(t, database, jobID, attemptID)
	job := &Job{ID: jobID, LatestRunID: &attemptID}
	if err := PopulateAttemptExecutions(t.Context(), database, []*Job{job}); err != nil {
		t.Fatal(err)
	}
	if job.AttemptExecution == nil || job.AttemptExecution.AttemptID != attemptID ||
		job.AttemptExecution.ExecutionHost != nil || job.AttemptExecution.StartTime != nil || job.AttemptExecution.EndTime != nil {
		t.Fatalf("pre-tmux admission was promoted to actual runtime: %+v", job.AttemptExecution)
	}
	// The actual transition: the worker reports its own hostname and setup
	// clock, which differ from the admission stamp. Only those values surface.
	workerStart := admissionStart + 95
	if ok, err := RecordAttemptRuntimeObservation(t.Context(), database, jobID, attemptID, AttemptRuntimeObservation{
		SchemaVersion: 1, Host: "container-9.weft.local", StartTime: workerStart,
	}); err != nil || !ok {
		t.Fatalf("record worker runtime evidence: ok=%v err=%v", ok, err)
	}
	if err := PopulateAttemptExecutions(t.Context(), database, []*Job{job}); err != nil {
		t.Fatal(err)
	}
	execution := job.AttemptExecution
	if execution == nil || execution.ExecutionHost == nil || *execution.ExecutionHost != "container-9.weft.local" ||
		execution.StartTime == nil || *execution.StartTime != workerStart || *execution.StartTime == admissionStart || execution.EndTime != nil {
		t.Fatalf("worker runtime did not replace the admission clock: %+v", execution)
	}
}

// TestPopulateAttemptExecutionsRuntimeWithoutSourceVerificationSuppliesFacts
// shows that producer runtime evidence is independent of source verification
// and pinning: an attempt whose source was never verified still exposes the
// worker-reported facts that its own worker recorded.
func TestPopulateAttemptExecutionsRuntimeWithoutSourceVerificationSuppliesFacts(t *testing.T) {
	database := setupTestDB(t)
	jobID, err := RecordQueued(database, "host-alpha", "/tmp/source", "true", "")
	if err != nil {
		t.Fatal(err)
	}
	attemptID, err := GetAuthoritativeAttemptID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	const start, end int64 = 1700000200, 1700000231
	if ok, err := RecordAttemptRuntimeObservation(t.Context(), database, jobID, attemptID, AttemptRuntimeObservation{
		SchemaVersion: 1, Host: "bare-metal-2", StartTime: start, EndTime: end,
	}); err != nil || !ok {
		t.Fatalf("record worker runtime evidence: ok=%v err=%v", ok, err)
	}
	job := &Job{ID: jobID, LatestRunID: &attemptID}
	if err := PopulateAttemptExecutions(t.Context(), database, []*Job{job}); err != nil {
		t.Fatal(err)
	}
	execution := job.AttemptExecution
	if execution == nil || execution.ExecutionHost == nil || *execution.ExecutionHost != "bare-metal-2" ||
		execution.StartTime == nil || *execution.StartTime != start || execution.EndTime == nil || *execution.EndTime != end {
		t.Fatalf("absent source verification hid worker-observed facts: %+v", execution)
	}
}

// TestPopulateAttemptExecutionsRunningThenCompletedProducerClocks walks one
// attempt through its producer clocks: a running observation has a positive
// start and no end, and the completed observation adds an end that does not
// precede the producer start.
func TestPopulateAttemptExecutionsRunningThenCompletedProducerClocks(t *testing.T) {
	database := setupTestDB(t)
	jobID, err := RecordQueued(database, "host-alpha", "/tmp/source", "true", "")
	if err != nil {
		t.Fatal(err)
	}
	attemptID, err := GetAuthoritativeAttemptID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	const start int64 = 1700000300
	if ok, err := RecordAttemptRuntimeObservation(t.Context(), database, jobID, attemptID, AttemptRuntimeObservation{
		SchemaVersion: 1, Host: "pod-3.cluster", StartTime: start,
	}); err != nil || !ok {
		t.Fatalf("record running runtime evidence: ok=%v err=%v", ok, err)
	}
	job := &Job{ID: jobID, LatestRunID: &attemptID}
	if err := PopulateAttemptExecutions(t.Context(), database, []*Job{job}); err != nil {
		t.Fatal(err)
	}
	execution := job.AttemptExecution
	if execution == nil || execution.ExecutionHost == nil || execution.StartTime == nil ||
		*execution.StartTime != start || execution.EndTime != nil {
		t.Fatalf("running producer clock was incomplete: %+v", execution)
	}

	const end = start + 41
	if ok, err := RecordAttemptRuntimeObservation(t.Context(), database, jobID, attemptID, AttemptRuntimeObservation{
		SchemaVersion: 1, Host: "pod-3.cluster", StartTime: start, EndTime: end,
	}); err != nil || !ok {
		t.Fatalf("record completed runtime evidence: ok=%v err=%v", ok, err)
	}
	if err := PopulateAttemptExecutions(t.Context(), database, []*Job{job}); err != nil {
		t.Fatal(err)
	}
	execution = job.AttemptExecution
	if execution.StartTime == nil || *execution.StartTime != start || execution.EndTime == nil || *execution.EndTime != end {
		t.Fatalf("completed producer clock was not projected: %+v", execution)
	}
}

func TestPopulateAttemptExecutionsUnknownEvidenceIsAnError(t *testing.T) {
	database := setupTestDB(t)
	jobID, err := RecordQueued(database, "host-alpha", "/tmp/source", "true", "")
	if err != nil {
		t.Fatal(err)
	}
	attemptID, err := GetAuthoritativeAttemptID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	job := &Job{ID: jobID, LatestRunID: &attemptID}
	if err := PopulateAttemptExecutions(t.Context(), database, []*Job{job}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := PopulateAttemptExecutions(ctx, database, []*Job{job}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled lookup was not reported: %v", err)
	}
	if job.AttemptExecution != nil {
		t.Fatal("canceled lookup retained stale evidence")
	}
	missing := attemptID + 1000
	job.LatestRunID = &missing
	if err := PopulateAttemptExecutions(t.Context(), database, []*Job{job}); err == nil || !strings.Contains(err.Error(), "unavailable") {
		t.Fatalf("missing selected attempt was not reported: %v", err)
	}
	job.LatestRunID = &attemptID
	job.ID = jobID + 1000
	if err := PopulateAttemptExecutions(t.Context(), database, []*Job{job}); err == nil {
		t.Fatal("another job's attempt was attributed to this job")
	}
}

// TestPopulateAttemptExecutionsDiagnosesMalformedRuntime keeps unreadable or
// foreign runtime evidence a diagnostic: it must be reported, not silently
// projected as absent. Removing the evidence returns the same attempt to the
// null unknown-evidence projection.
func TestPopulateAttemptExecutionsDiagnosesMalformedRuntime(t *testing.T) {
	database := setupTestDB(t)
	jobID, err := RecordQueued(database, "host-alpha", "/tmp/source", "true", "")
	if err != nil {
		t.Fatal(err)
	}
	attemptID, err := GetAuthoritativeAttemptID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	job := &Job{ID: jobID, LatestRunID: &attemptID}

	setRuntime := func(t *testing.T, value string) {
		t.Helper()
		if _, err := database.Exec(`UPDATE job_attempts SET job_metadata = json_set(COALESCE(job_metadata, '{}'), '$.runtime', json(?)) WHERE id=?`, value, attemptID); err != nil {
			t.Fatal(err)
		}
	}

	// A runtime value that is not a runtime observation object.
	setRuntime(t, `[1,2]`)
	if err := PopulateAttemptExecutions(t.Context(), database, []*Job{job}); err == nil || !strings.Contains(err.Error(), "runtime evidence") {
		t.Fatalf("undecodable runtime evidence was not diagnosed: %v", err)
	}

	// A decodable object under a schema this projection does not expose must
	// not supply facts either.
	setRuntime(t, `{"schema_version":9,"host":"ghost-host","start_time":1700000000}`)
	if err := PopulateAttemptExecutions(t.Context(), database, []*Job{job}); err == nil || !strings.Contains(err.Error(), "schema") {
		t.Fatalf("foreign runtime schema was not diagnosed: %v", err)
	}

	// Without recorded evidence the same attempt projects null facts.
	if _, err := database.Exec(`UPDATE job_attempts SET job_metadata = json_remove(COALESCE(job_metadata, '{}'), '$.runtime') WHERE id=?`, attemptID); err != nil {
		t.Fatal(err)
	}
	if err := PopulateAttemptExecutions(t.Context(), database, []*Job{job}); err != nil {
		t.Fatal(err)
	}
	execution := job.AttemptExecution
	if execution == nil || execution.AttemptID != attemptID || execution.ExecutionHost != nil || execution.StartTime != nil || execution.EndTime != nil {
		t.Fatalf("unknown evidence was not projected as null: %+v", execution)
	}
}

// TestPopulateAttemptExecutionsRejectsEndBeforeProducerStart keeps a
// contradictory producer end a diagnostic instead of projecting it or
// fabricating an absent end.
func TestPopulateAttemptExecutionsRejectsEndBeforeProducerStart(t *testing.T) {
	database := setupTestDB(t)
	jobID, err := RecordQueued(database, "host-alpha", "/tmp/source", "true", "")
	if err != nil {
		t.Fatal(err)
	}
	attemptID, err := GetAuthoritativeAttemptID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	// The producer recorder rejects contradictions; inject a corrupt stored
	// observation to exercise the reader's independent integrity check.
	if _, err := database.Exec(`UPDATE job_attempts
		SET job_metadata = json_set(COALESCE(job_metadata, '{}'), '$.runtime',
			json('{"schema_version":1,"host":"worker-1","start_time":1700000100,"end_time":1700000099}'))
		WHERE id=?`, attemptID); err != nil {
		t.Fatal(err)
	}
	job := &Job{ID: jobID, LatestRunID: &attemptID}
	if err := PopulateAttemptExecutions(t.Context(), database, []*Job{job}); err == nil || !strings.Contains(err.Error(), "ends before") {
		t.Fatalf("producer end before producer start was not diagnosed: %v", err)
	}
}

func recordNativeExecutionSource(t *testing.T, database *sql.DB, jobID, attemptID int64) {
	t.Helper()
	digest := strings.Repeat("a", 64)
	_, err := RecordAttemptSourceExecution(t.Context(), database, jobID, attemptID, JobSourceExecutionMetadata{
		DispatchMode: "pinned_inventory_manifest", IdentityKind: SourceIdentityManifestV2,
		DispatchedSHA256: digest, VerifiedSHA256: digest, Verification: SourceVerificationVerified,
		VerifiedAt: 1700000000,
	})
	if err != nil {
		t.Fatal(err)
	}
}

// TestPopulateAttemptExecutionsDiagnosesInvalidProducerClocks keeps present
// invalid runtime evidence a diagnostic: negative clocks are neither silently
// turned into null (a reader that only checks >0 fabricates absence) nor
// projected, while zero and empty fields inside a schema-1 object remain
// internally unknown and still project null without error. Like the
// end-before-start check above, the corruption is injected directly in SQL:
// the producer recorder refuses to write it, and the reader must defend
// against it independently.
func TestPopulateAttemptExecutionsDiagnosesInvalidProducerClocks(t *testing.T) {
	database := setupTestDB(t)
	jobID, err := RecordQueued(database, "host-alpha", "/tmp/source", "true", "")
	if err != nil {
		t.Fatal(err)
	}
	attemptID, err := GetAuthoritativeAttemptID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	job := &Job{ID: jobID, LatestRunID: &attemptID}

	setRuntime := func(t *testing.T, value string) {
		t.Helper()
		if _, err := database.Exec(`UPDATE job_attempts SET job_metadata = json_set(COALESCE(job_metadata, '{}'), '$.runtime', json(?)) WHERE id=?`, value, attemptID); err != nil {
			t.Fatal(err)
		}
	}

	setRuntime(t, `{"schema_version":1,"host":"worker-1","start_time":-5,"end_time":10}`)
	if err := PopulateAttemptExecutions(t.Context(), database, []*Job{job}); err == nil || !strings.Contains(err.Error(), "negative") {
		t.Fatalf("negative producer start was not diagnosed: %v", err)
	}
	if job.AttemptExecution != nil {
		t.Fatalf("invalid evidence left a projection behind: %+v", job.AttemptExecution)
	}

	setRuntime(t, `{"schema_version":1,"host":"worker-1","start_time":100,"end_time":-7}`)
	if err := PopulateAttemptExecutions(t.Context(), database, []*Job{job}); err == nil || !strings.Contains(err.Error(), "negative") {
		t.Fatalf("negative producer end was not diagnosed: %v", err)
	}

	setRuntime(t, `{"schema_version":1,"host":"worker-1","start_time":1700000100,"end_time":1700000099}`)
	if err := PopulateAttemptExecutions(t.Context(), database, []*Job{job}); err == nil || !strings.Contains(err.Error(), "ends before") {
		t.Fatalf("end before producer start was not diagnosed: %v", err)
	}
	if job.AttemptExecution != nil {
		t.Fatalf("contradictory evidence left a projection behind: %+v", job.AttemptExecution)
	}

	// Zero and empty fields are internally unknown, never invalid.
	setRuntime(t, `{"schema_version":1,"host":""}`)
	if err := PopulateAttemptExecutions(t.Context(), database, []*Job{job}); err != nil {
		t.Fatalf("empty schema-1 fields were rejected: %v", err)
	}
	execution := job.AttemptExecution
	if execution == nil || execution.AttemptID != attemptID || execution.ExecutionHost != nil ||
		execution.StartTime != nil || execution.EndTime != nil {
		t.Fatalf("unobserved fields were not projected as null: %+v", execution)
	}
}
