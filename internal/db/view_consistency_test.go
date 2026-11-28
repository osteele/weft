package db

import "testing"

func TestJobStatusViewKeepsSemanticFailureWithZeroExitFailed(t *testing.T) {
	database := SetupTestDB(t)
	jobID, err := RecordQueued(database, "studio", "/tmp/worker", "agent-execution-worker execute --evidence-out outputs/result.json -- codex exec", "worker")
	if err != nil {
		t.Fatal(err)
	}
	attemptID, err := GetLatestAttemptID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	semantic := &CompletionSemanticOutcome{SchemaVersion: AgentExecutionWorkerResultSchema, Status: WorkerResultStatusHarnessFailed, Failure: "harness failed"}
	if _, err := RecordAttemptCompletionWithTransition(database, jobID, attemptID, 0, 10, 20, semantic); err != nil {
		t.Fatal(err)
	}
	var status string
	if err := database.QueryRow(`SELECT status FROM job_status WHERE id = ?`, jobID).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != StatusFailed {
		t.Fatalf("job_status.status = %q, want failed for semantic failure with exit zero", status)
	}
	if _, err := RecordAttemptCompletionWithTransition(database, jobID, attemptID, 0, 10, 0); err != nil {
		t.Fatal(err)
	}
	var failureReason, lastSynced string
	var endTime int64
	if err := database.QueryRow(`SELECT status, COALESCE(failure_reason, ''), end_time, COALESCE(last_synced_status, '') FROM job_attempts WHERE id = ?`, attemptID).Scan(&status, &failureReason, &endTime, &lastSynced); err != nil {
		t.Fatal(err)
	}
	if status != StatusFailed || failureReason != FailureReasonWorkerHarnessFailed {
		t.Fatalf("legacy completion changed semantic failure: status=%q failure_reason=%q", status, failureReason)
	}
	if endTime != 20 || lastSynced != "" {
		t.Fatalf("unknown time update = end_time %d last_synced_status %q; want retained end 20 and NULL sync state", endTime, lastSynced)
	}
}
