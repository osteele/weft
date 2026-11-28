package ops

import (
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
)

// batchRuntimeBlockFor encodes the runtime block exactly the way the agent's
// batch-status emits it: the versioned marker followed by base64 of the JSON
// observation.
func batchRuntimeBlockFor(observed db.AttemptRuntimeObservation) string {
	payload, err := json.Marshal(observed)
	if err != nil {
		panic(err)
	}
	return batchRuntimeProtocolV1 + "|" + base64.StdEncoding.EncodeToString(payload)
}

func TestParseQueueBatchStatusCarriesVersionedRuntimeBlock(t *testing.T) {
	observed := db.AttemptRuntimeObservation{SchemaVersion: db.AttemptRuntimeSchemaVersion, Host: "worker-actual", StartTime: 1700000100}
	block := batchRuntimeBlockFor(observed)
	for _, tc := range []struct {
		name    string
		line    string
		want    *db.AttemptRuntimeObservation
		wantRun int64
	}{
		{
			name:    "running with runtime block",
			line:    fmt.Sprintf("JOB|42|RUNNING|2|%s|run-v1|1042", block),
			want:    &observed,
			wantRun: 1042,
		},
		{
			name:    "paused with runtime block",
			line:    fmt.Sprintf("JOB|42|PAUSED||%s|run-v1|1042", block),
			want:    &observed,
			wantRun: 1042,
		},
		{
			name:    "legacy line without runtime block",
			line:    "JOB|42|RUNNING|2|pinned_inventory_manifest|source_manifest_v2|abc|abc|verified|200|agent|1|run-v1|1042",
			wantRun: 1042,
		},
		{
			name:    "malformed runtime payload",
			line:    fmt.Sprintf("JOB|42|RUNNING|||%s|not-base64!!|run-v1|1042", batchRuntimeProtocolV1),
			wantRun: 1042,
		},
		{
			name: "unsupported runtime schema",
			line: fmt.Sprintf("JOB|42|RUNNING||%s|run-v1|1042",
				batchRuntimeBlockFor(db.AttemptRuntimeObservation{SchemaVersion: 7, Host: "worker-actual"})),
		},
		{
			name: "runtime block without evidence",
			line: fmt.Sprintf("JOB|42|RUNNING||%s|run-v1|1042",
				batchRuntimeBlockFor(db.AttemptRuntimeObservation{SchemaVersion: db.AttemptRuntimeSchemaVersion})),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			status := parseQueueBatchStatusOutput(tc.line, 1)[42]
			if tc.wantRun != 0 && status.RunID != tc.wantRun {
				t.Fatalf("run id = %d, want %d (trailer field shifted)", status.RunID, tc.wantRun)
			}
			if tc.want == nil {
				if status.Runtime != nil {
					t.Fatalf("runtime = %+v, want unknown", status.Runtime)
				}
				return
			}
			if status.Runtime == nil || *status.Runtime != *tc.want {
				t.Fatalf("runtime = %+v, want %+v", status.Runtime, *tc.want)
			}
			if status.State != queueStateRunning && status.State != queueStatePaused {
				t.Fatalf("state = %d, want an active state", status.State)
			}
		})
	}
}

func TestParseQueueBatchCompletedCarriesRuntimeAndCaptureIndependently(t *testing.T) {
	capture := `{"exit_code":0,"run_id":1042,"start_time":1700000150,"end_time":1700000300}`
	encodedCapture := base64.StdEncoding.EncodeToString([]byte(capture))
	observed := db.AttemptRuntimeObservation{
		SchemaVersion: db.AttemptRuntimeSchemaVersion, Host: "worker-actual",
		StartTime: 1700000100, EndTime: 1700000300,
	}
	// The agent prints reason + source (8 fields, all empty when unattested),
	// then the optional runtime block, then the versioned capture.
	legacy := fmt.Sprintf("JOB|42|COMPLETED|0|1700000301|1042|%s%s|completion-v1|%s",
		"", strings.Repeat("|", 8), encodedCapture)
	withRuntime := fmt.Sprintf("JOB|42|COMPLETED|0|1700000301|1042|%s%s%s|completion-v1|%s",
		"", strings.Repeat("|", 8), "|"+batchRuntimeBlockFor(observed), encodedCapture)

	legacyStatus := parseQueueBatchStatusOutput(legacy, 1)[42]
	if legacyStatus.Runtime != nil || legacyStatus.Completion == nil || legacyStatus.Completion.RunID != 1042 {
		t.Fatalf("legacy completed line = %+v", legacyStatus)
	}
	runtimeStatus := parseQueueBatchStatusOutput(withRuntime, 1)[42]
	if runtimeStatus.Runtime == nil || *runtimeStatus.Runtime != observed {
		t.Fatalf("completed runtime = %+v, want %+v", runtimeStatus.Runtime, observed)
	}
	if runtimeStatus.Completion == nil || runtimeStatus.Completion.RunID != 1042 || runtimeStatus.Completion.EndTime != 1700000300 {
		t.Fatalf("completed capture = %+v", runtimeStatus.Completion)
	}
	if runtimeStatus.ExitCode == nil || *runtimeStatus.ExitCode != 0 {
		t.Fatalf("completed exit = %v", runtimeStatus.ExitCode)
	}
}

func batchRuntimeJob(t *testing.T) (*sql.DB, *db.Job, int64) {
	t.Helper()
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "host-alpha", "/tmp/runtime-batch", "true", "runtime batch")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.MarkQueuedJobRunning(database, jobID); err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil || job.LatestRunID == nil {
		t.Fatalf("load running job: job=%+v err=%v", job, err)
	}
	return database, job, *job.LatestRunID
}

func TestBatchSyncLoopRecordsRuntimeFromActiveStatus(t *testing.T) {
	database, job, runID := batchRuntimeJob(t)
	mockSSHFunc(t, func(string, string) (string, string, int) { return "", "", 0 })
	var attemptStart int64
	var attemptHost string
	if err := database.QueryRow(`SELECT start_time, host FROM job_attempts WHERE id = ?`, runID).Scan(&attemptStart, &attemptHost); err != nil {
		t.Fatal(err)
	}
	const workerStart = 1700000100
	line := fmt.Sprintf("JOB|%d|RUNNING|2|%s|run-v1|%d", job.ID,
		batchRuntimeBlockFor(db.AttemptRuntimeObservation{SchemaVersion: db.AttemptRuntimeSchemaVersion, Host: "worker-actual", StartTime: workerStart}), runID)
	statuses := parseQueueBatchStatusOutput(line, 1)
	if _, err := applyBatchStatuses(database, []int64{job.ID}, map[int64]*db.Job{job.ID: job}, statuses, time.Second); err != nil {
		t.Fatalf("applyBatchStatuses: %v", err)
	}
	var runtimeRaw sql.NullString
	if err := database.QueryRow(`SELECT json_extract(job_metadata, '$.runtime') FROM job_attempts WHERE id = ?`, runID).Scan(&runtimeRaw); err != nil {
		t.Fatal(err)
	}
	if runtimeRaw.String != `{"schema_version":1,"host":"worker-actual","start_time":1700000100}` {
		t.Fatalf("stored runtime = %q", runtimeRaw.String)
	}
	// The worker's evidence stays independent of the requested placement and
	// of the controller's optimistic start stamp.
	var host string
	var startTime int64
	if err := database.QueryRow(`SELECT host, start_time FROM job_attempts WHERE id = ?`, runID).Scan(&host, &startTime); err != nil {
		t.Fatal(err)
	}
	if host != attemptHost || host == "worker-actual" {
		t.Fatalf("worker hostname displaced the requested placement: %q", host)
	}
	if startTime != attemptStart || startTime == workerStart {
		t.Fatalf("runtime start %d was projected onto the attempt stamp %d", workerStart, startTime)
	}
}

func TestBatchSyncLoopDropsStaleAndMissingRuntimeWithoutFallback(t *testing.T) {
	database, job, runID := batchRuntimeJob(t)
	mockSSHFunc(t, func(string, string) (string, string, int) { return "", "", 0 })
	// A stale runner line names the superseded attempt; the loop must drop it
	// before any attempt metadata is touched.
	staleRun := runID + 1
	staleLine := fmt.Sprintf("JOB|%d|RUNNING||%s|run-v1|%d", job.ID,
		batchRuntimeBlockFor(db.AttemptRuntimeObservation{SchemaVersion: db.AttemptRuntimeSchemaVersion, Host: "worker-stale", StartTime: 1700000200}), staleRun)
	if _, err := applyBatchStatuses(database, []int64{job.ID}, map[int64]*db.Job{job.ID: job},
		parseQueueBatchStatusOutput(staleLine, 1), time.Second); err != nil {
		t.Fatalf("apply stale status: %v", err)
	}
	var runtimeRaw sql.NullString
	if err := database.QueryRow(`SELECT json_extract(job_metadata, '$.runtime') FROM job_attempts WHERE id = ?`, runID).Scan(&runtimeRaw); err != nil {
		t.Fatal(err)
	}
	if runtimeRaw.Valid && runtimeRaw.String != "" {
		t.Fatalf("stale runtime evidence contaminated the current attempt: %q", runtimeRaw.String)
	}
	// A legacy status without a runtime block must not synthesize evidence
	// from the attempt's placement or its controller-side clocks.
	legacyLine := fmt.Sprintf("JOB|%d|RUNNING|2|run-v1|%d", job.ID, runID)
	if _, err := applyBatchStatuses(database, []int64{job.ID}, map[int64]*db.Job{job.ID: job},
		parseQueueBatchStatusOutput(legacyLine, 1), time.Second); err != nil {
		t.Fatalf("apply legacy status: %v", err)
	}
	if err := database.QueryRow(`SELECT json_extract(job_metadata, '$.runtime') FROM job_attempts WHERE id = ?`, runID).Scan(&runtimeRaw); err != nil {
		t.Fatal(err)
	}
	if runtimeRaw.Valid && runtimeRaw.String != "" {
		t.Fatalf("missing evidence became a placement or clock fallback: %q", runtimeRaw.String)
	}
}

func TestBatchSyncLoopRecordsRuntimeFromCompletedStatus(t *testing.T) {
	database, job, runID := batchRuntimeJob(t)
	mockSSHFunc(t, func(string, string) (string, string, int) { return "", "", 0 })
	capture := fmt.Sprintf(`{"exit_code":0,"run_id":%d,"start_time":1700000150,"end_time":1700000300,"completion_token":"captured"}`, runID)
	line := fmt.Sprintf("JOB|%d|COMPLETED|0|1700000301|%d|%s%s%s|completion-v1|%s",
		job.ID, runID, "", strings.Repeat("|", 8),
		"|"+batchRuntimeBlockFor(db.AttemptRuntimeObservation{
			SchemaVersion: db.AttemptRuntimeSchemaVersion, Host: "worker-actual",
			StartTime: 1700000100, EndTime: 1700000300,
		}),
		base64.StdEncoding.EncodeToString([]byte(capture)))
	if _, err := applyBatchStatuses(database, []int64{job.ID}, map[int64]*db.Job{job.ID: job},
		parseQueueBatchStatusOutput(line, 1), time.Second); err != nil {
		t.Fatalf("applyBatchStatuses: %v", err)
	}
	completed, err := db.GetJobByID(database, job.ID)
	if err != nil {
		t.Fatal(err)
	}
	if completed.Status != db.StatusCompleted {
		t.Fatalf("status = %s, want completed", completed.Status)
	}
	observed := attemptRuntimeObservation(t, database, job.ID, runID)
	if observed == nil || observed.Host != "worker-actual" || observed.StartTime != 1700000100 || observed.EndTime != 1700000300 {
		t.Fatalf("terminal runtime = %+v, want worker evidence with producer clocks", observed)
	}
}
