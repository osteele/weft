package ops

import (
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/remote"
)

const (
	sshRuntimeToken  = "ssssssssssssssssssssssssssssssss"
	sshWorkerStart   = int64(1700000100)
	sshCaptureEnd    = int64(1700000300)
	sshStatusMtime   = int64(1700009000) // a controller observation clock, never a producer end
	sshAttemptStart  = int64(1600000000) // optimistic controller stamp written before the worker ran
	sshWorkerHost    = "worker-actual"
	sshRequestedHost = "ssh-host-alpha"
)

// sshRuntimeFixture creates a running queue-runner job whose attempt keeps an
// optimistic controller-side start stamp and a requested placement that differ
// from the worker's own recorded evidence.
func sshRuntimeFixture(t *testing.T) (*sql.DB, *db.Job, int64) {
	t.Helper()
	database := db.SetupTestDB(t)
	id, err := db.RecordQueued(database, sshRequestedHost, "/tmp/ssh-runtime", "true", "ssh runtime evidence")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.MarkQueuedJobRunning(database, id); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`UPDATE job_attempts SET start_time = ? WHERE job_id = ?`, sshAttemptStart, id); err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, id)
	if err != nil {
		t.Fatal(err)
	}
	return database, job, *job.LatestRunID
}

// sshRuntimeSidecar writes the worker's .meta sidecar the way the native
// worker does, with optional extra lines appended by the runner at exit.
func sshRuntimeSidecar(jobID, runID int64, extra ...string) string {
	lines := []string{
		"completion_token=" + sshRuntimeToken,
		fmt.Sprintf("job_id=%d", jobID),
		fmt.Sprintf("run_id=%d", runID),
		"working_dir=/private/attempt",
		fmt.Sprintf("start_time=%d", sshWorkerStart),
		"host=" + sshWorkerHost,
	}
	return strings.Join(append(lines, extra...), "\n") + "\n"
}

func sshActiveProber() *remote.MockProber {
	return &remote.MockProber{
		CompletedResult: remote.ProbeFalse,
		CurrentResult:   remote.ProbeTrue,
		InQueueResult:   remote.ProbeFalse,
		ProcessResult:   remote.ProbeTrue,
		PausedResult:    remote.ProbeFalse,
	}
}

func assertSSHAttemptColumnsIndependent(t *testing.T, database *sql.DB, runID int64) {
	t.Helper()
	var attemptHost string
	var attemptStart int64
	if err := database.QueryRow(`SELECT host, start_time FROM job_attempts WHERE id = ?`, runID).Scan(&attemptHost, &attemptStart); err != nil {
		t.Fatal(err)
	}
	if attemptHost != sshRequestedHost || attemptHost == sshWorkerHost {
		t.Fatalf("worker hostname displaced the requested placement: %q", attemptHost)
	}
	if attemptStart != sshAttemptStart {
		t.Fatalf("runtime evidence moved the attempt start stamp: %d, want %d", attemptStart, sshAttemptStart)
	}
}

// TestSSHActiveSyncRecordsWorkerRuntime exercises the single-job SSH entry
// point for a RUNNING job whose raw optimistic start already exists: the
// sidecar is still read, and the worker's own hostname and setup clock are
// recorded for the exact attempt without touching the control columns.
func TestSSHActiveSyncRecordsWorkerRuntime(t *testing.T) {
	database, job, runID := sshRuntimeFixture(t)
	mockSSHFunc(t, func(string, string) (string, string, int) { return "", "", 0 })
	restore := setQueueRemoteClientForTesting(mockQueueRemote{metadata: sshRuntimeSidecar(job.ID, runID)})
	defer restore()
	if _, err := SyncQueueRunnerJobWithProber(database, job, sshActiveProber(), &remote.MockHost{},
		SyncOptions{Timeout: time.Second, SkipSamples: true}); err != nil {
		t.Fatalf("active sync: %v", err)
	}
	observed := attemptRuntimeObservation(t, database, job.ID, runID)
	if observed == nil || observed.SchemaVersion != db.AttemptRuntimeSchemaVersion ||
		observed.Host != sshWorkerHost || observed.StartTime != sshWorkerStart || observed.EndTime != 0 {
		t.Fatalf("active runtime observation = %+v, want worker host and setup clock with no invented end", observed)
	}
	assertSSHAttemptColumnsIndependent(t, database, runID)
}

// TestSSHCompletedSyncRecordsRuntimeFromValidatedCapture exercises the
// single-job SSH completion entry point: the terminal end is the producer
// completion capture's end clock, never the status-file mtime the probe
// reports, and the evidence lands even though the attempt already carried a
// raw optimistic start.
func TestSSHCompletedSyncRecordsRuntimeFromValidatedCapture(t *testing.T) {
	database, job, runID := sshRuntimeFixture(t)
	mockSSHFunc(t, func(string, string) (string, string, int) { return "", "", 0 })
	restore := setQueueRemoteClientForTesting(mockQueueRemote{
		metadata: sshRuntimeSidecar(job.ID, runID, fmt.Sprintf("end_time=%d", sshCaptureEnd)),
		completionRecord: fmt.Sprintf(
			`{"run_id":%d,"completion_token":%q,"exit_code":0,"start_time":%d,"end_time":%d}`,
			runID, sshRuntimeToken, sshWorkerStart, sshCaptureEnd),
	})
	defer restore()
	prober := &remote.MockProber{
		CompletedResult: remote.ProbeTrue,
		CompletionInfo:  &remote.CompletionInfo{ExitCode: 0, EndTime: sshStatusMtime, RunID: runID},
		CurrentResult:   remote.ProbeFalse,
		InQueueResult:   remote.ProbeFalse,
		ProcessResult:   remote.ProbeFalse,
	}
	if _, err := SyncQueueRunnerJobWithProber(database, job, prober, &remote.MockHost{},
		SyncOptions{Timeout: time.Second, SkipSamples: true}); err != nil {
		t.Fatalf("completed sync: %v", err)
	}
	observed := attemptRuntimeObservation(t, database, job.ID, runID)
	if observed == nil || observed.Host != sshWorkerHost || observed.StartTime != sshWorkerStart {
		t.Fatalf("terminal runtime observation = %+v, want the worker's host and setup clock", observed)
	}
	if observed.EndTime != sshCaptureEnd {
		t.Fatalf("terminal end = %d, want producer completion end %d (status mtime is %d)", observed.EndTime, sshCaptureEnd, sshStatusMtime)
	}
	assertSSHAttemptColumnsIndependent(t, database, runID)
	completed, err := db.GetJobByID(database, job.ID)
	if err != nil {
		t.Fatal(err)
	}
	if completed.Status != db.StatusCompleted {
		t.Fatalf("status = %s, want completed", completed.Status)
	}
}

// TestSSHActiveSyncRefusesSidecarsFromOtherAttempts: a stale sidecar, a
// malformed clock, a foreign job's sidecar, and a legacy record without run
// identity must never attest this attempt's runtime.
func TestSSHActiveSyncRefusesSidecarsFromOtherAttempts(t *testing.T) {
	for _, test := range []struct {
		name string
		meta func(jobID, runID int64) string
	}{
		{"stale run", func(jobID, runID int64) string { return sshRuntimeSidecar(jobID, runID+1) }},
		{"malformed start", func(jobID, runID int64) string {
			return strings.Replace(sshRuntimeSidecar(jobID, runID),
				fmt.Sprintf("start_time=%d", sshWorkerStart), "start_time=not-a-clock", 1)
		}},
		{"foreign job", func(jobID, runID int64) string { return sshRuntimeSidecar(jobID+1, runID) }},
		{"duplicate host", func(jobID, runID int64) string {
			return sshRuntimeSidecar(jobID, runID, "host=worker-override")
		}},
		{"end before setup", func(jobID, runID int64) string {
			return sshRuntimeSidecar(jobID, runID, fmt.Sprintf("end_time=%d", sshWorkerStart-1))
		}},
		{"legacy without run identity", func(jobID, runID int64) string {
			return strings.Replace(sshRuntimeSidecar(jobID, runID), fmt.Sprintf("run_id=%d\n", runID), "", 1)
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			database, job, runID := sshRuntimeFixture(t)
			mockSSHFunc(t, func(string, string) (string, string, int) { return "", "", 0 })
			restore := setQueueRemoteClientForTesting(mockQueueRemote{metadata: test.meta(job.ID, runID)})
			defer restore()
			if _, err := SyncQueueRunnerJobWithProber(database, job, sshActiveProber(), &remote.MockHost{},
				SyncOptions{Timeout: time.Second, SkipSamples: true}); err != nil {
				t.Fatalf("active sync with %s sidecar: %v", test.name, err)
			}
			if got := attemptRuntimeObservation(t, database, job.ID, runID); got != nil {
				t.Fatalf("%s sidecar invented runtime evidence: %+v", test.name, got)
			}
			assertSSHAttemptColumnsIndependent(t, database, runID)
		})
	}
}
