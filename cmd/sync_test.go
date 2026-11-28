package cmd

import (
	"context"
	"database/sql"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ops"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/r2keys"
	"github.com/osteele/weft/internal/syncorch"
)

func TestSyncHostWaitTimeout(t *testing.T) {
	if got := syncHostWaitTimeout(false); got != FastSyncHostTimeout {
		t.Fatalf("syncHostWaitTimeout(false) = %s, want %s", got, FastSyncHostTimeout)
	}
	if got := syncHostWaitTimeout(true); got != NormalSyncHostTimeout {
		t.Fatalf("syncHostWaitTimeout(true) = %s, want %s", got, NormalSyncHostTimeout)
	}
	if NormalSyncHostTimeout <= FastSyncHostTimeout {
		t.Fatalf("NormalSyncHostTimeout = %s, want > %s", NormalSyncHostTimeout, FastSyncHostTimeout)
	}
	if NormalSyncHostTimeout < 5*time.Minute {
		t.Fatalf("NormalSyncHostTimeout = %s, want a generous full-sync timeout", NormalSyncHostTimeout)
	}
}

func TestSyncCloudModeDisabledForExplicitHosts(t *testing.T) {
	if got := syncCloudMode(true); got != syncorch.CloudDisabled {
		t.Fatalf("syncCloudMode(true) = %s, want %s", got, syncorch.CloudDisabled)
	}
	if got := syncCloudMode(false); got != syncorch.CloudUnbounded {
		t.Fatalf("syncCloudMode(false) = %s, want %s", got, syncorch.CloudUnbounded)
	}
}

func TestTargetedSyncJobsSyncsOnlyRequestedInventoryJobs(t *testing.T) {
	database := db.SetupTestDB(t)
	requestedID, err := db.RecordQueuedWithGPU(database, "alpha", "/tmp", "echo requested", "requested", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU requested: %v", err)
	}
	if _, err := db.RecordQueuedWithGPU(database, "alpha", "/tmp", "echo unrelated", "unrelated", ""); err != nil {
		t.Fatalf("RecordQueuedWithGPU unrelated: %v", err)
	}
	requested, err := db.GetJobByID(database, requestedID)
	if err != nil || requested == nil {
		t.Fatalf("GetJobByID requested: %v", err)
	}

	origSyncJob := syncJobForDisplayFunc
	t.Cleanup(func() { syncJobForDisplayFunc = origSyncJob })

	var synced []int64
	syncJobForDisplayFunc = func(_ *sql.DB, job *db.Job, opts ops.SyncOptions) (ops.SyncResult, error) {
		if opts.Timeout != 5*time.Second {
			t.Fatalf("timeout = %v, want 5s", opts.Timeout)
		}
		if !opts.SkipSamples {
			t.Fatal("targeted display sync should skip samples")
		}
		synced = append(synced, job.ID)
		return ops.SyncResult{HostContacted: true}, nil
	}

	outcome := targetedSyncJobs(database, []*db.Job{requested}, 5*time.Second, time.Second, time.Second)

	if !outcome.completed() {
		t.Fatalf("outcome = %+v, want completed", outcome)
	}
	if len(synced) != 1 || synced[0] != requestedID {
		t.Fatalf("synced jobs = %v, want only %d", synced, requestedID)
	}
}

func TestTargetedSyncJobsPendingUsesReconcile(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueuedWithGPU(database, "alpha", "/tmp", "echo hi", "pending", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	if err := db.SetPendingStatus(database, jobID, db.StatusCanceled); err != nil {
		t.Fatalf("SetPendingStatus: %v", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil || job == nil {
		t.Fatalf("GetJobByID: %v", err)
	}

	origSyncJob := syncJobForDisplayFunc
	origReconcile := syncAndReconcileForDisplayFunc
	t.Cleanup(func() {
		syncJobForDisplayFunc = origSyncJob
		syncAndReconcileForDisplayFunc = origReconcile
	})

	syncCalls := 0
	reconcileCalls := 0
	syncJobForDisplayFunc = func(_ *sql.DB, _ *db.Job, _ ops.SyncOptions) (ops.SyncResult, error) {
		syncCalls++
		return ops.SyncResult{}, nil
	}
	syncAndReconcileForDisplayFunc = func(_ *sql.DB, got *db.Job, opts ops.ReconcileOptions) (*ops.ReconcileResult, error) {
		reconcileCalls++
		if got.ID != jobID {
			t.Fatalf("reconciled job = %d, want %d", got.ID, jobID)
		}
		if opts.Timeout != 5*time.Second {
			t.Fatalf("timeout = %v, want 5s", opts.Timeout)
		}
		return &ops.ReconcileResult{}, nil
	}

	outcome := targetedSyncJobs(database, []*db.Job{job}, 5*time.Second, time.Second, time.Second)

	if !outcome.completed() {
		t.Fatalf("outcome = %+v, want completed", outcome)
	}
	if reconcileCalls != 1 {
		t.Fatalf("reconcile calls = %d, want 1", reconcileCalls)
	}
	if syncCalls != 0 {
		t.Fatalf("sync calls = %d, want 0", syncCalls)
	}
}

func TestTargetedSyncJobsRunsTargetedCloudCompletionBeforeRentalSync(t *testing.T) {
	database := db.SetupTestDB(t)
	launchID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai"})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	jobID, err := db.RecordQueuedWithGPU(database, "", "/tmp", "echo hi", "rental", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, launchID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	if err := db.UpdateQueuedToRunning(database, jobID); err != nil {
		t.Fatalf("UpdateQueuedToRunning: %v", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil || job == nil {
		t.Fatalf("GetJobByID: %v", err)
	}

	origTargeted := syncTargetedCloudCompletionsFunc
	origRental := syncRentalJobsStatusFunc
	t.Cleanup(func() {
		syncTargetedCloudCompletionsFunc = origTargeted
		syncRentalJobsStatusFunc = origRental
	})

	var events []string
	syncTargetedCloudCompletionsFunc = func(_ *sql.DB, ids []int64, timeout time.Duration) int {
		events = append(events, "targeted")
		if timeout != 7*time.Second {
			t.Fatalf("targeted timeout = %v, want 7s", timeout)
		}
		if len(ids) != 1 || ids[0] != jobID {
			t.Fatalf("targeted ids = %v, want [%d]", ids, jobID)
		}
		return 1
	}
	syncRentalJobsStatusFunc = func(_ *sql.DB, timeout time.Duration) (bool, error) {
		events = append(events, "rental")
		if timeout != 7*time.Second {
			t.Fatalf("rental timeout = %v, want 7s", timeout)
		}
		return true, nil
	}

	outcome := targetedSyncJobs(database, []*db.Job{job}, 5*time.Second, time.Second, 7*time.Second)

	if !outcome.completed() {
		t.Fatalf("outcome = %+v, want completed", outcome)
	}
	if strings.Join(events, ",") != "targeted,rental" {
		t.Fatalf("events = %v, want targeted before rental", events)
	}
}

func TestTargetedSyncJobsBackfillsUnplacedTerminalRentalSource(t *testing.T) {
	database := db.SetupTestDB(t)
	launchID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusFailed, Provider: "vastai"})
	if err != nil {
		t.Fatal(err)
	}
	jobID, err := db.RecordQueuedWithGPU(database, "", "/tmp", "echo retained", "rental", "")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobLaunchID(database, jobID, launchID); err != nil {
		t.Fatal(err)
	}
	if err := db.UpdateQueuedToRunning(database, jobID); err != nil {
		t.Fatal(err)
	}
	var runID int64
	if err := database.QueryRow(`SELECT latest_run_id FROM job_status WHERE id = ?`, jobID).Scan(&runID); err != nil {
		t.Fatal(err)
	}
	hash := strings.Repeat("a", 64)
	metadata := &db.JobMetadata{Source: &db.JobSourceMetadata{
		Pin: &db.JobSourcePinMetadata{Hash: hash, Roots: []db.JobSourcePinRootMetadata{{Hash: "root", R2Key: "sources/root.tar.gz"}}},
		Execution: &db.JobSourceExecutionMetadata{
			SubmittedIdentityKind: db.SourceIdentityManifestV2, SubmittedSHA256: hash,
			DispatchMode: "pinned_cloud_manifest", IdentityKind: db.SourceIdentityManifestV2,
			DispatchedSHA256: hash, Verification: db.SourceVerificationPending, RootCount: 1,
		},
	}}
	if err := db.SetJobAttemptMetadata(database, jobID, runID, metadata); err != nil {
		t.Fatal(err)
	}
	exitCode := 2
	if err := db.CloseAttempt(database, jobID, db.StatusFailed, &exitCode, time.Now().Unix()); err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil || job == nil {
		t.Fatalf("read original terminal job: %v", err)
	}
	if job.Status != db.StatusFailed || job.TargetKind() != db.JobTargetUnplaced ||
		job.LaunchID == nil || *job.LaunchID != launchID {
		t.Fatalf("fixture lacks terminal unplaced rental custody: %+v", job)
	}
	const token = "0123456789abcdef0123456789abcdef"
	prefix := "/test-bucket/" + r2keys.JobAttemptResultsPrefix(jobID, runID)
	objects := map[string][]byte{
		prefix + fmt.Sprintf("%d.completion.json", jobID): fmt.Appendf(nil,
			`{"run_id":%d,"completion_token":"%s","exit_code":2,"start_time":100,"end_time":200}`, runID, token),
		prefix + fmt.Sprintf("%d.meta", jobID): fmt.Appendf(nil,
			"completion_token=%s\njob_id=%d\nsource_dispatch_mode=pinned_cloud_manifest\nsource_identity_kind=%s\nsource_dispatched_sha256=%s\nsource_verified_sha256=%s\nsource_verification=verified\nsource_verified_at=150\nsource_root_count=1\nagent_version=receipt-test\n",
			token, jobID, db.SourceIdentityManifestV2, hash, hash),
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		if request.Method == http.MethodGet && request.URL.Query().Get("list-type") == "2" {
			w.Header().Set("Content-Type", "application/xml")
			fmt.Fprint(w, `<?xml version="1.0" encoding="UTF-8"?><ListBucketResult><Name>test-bucket</Name><IsTruncated>false</IsTruncated></ListBucketResult>`)
			return
		}
		body, present := objects[request.URL.Path]
		if request.Method != http.MethodGet || !present {
			http.NotFound(w, request)
			return
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		_, _ = w.Write(body)
	}))
	defer server.Close()
	client, err := r2.New(r2.Config{Endpoint: server.URL, Bucket: "test-bucket", AccessKeyID: "access", SecretAccessKey: "secret"})
	if err != nil {
		t.Fatal(err)
	}
	originalTargeted, originalRental := syncTargetedCloudCompletionsFunc, syncRentalJobsStatusFunc
	t.Cleanup(func() {
		syncTargetedCloudCompletionsFunc, syncRentalJobsStatusFunc = originalTargeted, originalRental
	})
	syncTargetedCloudCompletionsFunc = func(database *sql.DB, ids []int64, timeout time.Duration) int {
		ctx, cancel := context.WithTimeout(t.Context(), timeout)
		defer cancel()
		return syncorch.SyncTargetedCloudJobResultsWithClient(ctx, database, client, ids, true)
	}
	syncRentalJobsStatusFunc = func(*sql.DB, time.Duration) (bool, error) { return false, nil }

	targetedSyncJobs(database, []*db.Job{job}, time.Second, time.Second, 5*time.Second)

	attempts, err := db.ListAttempts(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	execution := attempts[0].Metadata.Source.Execution
	if execution.Verification != db.SourceVerificationVerified || execution.VerifiedSHA256 != hash ||
		execution.SubmittedSHA256 != hash || execution.AgentVersion != "receipt-test" {
		t.Fatalf("exact retained source receipt was not reconciled: %+v", execution)
	}
	after, err := db.GetJobByID(database, jobID)
	if err != nil || after == nil {
		t.Fatalf("read reconciled job: %v", err)
	}
	if after.Status != db.StatusFailed || after.TargetKind() != db.JobTargetUnplaced ||
		after.ExitCode == nil || *after.ExitCode != exitCode || after.Command != job.Command {
		t.Fatalf("metadata refresh changed the terminal execution or scientific command: %+v", after)
	}
}

func TestTargetedStaleDataNoteDistinguishesDeadlineAndError(t *testing.T) {
	database := db.SetupTestDB(t)
	now := time.Now()
	for _, host := range []string{"alpha", "beta"} {
		if err := db.RecordHostSync(database, host, now.Add(-90*time.Second)); err != nil {
			t.Fatalf("RecordHostSync %s: %v", host, err)
		}
	}

	note := buildTargetedStaleDataNote(database, targetedSyncOutcome{
		deadline: []string{"alpha"},
		errors: map[string][]string{
			"beta": {summarizeSyncError(errors.New("parse output: unexpected token"))},
		},
	})

	if !strings.Contains(note, "did not finish within the quick-refresh budget") {
		t.Fatalf("missing deadline clause: %q", note)
	}
	if !strings.Contains(note, "failed during status probe (parse output: unexpected token)") {
		t.Fatalf("missing error clause: %q", note)
	}
	if strings.Contains(note, "may be reachable but slow") {
		t.Fatalf("note uses old slow phrasing: %q", note)
	}
}

func TestBase64EncodingPreservesSpecialCharacters(t *testing.T) {
	// Test that base64 encoding properly handles commands with shell-special characters
	// like parentheses which caused issues with nested shell quoting
	testCases := []struct {
		name    string
		command string
	}{
		{
			name:    "parentheses in codec names",
			command: `uv run compression-lab report --codecs "v2f-buckets(64),v2f-buckets(128)"`,
		},
		{
			name:    "single quotes",
			command: `echo 'hello world'`,
		},
		{
			name:    "double quotes",
			command: `echo "hello world"`,
		},
		{
			name:    "dollar signs",
			command: `echo $HOME && ls $TMPDIR`,
		},
		{
			name:    "backticks",
			command: "echo `date`",
		},
		{
			name:    "mixed special chars",
			command: `cd ~/dir && uv run script.py --opt="value(1)" --flag='test'`,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			jobLine := "123\t/home/user\t" + tc.command + "\ttest description\t\t"

			// Encode and decode
			encoded := base64.StdEncoding.EncodeToString([]byte(jobLine))
			decoded, err := base64.StdEncoding.DecodeString(encoded)
			if err != nil {
				t.Fatalf("failed to decode: %v", err)
			}

			if string(decoded) != jobLine {
				t.Errorf("roundtrip failed:\n  got:  %q\n  want: %q", string(decoded), jobLine)
			}

			// Verify encoded string has no shell-special characters
			shellSpecial := []string{"(", ")", "'", "\"", "$", "`", "\\", ";", "&", "|", "<", ">"}
			for _, char := range shellSpecial {
				if strings.Contains(encoded, char) {
					t.Errorf("encoded string contains shell-special character %q: %s", char, encoded)
				}
			}
		})
	}
}

func TestRecordCloudJobCompletion_ClosesAttempt(t *testing.T) {
	database := db.SetupTestDB(t)

	jobID, err := db.RecordQueuedWithGPU(database, "", "/tmp", "echo hi", "test", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, instanceID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}

	updatedInstanceID, err := db.RecordCloudJobCompletion(database, jobID, 0, 10, 20, "", "", time.Time{}, 0)
	if err != nil {
		t.Fatalf("RecordCloudJobCompletion: %v", err)
	}
	if updatedInstanceID != instanceID {
		t.Fatalf("updatedInstanceID = %d, want %d", updatedInstanceID, instanceID)
	}

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job.Status != db.StatusCompleted {
		t.Fatalf("job status = %q, want %q", job.Status, db.StatusCompleted)
	}
	if job.LatestRunID == nil {
		t.Fatal("job latest_run_id = nil, want non-nil")
	}

	// Verify the attempt (latest_run_id now maps to job_attempts.id)
	if job.Status != db.StatusCompleted {
		t.Fatalf("job status = %q, want %q", job.Status, db.StatusCompleted)
	}
	if job.StartTime != 10 {
		t.Fatalf("job start_time = %d, want 10", job.StartTime)
	}
	if job.EndTime == nil || *job.EndTime != 20 {
		t.Fatalf("job end_time = %v, want 20", job.EndTime)
	}

	attempts, err := db.GetLaunchAttempts(database, jobID)
	if err != nil {
		t.Fatalf("GetLaunchAttempts: %v", err)
	}
	if len(attempts) != 1 {
		t.Fatalf("attempt count = %d, want 1", len(attempts))
	}
	if attempts[0].Outcome != db.AttemptOutcomeCompleted {
		t.Fatalf("attempt outcome = %q, want %q", attempts[0].Outcome, db.AttemptOutcomeCompleted)
	}
	if attempts[0].EndedAt == nil {
		t.Fatal("attempt ended_at = nil, want non-nil")
	}
}

// TestRecordCloudJobCompletion_UpdatesClosedAttempt verifies that
// RecordCloudJobCompletion updates the latest attempt even when it already has
// end_time set (e.g., after cleanupStaleAttempts created a replacement).
func TestRecordCloudJobCompletion_UpdatesClosedAttempt(t *testing.T) {
	database := db.SetupTestDB(t)

	jobID, err := db.RecordQueuedWithGPU(database, "", "/tmp", "echo hi", "test", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusCompleted,
		Provider: "vastai",
		GPUSpec:  "A100",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, instanceID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}

	// Simulate cleanupStaleAttempts: close the original attempt and create a
	// new empty one (losing the launch_id).
	now := int64(1000)
	if _, err := database.Exec(
		`UPDATE job_attempts SET status = 'canceled', end_time = ? WHERE job_id = ? AND end_time IS NULL`,
		now, jobID,
	); err != nil {
		t.Fatalf("close attempt: %v", err)
	}
	if _, err := db.CreateAttempt(database, jobID, "", nil, db.StatusQueued); err != nil {
		t.Fatalf("create replacement attempt: %v", err)
	}

	// Verify the job now shows as queued
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job.Status != db.StatusQueued {
		t.Fatalf("pre-condition: job status = %q, want %q", job.Status, db.StatusQueued)
	}

	// RecordCloudJobCompletion should update the latest attempt (the new empty one)
	if _, err := db.RecordCloudJobCompletion(database, jobID, 0, 10, 20, "", "", time.Time{}, 0); err != nil {
		t.Fatalf("RecordCloudJobCompletion: %v", err)
	}

	job, err = db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID after completion: %v", err)
	}
	if job.Status != db.StatusCompleted {
		t.Fatalf("job status = %q, want %q", job.Status, db.StatusCompleted)
	}
}

// TestRecordCloudJobCompletion_InfersLaunchID verifies that when the latest
// attempt has no launch_id (blank replacement from cleanupStaleAttempts), the
// completion function infers the correct launch by finding a sibling launch
// that ran other jobs from the same original (failed) launch.
func TestRecordCloudJobCompletion_InfersLaunchID(t *testing.T) {
	database := db.SetupTestDB(t)

	// Create a failed launch (original assignment).
	failedLaunchID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusFailed,
		Provider: "vastai",
		GPUSpec:  "A100",
		GPUClass: "A100",
	})
	if err != nil {
		t.Fatalf("CreateLaunch (failed): %v", err)
	}

	// Create a completed replacement launch with same GPU class.
	goodLaunchID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusCompleted,
		Provider: "vastai",
		GPUSpec:  "A100",
		GPUClass: "A100",
	})
	if err != nil {
		t.Fatalf("CreateLaunch (good): %v", err)
	}

	// Create two jobs, both originally assigned to the failed launch.
	jobA, err := db.RecordQueuedWithGPU(database, "", "/tmp", "echo A", "test", "A100")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	jobB, err := db.RecordQueuedWithGPU(database, "", "/tmp", "echo B", "test", "A100")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}

	// Assign both to failed launch.
	if err := db.SetJobLaunchID(database, jobA, failedLaunchID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobB, failedLaunchID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}

	// Simulate cleanup for jobA: cancel the failed-launch attempt, create blank replacement.
	database.Exec(
		`UPDATE job_attempts SET status = 'canceled', end_time = 1000 WHERE job_id = ? AND launch_id = ?`,
		jobA, failedLaunchID,
	)
	if _, err := db.CreateAttempt(database, jobA, "", nil, db.StatusQueued); err != nil {
		t.Fatalf("CreateAttempt: %v", err)
	}

	// JobB was properly reassigned to the good launch and completed.
	if _, err := db.CreateAttempt(database, jobB, "", &goodLaunchID, db.StatusCompleted); err != nil {
		t.Fatalf("CreateAttempt: %v", err)
	}

	// Complete jobA — should infer launch from jobB's sibling relationship.
	returnedID, err := db.RecordCloudJobCompletion(database, jobA, 0, 200, 300, "", "", time.Time{}, 0)
	if err != nil {
		t.Fatalf("RecordCloudJobCompletion: %v", err)
	}
	if returnedID != goodLaunchID {
		t.Errorf("returned launch_id = %d, want %d", returnedID, goodLaunchID)
	}

	job, err := db.GetJobByID(database, jobA)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job.LaunchID == nil || *job.LaunchID != goodLaunchID {
		t.Errorf("job launch_id = %v, want %d", job.LaunchID, goodLaunchID)
	}
	if job.Host != "" {
		t.Errorf("job host = %q, want empty for rental job", job.Host)
	}
	if !job.IsLaunchJob() {
		t.Error("expected IsLaunchJob() = true after launch inference")
	}
}

func TestSyncCloudJobResults_RepairsFailedTerminalInstanceJobsWithoutR2(t *testing.T) {
	database := db.SetupTestDB(t)

	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusFailed,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	jobID, err := db.RecordQueuedWithGPU(database, "", "/tmp", "echo hi", "test", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, instanceID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	if _, err := database.Exec(`UPDATE job_attempts SET status = ? WHERE job_id = ? AND end_time IS NULL`, db.StatusRunning, jobID); err != nil {
		t.Fatalf("set job running: %v", err)
	}

	updated := syncorch.SyncCloudJobResults(context.Background(), &config.Config{}, database, false)
	if updated != 1 {
		t.Fatalf("syncCloudJobResults updated %d rows, want 1", updated)
	}

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job.Status != db.StatusQueued {
		t.Fatalf("job status = %q, want %q", job.Status, db.StatusQueued)
	}

	outcomes, err := db.GetAttemptOutcomesByLaunch(database, instanceID)
	if err != nil {
		t.Fatalf("GetAttemptOutcomesByLaunch: %v", err)
	}
	if outcomes[jobID] != db.AttemptOutcomeOrphaned {
		t.Fatalf("attempt outcome = %q, want %q", outcomes[jobID], db.AttemptOutcomeOrphaned)
	}
}

func TestAllowCompletedMarkerFallback_AllowsQueuedUnplacedPlaceholder(t *testing.T) {
	database := db.SetupTestDB(t)

	launchID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusFailed,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	jobID, err := db.RecordQueuedWithGPU(database, "", "/tmp", "echo hi", "test", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, launchID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	if _, err := database.Exec(
		`UPDATE job_attempts
		 SET status = ?, end_time = ?, cloud_outcome = ?
		 WHERE job_id = ? AND end_time IS NULL`,
		db.StatusCanceled, int64(1000), db.AttemptOutcomeOrphaned, jobID,
	); err != nil {
		t.Fatalf("close attempt: %v", err)
	}
	if _, err := database.Exec(`UPDATE jobs SET requested_status = ? WHERE id = ?`, db.StatusQueued, jobID); err != nil {
		t.Fatalf("set requested_status: %v", err)
	}

	var status string
	var currentLaunchID sql.NullInt64
	if err := database.QueryRow(`SELECT status, launch_id FROM job_status WHERE id = ?`, jobID).Scan(&status, &currentLaunchID); err != nil {
		t.Fatalf("query job_status: %v", err)
	}
	if status != db.StatusQueued {
		t.Fatalf("status = %q, want %q", status, db.StatusQueued)
	}
	if currentLaunchID.Valid {
		t.Fatalf("launch_id = %v, want NULL", currentLaunchID)
	}
	if !allowCompletedMarkerFallback(status, currentLaunchID, false) {
		t.Fatal("allowCompletedMarkerFallback = false, want true")
	}
}

func TestAllowCompletedMarkerFallback_BlocksRelaunchedJob(t *testing.T) {
	database := db.SetupTestDB(t)

	originalLaunchID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusFailed,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch (original): %v", err)
	}
	replacementLaunchID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch (replacement): %v", err)
	}
	jobID, err := db.RecordQueuedWithGPU(database, "", "/tmp", "echo hi", "test", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, originalLaunchID); err != nil {
		t.Fatalf("SetJobLaunchID (original): %v", err)
	}
	if _, err := database.Exec(
		`UPDATE job_attempts
		 SET status = ?, end_time = ?
		 WHERE job_id = ? AND end_time IS NULL`,
		db.StatusCanceled, int64(1000), jobID,
	); err != nil {
		t.Fatalf("close original attempt: %v", err)
	}
	if _, err := db.CreateAttempt(database, jobID, "", &replacementLaunchID, db.StatusQueued); err != nil {
		t.Fatalf("CreateAttempt (replacement): %v", err)
	}

	var status string
	var currentLaunchID sql.NullInt64
	if err := database.QueryRow(`SELECT status, launch_id FROM job_status WHERE id = ?`, jobID).Scan(&status, &currentLaunchID); err != nil {
		t.Fatalf("query job_status: %v", err)
	}
	if status != db.StatusQueued {
		t.Fatalf("status = %q, want %q", status, db.StatusQueued)
	}
	if !currentLaunchID.Valid || currentLaunchID.Int64 != replacementLaunchID {
		t.Fatalf("launch_id = %v, want %d", currentLaunchID, replacementLaunchID)
	}
	if allowCompletedMarkerFallback(status, currentLaunchID, false) {
		t.Fatal("allowCompletedMarkerFallback = true, want false")
	}
}

// TestAllowCompletedMarkerFallback_AllowsTerminalBackfill verifies that
// terminal jobs needing backfill can use AnyCompletedKey to find a marker at
// an older run_id (the case where cleanupStaleAttempts advanced
// latest_run_id past the run that actually completed).
func TestAllowCompletedMarkerFallback_AllowsTerminalBackfill(t *testing.T) {
	launchID := sql.NullInt64{Int64: 42, Valid: true}
	if !allowCompletedMarkerFallback(db.StatusCompleted, launchID, true) {
		t.Fatal("allowCompletedMarkerFallback(completed, launched, needsBackfill=true) = false, want true")
	}
	if !allowCompletedMarkerFallback(db.StatusFailed, launchID, true) {
		t.Fatal("allowCompletedMarkerFallback(failed, launched, needsBackfill=true) = false, want true")
	}
	if allowCompletedMarkerFallback(db.StatusCompleted, launchID, false) {
		t.Fatal("allowCompletedMarkerFallback(completed, launched, needsBackfill=false) = true, want false")
	}
	if !allowCompletedMarkerFallback(db.StatusRunning, launchID, false) {
		t.Fatal("allowCompletedMarkerFallback(running, launched, false) = false, want true for guarded non-terminal cloud fallback")
	}
	if !allowCompletedMarkerFallback(db.StatusStarting, launchID, false) {
		t.Fatal("allowCompletedMarkerFallback(starting, launched, false) = false, want true for guarded non-terminal cloud fallback")
	}
	if allowCompletedMarkerFallback(db.StatusQueued, launchID, false) {
		t.Fatal("allowCompletedMarkerFallback(queued, launched, false) = true, want false for relaunched queued job")
	}
}

func TestJobEligibleForStartedMarker_SkipsQueuedJobWithoutLaunch(t *testing.T) {
	database := db.SetupTestDB(t)

	jobID, err := db.RecordQueuedWithGPU(database, "", "/tmp", "echo hi", "test", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	if _, err := database.Exec(
		`UPDATE job_attempts SET status = ?, start_time = ?, launch_id = NULL, host = ''
		 WHERE job_id = ? AND end_time IS NULL`,
		db.StatusQueued, 123, jobID,
	); err != nil {
		t.Fatalf("seed job state: %v", err)
	}

	runID, ok, err := jobEligibleForStartedMarker(database, jobID)
	if err != nil {
		t.Fatalf("jobEligibleForStartedMarker: %v", err)
	}
	if ok {
		t.Fatalf("ok = true, want false (runID=%d)", runID)
	}
}

func TestJobEligibleForStartedMarker_SkipsQueuedJobOnFailedInstance(t *testing.T) {
	database := db.SetupTestDB(t)

	jobID, err := db.RecordQueuedWithGPU(database, "", "/tmp", "echo hi", "test", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusFailed,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, instanceID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}

	runID, ok, err := jobEligibleForStartedMarker(database, jobID)
	if err != nil {
		t.Fatalf("jobEligibleForStartedMarker: %v", err)
	}
	if ok {
		t.Fatalf("ok = true, want false (runID=%d)", runID)
	}
}

func TestJobEligibleForStartedMarker_AllowsQueuedJobOnRunningInstance(t *testing.T) {
	database := db.SetupTestDB(t)

	jobID, err := db.RecordQueuedWithGPU(database, "", "/tmp", "echo hi", "test", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, instanceID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}

	runID, ok, err := jobEligibleForStartedMarker(database, jobID)
	if err != nil {
		t.Fatalf("jobEligibleForStartedMarker: %v", err)
	}
	if !ok {
		t.Fatal("ok = false, want true")
	}
	if runID == 0 {
		t.Fatal("runID = 0, want non-zero latest run ID")
	}
}

func TestBuildStaleDataNote_OfflineOnly(t *testing.T) {
	database := db.SetupTestDB(t)
	if err := db.RecordHostSync(database, "alpha", time.Now().Add(-2*time.Minute)); err != nil {
		t.Fatalf("RecordHostSync: %v", err)
	}

	note := buildStaleDataNote(database, []string{"alpha"}, nil)

	if note == "" {
		t.Fatal("note empty, want non-empty")
	}
	if !strings.Contains(note, "Could not reach host alpha") {
		t.Errorf("note = %q, want 'Could not reach host alpha'", note)
	}
	if strings.Contains(note, "currently offline") {
		t.Errorf("note still uses old phrasing: %q", note)
	}
	if strings.Contains(note, "ssh directly") {
		t.Errorf("note still claims ssh won't help: %q", note)
	}
}

func TestBuildStaleDataNote_SlowOnly(t *testing.T) {
	database := db.SetupTestDB(t)
	if err := db.RecordHostSync(database, "beta", time.Now().Add(-2*time.Minute)); err != nil {
		t.Fatalf("RecordHostSync: %v", err)
	}

	note := buildStaleDataNote(database, nil, []string{"beta"})

	if note == "" {
		t.Fatal("note empty, want non-empty")
	}
	if !strings.Contains(note, "host beta") {
		t.Errorf("note = %q, want mention of beta", note)
	}
	if !strings.Contains(note, "may be reachable but slow") {
		t.Errorf("note = %q, want slow phrasing", note)
	}
	if strings.Contains(note, "Could not reach") {
		t.Errorf("note uses offline phrasing for slow host: %q", note)
	}
}

func TestBuildStaleDataNote_OfflineAndSlow(t *testing.T) {
	database := db.SetupTestDB(t)
	now := time.Now()
	for _, h := range []string{"alpha", "beta"} {
		if err := db.RecordHostSync(database, h, now.Add(-2*time.Minute)); err != nil {
			t.Fatalf("RecordHostSync %s: %v", h, err)
		}
	}

	note := buildStaleDataNote(database, []string{"alpha"}, []string{"beta"})

	if !strings.Contains(note, "Could not reach host alpha") {
		t.Errorf("missing offline clause: %q", note)
	}
	if !strings.Contains(note, "host beta") || !strings.Contains(note, "may be reachable but slow") {
		t.Errorf("missing slow clause: %q", note)
	}
}

func TestBuildStaleDataNote_DedupesHostInBoth(t *testing.T) {
	database := db.SetupTestDB(t)
	if err := db.RecordHostSync(database, "alpha", time.Now().Add(-2*time.Minute)); err != nil {
		t.Fatalf("RecordHostSync: %v", err)
	}

	// A host that appears in both slices should be reported as unreachable only.
	note := buildStaleDataNote(database, []string{"alpha"}, []string{"alpha"})

	if !strings.Contains(note, "Could not reach host alpha") {
		t.Errorf("missing offline clause: %q", note)
	}
	if strings.Contains(note, "may be reachable but slow") {
		t.Errorf("alpha appears in slow clause too: %q", note)
	}
}

func TestBuildStaleDataNote_EmptyInputsReturnsEmpty(t *testing.T) {
	database := db.SetupTestDB(t)
	if got := buildStaleDataNote(database, nil, nil); got != "" {
		t.Errorf("note = %q, want empty", got)
	}
}

func TestStaleDataNoteAgesFromJobSyncNotHostInfo(t *testing.T) {
	database := db.SetupTestDB(t)
	now := time.Now()
	if err := db.SaveCachedHostInfo(database, &db.CachedHostInfo{
		Name:        "studio",
		LastUpdated: now.Add(-17 * time.Minute).Unix(),
	}); err != nil {
		t.Fatalf("SaveCachedHostInfo: %v", err)
	}
	if err := db.RecordHostSync(database, "studio", now.Add(-3*time.Minute)); err != nil {
		t.Fatalf("RecordHostSync: %v", err)
	}

	note := buildStaleDataNote(database, nil, []string{"studio"})

	if !strings.Contains(note, "studio: last full sync 3m") {
		t.Fatalf("note = %q, want the job-status sync age", note)
	}
	if strings.Contains(note, "17m") {
		t.Fatalf("note = %q, reports the host-info cache age", note)
	}
}

func TestStaleDataNoteSaysWhenNoSyncIsRecorded(t *testing.T) {
	database := db.SetupTestDB(t)
	note := buildStaleDataNote(database, []string{"alpha"}, nil)
	if !strings.Contains(note, "alpha: no recorded full sync") {
		t.Fatalf("note = %q, want no-recorded-full-sync label", note)
	}
}

func TestStaleDataNoteWarnsEvenAfterARecentSync(t *testing.T) {
	database := db.SetupTestDB(t)
	if err := db.RecordHostSync(database, "alpha", time.Now().Add(-10*time.Second)); err != nil {
		t.Fatalf("RecordHostSync: %v", err)
	}
	if note := buildStaleDataNote(database, []string{"alpha"}, nil); !strings.Contains(note, "Could not reach host alpha") || !regexp.MustCompile(`alpha: last full sync \d+s ago`).MatchString(note) {
		t.Fatalf("note = %q, want the failure and the recent sync age", note)
	}
	note := buildTargetedStaleDataNote(database, targetedSyncOutcome{deadline: []string{"alpha"}})
	if !strings.Contains(note, "did not finish within the quick-refresh budget") {
		t.Fatalf("targeted note = %q, want the deadline clause", note)
	}
}

func TestDraftCloudEvidenceFollowsUnobservedPhysicalAttempt(t *testing.T) {
	database := db.SetupTestDB(t)
	launchID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusCompleted, Provider: "vastai"})
	if err != nil {
		t.Fatal(err)
	}
	jobID, err := db.RecordQueuedWithGPU(database, "", "/tmp/original", "echo original", "held original", "")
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
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if job == nil || job.Status != db.StatusDraft || job.TargetKind() != db.JobTargetUnplaced || job.LaunchID != nil {
		t.Fatalf("fixture does not hide physical rental behind owner draft: %+v", job)
	}
	if awaiting, err := jobAwaitsCloudEvidence(database, job); err != nil || !awaiting {
		t.Fatalf("owner hold hid unobserved rental evidence: awaiting=%v err=%v", awaiting, err)
	}
	started, ended := closedAt+7200, closedAt+7380
	result, err := db.RecordCloudJobCompletionWithTransition(database, jobID, 0, started, ended, "", "", time.Time{}, runID)
	if err != nil || !result.StopEvidenceApplied || result.Transitioned {
		t.Fatalf("exact original physical correction failed: %+v %v", result, err)
	}
	after, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if after == nil || after.Status != db.StatusDraft || after.Command != job.Command {
		t.Fatalf("observing physical completion changed owner intent or science: %+v", after)
	}
	if awaiting, err := jobAwaitsCloudEvidence(database, after); err != nil || awaiting {
		t.Fatalf("settled exact original remained pending: awaiting=%v err=%v", awaiting, err)
	}
	attempts, err := db.ListAttempts(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if len(attempts) != 1 || attempts[0].ID != runID || attempts[0].Status != db.StatusCompleted ||
		attempts[0].StartTime == nil || *attempts[0].StartTime != started ||
		attempts[0].EndTime == nil || *attempts[0].EndTime != ended ||
		attempts[0].ExitCode == nil || *attempts[0].ExitCode != 0 {
		t.Fatalf("physical correction replayed or replaced the original attempt: %+v", attempts)
	}
	inventoryID, err := db.RecordQueuedWithGPU(database, "host-alpha", "/tmp/inventory", "echo inventory", "inventory", "")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetRequestedStatus(database, inventoryID, db.StatusDraft); err != nil {
		t.Fatal(err)
	}
	inventory, err := db.GetJobByID(database, inventoryID)
	if err != nil {
		t.Fatal(err)
	}
	if awaiting, err := jobAwaitsCloudEvidence(database, inventory); err != nil || awaiting {
		t.Fatalf("inventory draft invented cloud custody: awaiting=%v err=%v", awaiting, err)
	}
}
