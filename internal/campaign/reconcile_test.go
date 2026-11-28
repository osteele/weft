package campaign

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/instanceintent"
	weftlogging "github.com/osteele/weft/internal/logging"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/r2keys"
	"github.com/osteele/weft/internal/runner"
)

func TestCompletionManifestCoversLaunchJobs(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusCompleted,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	for _, jobID := range []int64{1, 2} {
		if _, err := database.Exec(`INSERT INTO jobs (id, working_dir, command, tombstoned) VALUES (?, '/tmp', 'echo ok', 0)`, jobID); err != nil {
			t.Fatalf("create job %d: %v", jobID, err)
		}
		attemptID, err := db.CreateAttempt(database, jobID, "", &instanceID, db.StatusQueued)
		if err != nil {
			t.Fatalf("CreateAttempt(%d): %v", jobID, err)
		}
		if _, err := database.Exec(`UPDATE job_attempts SET cloud_outcome = ?, end_time = ? WHERE id = ?`, db.AttemptOutcomeCompleted, time.Now().Unix(), attemptID); err != nil {
			t.Fatalf("close attempt %d: %v", attemptID, err)
		}
	}

	manifest := &runner.InstanceCompletionManifest{
		Jobs: []runner.JobCompletionSummary{
			{JobID: 1, ExitCode: 0, UploadStatus: "ok"},
			{JobID: 2, ExitCode: 0, UploadStatus: "ok"},
		},
	}
	if !completionManifestCoversLaunchJobs(database, instanceID, manifest) {
		t.Fatal("expected manifest to cover launch jobs")
	}
}

func TestCompletionManifestCoversLaunchJobs_MissingJob(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusCompleted,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	for _, spec := range []struct {
		jobID   int64
		outcome string
	}{
		{jobID: 1, outcome: db.AttemptOutcomeCompleted},
		{jobID: 2, outcome: db.AttemptOutcomeOrphaned},
	} {
		if _, err := database.Exec(`INSERT INTO jobs (id, working_dir, command, tombstoned) VALUES (?, '/tmp', 'echo ok', 0)`, spec.jobID); err != nil {
			t.Fatalf("create job %d: %v", spec.jobID, err)
		}
		attemptID, err := db.CreateAttempt(database, spec.jobID, "", &instanceID, db.StatusQueued)
		if err != nil {
			t.Fatalf("CreateAttempt(%d): %v", spec.jobID, err)
		}
		if _, err := database.Exec(`UPDATE job_attempts SET cloud_outcome = ?, end_time = ? WHERE id = ?`, spec.outcome, time.Now().Unix(), attemptID); err != nil {
			t.Fatalf("close attempt %d: %v", attemptID, err)
		}
	}

	manifest := &runner.InstanceCompletionManifest{
		Jobs: []runner.JobCompletionSummary{
			{JobID: 1, ExitCode: 0, UploadStatus: "ok"},
		},
	}
	if completionManifestCoversLaunchJobs(database, instanceID, manifest) {
		t.Fatal("expected missing orphaned job to fail coverage")
	}
}

// TestCompletionManifestCoversLaunchJobs_UncreditedAttempt reproduces the
// false-negative behind the "completed but results upload was partial/failed"
// label: an instance terminates "completed" before the per-job completion is
// credited from R2, so the attempt still reads "queued" (no cloud_outcome, no
// end_time) even though the manifest reports the upload OK. Coverage must key
// on launch_id (written at dispatch), not on a credited cloud_outcome, or the
// job's results are spuriously marked unverified.
func TestCompletionManifestCoversLaunchJobs_UncreditedAttempt(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusCompleted,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if _, err := database.Exec(`INSERT INTO jobs (id, working_dir, command, tombstoned) VALUES (1, '/tmp', 'echo ok', 0)`); err != nil {
		t.Fatalf("create job: %v", err)
	}
	// Attempt dispatched to the launch but left uncredited: status queued,
	// cloud_outcome NULL, end_time NULL — the stuck-on-completed-launch state.
	if _, err := db.CreateAttempt(database, 1, "", &instanceID, db.StatusQueued); err != nil {
		t.Fatalf("CreateAttempt: %v", err)
	}

	manifest := &runner.InstanceCompletionManifest{
		Jobs: []runner.JobCompletionSummary{{JobID: 1, ExitCode: 0, UploadStatus: "ok"}},
	}
	if !completionManifestCoversLaunchJobs(database, instanceID, manifest) {
		t.Fatal("uncredited attempt dispatched to the launch must still be covered by the manifest")
	}
}

func TestResultsVerifyVerdict(t *testing.T) {
	for _, tc := range []struct {
		name         string
		uploadsOK    bool
		covers       bool
		wantVerified bool
		wantDetail   string
	}{
		{"verified", true, true, true, ""},
		{"upload failure", false, true, false, db.ResultsVerifyDetailUploadsIncomplete},
		{"coverage miss", true, false, false, db.ResultsVerifyDetailManifestMissingJobs},
		{"upload failure takes precedence", false, false, false, db.ResultsVerifyDetailUploadsIncomplete},
	} {
		t.Run(tc.name, func(t *testing.T) {
			verified, detail := resultsVerifyVerdict(tc.uploadsOK, tc.covers)
			if verified != tc.wantVerified || detail != tc.wantDetail {
				t.Fatalf("resultsVerifyVerdict(%v, %v) = (%v, %q); want (%v, %q)",
					tc.uploadsOK, tc.covers, verified, detail, tc.wantVerified, tc.wantDetail)
			}
		})
	}
}

// TestUpdateLaunchResultsVerifiedPersistsDetail round-trips the verdict through
// the DB to verify the results_verify_detail column and its scan are wired up.
func TestUpdateLaunchResultsVerifiedPersistsDetail(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusCompleted,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := db.UpdateLaunchResultsVerified(database, instanceID, false, db.ResultsVerifyDetailManifestMissingJobs); err != nil {
		t.Fatalf("UpdateLaunchResultsVerified: %v", err)
	}
	got, err := db.GetLaunch(database, instanceID)
	if err != nil {
		t.Fatalf("GetLaunch: %v", err)
	}
	if got.ResultsVerified == nil || *got.ResultsVerified {
		t.Fatalf("ResultsVerified = %v; want false", got.ResultsVerified)
	}
	if got.ResultsVerifyDetail != db.ResultsVerifyDetailManifestMissingJobs {
		t.Fatalf("ResultsVerifyDetail = %q; want %q", got.ResultsVerifyDetail, db.ResultsVerifyDetailManifestMissingJobs)
	}
}

// attemptStateForJob returns the latest attempt's status, cloud_outcome, and
// exit_code for a job, plus the total number of attempts.
func attemptStateForJob(t *testing.T, database *sql.DB, jobID int64) (status, outcome string, exitCode sql.NullInt64, attemptCount int) {
	t.Helper()
	if err := database.QueryRow(
		`SELECT status, COALESCE(cloud_outcome, ''), exit_code
		   FROM job_attempts WHERE job_id = ? ORDER BY attempt_number DESC LIMIT 1`,
		jobID,
	).Scan(&status, &outcome, &exitCode); err != nil {
		t.Fatalf("query latest attempt for job %d: %v", jobID, err)
	}
	if err := database.QueryRow(
		`SELECT COUNT(*) FROM job_attempts WHERE job_id = ?`, jobID,
	).Scan(&attemptCount); err != nil {
		t.Fatalf("count attempts for job %d: %v", jobID, err)
	}
	return status, outcome, exitCode, attemptCount
}

// TestCreditManifestCompletions_CreditsRunningAttempt is a regression test for
// the provider_dead race where an instance self-destructs after writing its
// instance-level completion manifest but before the per-job .complete marker
// sync observes the per-job markers. The successful attempt must be credited
// from the manifest so CloseLaunchAttempts' completed-branch does not orphan
// and re-run the job.
func TestCreditManifestCompletions_CreditsRunningAttempt(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if _, err := database.Exec(`INSERT INTO jobs (id, working_dir, command, tombstoned) VALUES (1, '/tmp', 'python eval.py', 0)`); err != nil {
		t.Fatalf("create job: %v", err)
	}
	if _, err := db.CreateAttempt(database, 1, "", &instanceID, db.StatusRunning); err != nil {
		t.Fatalf("CreateAttempt: %v", err)
	}
	if _, err := database.Exec(`UPDATE job_attempts SET start_time = ? WHERE job_id = 1 AND end_time IS NULL`, time.Now().Unix()); err != nil {
		t.Fatalf("set start_time: %v", err)
	}

	manifest := &runner.InstanceCompletionManifest{
		CompletedAtUnix: time.Now().Unix(),
		Jobs: []runner.JobCompletionSummary{
			{JobID: 1, ExitCode: 0, UploadStatus: "ok"},
		},
	}
	creditManifestCompletions(database, instanceID, manifest)

	status, outcome, exitCode, _ := attemptStateForJob(t, database, 1)
	if status != db.StatusCompleted {
		t.Fatalf("attempt status = %q, want %q", status, db.StatusCompleted)
	}
	if outcome != db.AttemptOutcomeCompleted {
		t.Fatalf("attempt cloud_outcome = %q, want %q", outcome, db.AttemptOutcomeCompleted)
	}
	if !exitCode.Valid || exitCode.Int64 != 0 {
		t.Fatalf("attempt exit_code = %v, want 0", exitCode)
	}

	// CloseLaunchAttempts' completed-branch must now skip the credited job
	// instead of orphaning and requeuing it.
	if err := db.CloseLaunchAttempts(database, instanceID, db.AttemptOutcomeCompleted); err != nil {
		t.Fatalf("CloseLaunchAttempts: %v", err)
	}
	status, outcome, _, attemptCount := attemptStateForJob(t, database, 1)
	if attemptCount != 1 {
		t.Fatalf("job 1 has %d attempts after CloseLaunchAttempts, want 1 (no re-run)", attemptCount)
	}
	if status != db.StatusCompleted || outcome != db.AttemptOutcomeCompleted {
		t.Fatalf("after CloseLaunchAttempts: status=%q outcome=%q, want completed/completed", status, outcome)
	}
}

// TestCreditManifestCompletions_SkipsFailedAndUnlistedJobs verifies that only
// exit-0 manifest jobs are credited: a job the manifest reports as failed and a
// job absent from the manifest are both left non-terminal for the normal
// orphan/failure path.
func TestCreditManifestCompletions_SkipsFailedAndUnlistedJobs(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	for _, jobID := range []int64{1, 2} {
		if _, err := database.Exec(`INSERT INTO jobs (id, working_dir, command, tombstoned) VALUES (?, '/tmp', 'python eval.py', 0)`, jobID); err != nil {
			t.Fatalf("create job %d: %v", jobID, err)
		}
		if _, err := db.CreateAttempt(database, jobID, "", &instanceID, db.StatusRunning); err != nil {
			t.Fatalf("CreateAttempt(%d): %v", jobID, err)
		}
		if _, err := database.Exec(`UPDATE job_attempts SET start_time = ? WHERE job_id = ? AND end_time IS NULL`, time.Now().Unix(), jobID); err != nil {
			t.Fatalf("set start_time for job %d: %v", jobID, err)
		}
	}

	// Job 1 failed per the manifest; job 2 is absent from the manifest.
	manifest := &runner.InstanceCompletionManifest{
		CompletedAtUnix: time.Now().Unix(),
		Jobs: []runner.JobCompletionSummary{
			{JobID: 1, ExitCode: 1, UploadStatus: "ok"},
		},
	}
	creditManifestCompletions(database, instanceID, manifest)

	for _, jobID := range []int64{1, 2} {
		status, _, _, _ := attemptStateForJob(t, database, jobID)
		if status == db.StatusCompleted {
			t.Fatalf("job %d attempt status = %q, want non-completed", jobID, status)
		}
	}
}

func TestReconcileLaunches_CancelledContextSkipsProviderCalls(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("create instance: %v", err)
	}
	if err := db.SetLaunchProviderID(database, instanceID, "12345"); err != nil {
		t.Fatalf("set provider id: %v", err)
	}

	var calls int32
	mockClient := &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		ListAllInstancesFunc: func() ([]cloud.Instance, error) {
			atomic.AddInt32(&calls, 1)
			return nil, nil
		},
		ShowInstanceFunc: func(string) (*cloud.Instance, error) {
			atomic.AddInt32(&calls, 1)
			return &cloud.Instance{Status: cloud.ProviderStatusRunning}, nil
		},
	}

	// A cancelled context (as on quit) must stop the reconcile before it issues
	// any provider calls or DB writes, so a quitting TUI's lease release isn't
	// starved by an in-flight reconcile pass.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	r := NewReconciler()
	done := make(chan struct{})
	go func() {
		_, _ = r.ReconcileLaunches(ctx, database, []cloud.Client{mockClient}, nil)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("ReconcileLaunches did not return promptly under a cancelled context")
	}
	if n := atomic.LoadInt32(&calls); n != 0 {
		t.Fatalf("provider called %d times under a cancelled context; want 0", n)
	}
}

func TestReconcileLaunches_DeadInstance(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	// Create a running instance with a provider ID
	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("create instance: %v", err)
	}
	if err := db.SetLaunchProviderID(database, instanceID, "12345"); err != nil {
		t.Fatalf("set provider id: %v", err)
	}

	// Create a job and its attempt associated with this instance
	if _, err := database.Exec(`INSERT INTO jobs (id, working_dir, command, tombstoned) VALUES (1, '/tmp', 'python train.py', 0)`); err != nil {
		t.Fatalf("create job: %v", err)
	}
	if _, err := db.CreateAttempt(database, 1, "", &instanceID, db.StatusQueued); err != nil {
		t.Fatalf("create attempt: %v", err)
	}

	// Mock client that reports the instance as dead
	mockClient := &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		ShowInstanceFunc: func(id string) (*cloud.Instance, error) {
			return &cloud.Instance{Status: cloud.ProviderStatusExited}, nil
		},
	}

	// Use zero deadConfirmTime so the instance is terminated immediately (no hysteresis wait).
	r := &Reconciler{firstDeadAt: make(map[int64]time.Time), lastProviderStatus: make(map[int64]string), deadConfirmTime: -1}
	result, err := r.ReconcileLaunches(context.Background(), database, []cloud.Client{mockClient}, nil)
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if result.Reconciled != 1 {
		t.Errorf("reconciled = %d, want 1", result.Reconciled)
	}

	// Verify instance is now failed
	ci, err := db.GetLaunch(database, instanceID)
	if err != nil {
		t.Fatalf("get instance: %v", err)
	}
	if ci.Status != db.LaunchStatusFailed {
		t.Errorf("instance status = %q, want %q", ci.Status, db.LaunchStatusFailed)
	}

	// Verify job was reset to queued (unplaced)
	var jobStatus string
	if err := database.QueryRow(`SELECT status FROM job_status WHERE id = 1`).Scan(&jobStatus); err != nil {
		t.Fatalf("get job status: %v", err)
	}
	if jobStatus != db.StatusQueued {
		t.Errorf("job status = %q, want %q", jobStatus, db.StatusQueued)
	}

	// Verify attempt was closed
	attempts, err := db.GetLaunchAttempts(database, 1)
	if err != nil {
		t.Fatalf("get attempts: %v", err)
	}
	if len(attempts) != 1 || attempts[0].Outcome != db.AttemptOutcomeOrphaned {
		t.Errorf("expected 1 attempt with outcome %q, got %v", db.AttemptOutcomeOrphaned, attempts)
	}
}

func TestReconcileLaunches_RaisesInterruptibleBidWhenProviderPaused(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	bid := 14
	onDemand := 20
	launchedAt := time.Now().Add(-2 * time.Hour).Unix()
	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:           db.LaunchStatusRunning,
		Provider:         "vastai",
		GPUSpec:          "RTX_4090",
		CostPerHourCents: bid,
		InstanceType:     cloud.InstanceTypeInterruptible,
		MaxBidPriceCents: &bid,
		OnDemandRefCents: &onDemand,
		CreatedAt:        launchedAt,
		LaunchedAt:       &launchedAt,
	})
	if err != nil {
		t.Fatalf("create instance: %v", err)
	}
	if err := db.SetLaunchProviderID(database, instanceID, "12345"); err != nil {
		t.Fatalf("set provider id: %v", err)
	}

	var gotID string
	var gotPrice float64
	mockClient := &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		ListAllInstancesFunc: func() ([]cloud.Instance, error) {
			return []cloud.Instance{{ProviderID: "12345", Status: cloud.ProviderStatusStopped}}, nil
		},
		ChangeBidFunc: func(id string, price float64) error {
			gotID = id
			gotPrice = price
			return nil
		},
	}

	result, err := NewReconciler().ReconcileLaunches(context.Background(), database, []cloud.Client{mockClient}, nil)
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if result.BidsRaised != 1 {
		t.Fatalf("BidsRaised = %d, want 1", result.BidsRaised)
	}
	if gotID != "12345" || gotPrice != 0.20 {
		t.Fatalf("ChangeBid(%q, %.2f), want (12345, 0.20)", gotID, gotPrice)
	}
	ci, err := db.GetLaunch(database, instanceID)
	if err != nil {
		t.Fatalf("get launch: %v", err)
	}
	if ci.MaxBidPriceCents == nil || *ci.MaxBidPriceCents != onDemand {
		t.Fatalf("MaxBidPriceCents = %v, want %d", ci.MaxBidPriceCents, onDemand)
	}
	if ci.Status != db.LaunchStatusPaused {
		t.Fatalf("Status = %q, want %q", ci.Status, db.LaunchStatusPaused)
	}
}

func TestReconcileLaunchesCancellationDuringShowDoesNotRaiseBid(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	bid, onDemand := 14, 20
	launchedAt := time.Now().Add(-2 * time.Hour).Unix()
	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:           db.LaunchStatusRunning,
		Provider:         string(cloud.ProviderVastai),
		GPUSpec:          "RTX_4090",
		CostPerHourCents: bid,
		InstanceType:     cloud.InstanceTypeInterruptible,
		MaxBidPriceCents: &bid,
		OnDemandRefCents: &onDemand,
		CreatedAt:        launchedAt,
		LaunchedAt:       &launchedAt,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetLaunchProviderID(database, instanceID, "cancel-on-show"); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	bids := 0
	client := &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		ListAllInstancesFunc: func() ([]cloud.Instance, error) {
			return []cloud.Instance{}, nil
		},
		ShowInstanceFunc: func(string) (*cloud.Instance, error) {
			cancel()
			return &cloud.Instance{Status: cloud.ProviderStatusStopped}, nil
		},
		ChangeBidFunc: func(string, float64) error {
			bids++
			return nil
		},
	}

	if _, err := NewReconciler().ReconcileLaunches(ctx, database, []cloud.Client{client}, nil); err != nil {
		t.Fatal(err)
	}
	if bids != 0 {
		t.Fatalf("ChangeBid calls = %d, want 0 after pass cancellation", bids)
	}
}

func TestReconcileLaunches_GraceDetection(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	// Create a running instance with a provider ID
	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("create instance: %v", err)
	}
	if err := db.SetLaunchProviderID(database, instanceID, "12345"); err != nil {
		t.Fatalf("set provider id: %v", err)
	}

	// Mock client that reports instance as still running
	mockClient := &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		ShowInstanceFunc: func(id string) (*cloud.Instance, error) {
			return &cloud.Instance{Status: cloud.ProviderStatusRunning}, nil
		},
	}

	// With nil r2Client, grace detection is skipped — no reconciliation
	result, err := NewReconciler().ReconcileLaunches(context.Background(), database, []cloud.Client{mockClient}, nil)
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if result.Reconciled != 0 {
		t.Errorf("reconciled = %d, want 0 (nil r2Client)", result.Reconciled)
	}

	// Instance should still be running
	ci, err := db.GetLaunch(database, instanceID)
	if err != nil {
		t.Fatalf("get instance: %v", err)
	}
	if ci.Status != db.LaunchStatusRunning {
		t.Errorf("instance status = %q, want %q", ci.Status, db.LaunchStatusRunning)
	}
}

func TestReconcileLaunches_GraceIgnoredWithActiveJobs(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	prevLogger := slog.Default()
	capture := weftlogging.NewCapturingHandler(slog.LevelWarn)
	slog.SetDefault(slog.New(capture))
	t.Cleanup(func() { slog.SetDefault(prevLogger) })

	// Create a running instance with a provider ID
	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("create instance: %v", err)
	}
	if err := db.SetLaunchProviderID(database, instanceID, "12345"); err != nil {
		t.Fatalf("set provider id: %v", err)
	}

	// Create a job in "running" status associated with this instance
	if _, err := database.Exec(`INSERT INTO jobs (id, working_dir, command, tombstoned) VALUES (1, '/tmp', 'python train.py', 0)`); err != nil {
		t.Fatalf("create job: %v", err)
	}
	priorAttemptID, err := db.CreateAttempt(database, 1, "", &instanceID, db.StatusFailed)
	if err != nil {
		t.Fatalf("create prior attempt: %v", err)
	}
	attemptID, err := db.CreateAttempt(database, 1, "", &instanceID, db.StatusRunning)
	if err != nil {
		t.Fatalf("create active attempt: %v", err)
	}
	if _, err := database.Exec(`UPDATE job_attempts SET start_time = ? WHERE id = ?`, time.Now().Unix(), attemptID); err != nil {
		t.Fatalf("set active attempt start time: %v", err)
	}

	mockClient := &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		ShowInstanceFunc: func(id string) (*cloud.Instance, error) {
			return &cloud.Instance{Status: cloud.ProviderStatusRunning}, nil
		},
	}

	// Override grace check to simulate R2 grace marker detection.
	// This should not be invoked while the launch has an active job.
	origGrace := reconcileCheckR2GraceStatus
	t.Cleanup(func() { reconcileCheckR2GraceStatus = origGrace })
	graceChecks := 0
	reconcileCheckR2GraceStatus = func(_ *r2.Client, ci *db.Launch, dbConn *sql.DB) bool {
		graceChecks++
		_ = db.SetLaunchGraceStarted(dbConn, ci.ID, time.Now().Add(5*time.Minute).Unix())
		return true
	}

	r2Client, _ := newHedgeReconcileTestR2(t)
	putHedgeTestObject(t, r2Client, r2keys.JobAttemptComplete(1, priorAttemptID), []byte("0"))

	result, err := NewReconciler().ReconcileLaunches(context.Background(), database, []cloud.Client{mockClient}, r2Client)
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if result.Reconciled != 0 {
		t.Errorf("reconciled = %d, want 0", result.Reconciled)
	}

	// Verify instance remains running
	ci, err := db.GetLaunch(database, instanceID)
	if err != nil {
		t.Fatalf("get instance: %v", err)
	}
	if ci.Status != db.LaunchStatusRunning {
		t.Errorf("instance status = %q, want %q", ci.Status, db.LaunchStatusRunning)
	}

	// Grace marker should be skipped while the job is active.
	if graceChecks != 0 {
		t.Errorf("grace checks = %d, want 0", graceChecks)
	}

	job, err := db.GetJobByID(database, 1)
	if err != nil {
		t.Fatal(err)
	}
	if job.Status != db.StatusRunning {
		t.Fatalf("active job changed without a completion record: %s", job.Status)
	}
	var activeAttemptStatus string
	if err := database.QueryRow(`SELECT status FROM job_attempts WHERE id = ?`, attemptID).Scan(&activeAttemptStatus); err != nil {
		t.Fatalf("read active physical attempt: %v", err)
	}
	if activeAttemptStatus != string(db.StatusRunning) {
		t.Errorf("active attempt %d status = %q, want %q", attemptID, activeAttemptStatus, db.StatusRunning)
	}
	for _, message := range capture.Messages() {
		if strings.Contains(message, "ignoring grace transition while launch has active jobs") {
			t.Fatalf("unexpected warning-level grace-transition log: %q", message)
		}
	}
}

func TestReconcileLaunches_GraceIgnoredWithPartialCompletion(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("create instance: %v", err)
	}
	if err := db.SetLaunchProviderID(database, instanceID, "12345"); err != nil {
		t.Fatalf("set provider id: %v", err)
	}
	if _, err := database.Exec(`INSERT INTO jobs (id, working_dir, command, tombstoned) VALUES
		(1, '/tmp', 'python train.py', 0), (2, '/tmp', 'python train.py', 0)`); err != nil {
		t.Fatalf("create jobs: %v", err)
	}
	completedAttemptID, err := db.CreateAttempt(database, 1, "", &instanceID, db.StatusRunning)
	if err != nil {
		t.Fatalf("create completed job attempt: %v", err)
	}
	activeAttemptID, err := db.CreateAttempt(database, 2, "", &instanceID, db.StatusRunning)
	if err != nil {
		t.Fatalf("create active peer attempt: %v", err)
	}
	startTime := time.Now().Unix()
	if _, err := database.Exec(`UPDATE job_attempts SET start_time = ? WHERE id IN (?, ?)`, startTime, completedAttemptID, activeAttemptID); err != nil {
		t.Fatalf("set attempt start times: %v", err)
	}

	r2Client, _ := newHedgeReconcileTestR2(t)
	putHedgeTestObject(t, r2Client, r2keys.JobAttemptComplete(1, completedAttemptID), []byte("0"))

	mockClient := &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		ShowInstanceFunc: func(id string) (*cloud.Instance, error) {
			return &cloud.Instance{Status: cloud.ProviderStatusRunning}, nil
		},
	}

	origGrace := reconcileCheckR2GraceStatus
	t.Cleanup(func() { reconcileCheckR2GraceStatus = origGrace })
	graceChecks := 0
	reconcileCheckR2GraceStatus = func(_ *r2.Client, _ *db.Launch, _ *sql.DB) bool {
		graceChecks++
		return true
	}

	result, err := NewReconciler().ReconcileLaunches(context.Background(), database, []cloud.Client{mockClient}, r2Client)
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if result.Reconciled != 0 {
		t.Errorf("reconciled = %d, want 0", result.Reconciled)
	}
	if graceChecks != 0 {
		t.Errorf("grace checks = %d, want 0 while the peer job is active", graceChecks)
	}

	launch, err := db.GetLaunch(database, instanceID)
	if err != nil {
		t.Fatalf("get instance: %v", err)
	}
	if launch.Status != db.LaunchStatusRunning {
		t.Errorf("instance status = %q, want %q", launch.Status, db.LaunchStatusRunning)
	}

	completedJob, err := db.GetJobByID(database, 1)
	if err != nil {
		t.Fatalf("get completed job: %v", err)
	}
	if completedJob.Status != db.StatusCompleted {
		t.Errorf("completed job status = %q, want %q (must not be re-queued)", completedJob.Status, db.StatusCompleted)
	}
	activeJob, err := db.GetJobByID(database, 2)
	if err != nil {
		t.Fatalf("get active peer job: %v", err)
	}
	if activeJob.Status != db.StatusRunning {
		t.Errorf("active peer job status = %q, want %q", activeJob.Status, db.StatusRunning)
	}

	var completedAttemptStatus, activeAttemptStatus string
	if err := database.QueryRow(`SELECT status FROM job_attempts WHERE id = ?`, completedAttemptID).Scan(&completedAttemptStatus); err != nil {
		t.Fatalf("read completed physical attempt: %v", err)
	}
	if err := database.QueryRow(`SELECT status FROM job_attempts WHERE id = ?`, activeAttemptID).Scan(&activeAttemptStatus); err != nil {
		t.Fatalf("read active physical attempt: %v", err)
	}
	if completedAttemptStatus != string(db.StatusCompleted) {
		t.Errorf("completed attempt %d status = %q, want %q", completedAttemptID, completedAttemptStatus, db.StatusCompleted)
	}
	if activeAttemptStatus != string(db.StatusRunning) {
		t.Errorf("active peer attempt %d status = %q, want %q", activeAttemptID, activeAttemptStatus, db.StatusRunning)
	}
}

func TestReconcileLaunches_GraceWhenNoActiveJobs(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("create instance: %v", err)
	}
	if err := db.SetLaunchProviderID(database, instanceID, "12345"); err != nil {
		t.Fatalf("set provider id: %v", err)
	}

	mockClient := &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		ShowInstanceFunc: func(id string) (*cloud.Instance, error) {
			return &cloud.Instance{Status: cloud.ProviderStatusRunning}, nil
		},
	}

	origGrace := reconcileCheckR2GraceStatus
	t.Cleanup(func() { reconcileCheckR2GraceStatus = origGrace })
	reconcileCheckR2GraceStatus = func(_ *r2.Client, ci *db.Launch, dbConn *sql.DB) bool {
		_ = db.SetLaunchGraceStarted(dbConn, ci.ID, time.Now().Add(5*time.Minute).Unix())
		return true
	}

	result, err := NewReconciler().ReconcileLaunches(context.Background(), database, []cloud.Client{mockClient}, &r2.Client{})
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if result.Reconciled != 1 {
		t.Fatalf("reconciled = %d, want 1", result.Reconciled)
	}

	ci, err := db.GetLaunch(database, instanceID)
	if err != nil {
		t.Fatalf("get instance: %v", err)
	}
	if ci.Status != db.LaunchStatusGrace {
		t.Fatalf("instance status = %q, want %q", ci.Status, db.LaunchStatusGrace)
	}
}

// Regression test: while the agent runs resubmitted jobs it rewrites the
// grace status marker with state "running" and a possibly stale
// (pre-extension) deadline. Reconcile must not treat that marker as grace —
// stamping the stale deadline would let the grace-expiry check force-destroy
// a working instance in the inter-job window.
func TestApplyGraceStatusMarker_RunningStateDoesNotEnterGrace(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("create instance: %v", err)
	}
	ci, err := db.GetLaunch(database, instanceID)
	if err != nil {
		t.Fatalf("get instance: %v", err)
	}

	staleDeadline := time.Now().Add(-10 * time.Minute).Format(time.RFC3339)
	marker := fmt.Sprintf(`{"state":"running","deadline":%q,"failed_jobs":[42]}`, staleDeadline)

	if applyGraceStatusMarker(marker, ci, database) {
		t.Fatal("applyGraceStatusMarker = true for state=running, want false")
	}

	ci, err = db.GetLaunch(database, instanceID)
	if err != nil {
		t.Fatalf("get instance: %v", err)
	}
	if ci.Status != db.LaunchStatusRunning {
		t.Errorf("instance status = %q, want %q", ci.Status, db.LaunchStatusRunning)
	}
	if ci.GraceDeadline != nil {
		t.Errorf("GraceDeadline = %v, want nil (stale deadline must not be stamped)", *ci.GraceDeadline)
	}
}

func TestApplyGraceStatusMarker_WaitingStateEntersGrace(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("create instance: %v", err)
	}
	ci, err := db.GetLaunch(database, instanceID)
	if err != nil {
		t.Fatalf("get instance: %v", err)
	}

	deadline := time.Now().Add(5 * time.Minute).Truncate(time.Second)
	marker := fmt.Sprintf(`{"state":"waiting","deadline":%q}`, deadline.Format(time.RFC3339))

	if !applyGraceStatusMarker(marker, ci, database) {
		t.Fatal("applyGraceStatusMarker = false for state=waiting, want true")
	}

	ci, err = db.GetLaunch(database, instanceID)
	if err != nil {
		t.Fatalf("get instance: %v", err)
	}
	if ci.Status != db.LaunchStatusGrace {
		t.Errorf("instance status = %q, want %q", ci.Status, db.LaunchStatusGrace)
	}
	if ci.GraceDeadline == nil {
		t.Fatal("GraceDeadline = nil, want marker deadline")
	}
	if *ci.GraceDeadline != deadline.Unix() {
		t.Errorf("GraceDeadline = %d, want %d", *ci.GraceDeadline, deadline.Unix())
	}
}

func TestReconcileLaunches_TerminalTransitionSyncsJobCompletions(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	// Create a running instance with a provider ID
	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("create instance: %v", err)
	}
	if err := db.SetLaunchProviderID(database, instanceID, "12345"); err != nil {
		t.Fatalf("set provider id: %v", err)
	}

	// Create a job in "running" status associated with this instance
	if _, err := database.Exec(`INSERT INTO jobs (id, working_dir, command, tombstoned) VALUES (1, '/tmp', 'python train.py', 0)`); err != nil {
		t.Fatalf("create job: %v", err)
	}
	attemptID, err := db.CreateAttempt(database, 1, "", &instanceID, db.StatusRunning)
	if err != nil {
		t.Fatalf("create attempt: %v", err)
	}
	database.Exec(`UPDATE job_attempts SET start_time = ? WHERE job_id = 1 AND end_time IS NULL`, time.Now().Unix())
	// Provider reports instance as exited (dead)
	mockClient := &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		ShowInstanceFunc: func(id string) (*cloud.Instance, error) {
			return &cloud.Instance{Status: cloud.ProviderStatusExited}, nil
		},
	}

	r2Client, _ := newHedgeReconcileTestR2(t)
	endTime := time.Now().Unix()
	putHedgeTestObject(t, r2Client, r2keys.JobAttemptComplete(1, attemptID), []byte("0"))
	completion := fmt.Sprintf(`{"run_id":%d,"exit_code":0,"start_time":%d,"end_time":%d}`, attemptID, endTime-1, endTime)
	putHedgeTestObject(t, r2Client, r2keys.JobAttemptResultsPrefix(1, attemptID)+"1.completion.json", []byte(completion))

	rec := NewReconciler()
	rec.deadConfirmTime = -1 // skip hysteresis
	result, err := rec.ReconcileLaunches(context.Background(), database, []cloud.Client{mockClient}, r2Client)
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if result.Reconciled != 1 {
		t.Errorf("reconciled = %d, want 1", result.Reconciled)
	}

	// The completed command must survive the provider's terminal transition.
	var jobStatus string
	database.QueryRow(`SELECT status FROM job_attempts WHERE job_id = 1 ORDER BY id DESC LIMIT 1`).Scan(&jobStatus)
	if jobStatus != string(db.StatusCompleted) {
		t.Errorf("job status = %q, want %q (should not be re-queued)", jobStatus, db.StatusCompleted)
	}
}

func TestReconcileLaunches_SyncFailureOrphansJob(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	// Create a running instance with a provider ID
	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "H100_SXM",
	})
	if err != nil {
		t.Fatalf("create instance: %v", err)
	}
	if err := db.SetLaunchProviderID(database, instanceID, "33840670"); err != nil {
		t.Fatalf("set provider id: %v", err)
	}

	// Create two jobs: one completed, one still running
	now := time.Now().Unix()
	for _, id := range []int{1, 2} {
		if _, err := database.Exec(`INSERT INTO jobs (id, working_dir, command, tombstoned) VALUES (?, '/tmp', 'python train.py', 0)`, id); err != nil {
			t.Fatalf("create job %d: %v", id, err)
		}
	}
	if _, err := db.CreateAttempt(database, 1, "", &instanceID, db.StatusCompleted); err != nil {
		t.Fatalf("create attempt 1: %v", err)
	}
	database.Exec(`UPDATE job_attempts SET start_time = ?, end_time = ?, exit_code = 0 WHERE job_id = 1`, now-10, now)
	if _, err := db.CreateAttempt(database, 2, "", &instanceID, db.StatusRunning); err != nil {
		t.Fatalf("create attempt 2: %v", err)
	}
	database.Exec(`UPDATE job_attempts SET start_time = ? WHERE job_id = 2 AND end_time IS NULL`, now-10)

	// Provider reports instance as exited (dead)
	mockClient := &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		ShowInstanceFunc: func(id string) (*cloud.Instance, error) {
			return &cloud.Instance{Status: cloud.ProviderStatusExited}, nil
		},
	}

	// Sync fails for job 2 (simulates the race: results not uploaded yet)
	origSync := reconcileCheckAndSyncJobComplete
	t.Cleanup(func() { reconcileCheckAndSyncJobComplete = origSync })
	reconcileCheckAndSyncJobComplete = func(_ context.Context, _ *r2.Client, _ *sql.DB, jobID int64) bool {
		return false // results not available
	}

	rec := NewReconciler()
	rec.deadConfirmTime = -1 // skip hysteresis
	_, err = rec.ReconcileLaunches(context.Background(), database, []cloud.Client{mockClient}, &r2.Client{})
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}

	// Job 2 should be orphaned (reset to queued via requested_status)
	job2, err := db.GetJobByID(database, 2)
	if err != nil {
		t.Fatalf("get job 2: %v", err)
	}
	if job2.Status != db.StatusQueued {
		t.Errorf("job 2 status = %q, want %q (should be re-queued after orphaning)", job2.Status, db.StatusQueued)
	}

	// Check the orphaned attempt outcome on job 2's attempts
	attempts, _ := db.GetLaunchAttempts(database, 2)
	var hasOrphaned bool
	for _, a := range attempts {
		if a.Outcome == db.AttemptOutcomeOrphaned {
			hasOrphaned = true
		}
	}
	if !hasOrphaned {
		t.Errorf("expected an attempt with orphaned outcome for job 2")
	}
}

func TestReconcileLaunches_RunningInstance(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	// Create a running instance
	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("create instance: %v", err)
	}
	if err := db.SetLaunchProviderID(database, instanceID, "12345"); err != nil {
		t.Fatalf("set provider id: %v", err)
	}

	// Mock client that reports the instance as still running
	mockClient := &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		ShowInstanceFunc: func(id string) (*cloud.Instance, error) {
			return &cloud.Instance{Status: cloud.ProviderStatusRunning}, nil
		},
	}

	// Reconcile — nothing should change
	result, err := NewReconciler().ReconcileLaunches(context.Background(), database, []cloud.Client{mockClient}, nil)
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if result.Reconciled != 0 {
		t.Errorf("reconciled = %d, want 0", result.Reconciled)
	}
}

func TestReconcileLaunches_StaleHeartbeatWithoutAgentMarksFailed(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("create instance: %v", err)
	}
	if err := db.SetLaunchProviderID(database, instanceID, "stale-123"); err != nil {
		t.Fatalf("set provider id: %v", err)
	}

	for _, jobID := range []int64{1, 2} {
		if _, err := database.Exec(`INSERT INTO jobs (id, working_dir, command, tombstoned) VALUES (?, '/tmp', 'python train.py', 0)`, jobID); err != nil {
			t.Fatalf("create job %d: %v", jobID, err)
		}
		if _, err := db.CreateAttempt(database, jobID, "", &instanceID, db.StatusQueued); err != nil {
			t.Fatalf("create attempt for job %d: %v", jobID, err)
		}
	}

	origFetchHeartbeat := fetchReconcileHeartbeat
	origProbeCampaignAgent := probeCampaignAgent
	t.Cleanup(func() {
		fetchReconcileHeartbeat = origFetchHeartbeat
		probeCampaignAgent = origProbeCampaignAgent
	})

	fetchReconcileHeartbeat = func(ctx context.Context, r2Client *r2.Client, instanceID int64) (*HeartbeatSample, time.Duration) {
		return &HeartbeatSample{Ts: time.Now().Add(-10 * time.Minute).Unix()}, 10 * time.Minute
	}
	probeCampaignAgent = func(_ context.Context, inst *cloud.Instance, timeout time.Duration) (bool, error) {
		return false, nil
	}

	var destroyedID string
	destroyed := false
	mockClient := &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		ShowInstanceFunc: func(id string) (*cloud.Instance, error) {
			status := cloud.ProviderStatusRunning
			if destroyed {
				status = cloud.ProviderStatusDestroyed
			}
			return &cloud.Instance{
				ProviderID: id,
				Status:     status,
				SSHHost:    "ssh6.vast.ai",
				SSHPort:    22,
			}, nil
		},
		DestroyInstanceFunc: func(id string) error {
			destroyedID = id
			destroyed = true
			return nil
		},
	}

	result, err := NewReconciler().ReconcileLaunches(context.Background(), database, []cloud.Client{mockClient}, &r2.Client{})
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if result.Reconciled != 1 {
		t.Fatalf("reconciled = %d, want 1", result.Reconciled)
	}
	if destroyedID != "stale-123" {
		t.Fatalf("DestroyInstance called with %q, want %q", destroyedID, "stale-123")
	}

	ci, err := db.GetLaunch(database, instanceID)
	if err != nil {
		t.Fatalf("get instance: %v", err)
	}
	if ci.Status != db.LaunchStatusFailed {
		t.Fatalf("instance status = %q, want %q", ci.Status, db.LaunchStatusFailed)
	}

	for _, jobID := range []int64{1, 2} {
		job, err := db.GetJobByID(database, jobID)
		if err != nil {
			t.Fatalf("get job %d: %v", jobID, err)
		}
		if job.Status != db.StatusQueued {
			t.Fatalf("job %d status = %q, want %q", jobID, job.Status, db.StatusQueued)
		}
	}

	if got := countLifecycleEvents(t, database, db.EventReconcileStaleHeartbeat); got != 1 {
		t.Fatalf("stale-heartbeat lifecycle events = %d, want 1", got)
	}
}

func TestCheckStaleHeartbeat_UnknownObservationDoesNotProbe(t *testing.T) {
	origFetchHeartbeat := fetchReconcileHeartbeat
	origProbeCampaignAgent := probeCampaignAgent
	t.Cleanup(func() {
		fetchReconcileHeartbeat = origFetchHeartbeat
		probeCampaignAgent = origProbeCampaignAgent
	})
	fetchReconcileHeartbeat = func(context.Context, *r2.Client, int64) (*HeartbeatSample, time.Duration) {
		return &HeartbeatSample{observationUnknown: true}, 10 * time.Minute
	}
	probeCampaignAgent = func(context.Context, *cloud.Instance, time.Duration) (bool, error) {
		t.Fatal("SSH probe must not run when a liveness source is unreadable")
		return false, nil
	}
	action := NewReconciler().checkStaleHeartbeat(
		context.Background(),
		&r2.Client{},
		&db.Launch{ID: 1, Status: db.LaunchStatusRunning},
		&cloud.Instance{ProviderID: "provider-1", Status: cloud.ProviderStatusRunning},
		time.Now(),
	)
	if action.Kind != ActionNone {
		t.Fatalf("action = %+v, want none for unknown liveness observation", action)
	}
}

// Regression for wi6900: the shared decision layer used to destroy a running
// instance from heartbeat age before the reconciler could perform its SSH
// probe. A successful probe is positive evidence that the agent is alive and
// must prevent teardown even when the R2 heartbeat is stale.
func TestReconcileLaunches_StaleHeartbeatWithLiveAgentDoesNotTerminate(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	agentReady := time.Now().Add(-25 * time.Minute).Unix()
	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:           db.LaunchStatusRunning,
		Provider:         "vastai",
		GPUSpec:          "H200",
		AgentReadyAtUnix: &agentReady,
	})
	if err != nil {
		t.Fatalf("create instance: %v", err)
	}
	if err := db.SetLaunchProviderID(database, instanceID, "live-123"); err != nil {
		t.Fatalf("set provider id: %v", err)
	}
	if _, err := database.Exec(`INSERT INTO jobs (id, working_dir, command, tombstoned) VALUES (1, '/tmp', 'python train.py', 0)`); err != nil {
		t.Fatalf("create job: %v", err)
	}
	if _, err := db.CreateAttempt(database, 1, "", &instanceID, db.StatusRunning); err != nil {
		t.Fatalf("create attempt: %v", err)
	}

	origSyncFetchHeartbeat := syncFetchHeartbeat
	origFetchHeartbeat := fetchReconcileHeartbeat
	origProbeCampaignAgent := probeCampaignAgent
	t.Cleanup(func() {
		syncFetchHeartbeat = origSyncFetchHeartbeat
		fetchReconcileHeartbeat = origFetchHeartbeat
		probeCampaignAgent = origProbeCampaignAgent
	})
	agentAlive := true
	staleSample := &HeartbeatSample{Ts: time.Now().Add(-10 * time.Minute).Unix(), AgentAlive: &agentAlive}
	syncFetchHeartbeat = func(context.Context, *r2.Client, int64) (*HeartbeatSample, time.Duration) {
		return staleSample, 10 * time.Minute
	}
	fetchReconcileHeartbeat = func(context.Context, *r2.Client, int64) (*HeartbeatSample, time.Duration) {
		return staleSample, 10 * time.Minute
	}
	probeCampaignAgent = func(context.Context, *cloud.Instance, time.Duration) (bool, error) {
		return true, nil
	}

	var destroyCalls int
	mockClient := &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		ShowInstanceFunc: func(id string) (*cloud.Instance, error) {
			return &cloud.Instance{ProviderID: id, Status: cloud.ProviderStatusRunning}, nil
		},
		DestroyInstanceFunc: func(string) error {
			destroyCalls++
			return nil
		},
	}

	result, err := NewReconciler().ReconcileLaunches(context.Background(), database, []cloud.Client{mockClient}, &r2.Client{})
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if result.Reconciled != 0 {
		t.Fatalf("reconciled = %d, want 0 while agent probe is alive", result.Reconciled)
	}
	if destroyCalls != 0 {
		t.Fatalf("destroy calls = %d, want 0 while agent probe is alive", destroyCalls)
	}
	ci, err := db.GetLaunch(database, instanceID)
	if err != nil {
		t.Fatalf("get instance: %v", err)
	}
	if ci.Status != db.LaunchStatusRunning {
		t.Fatalf("instance status = %q, want %q", ci.Status, db.LaunchStatusRunning)
	}
}

// Regression: when the stale-heartbeat path cannot destroy the provider
// instance (provider API unreachable), the launch must NOT be marked
// failed and its jobs must NOT be requeued — the instance may still be
// running the job, and requeueing would double-run it against the
// abandoned attempt. The terminal transition is deferred to a later pass
// whose destroy succeeds, mirroring ExecuteAction.
func TestReconcileLaunches_StaleHeartbeatDestroyFailure_DefersFailedStatus(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("create instance: %v", err)
	}
	if err := db.SetLaunchProviderID(database, instanceID, "stale-999"); err != nil {
		t.Fatalf("set provider id: %v", err)
	}

	if _, err := database.Exec(`INSERT INTO jobs (id, working_dir, command, tombstoned) VALUES (1, '/tmp', 'python train.py', 0)`); err != nil {
		t.Fatalf("create job: %v", err)
	}
	if _, err := db.CreateAttempt(database, 1, "", &instanceID, db.StatusQueued); err != nil {
		t.Fatalf("create attempt: %v", err)
	}

	origFetchHeartbeat := fetchReconcileHeartbeat
	origProbeCampaignAgent := probeCampaignAgent
	t.Cleanup(func() {
		fetchReconcileHeartbeat = origFetchHeartbeat
		probeCampaignAgent = origProbeCampaignAgent
	})
	fetchReconcileHeartbeat = func(ctx context.Context, r2Client *r2.Client, instanceID int64) (*HeartbeatSample, time.Duration) {
		return &HeartbeatSample{Ts: time.Now().Add(-10 * time.Minute).Unix()}, 10 * time.Minute
	}
	// Probe succeeds and reports the agent gone — positive evidence, so
	// only the destroy failure holds the termination back.
	probeCampaignAgent = func(_ context.Context, inst *cloud.Instance, timeout time.Duration) (bool, error) {
		return false, nil
	}

	destroyFails := true
	destroyed := false
	var destroyCalls int
	mockClient := &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		ShowInstanceFunc: func(id string) (*cloud.Instance, error) {
			status := cloud.ProviderStatusRunning
			if destroyed {
				status = cloud.ProviderStatusDestroyed
			}
			return &cloud.Instance{ProviderID: id, Status: status}, nil
		},
		DestroyInstanceFunc: func(id string) error {
			destroyCalls++
			if destroyFails {
				return errors.New("provider API unreachable")
			}
			destroyed = true
			return nil
		},
	}

	r := NewReconciler()

	// Pass 1: destroy fails — launch must stay running, job must stay attached.
	result, err := r.ReconcileLaunches(context.Background(), database, []cloud.Client{mockClient}, &r2.Client{})
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if result.Reconciled != 0 {
		t.Fatalf("reconciled = %d, want 0 while destroy fails", result.Reconciled)
	}
	if destroyCalls != 1 {
		t.Fatalf("destroy calls = %d, want 1", destroyCalls)
	}
	ci, err := db.GetLaunch(database, instanceID)
	if err != nil {
		t.Fatalf("get instance: %v", err)
	}
	if ci.Status != db.LaunchStatusRunning {
		t.Fatalf("instance status = %q, want still %q after failed destroy", ci.Status, db.LaunchStatusRunning)
	}
	job, err := db.GetJobByID(database, 1)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.LaunchID == nil || *job.LaunchID != instanceID {
		t.Fatalf("job launch = %v, want still attached to launch %d after failed destroy", job.LaunchID, instanceID)
	}

	// Pass 2: destroy succeeds — now the launch fails and the job requeues.
	destroyFails = false
	result, err = r.ReconcileLaunches(context.Background(), database, []cloud.Client{mockClient}, &r2.Client{})
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if result.Reconciled != 1 {
		t.Fatalf("reconciled = %d, want 1 once destroy succeeds", result.Reconciled)
	}
	if destroyCalls != 2 {
		t.Fatalf("destroy calls = %d, want 2 (retried on the later pass)", destroyCalls)
	}
	ci, err = db.GetLaunch(database, instanceID)
	if err != nil {
		t.Fatalf("get instance: %v", err)
	}
	if ci.Status != db.LaunchStatusFailed {
		t.Fatalf("instance status = %q, want %q", ci.Status, db.LaunchStatusFailed)
	}
	job, err = db.GetJobByID(database, 1)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.Status != db.StatusQueued {
		t.Fatalf("job status = %q, want %q", job.Status, db.StatusQueued)
	}
	if job.LaunchID != nil {
		t.Fatalf("job launch = %d, want detached after requeue", *job.LaunchID)
	}
}

func TestReconcileLaunches_TerminationIntent_DestroysAndMarksFailed(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("create instance: %v", err)
	}
	if err := db.SetLaunchProviderID(database, instanceID, "intent-123"); err != nil {
		t.Fatalf("set provider id: %v", err)
	}

	jobID, err := db.RecordQueuedWithGPU(database, "", "/tmp", "python train.py", "test", "")
	if err != nil {
		t.Fatalf("queue job: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, instanceID); err != nil {
		t.Fatalf("assign job: %v", err)
	}

	origFetchIntent := syncFetchTermIntent
	t.Cleanup(func() {
		syncFetchTermIntent = origFetchIntent
	})
	syncFetchTermIntent = func(_ context.Context, _ *r2.Client, id int64) (*instanceintent.Marker, error) {
		if id != instanceID {
			return nil, nil
		}
		return &instanceintent.Marker{
			TerminalStatus:    db.LaunchStatusFailed,
			TerminationReason: db.TerminationReasonDiskFull,
			Phase:             "disk-full:246",
			JobID:             246,
			RequestedAtUnix:   time.Now().Unix(),
		}, nil
	}

	var destroyedID string
	destroyed := false
	mockClient := &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		ShowInstanceFunc: func(id string) (*cloud.Instance, error) {
			if destroyed {
				return &cloud.Instance{ProviderID: id, Status: cloud.ProviderStatusDestroyed}, nil
			}
			return &cloud.Instance{ProviderID: id, Status: cloud.ProviderStatusRunning}, nil
		},
		DestroyInstanceFunc: func(id string) error {
			destroyedID = id
			destroyed = true
			return nil
		},
	}

	result, err := NewReconciler().ReconcileLaunches(context.Background(), database, []cloud.Client{mockClient}, &r2.Client{})
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if result.Reconciled != 1 {
		t.Fatalf("reconciled = %d, want one terminal transition", result.Reconciled)
	}
	if destroyedID != "intent-123" {
		t.Fatalf("DestroyInstance called with %q, want %q", destroyedID, "intent-123")
	}

	ci, err := db.GetLaunch(database, instanceID)
	if err != nil {
		t.Fatalf("get instance: %v", err)
	}
	if ci.Status != db.LaunchStatusFailed {
		t.Fatalf("instance status = %q, want %q", ci.Status, db.LaunchStatusFailed)
	}
	if ci.TerminationReason != db.TerminationReasonDiskFull {
		t.Fatalf("termination reason = %q, want %q", ci.TerminationReason, db.TerminationReasonDiskFull)
	}
	if ci.TerminationRequestedAt == nil || *ci.TerminationRequestedAt == 0 {
		t.Fatalf("termination requested at = %v, want non-nil", ci.TerminationRequestedAt)
	}
	if ci.TerminationIntent == nil || ci.TerminationIntent.TerminationReason != db.TerminationReasonDiskFull {
		t.Fatalf("termination intent = %+v, want disk_full marker", ci.TerminationIntent)
	}

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.Status != db.StatusQueued {
		t.Fatalf("job status = %q, want %q", job.Status, db.StatusQueued)
	}
}

func TestReconcileLaunches_RecoversCancelledDestroyIntentAfterCrash(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()
	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("create instance: %v", err)
	}
	if err := db.SetLaunchProviderID(database, instanceID, "cancel-crash-recovery"); err != nil {
		t.Fatalf("set provider id: %v", err)
	}
	jobID, err := db.RecordQueuedWithGPU(database, "", t.TempDir(), "python train.py", "test", "")
	if err != nil {
		t.Fatalf("queue job: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, instanceID); err != nil {
		t.Fatalf("assign job: %v", err)
	}
	if _, err := db.RecordLaunchDestroyIntent(database, instanceID, db.LaunchStatusCancelled, db.TerminationReasonCancelled); err != nil {
		t.Fatalf("seed write-ahead destroy intent: %v", err)
	}

	client := &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		ShowInstanceFunc: func(string) (*cloud.Instance, error) {
			return nil, cloud.ErrInstanceNotFound
		},
		DestroyInstanceFunc: func(string) error {
			return cloud.ErrInstanceNotFound
		},
	}
	result, err := NewReconciler().ReconcileLaunches(context.Background(), database, []cloud.Client{client}, nil)
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if result.Reconciled != 1 {
		t.Fatalf("reconciled = %d, want recovered terminal transition", result.Reconciled)
	}
	launch, err := db.GetLaunch(database, instanceID)
	if err != nil {
		t.Fatalf("get launch: %v", err)
	}
	if launch.Status != db.LaunchStatusCancelled || launch.TerminationIntent == nil || launch.TerminationIntent.EffectiveState() != instanceintent.StateSucceeded {
		t.Fatalf("recovered launch = status %q, intent %+v; want cancelled/succeeded", launch.Status, launch.TerminationIntent)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.LaunchID != nil {
		t.Fatalf("job launch = %v, want detached after recovered cancellation", job.LaunchID)
	}
}

func TestReconcileLaunches_RecoversDestroyIntentProviderIDFallbackAfterCrash(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()
	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status: db.LaunchStatusLaunching, Provider: "vastai", GPUSpec: "RTX_4090",
	})
	if err != nil {
		t.Fatalf("create instance: %v", err)
	}
	jobID, err := db.RecordQueuedWithGPU(database, "", t.TempDir(), "python train.py", "test", "")
	if err != nil {
		t.Fatalf("queue job: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, instanceID); err != nil {
		t.Fatalf("assign job: %v", err)
	}
	intent, err := db.RecordLaunchDestroyIntentWithProviderID(
		database, instanceID, db.LaunchStatusFailed, db.TerminationReasonInfraFailure, "unrecorded-provider-1",
	)
	if err != nil {
		t.Fatalf("seed provider-ID fallback intent: %v", err)
	}
	if intent.ProviderInstanceID != "unrecorded-provider-1" {
		t.Fatalf("intent provider ID = %q", intent.ProviderInstanceID)
	}

	var shownID string
	client := &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		ShowInstanceFunc: func(id string) (*cloud.Instance, error) {
			shownID = id
			return nil, cloud.ErrInstanceNotFound
		},
	}
	result, err := NewReconciler().ReconcileLaunches(context.Background(), database, []cloud.Client{client}, nil)
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if shownID != "unrecorded-provider-1" {
		t.Fatalf("provider lookup ID = %q, want fallback ID", shownID)
	}
	if result.Reconciled != 1 {
		t.Fatalf("reconciled = %d, want recovered terminal transition", result.Reconciled)
	}
	launch, err := db.GetLaunch(database, instanceID)
	if err != nil {
		t.Fatalf("get launch: %v", err)
	}
	if launch.ProviderInstanceID != "" {
		t.Fatalf("ordinary provider ID = %q, want empty to exercise fallback", launch.ProviderInstanceID)
	}
	if launch.Status != db.LaunchStatusFailed || launch.TerminationIntent == nil || launch.TerminationIntent.EffectiveState() != instanceintent.StateSucceeded {
		t.Fatalf("recovered launch = status %q, intent %+v; want failed/succeeded", launch.Status, launch.TerminationIntent)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.LaunchID != nil {
		t.Fatalf("job launch = %v, want detached after recovered post-create failure", job.LaunchID)
	}
}

func TestReconcileLaunches_SafetyNetMarksDestroyConfirmedWhenProviderGone(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("create instance: %v", err)
	}
	if err := db.UpdateLaunchStatus(database, instanceID, db.LaunchStatusCompleted, db.TerminationReasonCompleted); err != nil {
		t.Fatalf("mark completed: %v", err)
	}
	if err := db.SetLaunchProviderID(database, instanceID, "intent-gone-123"); err != nil {
		t.Fatalf("set provider id: %v", err)
	}
	if err := db.UpdateLaunchTerminationIntent(database, instanceID, &instanceintent.Marker{
		TerminalStatus:       db.LaunchStatusCompleted,
		TerminationReason:    db.TerminationReasonCompleted,
		RequestedAtUnix:      time.Now().Add(-30 * time.Second).Unix(),
		DestroyStartedAtUnix: time.Now().Add(-25 * time.Second).Unix(),
	}); err != nil {
		t.Fatalf("set termination intent: %v", err)
	}

	mockClient := &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		ShowInstanceFunc: func(id string) (*cloud.Instance, error) {
			return nil, cloud.ErrInstanceNotFound
		},
	}

	result, err := NewReconciler().ReconcileLaunches(context.Background(), database, []cloud.Client{mockClient}, nil)
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if result.Reconciled != 1 {
		t.Fatalf("reconciled = %d, want 1", result.Reconciled)
	}

	ci, err := db.GetLaunch(database, instanceID)
	if err != nil {
		t.Fatalf("get instance: %v", err)
	}
	if ci.TerminationIntent == nil || ci.TerminationIntent.DestroySucceededAtUnix == 0 {
		t.Fatalf("termination intent = %+v, want destroy_succeeded_at_unix set", ci.TerminationIntent)
	}
}

func TestReconcileLaunches_StaleHeartbeatUnreachableProbeRequiresRepeatedFailures(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("create instance: %v", err)
	}
	if err := db.SetLaunchProviderID(database, instanceID, "probe-err-123"); err != nil {
		t.Fatalf("set provider id: %v", err)
	}

	jobID, err := db.RecordQueuedWithGPU(database, "", "/tmp", "python train.py", "test", "")
	if err != nil {
		t.Fatalf("queue job: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, instanceID); err != nil {
		t.Fatalf("assign job: %v", err)
	}

	origFetchHeartbeat := fetchReconcileHeartbeat
	origProbeCampaignAgent := probeCampaignAgent
	t.Cleanup(func() {
		fetchReconcileHeartbeat = origFetchHeartbeat
		probeCampaignAgent = origProbeCampaignAgent
	})

	fetchReconcileHeartbeat = func(ctx context.Context, r2Client *r2.Client, instanceID int64) (*HeartbeatSample, time.Duration) {
		return &HeartbeatSample{Ts: time.Now().Add(-10 * time.Minute).Unix()}, 10 * time.Minute
	}
	probeCampaignAgent = func(_ context.Context, inst *cloud.Instance, timeout time.Duration) (bool, error) {
		return false, context.DeadlineExceeded
	}

	var destroyCalls int
	destroyed := false
	mockClient := &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		ShowInstanceFunc: func(id string) (*cloud.Instance, error) {
			status := cloud.ProviderStatusRunning
			if destroyed {
				status = cloud.ProviderStatusDestroyed
			}
			return &cloud.Instance{ProviderID: id, Status: status}, nil
		},
		DestroyInstanceFunc: func(id string) error {
			destroyCalls++
			destroyed = true
			return nil
		},
	}

	reconciler := NewReconciler()
	for i := 0; i < minProbeFailureAttempts-1; i++ {
		result, err := reconciler.ReconcileLaunches(context.Background(), database, []cloud.Client{mockClient}, &r2.Client{})
		if err != nil {
			t.Fatalf("reconcile attempt %d: %v", i+1, err)
		}
		if result.Reconciled != 0 {
			t.Fatalf("reconcile attempt %d = %d, want 0 before threshold", i+1, result.Reconciled)
		}
	}

	// The attempt minimum alone is not enough: the next pass reaches
	// minProbeFailureAttempts but the failure window has not elapsed.
	result, err := reconciler.ReconcileLaunches(context.Background(), database, []cloud.Client{mockClient}, &r2.Client{})
	if err != nil {
		t.Fatalf("reconcile at attempt threshold: %v", err)
	}
	if result.Reconciled != 0 {
		t.Fatalf("reconcile at attempt threshold = %d, want 0 while window not elapsed", result.Reconciled)
	}

	// Backdate the failure-window start so both minimums are met.
	backdateProbeFailureWindow(reconciler, instanceID)

	result, err = reconciler.ReconcileLaunches(context.Background(), database, []cloud.Client{mockClient}, &r2.Client{})
	if err != nil {
		t.Fatalf("reconcile final attempt: %v", err)
	}
	if result.Reconciled != 1 {
		t.Fatalf("reconcile final attempt = %d, want 1", result.Reconciled)
	}
	if destroyCalls != 1 {
		t.Fatalf("destroy calls = %d, want 1", destroyCalls)
	}
}

func TestCheckStaleHeartbeat_UsesEarlyLifeThreshold(t *testing.T) {
	now := time.Now()
	readyAt := now.Add(-time.Minute).Unix()
	ci := &db.Launch{
		ID:               42,
		Status:           db.LaunchStatusRunning,
		AgentReadyAtUnix: &readyAt,
	}

	origFetchHeartbeat := fetchReconcileHeartbeat
	origProbeCampaignAgent := probeCampaignAgent
	t.Cleanup(func() {
		fetchReconcileHeartbeat = origFetchHeartbeat
		probeCampaignAgent = origProbeCampaignAgent
	})
	fetchReconcileHeartbeat = func(context.Context, *r2.Client, int64) (*HeartbeatSample, time.Duration) {
		return &HeartbeatSample{Ts: now.Add(-6 * time.Minute).Unix()}, 6 * time.Minute
	}
	probeCalls := 0
	probeCampaignAgent = func(context.Context, *cloud.Instance, time.Duration) (bool, error) {
		probeCalls++
		return false, nil
	}

	action := NewReconciler().checkStaleHeartbeat(context.Background(), &r2.Client{}, ci, &cloud.Instance{}, time.Now())
	if action.Kind != ActionNone {
		t.Fatalf("action = %+v, want no stale-heartbeat action inside the 8-minute early-life threshold", action)
	}
	if probeCalls != 0 {
		t.Fatalf("agent probe calls = %d, want 0 before early-life heartbeat is stale", probeCalls)
	}
}

func TestReconcileLaunches_StaleHeartbeatDoesNotProbeWithoutProviderSnapshot(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:       db.LaunchStatusRunning,
		Provider:     "vastai",
		GPUSpec:      "RTX_4090",
		InstanceType: cloud.InstanceTypeInterruptible,
	})
	if err != nil {
		t.Fatalf("create instance: %v", err)
	}
	if err := db.SetLaunchProviderID(database, instanceID, "poll-unavailable-123"); err != nil {
		t.Fatalf("set provider id: %v", err)
	}

	origSyncHeartbeat := syncFetchHeartbeat
	origFetchHeartbeat := fetchReconcileHeartbeat
	origProbeCampaignAgent := probeCampaignAgent
	t.Cleanup(func() {
		syncFetchHeartbeat = origSyncHeartbeat
		fetchReconcileHeartbeat = origFetchHeartbeat
		probeCampaignAgent = origProbeCampaignAgent
	})
	staleHeartbeat := func(context.Context, *r2.Client, int64) (*HeartbeatSample, time.Duration) {
		return &HeartbeatSample{Ts: time.Now().Add(-10 * time.Minute).Unix()}, 10 * time.Minute
	}
	syncFetchHeartbeat = staleHeartbeat
	fetchReconcileHeartbeat = staleHeartbeat
	probeCalls := 0
	probeCampaignAgent = func(context.Context, *cloud.Instance, time.Duration) (bool, error) {
		probeCalls++
		return false, context.DeadlineExceeded
	}

	providerErr := errors.New("provider API unavailable")
	client := &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		ListAllInstancesFunc: func() ([]cloud.Instance, error) {
			return nil, providerErr
		},
		ShowInstanceFunc: func(string) (*cloud.Instance, error) {
			return nil, providerErr
		},
	}
	if _, err := NewReconciler().ReconcileLaunches(context.Background(), database, []cloud.Client{client}, &r2.Client{}); err != nil {
		t.Fatalf("ReconcileLaunches: %v", err)
	}
	if probeCalls != 0 {
		t.Fatalf("agent probe calls = %d, want 0 without a provider instance snapshot", probeCalls)
	}
	launch, err := db.GetLaunch(database, instanceID)
	if err != nil {
		t.Fatalf("get instance: %v", err)
	}
	if launch.Status != db.LaunchStatusRunning {
		t.Fatalf("launch status = %q, want %q while provider observation is unknown", launch.Status, db.LaunchStatusRunning)
	}
}

func TestReconcileLaunches_StaleHeartbeatProviderUnknownBounded(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:       db.LaunchStatusRunning,
		Provider:     "vastai",
		GPUSpec:      "RTX_4090",
		InstanceType: cloud.InstanceTypeInterruptible,
	})
	if err != nil {
		t.Fatalf("create instance: %v", err)
	}
	if err := db.SetLaunchProviderID(database, instanceID, "poll-unavailable-bounded"); err != nil {
		t.Fatalf("set provider id: %v", err)
	}

	origSyncHeartbeat := syncFetchHeartbeat
	origFetchHeartbeat := fetchReconcileHeartbeat
	t.Cleanup(func() {
		syncFetchHeartbeat = origSyncHeartbeat
		fetchReconcileHeartbeat = origFetchHeartbeat
	})
	staleHeartbeat := func(context.Context, *r2.Client, int64) (*HeartbeatSample, time.Duration) {
		return &HeartbeatSample{Ts: time.Now().Add(-10 * time.Minute).Unix()}, 10 * time.Minute
	}
	syncFetchHeartbeat = staleHeartbeat
	fetchReconcileHeartbeat = staleHeartbeat

	providerErr := errors.New("provider API unavailable")
	destroyCalls := 0
	client := &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		ListAllInstancesFunc: func() ([]cloud.Instance, error) {
			return nil, providerErr
		},
		ShowInstanceFunc: func(string) (*cloud.Instance, error) {
			return nil, providerErr
		},
		DestroyInstanceFunc: func(string) error {
			destroyCalls++
			return nil
		},
	}
	reconciler := NewReconciler()
	if _, err := reconciler.ReconcileLaunches(context.Background(), database, []cloud.Client{client}, &r2.Client{}); err != nil {
		t.Fatalf("seed provider-unknown window: %v", err)
	}
	reconciler.mu.Lock()
	reconciler.firstUnknownAt[instanceID] = time.Now().Add(-stalePauseTimeout - time.Minute)
	reconciler.probeFailures[instanceID] = probeFailureState{
		FirstAt: time.Now().Add(-minProbeFailureWindow - time.Second),
		Count:   minProbeFailureAttempts - 1,
	}
	reconciler.mu.Unlock()

	result, err := reconciler.ReconcileLaunches(context.Background(), database, []cloud.Client{client}, &r2.Client{})
	if err != nil {
		t.Fatalf("bounded provider-unknown reconcile: %v", err)
	}
	if result.Reconciled != 1 || destroyCalls != 1 {
		t.Fatalf("bounded reconcile = %d, destroy calls = %d; want one positively destroyed transition", result.Reconciled, destroyCalls)
	}
	launch, err := db.GetLaunch(database, instanceID)
	if err != nil {
		t.Fatalf("get instance: %v", err)
	}
	if launch.Status != db.LaunchStatusFailed {
		t.Fatalf("launch status = %q, want failed after bounded unknown window and successful destroy", launch.Status)
	}
}

func TestReconcileLaunches_StaleHeartbeatProviderUnknownOnDemandNotDeferred(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()
	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:       db.LaunchStatusRunning,
		Provider:     "vastai",
		GPUSpec:      "RTX_4090",
		InstanceType: cloud.InstanceTypeOnDemand,
	})
	if err != nil {
		t.Fatalf("create instance: %v", err)
	}
	if err := db.SetLaunchProviderID(database, instanceID, "poll-unavailable-ondemand"); err != nil {
		t.Fatalf("set provider id: %v", err)
	}

	origSyncHeartbeat := syncFetchHeartbeat
	origFetchHeartbeat := fetchReconcileHeartbeat
	t.Cleanup(func() {
		syncFetchHeartbeat = origSyncHeartbeat
		fetchReconcileHeartbeat = origFetchHeartbeat
	})
	staleHeartbeat := func(context.Context, *r2.Client, int64) (*HeartbeatSample, time.Duration) {
		return &HeartbeatSample{Ts: time.Now().Add(-10 * time.Minute).Unix()}, 10 * time.Minute
	}
	syncFetchHeartbeat = staleHeartbeat
	fetchReconcileHeartbeat = staleHeartbeat

	providerErr := errors.New("provider API unavailable")
	destroyCalls := 0
	client := &cloud.MockClient{
		ProviderVal:          cloud.ProviderVastai,
		ListAllInstancesFunc: func() ([]cloud.Instance, error) { return nil, providerErr },
		ShowInstanceFunc:     func(string) (*cloud.Instance, error) { return nil, providerErr },
		DestroyInstanceFunc: func(string) error {
			destroyCalls++
			return nil
		},
	}
	reconciler := NewReconciler()
	reconciler.probeFailures[instanceID] = probeFailureState{
		FirstAt: time.Now().Add(-minProbeFailureWindow - time.Second),
		Count:   minProbeFailureAttempts - 1,
	}
	result, err := reconciler.ReconcileLaunches(context.Background(), database, []cloud.Client{client}, &r2.Client{})
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if result.Reconciled != 1 || destroyCalls != 1 {
		t.Fatalf("on-demand reconcile = %d, destroy calls = %d; want immediate watchdog adjudication", result.Reconciled, destroyCalls)
	}
}

// backdateProbeFailureWindow rewinds the recorded first-failure time so a
// test can satisfy the minProbeFailureWindow elapsed-time minimum without
// sleeping.
func backdateProbeFailureWindow(r *Reconciler, instanceID int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	state := r.probeFailures[instanceID]
	state.FirstAt = state.FirstAt.Add(-(minProbeFailureWindow + time.Second))
	r.probeFailures[instanceID] = state
}

// Regression: the elapsed window alone must not terminate either. Two probe
// failures spaced one reconcile tick apart satisfy minProbeFailureWindow
// (ticks run minutes apart in production) but not minProbeFailureAttempts —
// an observer-side SSH flap across two ticks must not kill the instance.
func TestReconcileLaunches_StaleHeartbeatProbeWindowAloneDoesNotTerminate(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("create instance: %v", err)
	}
	if err := db.SetLaunchProviderID(database, instanceID, "probe-window-123"); err != nil {
		t.Fatalf("set provider id: %v", err)
	}

	origFetchHeartbeat := fetchReconcileHeartbeat
	origProbeCampaignAgent := probeCampaignAgent
	t.Cleanup(func() {
		fetchReconcileHeartbeat = origFetchHeartbeat
		probeCampaignAgent = origProbeCampaignAgent
	})
	fetchReconcileHeartbeat = func(ctx context.Context, r2Client *r2.Client, instanceID int64) (*HeartbeatSample, time.Duration) {
		return &HeartbeatSample{Ts: time.Now().Add(-10 * time.Minute).Unix()}, 10 * time.Minute
	}
	probeCampaignAgent = func(_ context.Context, inst *cloud.Instance, timeout time.Duration) (bool, error) {
		return false, context.DeadlineExceeded
	}

	mockClient := &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		ShowInstanceFunc: func(id string) (*cloud.Instance, error) {
			return &cloud.Instance{ProviderID: id, Status: cloud.ProviderStatusRunning}, nil
		},
		DestroyInstanceFunc: func(id string) error {
			t.Errorf("DestroyInstance must not be called before the attempt minimum is met")
			return nil
		},
	}

	reconciler := NewReconciler()
	// First failure seeds the window; backdate it past minProbeFailureWindow
	// so the second failure arrives with the window elapsed but the attempt
	// count still below the minimum.
	if _, err := reconciler.ReconcileLaunches(context.Background(), database, []cloud.Client{mockClient}, &r2.Client{}); err != nil {
		t.Fatalf("reconcile first failure: %v", err)
	}
	backdateProbeFailureWindow(reconciler, instanceID)

	result, err := reconciler.ReconcileLaunches(context.Background(), database, []cloud.Client{mockClient}, &r2.Client{})
	if err != nil {
		t.Fatalf("reconcile second failure: %v", err)
	}
	if result.Reconciled != 0 {
		t.Fatalf("reconciled = %d, want 0 with window elapsed but only 2 probe failures", result.Reconciled)
	}
	ci, err := db.GetLaunch(database, instanceID)
	if err != nil {
		t.Fatalf("get instance: %v", err)
	}
	if ci.Status != db.LaunchStatusRunning {
		t.Fatalf("instance status = %q, want still %q", ci.Status, db.LaunchStatusRunning)
	}
}

func TestReconcileLaunches_GraceExpiry_DestroysProvider(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	// Create a grace-period instance with an expired deadline.
	// GraceRequiresDeadline (00007) needs both fields at INSERT time.
	pastDeadline := time.Now().Add(-5 * time.Minute).Unix()
	graceStarted := pastDeadline
	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:         db.LaunchStatusGrace,
		Provider:       "vastai",
		GPUSpec:        "RTX_4090",
		GraceStartedAt: &graceStarted,
		GraceDeadline:  &pastDeadline,
	})
	if err != nil {
		t.Fatalf("create instance: %v", err)
	}
	if err := db.SetLaunchProviderID(database, instanceID, "99999"); err != nil {
		t.Fatalf("set provider id: %v", err)
	}
	if err := db.SetLaunchGraceStarted(database, instanceID, pastDeadline); err != nil {
		t.Fatalf("set grace started: %v", err)
	}

	// Track whether DestroyInstance was called
	var destroyedID string
	mockClient := &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		DestroyInstanceFunc: func(id string) error {
			destroyedID = id
			return nil
		},
	}

	result, err := NewReconciler().ReconcileLaunches(context.Background(), database, []cloud.Client{mockClient}, nil)
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if result.Reconciled != 1 {
		t.Errorf("reconciled = %d, want 1", result.Reconciled)
	}

	// Verify DestroyInstance was called with the correct provider ID
	if destroyedID != "99999" {
		t.Errorf("DestroyInstance called with %q, want %q", destroyedID, "99999")
	}

	// Verify instance is now failed
	ci, err := db.GetLaunch(database, instanceID)
	if err != nil {
		t.Fatalf("get instance: %v", err)
	}
	if ci.Status != db.LaunchStatusFailed {
		t.Errorf("instance status = %q, want %q", ci.Status, db.LaunchStatusFailed)
	}
}

func TestReconcileLaunches_SafetyNet_DestroysLeakedInstance(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	// Create an instance already marked as failed (recently)
	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("create instance: %v", err)
	}
	if err := db.SetLaunchProviderID(database, instanceID, "leaked-123"); err != nil {
		t.Fatalf("set provider id: %v", err)
	}
	// Mark it as failed (this sets ended_at to now)
	if err := db.UpdateLaunchStatus(database, instanceID, db.LaunchStatusFailed, db.TerminationReasonJobFailure); err != nil {
		t.Fatalf("update status: %v", err)
	}

	// Mock client: ShowInstance reports it's still alive, DestroyInstance tracks the call
	var destroyedID string
	mockClient := &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		ShowInstanceFunc: func(id string) (*cloud.Instance, error) {
			return &cloud.Instance{Status: cloud.ProviderStatusRunning}, nil
		},
		DestroyInstanceFunc: func(id string) error {
			destroyedID = id
			return nil
		},
	}

	// Reconcile — the main loop won't see this instance (it's already failed),
	// but the safety-net pass should catch and destroy it.
	result, err := NewReconciler().ReconcileLaunches(context.Background(), database, []cloud.Client{mockClient}, nil)
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if result.Reconciled != 1 {
		t.Errorf("reconciled = %d, want 1 (safety-net destroy)", result.Reconciled)
	}
	if destroyedID != "leaked-123" {
		t.Errorf("DestroyInstance called with %q, want %q", destroyedID, "leaked-123")
	}
}

func TestReconcileLaunches_SafetyNet_SkipsAlreadyDestroyed(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	// Create an instance already marked as failed (recently)
	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("create instance: %v", err)
	}
	if err := db.SetLaunchProviderID(database, instanceID, "dead-456"); err != nil {
		t.Fatalf("set provider id: %v", err)
	}
	if err := db.UpdateLaunchStatus(database, instanceID, db.LaunchStatusFailed, db.TerminationReasonJobFailure); err != nil {
		t.Fatalf("update status: %v", err)
	}

	// Mock client: ShowInstance reports it's already destroyed
	destroyCalled := false
	mockClient := &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		ShowInstanceFunc: func(id string) (*cloud.Instance, error) {
			return &cloud.Instance{Status: cloud.ProviderStatusDestroyed}, nil
		},
		DestroyInstanceFunc: func(id string) error {
			destroyCalled = true
			return nil
		},
	}

	result, err := NewReconciler().ReconcileLaunches(context.Background(), database, []cloud.Client{mockClient}, nil)
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if result.Reconciled != 0 {
		t.Errorf("reconciled = %d, want 0 (already destroyed)", result.Reconciled)
	}
	if destroyCalled {
		t.Error("DestroyInstance should not be called for already-destroyed instances")
	}
}

func TestReconcileLaunches_DeadInstanceHysteresis(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("create instance: %v", err)
	}
	if err := db.SetLaunchProviderID(database, instanceID, "12345"); err != nil {
		t.Fatalf("set provider id: %v", err)
	}

	mockClient := &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		ShowInstanceFunc: func(id string) (*cloud.Instance, error) {
			return &cloud.Instance{Status: cloud.ProviderStatusExited}, nil
		},
	}

	// Use a short confirm time so the test doesn't need real wall-clock time.
	r := &Reconciler{firstDeadAt: make(map[int64]time.Time), lastProviderStatus: make(map[int64]string), deadConfirmTime: 10 * time.Millisecond}

	// First call: instance appears dead but hasn't been confirmed yet.
	result, err := r.ReconcileLaunches(context.Background(), database, []cloud.Client{mockClient}, nil)
	if err != nil {
		t.Fatalf("reconcile (first): %v", err)
	}
	if result.Reconciled != 0 {
		t.Errorf("first pass: reconciled = %d, want 0 (hysteresis pending)", result.Reconciled)
	}
	ci, _ := db.GetLaunch(database, instanceID)
	if ci.Status != db.LaunchStatusRunning {
		t.Errorf("first pass: instance status = %q, want running", ci.Status)
	}

	// Wait for confirm period to elapse.
	time.Sleep(20 * time.Millisecond)

	// Second call: now confirmed dead, should terminate.
	result, err = r.ReconcileLaunches(context.Background(), database, []cloud.Client{mockClient}, nil)
	if err != nil {
		t.Fatalf("reconcile (second): %v", err)
	}
	if result.Reconciled != 1 {
		t.Errorf("second pass: reconciled = %d, want 1", result.Reconciled)
	}
	ci, _ = db.GetLaunch(database, instanceID)
	if ci.Status != db.LaunchStatusFailed {
		t.Errorf("second pass: instance status = %q, want failed", ci.Status)
	}
}

func TestReconcileCampaigns_RunningCampaignWithNoInstancesBecomesFailed(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	campaignID, err := db.CreateCampaign(database, &db.Campaign{Status: db.CampaignStatusRunning})
	if err != nil {
		t.Fatalf("create campaign: %v", err)
	}

	completed, err := ReconcileCampaigns(database)
	if err != nil {
		t.Fatalf("ReconcileCampaigns: %v", err)
	}
	if len(completed) != 1 {
		t.Fatalf("completed campaigns = %d, want 1", len(completed))
	}
	if completed[0].ID != campaignID {
		t.Fatalf("completed campaign ID = %d, want %d", completed[0].ID, campaignID)
	}
	if completed[0].Status != db.CampaignStatusFailed {
		t.Fatalf("completed campaign status = %q, want %q", completed[0].Status, db.CampaignStatusFailed)
	}

	got, err := db.GetCampaign(database, campaignID)
	if err != nil {
		t.Fatalf("get campaign: %v", err)
	}
	if got == nil {
		t.Fatalf("campaign %d not found", campaignID)
	}
	if got.Status != db.CampaignStatusFailed {
		t.Fatalf("campaign status = %q, want %q", got.Status, db.CampaignStatusFailed)
	}
	if got.EndedAt == nil {
		t.Fatal("ended_at was not set for failed campaign")
	}
}

func TestReconcileLaunches_TransientAPIError_SkipsInstance(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("create instance: %v", err)
	}
	if err := db.SetLaunchProviderID(database, instanceID, "transient-123"); err != nil {
		t.Fatalf("set provider id: %v", err)
	}

	// Mock client that returns a transient error (not ErrInstanceNotFound)
	mockClient := &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		ShowInstanceFunc: func(id string) (*cloud.Instance, error) {
			return nil, fmt.Errorf("API timeout: connection reset")
		},
	}

	// Even with zero hysteresis, transient errors should NOT mark instance dead
	r := &Reconciler{firstDeadAt: make(map[int64]time.Time), lastProviderStatus: make(map[int64]string), deadConfirmTime: -1}

	// Run multiple reconciliation passes — instance must remain running
	for i := 0; i < 5; i++ {
		result, err := r.ReconcileLaunches(context.Background(), database, []cloud.Client{mockClient}, nil)
		if err != nil {
			t.Fatalf("reconcile pass %d: %v", i+1, err)
		}
		if result.Reconciled != 0 {
			t.Fatalf("reconcile pass %d: reconciled = %d, want 0 (transient error should skip)", i+1, result.Reconciled)
		}
	}

	// Verify instance is still running
	ci, err := db.GetLaunch(database, instanceID)
	if err != nil {
		t.Fatalf("get instance: %v", err)
	}
	if ci.Status != db.LaunchStatusRunning {
		t.Errorf("instance status = %q, want %q (transient errors must not kill instance)", ci.Status, db.LaunchStatusRunning)
	}
}

func TestReconcileLaunches_BatchFetch_UsesListAllInstances(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("create instance: %v", err)
	}
	if err := db.SetLaunchProviderID(database, instanceID, "batch-123"); err != nil {
		t.Fatalf("set provider id: %v", err)
	}

	var showCalls int
	mockClient := &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		ListAllInstancesFunc: func() ([]cloud.Instance, error) {
			return []cloud.Instance{
				{ProviderID: "batch-123", Status: cloud.ProviderStatusRunning},
			}, nil
		},
		ShowInstanceFunc: func(id string) (*cloud.Instance, error) {
			showCalls++
			return &cloud.Instance{Status: cloud.ProviderStatusRunning}, nil
		},
	}

	result, err := NewReconciler().ReconcileLaunches(context.Background(), database, []cloud.Client{mockClient}, nil)
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if result.Reconciled != 0 {
		t.Errorf("reconciled = %d, want 0", result.Reconciled)
	}
	if showCalls != 0 {
		t.Errorf("ShowInstance called %d times, want 0 (should use batch)", showCalls)
	}
}

// TestReconcileLaunches_BatchFetchMissCallsShowInstance verifies the
// authoritative-confirmation behavior: when an instance is absent from
// the batch list, the reconciler MUST call ShowInstance to confirm
// before treating the absence as evidence. Vast's batch endpoint omits
// live instances during transient API gaps; without ShowInstance,
// transient absence kills healthy rentals (regression: 2026-05-05
// wi2329/2331/2332). The instance must still NOT be killed in a single
// pass — dead-confirm hysteresis spans multiple consecutive misses.
func TestReconcileLaunches_BatchFetchMissCallsShowInstance(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	now := time.Now().Unix()
	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:    db.LaunchStatusRunning,
		Provider:  "vastai",
		GPUSpec:   "RTX_4090",
		CreatedAt: now,
	})
	if err != nil {
		t.Fatalf("create instance: %v", err)
	}
	if err := db.SetLaunchProviderID(database, instanceID, "missing-123"); err != nil {
		t.Fatalf("set provider id: %v", err)
	}
	if _, err := database.Exec(`UPDATE launches SET launched_at = ? WHERE id = ?`, now, instanceID); err != nil {
		t.Fatalf("set launched at: %v", err)
	}

	var showCalls int
	mockClient := &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		ListAllInstancesFunc: func() ([]cloud.Instance, error) {
			return []cloud.Instance{}, nil
		},
		ShowInstanceFunc: func(id string) (*cloud.Instance, error) {
			showCalls++
			return nil, cloud.ErrInstanceNotFound
		},
	}

	if _, err := NewReconciler().ReconcileLaunches(context.Background(), database, []cloud.Client{mockClient}, nil); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if showCalls == 0 {
		t.Errorf("ShowInstance called %d times, want >= 1 (batch miss must be confirmed per-instance)", showCalls)
	}
	launch, err := db.GetLaunch(database, instanceID)
	if err != nil {
		t.Fatalf("get launch: %v", err)
	}
	if launch.Status != db.LaunchStatusRunning {
		t.Fatalf("launch status = %q, want %q (single-pass miss should not kill)", launch.Status, db.LaunchStatusRunning)
	}
}

// TestReconcileLaunches_BatchFetchMissShowAlive verifies that when
// ShowInstance returns alive after a batch miss, the reconciler trusts
// it and the instance keeps running. Closes the false-kill path that
// motivated the heartbeat-first refactor.
func TestReconcileLaunches_BatchFetchMissShowAlive(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	now := time.Now().Unix()
	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:    db.LaunchStatusRunning,
		Provider:  "vastai",
		GPUSpec:   "RTX_4090",
		CreatedAt: now,
	})
	if err != nil {
		t.Fatalf("create instance: %v", err)
	}
	if err := db.SetLaunchProviderID(database, instanceID, "alive-456"); err != nil {
		t.Fatalf("set provider id: %v", err)
	}
	if _, err := database.Exec(`UPDATE launches SET launched_at = ? WHERE id = ?`, now, instanceID); err != nil {
		t.Fatalf("set launched at: %v", err)
	}

	var showCalls int
	mockClient := &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		ListAllInstancesFunc: func() ([]cloud.Instance, error) {
			return []cloud.Instance{}, nil
		},
		ShowInstanceFunc: func(id string) (*cloud.Instance, error) {
			showCalls++
			return &cloud.Instance{ProviderID: id, Provider: cloud.ProviderVastai, Status: cloud.ProviderStatusRunning}, nil
		},
	}

	if _, err := NewReconciler().ReconcileLaunches(context.Background(), database, []cloud.Client{mockClient}, nil); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if showCalls == 0 {
		t.Errorf("ShowInstance called %d times, want >= 1", showCalls)
	}
	launch, err := db.GetLaunch(database, instanceID)
	if err != nil {
		t.Fatalf("get launch: %v", err)
	}
	if launch.Status != db.LaunchStatusRunning {
		t.Fatalf("launch status = %q, want %q (ShowInstance reported alive)", launch.Status, db.LaunchStatusRunning)
	}
}

func TestReconcileCampaigns_MixedTerminalInstancesBecomeFailed(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	campaignID, err := db.CreateCampaign(database, &db.Campaign{Status: db.CampaignStatusRunning})
	if err != nil {
		t.Fatalf("create campaign: %v", err)
	}

	for _, status := range []string{db.LaunchStatusCompleted, db.LaunchStatusFailed} {
		if _, err := db.CreateLaunch(database, &db.Launch{
			CampaignID: &campaignID,
			Status:     status,
			Provider:   "vastai",
			GPUSpec:    "RTX_4090",
		}); err != nil {
			t.Fatalf("create cloud instance(%s): %v", status, err)
		}
	}

	completed, err := ReconcileCampaigns(database)
	if err != nil {
		t.Fatalf("ReconcileCampaigns: %v", err)
	}
	if len(completed) != 1 {
		t.Fatalf("completed campaigns = %d, want 1", len(completed))
	}
	if completed[0].Status != db.CampaignStatusFailed {
		t.Fatalf("campaign status = %q, want %q", completed[0].Status, db.CampaignStatusFailed)
	}
}

// TestReconcileCampaigns_StaysRunningWhileJobAwaitsRelaunch is a regression
// test for the premature-end bug: a campaign whose instances are all terminal
// must NOT be marked terminal while a job that ran on one of them has been
// requeued for relaunch — otherwise the autopilot relaunches that job into an
// already-ended campaign.
func TestReconcileCampaigns_StaysRunningWhileJobAwaitsRelaunch(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	campaignID, err := db.CreateCampaign(database, &db.Campaign{Status: db.CampaignStatusRunning})
	if err != nil {
		t.Fatalf("create campaign: %v", err)
	}
	instanceID, err := db.CreateLaunch(database, &db.Launch{
		CampaignID: &campaignID,
		Status:     db.LaunchStatusFailed,
		Provider:   "vastai",
		GPUSpec:    "RTX_4090",
	})
	if err != nil {
		t.Fatalf("create launch: %v", err)
	}

	// A job that ran on the failed instance and was requeued for relaunch:
	// requested_status='queued', with a closed orphaned attempt on the launch.
	if _, err := database.Exec(`INSERT INTO jobs (id, working_dir, command, tombstoned, requested_status) VALUES (1, '/tmp', 'python eval.py', 0, 'queued')`); err != nil {
		t.Fatalf("create job: %v", err)
	}
	attemptID, err := db.CreateAttempt(database, 1, "", &instanceID, db.StatusQueued)
	if err != nil {
		t.Fatalf("CreateAttempt: %v", err)
	}
	if _, err := database.Exec(
		`UPDATE job_attempts SET status = ?, cloud_outcome = ?, end_time = ? WHERE id = ?`,
		db.StatusCanceled, db.AttemptOutcomeOrphaned, time.Now().Unix(), attemptID,
	); err != nil {
		t.Fatalf("close attempt: %v", err)
	}

	// Phase 1: all instances terminal, but job 1 awaits relaunch.
	// The campaign must stay running.
	completed, err := ReconcileCampaigns(database)
	if err != nil {
		t.Fatalf("ReconcileCampaigns (phase 1): %v", err)
	}
	if len(completed) != 0 {
		t.Fatalf("phase 1: completed campaigns = %d, want 0 (job awaits relaunch)", len(completed))
	}
	c, err := db.GetCampaign(database, campaignID)
	if err != nil {
		t.Fatalf("GetCampaign: %v", err)
	}
	if c.Status != db.CampaignStatusRunning {
		t.Fatalf("phase 1: campaign status = %q, want %q", c.Status, db.CampaignStatusRunning)
	}

	// Phase 2: the job finishes. The campaign now ends — failed, because its
	// instance was failed.
	if _, err := database.Exec(`UPDATE jobs SET requested_status = NULL WHERE id = 1`); err != nil {
		t.Fatalf("clear requested_status: %v", err)
	}
	if _, err := database.Exec(
		`UPDATE job_attempts SET status = ?, exit_code = 0, cloud_outcome = ? WHERE id = ?`,
		db.StatusCompleted, db.AttemptOutcomeCompleted, attemptID,
	); err != nil {
		t.Fatalf("complete attempt: %v", err)
	}
	completed, err = ReconcileCampaigns(database)
	if err != nil {
		t.Fatalf("ReconcileCampaigns (phase 2): %v", err)
	}
	if len(completed) != 1 {
		t.Fatalf("phase 2: completed campaigns = %d, want 1", len(completed))
	}
	if completed[0].Status != db.CampaignStatusFailed {
		t.Fatalf("phase 2: campaign status = %q, want %q", completed[0].Status, db.CampaignStatusFailed)
	}
}

// TestReconcileCampaigns_IgnoresStaleHistoricalAttemptStatus guards that
// a job with a completed final attempt is treated as terminal, even when
// a historical attempt on one of the campaign's launches still echoes
// a non-terminal status via launch_job_membership.
func TestReconcileCampaigns_IgnoresStaleHistoricalAttemptStatus(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	campaignID, err := db.CreateCampaign(database, &db.Campaign{Status: db.CampaignStatusRunning})
	if err != nil {
		t.Fatalf("create campaign: %v", err)
	}
	// One terminal launch in this campaign; the job's first attempt ran here.
	failedLaunchID, err := db.CreateLaunch(database, &db.Launch{
		CampaignID: &campaignID,
		Status:     db.LaunchStatusFailed,
		Provider:   "vastai",
		GPUSpec:    "RTX_4090",
	})
	if err != nil {
		t.Fatalf("create failed launch: %v", err)
	}
	// A separate, completed launch outside this campaign where the job's
	// later attempt eventually ran to completion.
	otherCampaignID, err := db.CreateCampaign(database, &db.Campaign{Status: db.CampaignStatusCompleted})
	if err != nil {
		t.Fatalf("create other campaign: %v", err)
	}
	otherLaunchID, err := db.CreateLaunch(database, &db.Launch{
		CampaignID: &otherCampaignID,
		Status:     db.LaunchStatusCompleted,
		Provider:   "vastai",
		GPUSpec:    "RTX_4090",
	})
	if err != nil {
		t.Fatalf("create other launch: %v", err)
	}

	if _, err := database.Exec(
		`INSERT INTO jobs (id, working_dir, command, tombstoned, requested_status) VALUES (1, '/tmp', 'echo', 0, NULL)`,
	); err != nil {
		t.Fatalf("create job: %v", err)
	}
	// Prior attempt: marked superseded with stale status='queued'. The
	// historical membership view echoes this as status='queued'.
	priorAttemptID, err := db.CreateAttempt(database, 1, "", &failedLaunchID, db.StatusQueued)
	if err != nil {
		t.Fatalf("create prior attempt: %v", err)
	}
	if _, err := database.Exec(
		`UPDATE job_attempts SET cloud_outcome = ?, end_time = ? WHERE id = ?`,
		db.AttemptOutcomeSuperseded, time.Now().Unix()-3600, priorAttemptID,
	); err != nil {
		t.Fatalf("supersede prior attempt: %v", err)
	}
	// Second attempt: on the other (completed) launch, the job actually
	// finished. job_status will report status='completed'.
	finalAttemptID, err := db.CreateAttempt(database, 1, "", &otherLaunchID, db.StatusQueued)
	if err != nil {
		t.Fatalf("create final attempt: %v", err)
	}
	if _, err := database.Exec(
		`UPDATE job_attempts SET status = ?, exit_code = 0, end_time = ?, cloud_outcome = ? WHERE id = ?`,
		db.StatusCompleted, time.Now().Unix(), db.AttemptOutcomeCompleted, finalAttemptID,
	); err != nil {
		t.Fatalf("complete final attempt: %v", err)
	}

	completed, err := ReconcileCampaigns(database)
	if err != nil {
		t.Fatalf("ReconcileCampaigns: %v", err)
	}
	// Campaign should now be terminal — the stale historical 'queued'
	// must not block it because the job has a completed final attempt.
	found := false
	for _, c := range completed {
		if c.ID == campaignID {
			found = true
			if c.Status != db.CampaignStatusFailed {
				t.Errorf("campaign %d status = %q, want %q (instance failed, job completed elsewhere)",
					campaignID, c.Status, db.CampaignStatusFailed)
			}
		}
	}
	if !found {
		c, _ := db.GetCampaign(database, campaignID)
		t.Fatalf("campaign %d not transitioned (status still %q); historical 'queued' attempt is wedging reconcile",
			campaignID, c.Status)
	}
}

// --- getSetupSurvival cache tests ---
//
// The fixture mirrors internal/db/phase_survival_test.go's SufficientData
// shape (enough observations to cross MinSamples so thresholds are learned,
// not defaults), replicated here with raw inserts because the db test
// helpers are unexported. The initial 20 observations — 10 fast successes
// (30s..300s) and 10 setups that never completed (abandoned at 15m) — put
// the survival curve under both cutoffs at fixed times, yielding learned
// warn=5m / terminate=10m thresholds. Adding 20 long (30m) successes lifts
// the curve above the cutoffs entirely, so a recompute falls back to the
// 15m/25m defaults — an unambiguous signal that recomputation happened.

const (
	setupSurvivalTestCommand = "uv run pytest"
	setupSurvivalTestWorkdir = "/tmp/project"
)

// insertSetupObservation inserts one job + first attempt + setup phase
// timing row for setup-survival tests. Successes get a setup_end; failures
// get only setup_start and the attempt's end_time bounds the observation.
func insertSetupObservation(t *testing.T, database *sql.DB, jobID int64, succeeded bool, setupStart, setupDur int64) {
	t.Helper()
	status := db.StatusCompleted
	if !succeeded {
		status = db.StatusFailed
	}
	if _, err := database.Exec(
		`INSERT INTO jobs (id, working_dir, command, tombstoned, requested_status) VALUES (?, ?, ?, 0, NULL)`,
		jobID, setupSurvivalTestWorkdir, setupSurvivalTestCommand,
	); err != nil {
		t.Fatalf("insertSetupObservation: insert job %d: %v", jobID, err)
	}
	if _, err := database.Exec(
		`INSERT INTO job_attempts (job_id, attempt_number, host, launch_id, status, queued_at, start_time, end_time)
		 VALUES (?, 1, '', NULL, ?, ?, ?, ?)`,
		jobID, status, setupStart, setupStart, setupStart+setupDur,
	); err != nil {
		t.Fatalf("insertSetupObservation: insert attempt for job %d: %v", jobID, err)
	}
	if succeeded {
		if _, err := database.Exec(
			`INSERT INTO job_phase_timings (job_id, setup_start, setup_end) VALUES (?, ?, ?)`,
			jobID, setupStart, setupStart+setupDur,
		); err != nil {
			t.Fatalf("insertSetupObservation: insert timing for job %d: %v", jobID, err)
		}
	} else {
		if _, err := database.Exec(
			`INSERT INTO job_phase_timings (job_id, setup_start) VALUES (?, ?)`,
			jobID, setupStart,
		); err != nil {
			t.Fatalf("insertSetupObservation: insert timing for job %d: %v", jobID, err)
		}
	}
}

// insertSetupSurvivalFixture inserts the initial 20 observations and returns
// the next free job ID.
func insertSetupSurvivalFixture(t *testing.T, database *sql.DB) int64 {
	t.Helper()
	const base = int64(1000000)
	jobID := int64(100)
	for i := 0; i < 10; i++ {
		setupDur := int64(30 * (i + 1)) // 30s..300s
		insertSetupObservation(t, database, jobID, true, base+5, setupDur)
		jobID++
	}
	for i := 0; i < 10; i++ {
		insertSetupObservation(t, database, jobID, false, base+5, 900) // setup never completed
		jobID++
	}
	return jobID
}

// insertLongSetupSuccesses inserts count observations of 30m successful
// setups, which push the survival curve back above the cutoffs so learned
// thresholds revert to the configured defaults.
func insertLongSetupSuccesses(t *testing.T, database *sql.DB, nextJobID int64, count int) {
	t.Helper()
	const base = int64(2000000)
	for i := 0; i < count; i++ {
		insertSetupObservation(t, database, nextJobID, true, base+5, 1800)
		nextJobID++
	}
}

func TestGetSetupSurvival_ComputesLearnedThresholds(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()
	insertSetupSurvivalFixture(t, database)

	r := NewReconciler()
	s := r.getSetupSurvival(database, setupSurvivalTestCommand, setupSurvivalTestWorkdir)
	if s == nil {
		t.Fatal("getSetupSurvival returned nil")
	}
	if s.SampleSize != 20 {
		t.Errorf("SampleSize = %d, want 20", s.SampleSize)
	}
	if !s.Warn.IsLearned() || !s.Terminate.IsLearned() {
		t.Errorf("thresholds should be learned with 20 samples: %+v", s)
	}
	if s.Warn.Duration() != 5*time.Minute {
		t.Errorf("WarnAfter = %v, want learned 5m", s.Warn.Duration())
	}
	if s.Terminate.Duration() != 10*time.Minute {
		t.Errorf("TerminateAfter = %v, want learned 10m", s.Terminate.Duration())
	}
}

func TestGetSetupSurvival_CachesWithinTTL(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()
	nextJobID := insertSetupSurvivalFixture(t, database)

	r := NewReconciler()
	first := r.getSetupSurvival(database, setupSurvivalTestCommand, setupSurvivalTestWorkdir)
	if first == nil || first.Terminate.Duration() != 10*time.Minute {
		t.Fatalf("first call = %+v, want learned 10m terminate threshold", first)
	}

	// New observations that would change the thresholds on recompute.
	insertLongSetupSuccesses(t, database, nextJobID, 20)

	second := r.getSetupSurvival(database, setupSurvivalTestCommand, setupSurvivalTestWorkdir)
	if second != first {
		t.Errorf("second call within TTL recomputed: got %+v, want cached %+v", second, first)
	}
	if second.SampleSize != 20 || second.Terminate.Duration() != 10*time.Minute {
		t.Errorf("cached thresholds changed within TTL: %+v", second)
	}
}

func TestGetSetupSurvival_RecomputesAfterExpiry(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()
	nextJobID := insertSetupSurvivalFixture(t, database)

	r := NewReconciler()
	first := r.getSetupSurvival(database, setupSurvivalTestCommand, setupSurvivalTestWorkdir)
	if first == nil || first.Terminate.Duration() != 10*time.Minute {
		t.Fatalf("first call = %+v, want learned 10m terminate threshold", first)
	}

	insertLongSetupSuccesses(t, database, nextJobID, 20)

	// Expire the cache without sleeping.
	r.setupSurvivalCacheAt = time.Now().Add(-survivalCacheTTL)

	refreshed := r.getSetupSurvival(database, setupSurvivalTestCommand, setupSurvivalTestWorkdir)
	if refreshed == nil {
		t.Fatal("getSetupSurvival after expiry returned nil")
	}
	if refreshed.SampleSize != 40 {
		t.Errorf("SampleSize = %d, want 40 after recompute", refreshed.SampleSize)
	}
	if refreshed.Terminate.Duration() != 25*time.Minute || refreshed.Terminate.IsLearned() {
		t.Errorf("TerminateAfter = %v (learned=%v), want default 25m after the long successes lifted the survival curve",
			refreshed.Terminate.Duration(), refreshed.Terminate.IsLearned())
	}
}

// --- refreshBootstrapSurvival cache tests ---
//
// The fixture inserts terminal launches for one provider, half of which
// reached a job (a bootstrap success, anchored on the attempt's wrapper_start)
// and half of which died beforehand. Below MinSamples the computed struct
// carries defaults with TerminateLearned false; crossing MinSamples fits a
// curve, so SampleSize and the learned flag are the observable that
// distinguishes a cached result from a recomputed one.

const bootstrapCacheTestProvider = "vastai"

// insertBootstrapObservation inserts one terminal launch for the provider, and
// for a success also the attempt and phase timing that mark when its first job
// started.
func insertBootstrapObservation(t *testing.T, database *sql.DB, launchID, jobID int64, succeeded bool, launchedAt, bootDur int64) {
	t.Helper()
	status := db.LaunchStatusCompleted
	if !succeeded {
		status = db.LaunchStatusFailed
	}
	if _, err := database.Exec(
		`INSERT INTO launches (id, status, provider, launched_at, ended_at, created_at) VALUES (?, ?, ?, ?, ?, ?)`,
		launchID, status, bootstrapCacheTestProvider, launchedAt, launchedAt+bootDur+100, launchedAt,
	); err != nil {
		t.Fatalf("insert launch %d: %v", launchID, err)
	}
	if !succeeded {
		return
	}
	if _, err := database.Exec(
		`INSERT INTO jobs (id, working_dir, command, tombstoned, requested_status) VALUES (?, '/tmp', 'echo hi', 0, NULL)`,
		jobID,
	); err != nil {
		t.Fatalf("insert job %d: %v", jobID, err)
	}
	if _, err := database.Exec(
		`INSERT INTO job_attempts (job_id, attempt_number, host, launch_id, status, queued_at) VALUES (?, 1, '', ?, ?, ?)`,
		jobID, launchID, db.StatusCompleted, launchedAt,
	); err != nil {
		t.Fatalf("insert attempt for job %d: %v", jobID, err)
	}
	if _, err := database.Exec(
		`INSERT INTO job_phase_timings (job_id, wrapper_start) VALUES (?, ?)`,
		jobID, launchedAt+bootDur,
	); err != nil {
		t.Fatalf("insert timing for job %d: %v", jobID, err)
	}
}

// insertBootstrapObservations inserts count observations, alternating fast
// successes with failures that die late, and returns the next free IDs.
func insertBootstrapObservations(t *testing.T, database *sql.DB, launchID, jobID int64, count int) (int64, int64) {
	t.Helper()
	const base = int64(1000000)
	for i := 0; i < count; i++ {
		if i%2 == 0 {
			insertBootstrapObservation(t, database, launchID, jobID, true, base, int64(60+i*6))
		} else {
			insertBootstrapObservation(t, database, launchID, jobID, false, base, int64(600+i*10))
		}
		launchID++
		jobID++
	}
	return launchID, jobID
}

func TestRefreshBootstrapSurvival_PopulatesPerProvider(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()
	insertBootstrapObservations(t, database, 1, 100, 30)

	r := NewReconciler()
	r.refreshBootstrapSurvival(database, map[string]bool{bootstrapCacheTestProvider: true})

	s := r.bootstrapSurvivalFor(bootstrapCacheTestProvider)
	if s == nil {
		t.Fatal("no thresholds cached for the provider")
	}
	if s.SampleSize != 30 {
		t.Errorf("SampleSize = %d, want 30", s.SampleSize)
	}
	if !s.Terminate.IsLearned() {
		t.Errorf("terminate threshold should be learned with 30 samples: %+v", s)
	}
	if other := r.bootstrapSurvivalFor("runpod"); other != nil {
		t.Errorf("unrequested provider cached: %+v", other)
	}
}

func TestRefreshBootstrapSurvival_CachesWithinTTL(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()
	nextLaunch, nextJob := insertBootstrapObservations(t, database, 1, 100, 30)

	r := NewReconciler()
	providers := map[string]bool{bootstrapCacheTestProvider: true}
	r.refreshBootstrapSurvival(database, providers)
	first := r.bootstrapSurvivalFor(bootstrapCacheTestProvider)
	if first == nil || first.SampleSize != 30 {
		t.Fatalf("first refresh = %+v, want 30 samples", first)
	}

	// Observations that would change the result on recompute.
	insertBootstrapObservations(t, database, nextLaunch, nextJob, 20)

	r.refreshBootstrapSurvival(database, providers)
	second := r.bootstrapSurvivalFor(bootstrapCacheTestProvider)
	if second != first {
		t.Errorf("refresh within TTL recomputed: got %+v, want cached %+v", second, first)
	}
}

func TestRefreshBootstrapSurvival_RecomputesAfterExpiry(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()
	nextLaunch, nextJob := insertBootstrapObservations(t, database, 1, 100, 30)

	r := NewReconciler()
	providers := map[string]bool{bootstrapCacheTestProvider: true}
	r.refreshBootstrapSurvival(database, providers)
	if first := r.bootstrapSurvivalFor(bootstrapCacheTestProvider); first == nil || first.SampleSize != 30 {
		t.Fatalf("first refresh = %+v, want 30 samples", first)
	}

	insertBootstrapObservations(t, database, nextLaunch, nextJob, 20)

	// Expire the cache without sleeping.
	r.mu.Lock()
	r.bootstrapTimeoutsAt = time.Now().Add(-survivalCacheTTL)
	r.mu.Unlock()

	r.refreshBootstrapSurvival(database, providers)
	refreshed := r.bootstrapSurvivalFor(bootstrapCacheTestProvider)
	if refreshed == nil {
		t.Fatal("no thresholds cached after expiry")
	}
	if refreshed.SampleSize != 50 {
		t.Errorf("SampleSize = %d, want 50 after recompute", refreshed.SampleSize)
	}
}

func TestReconcileHedgeCohortExecutionEvidenceRetainsIndependentWork(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()
	now := time.Now().Truncate(time.Second)

	r2Client, objects := newHedgeReconcileTestR2(t)
	launchIDs := make([]int64, 2)
	for i := range launchIDs {
		launchID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusLaunching, Provider: "vastai"})
		if err != nil {
			t.Fatalf("create launch %d: %v", i, err)
		}
		launchIDs[i] = launchID
	}
	cohortID := launchIDs[0]
	if err := db.RegisterHedgeCohort(database, cohortID, launchIDs, 2, now.Add(10*time.Minute)); err != nil {
		t.Fatalf("register cohort: %v", err)
	}
	for _, launchID := range launchIDs {
		if err := db.SetLaunchHedgeCohort(database, launchID, cohortID); err != nil {
			t.Fatalf("set cohort for launch %d: %v", launchID, err)
		}
	}
	jobIDs := make([]int64, 2)
	attemptIDs := make(map[int64][]int64)
	for i := range jobIDs {
		jobID, err := db.RecordQueuedWithGPU(database, "", "/tmp", "echo work", fmt.Sprintf("job-%d", i), "nvidia")
		if err != nil {
			t.Fatalf("queue job %d: %v", i, err)
		}
		jobIDs[i] = jobID
		attemptIDs[jobID] = make([]int64, len(launchIDs))
		for slot, launchID := range launchIDs {
			attemptID, err := db.CreateHedgeAttempt(database, jobID, launchID, cohortID)
			if err != nil {
				t.Fatalf("create hedge attempt job=%d launch=%d: %v", jobID, launchID, err)
			}
			attemptIDs[jobID][slot] = attemptID
		}
	}

	// Warming-only members have no start proof: no cancellation, publication
	// grant, or redundant-rental decision is allowed.
	decision, err := reconcileHedgeCohort(database, r2Client, cohortID, now)
	if err != nil {
		t.Fatalf("reconcile startup-only cohort: %v", err)
	}
	if len(decision.CancelAttempts) != 0 || len(decision.RedundantLaunchIDs) != 0 {
		t.Fatalf("startup-only decision = %+v, must not cull candidates", decision)
	}

	// J1 makes progress on A while J2 makes progress on B. The transaction
	// retains both useful rentals and only cancels the corresponding losing
	// attempts, rather than selecting one winner for the entire cohort.
	for jobIndex, slot := range []int{0, 1} {
		jobID := jobIDs[jobIndex]
		attemptID := attemptIDs[jobID][slot]
		marker, _ := json.Marshal(hedgeExecutionStarted{
			JobID: jobID, AttemptID: attemptID,
			StartedUnix: now.Add(-20 * time.Second).Unix(), ObservedLiveUnix: now.Unix(),
		})
		putHedgeTestObject(t, r2Client, r2keys.HedgeExecutionStarted(jobID, attemptID), marker)
	}
	decision, err = reconcileHedgeCohort(database, r2Client, cohortID, now)
	if err != nil {
		t.Fatalf("reconcile live cohort: %v", err)
	}
	if decision.Authorities[jobIDs[0]] != attemptIDs[jobIDs[0]][0] {
		t.Fatalf("J1 authority = %d, want J1@A attempt %d", decision.Authorities[jobIDs[0]], attemptIDs[jobIDs[0]][0])
	}
	if decision.Authorities[jobIDs[1]] != attemptIDs[jobIDs[1]][1] {
		t.Fatalf("J2 authority = %d, want J2@B attempt %d", decision.Authorities[jobIDs[1]], attemptIDs[jobIDs[1]][1])
	}
	if len(decision.RedundantLaunchIDs) != 0 {
		t.Fatalf("useful rentals marked redundant: %v", decision.RedundantLaunchIDs)
	}
	attempts, err := db.HedgeAttemptsForCohort(database, cohortID)
	if err != nil {
		t.Fatalf("load attempts: %v", err)
	}
	for _, attempt := range attempts {
		winner := decision.Authorities[attempt.JobID] == attempt.AttemptID
		if winner {
			if attempt.CancelRequestedAt != nil || attempt.CancelDeliveredAt != nil {
				t.Errorf("selected attempt %d was canceled", attempt.AttemptID)
			}
			if objects.get(r2keys.HedgePublicationGrant(attempt.AttemptID)) == nil {
				t.Errorf("selected attempt %d has no durable publication grant", attempt.AttemptID)
			}
		} else if attempt.CancelRequestedAt == nil || attempt.CancelDeliveredAt == nil {
			t.Errorf("losing attempt %d cancellation is not durably delivered: %+v", attempt.AttemptID, attempt)
		}
	}
}

func TestReconcileHedgeCohortAdoptsFastCompletedAttemptBeforeFirstPass(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()
	now := time.Now().Truncate(time.Second)
	r2Client, objects := newHedgeReconcileTestR2(t)
	launchIDs := make([]int64, 2)
	for i := range launchIDs {
		launchID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusLaunching, Provider: "vastai"})
		if err != nil {
			t.Fatalf("create launch %d: %v", i, err)
		}
		launchIDs[i] = launchID
	}
	cohortID := launchIDs[0]
	if err := db.RegisterHedgeCohort(database, cohortID, launchIDs, 2, now.Add(10*time.Minute)); err != nil {
		t.Fatalf("register cohort: %v", err)
	}
	for _, launchID := range launchIDs {
		if err := db.SetLaunchHedgeCohort(database, launchID, cohortID); err != nil {
			t.Fatalf("set cohort for launch %d: %v", launchID, err)
		}
	}
	jobID, err := db.RecordQueuedWithGPU(database, "", "/tmp", "echo done", "fast completion", "nvidia")
	if err != nil {
		t.Fatalf("queue job: %v", err)
	}
	attemptIDs := make([]int64, len(launchIDs))
	for slot, launchID := range launchIDs {
		attemptID, err := db.CreateHedgeAttempt(database, jobID, launchID, cohortID)
		if err != nil {
			t.Fatalf("create attempt: %v", err)
		}
		attemptIDs[slot] = attemptID
	}
	finished := now.Add(-time.Second)
	putHedgeTestObject(t, r2Client, r2keys.JobAttemptStarted(jobID, attemptIDs[1]), []byte(strconv.FormatInt(finished.Add(-time.Minute).Unix(), 10)))
	putHedgeTestObject(t, r2Client, r2keys.JobAttemptComplete(jobID, attemptIDs[1]), []byte("0"))
	result := fmt.Sprintf(`{"run_id":%d,"exit_code":0,"start_time":%d,"end_time":%d}`, attemptIDs[1], finished.Add(-time.Minute).Unix(), finished.Unix())
	resultKey := r2keys.JobAttemptResultsPrefix(jobID, attemptIDs[1]) + fmt.Sprintf("%d.completion.json", jobID)
	putHedgeTestObject(t, r2Client, resultKey, []byte(result))

	// The second attempt completes before the first cohort adjudication. Its
	// successful physical result must be retained without letting the stale
	// initial authority erase it.
	syncJobCompletionsFromR2(database, r2Client, launchIDs[1])
	attemptRows, err := db.HedgeAttemptsForCohort(database, cohortID)
	if err != nil {
		t.Fatalf("load attempts after completion sync: %v", err)
	}
	var completed bool
	for _, attempt := range attemptRows {
		if attempt.AttemptID == attemptIDs[1] {
			completed = attempt.Status == db.StatusCompleted && attempt.EndTime != nil
		}
	}
	if !completed {
		t.Fatalf("fast attempt %d completion was not retained before cohort reconciliation: %+v", attemptIDs[1], attemptRows)
	}
	decision, err := reconcileHedgeCohort(database, r2Client, cohortID, now)
	if err != nil {
		t.Fatalf("reconcile completed cohort: %v", err)
	}
	if decision.Authorities[jobID] != attemptIDs[1] {
		t.Fatalf("authority = %d, want fast completed attempt %d", decision.Authorities[jobID], attemptIDs[1])
	}
	if objects.get(r2keys.HedgePublicationGrant(attemptIDs[1])) == nil {
		t.Fatalf("fast completed attempt %d has no durable publication grant", attemptIDs[1])
	}
	if len(decision.RedundantLaunchIDs) != 0 {
		t.Fatalf("completed authority launch unexpectedly redundant before cancellation is observed: %v", decision.RedundantLaunchIDs)
	}
}

func TestReconcileHedgeCohortWaitsForFreshExecutionAfterObserverGap(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()
	now := time.Now().Truncate(time.Second)
	r2Client, _ := newHedgeReconcileTestR2(t)
	launchIDs := make([]int64, 2)
	for i := range launchIDs {
		launchID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusLaunching, Provider: "vastai"})
		if err != nil {
			t.Fatalf("create launch %d: %v", i, err)
		}
		launchIDs[i] = launchID
	}
	cohortID := launchIDs[0]
	if err := db.RegisterHedgeCohort(database, cohortID, launchIDs, 2, now.Add(10*time.Minute)); err != nil {
		t.Fatalf("register cohort: %v", err)
	}
	for _, launchID := range launchIDs {
		if err := db.SetLaunchHedgeCohort(database, launchID, cohortID); err != nil {
			t.Fatalf("set cohort for launch %d: %v", launchID, err)
		}
	}
	jobID, err := db.RecordQueuedWithGPU(database, "", "/tmp", "echo work", "job", "nvidia")
	if err != nil {
		t.Fatalf("queue job: %v", err)
	}
	attemptIDs := make([]int64, len(launchIDs))
	for slot, launchID := range launchIDs {
		attemptID, err := db.CreateHedgeAttempt(database, jobID, launchID, cohortID)
		if err != nil {
			t.Fatalf("create hedge attempt: %v", err)
		}
		attemptIDs[slot] = attemptID
	}
	stale, _ := json.Marshal(hedgeExecutionStarted{
		JobID: jobID, AttemptID: attemptIDs[0],
		StartedUnix: now.Add(-time.Minute).Unix(), ObservedLiveUnix: now.Add(-db.HedgeExecutionLiveFreshness - time.Second).Unix(),
	})
	putHedgeTestObject(t, r2Client, r2keys.HedgeExecutionStarted(jobID, attemptIDs[0]), stale)
	decision, err := reconcileHedgeCohort(database, r2Client, cohortID, now)
	if err != nil {
		t.Fatalf("reconcile after observer gap: %v", err)
	}
	if len(decision.CancelAttempts) != 0 || len(decision.RedundantLaunchIDs) != 0 {
		t.Fatalf("stale evidence decision = %+v, must defer destructive adjudication", decision)
	}
	if objects, err := db.PendingHedgeCancellations(database, cohortID); err != nil || len(objects) != 0 {
		t.Fatalf("pending cancellations = %v, err=%v; stale evidence must not cancel", objects, err)
	}
	if got := r2keys.HedgePublicationGrant(attemptIDs[0]); getHedgeTestObject(t, r2Client, got) != nil {
		t.Fatalf("stale attempt %d received a publication grant", attemptIDs[0])
	}

	fresh, _ := json.Marshal(hedgeExecutionStarted{
		JobID: jobID, AttemptID: attemptIDs[1],
		StartedUnix: now.Add(-time.Second).Unix(), ObservedLiveUnix: now.Unix(),
	})
	putHedgeTestObject(t, r2Client, r2keys.HedgeExecutionStarted(jobID, attemptIDs[1]), fresh)
	decision, err = reconcileHedgeCohort(database, r2Client, cohortID, now)
	if err != nil {
		t.Fatalf("reconcile after fresh observer return: %v", err)
	}
	if decision.Authorities[jobID] != attemptIDs[1] {
		t.Fatalf("authority after observer return = %d, want fresh attempt %d", decision.Authorities[jobID], attemptIDs[1])
	}
	if len(decision.RedundantLaunchIDs) != 0 {
		t.Fatalf("winner rental unexpectedly redundant: %v", decision.RedundantLaunchIDs)
	}
}

type hedgeReconcileTestObjects struct {
	mu      sync.Mutex
	objects map[string][]byte
	gets    map[string]int
	lists   map[string]int
}

func newHedgeReconcileTestR2(t *testing.T) (*r2.Client, *hedgeReconcileTestObjects) {
	t.Helper()
	objects := &hedgeReconcileTestObjects{
		objects: make(map[string][]byte),
		gets:    make(map[string]int),
		lists:   make(map[string]int),
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		key := strings.TrimPrefix(req.URL.Path, "/test/")
		switch req.Method {
		case http.MethodPut:
			data, err := io.ReadAll(req.Body)
			if err != nil {
				t.Errorf("read R2 body: %v", err)
				http.Error(w, "bad body", http.StatusBadRequest)
				return
			}
			objects.mu.Lock()
			objects.objects[key] = data
			objects.mu.Unlock()
			w.Header().Set("ETag", `"hedge-test"`)
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			if req.URL.Query().Get("list-type") == "2" {
				prefix := req.URL.Query().Get("prefix")
				objects.mu.Lock()
				objects.lists[prefix]++
				keys := make([]string, 0, len(objects.objects))
				for storedKey := range objects.objects {
					if strings.HasPrefix(storedKey, prefix) {
						keys = append(keys, storedKey)
					}
				}
				objects.mu.Unlock()
				w.Header().Set("Content-Type", "application/xml")
				_, _ = fmt.Fprintf(w, `<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>test</Name><Prefix>%s</Prefix><KeyCount>%d</KeyCount><IsTruncated>false</IsTruncated>`, prefix, len(keys))
				for _, listedKey := range keys {
					data := objects.get(listedKey)
					_, _ = fmt.Fprintf(w, `<Contents><Key>%s</Key><LastModified>2026-01-01T00:00:00Z</LastModified><ETag>"hedge-test"</ETag><Size>%d</Size><StorageClass>STANDARD</StorageClass></Contents>`, listedKey, len(data))
				}
				_, _ = io.WriteString(w, `</ListBucketResult>`)
				return
			}
			objects.mu.Lock()
			objects.gets[key]++
			objects.mu.Unlock()
			data := objects.get(key)
			if data == nil {
				w.Header().Set("Content-Type", "application/xml")
				w.WriteHeader(http.StatusNotFound)
				_, _ = io.WriteString(w, `<Error><Code>NoSuchKey</Code><Message>Object does not exist</Message></Error>`)
				return
			}
			w.Header().Set("Last-Modified", time.Now().UTC().Format(http.TimeFormat))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(data)
		case http.MethodHead:
			data := objects.get(key)
			if data == nil {
				http.NotFound(w, req)
				return
			}
			w.Header().Set("Content-Length", fmt.Sprint(len(data)))
			w.Header().Set("Last-Modified", time.Now().UTC().Format(http.TimeFormat))
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, req)
		}
	}))
	t.Cleanup(server.Close)
	client, err := r2.New(r2.Config{Endpoint: server.URL, Bucket: "test", AccessKeyID: "test", SecretAccessKey: "test"})
	if err != nil {
		t.Fatalf("create R2 test client: %v", err)
	}
	return client, objects
}

func (o *hedgeReconcileTestObjects) get(key string) []byte {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]byte(nil), o.objects[key]...)
}

func putHedgeTestObject(t *testing.T, client *r2.Client, key string, body []byte) {
	t.Helper()
	if err := client.PutObject(context.Background(), key, strings.NewReader(string(body)), "application/json"); err != nil {
		t.Fatalf("put R2 object %q: %v", key, err)
	}
}

func getHedgeTestObject(t *testing.T, client *r2.Client, key string) []byte {
	t.Helper()
	data, err := client.GetObject(context.Background(), key)
	if err != nil && !r2.IsNotFound(err) {
		t.Fatalf("get R2 object %q: %v", key, err)
	}
	if r2.IsNotFound(err) {
		return nil
	}
	return data
}

func TestHedgeLaunchBatchCreateFailureReleasesRegistrationBarrier(t *testing.T) {
	batch := newHedgeLaunchBatch(nil, nil, nil, 2, time.Now().Add(time.Minute))
	injected := errors.New("candidate creation failed before launch registration")
	result := make(chan error, 1)
	go func() {
		_, err := batch.register(0, 101)
		result <- err
	}()
	batch.abortUnregistered(1, injected)
	select {
	case err := <-result:
		if !errors.Is(err, injected) {
			t.Fatalf("register result = %v, want original launch error", err)
		}
	case <-time.After(time.Second):
		t.Fatal("registration barrier remained blocked after a candidate failed before registration")
	}
}

func TestReconcileLaunchesSafetyNetCancellationDuringShowSkipsDestroy(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()
	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status: db.LaunchStatusRunning, Provider: string(cloud.ProviderVastai), GPUSpec: "RTX_4090",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetLaunchProviderID(database, instanceID, "cancel-safety-net"); err != nil {
		t.Fatal(err)
	}
	if err := db.UpdateLaunchStatus(database, instanceID, db.LaunchStatusFailed, db.TerminationReasonProviderFailure); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	shows, destroys := 0, 0
	client := &cloud.MockClient{
		ProviderVal:          cloud.ProviderVastai,
		ListAllInstancesFunc: func() ([]cloud.Instance, error) { return nil, nil },
		ShowInstanceFunc: func(string) (*cloud.Instance, error) {
			shows++
			cancel()
			return &cloud.Instance{Status: cloud.ProviderStatusRunning}, nil
		},
		DestroyInstanceFunc: func(string) error {
			destroys++
			return nil
		},
	}
	if _, err := NewReconciler().ReconcileLaunches(ctx, database, []cloud.Client{client}, nil); err != nil {
		t.Fatal(err)
	}
	if shows != 1 || destroys != 0 {
		t.Fatalf("provider calls after cancellation: ShowInstance=%d DestroyInstance=%d; want (1, 0)", shows, destroys)
	}
}
