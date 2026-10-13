package cmd

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/blockreason"
	"github.com/osteele/weft/internal/campaign"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/instanceintent"
	"github.com/osteele/weft/internal/ops"
	"github.com/osteele/weft/internal/queueblock"
	"github.com/osteele/weft/internal/queuerunner"
	"github.com/osteele/weft/internal/ssh"
	"github.com/spf13/cobra"
)

func TestJobStatusCmdHasStatusFlags(t *testing.T) {
	for _, name := range []string{"sync", "no-sync", "fast", "wait", "wait-timeout", "ssh-timeout"} {
		if flag := jobStatusCmd.Flags().Lookup(name); flag == nil {
			t.Fatalf("job status flag %q not found", name)
		}
	}
}

func TestStatusCommandRunningJobExitsSuccessfully(t *testing.T) {
	if os.Getenv("WEFT_STATUS_RUNNING_EXIT_HELPER") == "1" {
		database := db.SetupTestDB(t)
		_, jobID := createRentalQueuedJobWithInstance(t, database)
		if err := db.MarkQueuedJobRunning(database, jobID); err != nil {
			t.Fatalf("MarkQueuedJobRunning: %v", err)
		}

		rootCmd.SetArgs([]string{"status", fmt.Sprint(jobID), "--no-sync"})
		if _, err := rootCmd.ExecuteC(); err != nil {
			t.Fatalf("status command: %v", err)
		}
		return
	}

	command := exec.Command(os.Args[0], "-test.run=^TestStatusCommandRunningJobExitsSuccessfully$")
	command.Env = append(os.Environ(), "WEFT_STATUS_RUNNING_EXIT_HELPER=1")
	output, err := command.CombinedOutput()
	if err != nil {
		t.Fatalf("running-job status exited unsuccessfully: %v\n%s", err, output)
	}
	if !bytes.Contains(output, []byte("Status:   running")) {
		t.Fatalf("running-job status output did not report running:\n%s", output)
	}
}

func TestRunStatusNoSyncSkipsRentalSync(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID := createRentalQueuedJob(t, database)

	restoreStatusFlags(t)
	statusNoSync = true

	originalSyncRentalJobsStatus := syncRentalJobsStatusFunc
	t.Cleanup(func() {
		syncRentalJobsStatusFunc = originalSyncRentalJobsStatus
	})

	called := false
	syncRentalJobsStatusFunc = func(_ *sql.DB, _ time.Duration) bool {
		called = true
		return true
	}

	captureStdout(t, func() {
		if err := runStatus(&cobra.Command{}, []string{fmt.Sprint(jobID)}); err != nil {
			t.Fatalf("runStatus: %v", err)
		}
	})

	if called {
		t.Fatal("expected --no-sync to skip rental sync entirely")
	}
}

func TestRunStatusFullSyncUsesNormalCloudSyncTimeout(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID := createRentalQueuedJob(t, database)

	restoreStatusFlags(t)
	statusSync = true

	originalSyncRentalJobsStatus := syncRentalJobsStatusFunc
	t.Cleanup(func() {
		syncRentalJobsStatusFunc = originalSyncRentalJobsStatus
	})

	var got []time.Duration
	syncRentalJobsStatusFunc = func(_ *sql.DB, timeout time.Duration) bool {
		got = append(got, timeout)
		return true
	}

	captureStdout(t, func() {
		if err := runStatus(&cobra.Command{}, []string{fmt.Sprint(jobID)}); err != nil {
			t.Fatalf("runStatus: %v", err)
		}
	})

	if len(got) != 1 {
		t.Fatalf("syncRentalJobsStatus called %d times, want 1", len(got))
	}
	if got[0] != NormalCloudSyncTimeout {
		t.Fatalf("cloud sync timeout = %v, want %v", got[0], NormalCloudSyncTimeout)
	}
}

func TestRunStatusInventorySyncUsesBoundedStatusTimeout(t *testing.T) {
	stubEmptyQueueStatus(t)

	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueuedWithGPU(database, "studio", "/tmp", "echo hi", "bounded status", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}

	restoreStatusFlags(t)
	statusSync = true

	originalSyncJob := syncJobForDisplayFunc
	t.Cleanup(func() {
		syncJobForDisplayFunc = originalSyncJob
	})

	var gotJobID int64
	var gotTimeout time.Duration
	var gotSkipSamples bool
	syncJobForDisplayFunc = func(_ *sql.DB, job *db.Job, opts ops.SyncOptions) (ops.SyncResult, error) {
		gotJobID = job.ID
		gotTimeout = opts.Timeout
		gotSkipSamples = opts.SkipSamples
		return ops.SyncResult{HostContacted: true}, nil
	}

	captureStdout(t, func() {
		if err := runStatus(&cobra.Command{}, []string{fmt.Sprint(jobID)}); err != nil {
			t.Fatalf("runStatus: %v", err)
		}
	})

	if gotJobID != jobID {
		t.Fatalf("synced job = %d, want %d", gotJobID, jobID)
	}
	if gotTimeout != NormalSyncTimeout {
		t.Fatalf("sync timeout = %v, want %v", gotTimeout, NormalSyncTimeout)
	}
	if !gotSkipSamples {
		t.Fatal("targeted read-only status should skip sample collection")
	}
}

func TestRunStatusSkipsLiveSyncWhenDaemonSyncIsFresh(t *testing.T) {
	stubEmptyQueueStatus(t)

	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueuedWithGPU(database, "studio", "/tmp", "echo hi", "fresh status", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	if err := db.RecordHostSync(database, "studio", time.Now()); err != nil {
		t.Fatalf("RecordHostSync: %v", err)
	}

	restoreStatusFlags(t)
	daemonLiveFunc = func() bool { return true }

	originalSyncJob := syncJobForDisplayFunc
	t.Cleanup(func() {
		syncJobForDisplayFunc = originalSyncJob
	})

	calls := 0
	syncJobForDisplayFunc = func(_ *sql.DB, _ *db.Job, _ ops.SyncOptions) (ops.SyncResult, error) {
		calls++
		return ops.SyncResult{HostContacted: true}, nil
	}

	captureStdout(t, func() {
		if err := runStatus(&cobra.Command{}, []string{fmt.Sprint(jobID)}); err != nil {
			t.Fatalf("runStatus: %v", err)
		}
	})

	if calls != 0 {
		t.Fatalf("status sync calls = %d, want 0 with fresh daemon sync", calls)
	}
}

func TestRunStatusForceSyncIgnoresFreshDaemonSync(t *testing.T) {
	stubEmptyQueueStatus(t)

	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueuedWithGPU(database, "studio", "/tmp", "echo hi", "forced status", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	if err := db.RecordHostSync(database, "studio", time.Now()); err != nil {
		t.Fatalf("RecordHostSync: %v", err)
	}

	restoreStatusFlags(t)
	statusSync = true
	daemonLiveFunc = func() bool { return true }

	originalSyncJob := syncJobForDisplayFunc
	t.Cleanup(func() {
		syncJobForDisplayFunc = originalSyncJob
	})

	calls := 0
	syncJobForDisplayFunc = func(_ *sql.DB, _ *db.Job, _ ops.SyncOptions) (ops.SyncResult, error) {
		calls++
		return ops.SyncResult{HostContacted: true}, nil
	}

	captureStdout(t, func() {
		if err := runStatus(&cobra.Command{}, []string{fmt.Sprint(jobID)}); err != nil {
			t.Fatalf("runStatus: %v", err)
		}
	})

	if calls != 1 {
		t.Fatalf("targeted sync calls = %d, want 1 with --sync", calls)
	}
}

func TestShowActiveJobsDefaultDoesNotSyncHosts(t *testing.T) {
	stubEmptyQueueStatus(t)

	database := db.SetupTestDB(t)
	if _, err := db.RecordQueuedWithGPU(database, "studio", "/tmp", "echo hi", "active status", ""); err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}

	restoreStatusFlags(t)
	daemonLiveFunc = func() bool { return false }

	originalSyncHosts := statusSyncHostsFunc
	t.Cleanup(func() {
		statusSyncHostsFunc = originalSyncHosts
	})

	calls := 0
	statusSyncHostsFunc = func(_ *sql.DB, _ []string, _, _ time.Duration, _ bool) (bool, []string, []string) {
		calls++
		return true, nil, nil
	}

	captureStdout(t, func() {
		if err := showActiveJobs(database); err != nil {
			t.Fatalf("showActiveJobs: %v", err)
		}
	})

	if calls != 0 {
		t.Fatalf("default no-arg status sync calls = %d, want 0", calls)
	}
}

func TestShowActiveJobsSyncUsesBoundedSyncWithoutStartingQueueRunners(t *testing.T) {
	stubEmptyQueueStatus(t)

	database := db.SetupTestDB(t)
	if _, err := db.RecordQueuedWithGPU(database, "studio", "/tmp", "echo hi", "active status", ""); err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}

	restoreStatusFlags(t)
	statusSync = true

	originalSyncHosts := statusSyncHostsFunc
	t.Cleanup(func() {
		statusSyncHostsFunc = originalSyncHosts
	})

	calls := 0
	var gotStartQueueRunners bool
	statusSyncHostsFunc = func(_ *sql.DB, hosts []string, sshTimeout, hostTimeout time.Duration, startQueueRunners bool) (bool, []string, []string) {
		calls++
		if strings.Join(hosts, ",") != "studio" {
			t.Fatalf("synced hosts = %v, want [studio]", hosts)
		}
		if sshTimeout != NormalSyncTimeout {
			t.Fatalf("ssh timeout = %v, want %v", sshTimeout, NormalSyncTimeout)
		}
		if hostTimeout != NormalSyncTimeout {
			t.Fatalf("host timeout = %v, want %v", hostTimeout, NormalSyncTimeout)
		}
		gotStartQueueRunners = startQueueRunners
		return true, nil, nil
	}

	captureStdout(t, func() {
		if err := showActiveJobs(database); err != nil {
			t.Fatalf("showActiveJobs: %v", err)
		}
	})

	if calls != 1 {
		t.Fatalf("status sync calls = %d, want 1", calls)
	}
	if gotStartQueueRunners {
		t.Fatal("no-arg status should not start queue runners")
	}
}

func TestStatusHostSyncBoundsRespectSSHTimeoutOverride(t *testing.T) {
	restoreStatusFlags(t)
	statusSSHTimeout = 2 * time.Minute

	sshTimeout, hostTimeout := statusHostSyncBounds()
	if sshTimeout != statusSSHTimeout {
		t.Fatalf("ssh timeout = %v, want %v", sshTimeout, statusSSHTimeout)
	}
	if hostTimeout != statusSSHTimeout {
		t.Fatalf("host timeout = %v, want %v", hostTimeout, statusSSHTimeout)
	}
}

func TestRunJobInfoFullSyncUsesNormalCloudSyncTimeout(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID := createRentalQueuedJob(t, database)

	restoreJobInfoFlags(t)
	jobInfoSync = true

	originalQuickSyncJobs := quickSyncJobsFunc
	t.Cleanup(func() {
		quickSyncJobsFunc = originalQuickSyncJobs
	})

	var gotSSHTimeout time.Duration
	var gotHostTimeout time.Duration
	var gotCloudTimeout time.Duration
	quickSyncJobsFunc = func(_ *sql.DB, jobs []*db.Job, sshTimeout, hostTimeout, cloudTimeout time.Duration) targetedSyncOutcome {
		if len(jobs) != 1 {
			t.Fatalf("quickSyncJobs got %d jobs, want 1", len(jobs))
		}
		if jobs[0].ID != jobID {
			t.Fatalf("quickSyncJobs job ID = %d, want %d", jobs[0].ID, jobID)
		}
		gotSSHTimeout = sshTimeout
		gotHostTimeout = hostTimeout
		gotCloudTimeout = cloudTimeout
		return targetedSyncOutcome{}
	}

	captureStdout(t, func() {
		if err := runJobInfo(&cobra.Command{}, []string{fmt.Sprint(jobID)}); err != nil {
			t.Fatalf("runJobInfo: %v", err)
		}
	})

	if gotSSHTimeout != NormalSyncTimeout {
		t.Fatalf("job info SSH timeout = %v, want %v", gotSSHTimeout, NormalSyncTimeout)
	}
	if gotHostTimeout != FastSyncHostTimeout {
		t.Fatalf("job info host timeout = %v, want %v", gotHostTimeout, FastSyncHostTimeout)
	}
	if gotCloudTimeout != NormalCloudSyncTimeout {
		t.Fatalf("job info cloud timeout = %v, want %v", gotCloudTimeout, NormalCloudSyncTimeout)
	}
}

func TestRunJobInfoSkipsQuickSyncWhenDaemonSyncIsFresh(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID := createRentalQueuedJob(t, database)
	if err := db.RecordCloudSync(database, time.Now()); err != nil {
		t.Fatalf("RecordCloudSync: %v", err)
	}

	restoreJobInfoFlags(t)
	daemonLiveFunc = func() bool { return true }

	originalQuickSyncJobs := quickSyncJobsFunc
	t.Cleanup(func() {
		quickSyncJobsFunc = originalQuickSyncJobs
	})

	calls := 0
	quickSyncJobsFunc = func(_ *sql.DB, _ []*db.Job, _, _, _ time.Duration) targetedSyncOutcome {
		calls++
		return targetedSyncOutcome{}
	}

	captureStdout(t, func() {
		if err := runJobInfo(&cobra.Command{}, []string{fmt.Sprint(jobID)}); err != nil {
			t.Fatalf("runJobInfo: %v", err)
		}
	})

	if calls != 0 {
		t.Fatalf("quickSyncJobs calls = %d, want 0 with fresh daemon sync", calls)
	}
}

func TestRunJobInfoUsesCachedActiveRentalJobByDefault(t *testing.T) {
	database := db.SetupTestDB(t)
	_, jobID := createRentalQueuedJobWithInstance(t, database)
	if err := db.MarkQueuedJobRunning(database, jobID); err != nil {
		t.Fatalf("MarkQueuedJobRunning: %v", err)
	}
	if err := db.RecordCloudSync(database, time.Now()); err != nil {
		t.Fatalf("RecordCloudSync: %v", err)
	}

	restoreJobInfoFlags(t)
	daemonLiveFunc = func() bool { return true }

	originalQuickSyncJobs := quickSyncJobsFunc
	t.Cleanup(func() {
		quickSyncJobsFunc = originalQuickSyncJobs
	})

	calls := 0
	quickSyncJobsFunc = func(_ *sql.DB, _ []*db.Job, _, _, _ time.Duration) targetedSyncOutcome {
		calls++
		return targetedSyncOutcome{}
	}

	captureStdout(t, func() {
		if err := runJobInfo(&cobra.Command{}, []string{fmt.Sprint(jobID)}); err != nil {
			t.Fatalf("runJobInfo: %v", err)
		}
	})

	if calls != 0 {
		t.Fatalf("quickSyncJobs calls = %d, want 0 for default cached job info", calls)
	}
}

func TestRunJobInfoSyncsActiveRentalJobWithSync(t *testing.T) {
	database := db.SetupTestDB(t)
	_, jobID := createRentalQueuedJobWithInstance(t, database)
	if err := db.MarkQueuedJobRunning(database, jobID); err != nil {
		t.Fatalf("MarkQueuedJobRunning: %v", err)
	}
	if err := db.RecordCloudSync(database, time.Now()); err != nil {
		t.Fatalf("RecordCloudSync: %v", err)
	}

	restoreJobInfoFlags(t)
	jobInfoSync = true
	daemonLiveFunc = func() bool { return true }

	originalQuickSyncJobs := quickSyncJobsFunc
	t.Cleanup(func() {
		quickSyncJobsFunc = originalQuickSyncJobs
	})

	calls := 0
	quickSyncJobsFunc = func(_ *sql.DB, jobs []*db.Job, _, _, _ time.Duration) targetedSyncOutcome {
		calls++
		if len(jobs) != 1 || jobs[0].ID != jobID {
			t.Fatalf("quickSyncJobs jobs = %v, want job %d", jobs, jobID)
		}
		return targetedSyncOutcome{}
	}

	captureStdout(t, func() {
		if err := runJobInfo(&cobra.Command{}, []string{fmt.Sprint(jobID)}); err != nil {
			t.Fatalf("runJobInfo: %v", err)
		}
	})

	if calls != 1 {
		t.Fatalf("quickSyncJobs calls = %d, want 1 with --sync", calls)
	}
}

func TestInstanceStatusSkipsLiveRefreshWhenDaemonCloudSyncIsFresh(t *testing.T) {
	database := db.SetupTestDB(t)
	instanceID, _ := createRentalQueuedJobWithInstance(t, database)
	if err := db.RecordCloudSync(database, time.Now()); err != nil {
		t.Fatalf("RecordCloudSync: %v", err)
	}

	restoreInstanceStatusFlags(t)
	daemonLiveFunc = func() bool { return true }

	out := captureStdout(t, func() {
		if err := runInstanceStatus(&cobra.Command{}, []string{ids.FormatInstanceID(instanceID)}); err != nil {
			t.Fatalf("runInstanceStatus: %v", err)
		}
	})

	if !strings.Contains(out, "Instance: (provisioning") {
		t.Fatalf("expected cached instance display without provider status, got:\n%s", out)
	}
}

func TestShouldRefreshInstanceLiveStateDefaultIgnoresTerminationIntent(t *testing.T) {
	database := db.SetupTestDB(t)
	if err := db.RecordCloudSync(database, time.Now()); err != nil {
		t.Fatalf("RecordCloudSync: %v", err)
	}

	restoreInstanceStatusFlags(t)
	daemonLiveFunc = func() bool { return true }
	launch := &db.Launch{
		Status: db.LaunchStatusRunning,
		TerminationIntent: &instanceintent.Marker{
			TerminalStatus: db.LaunchStatusFailed,
			State:          instanceintent.StateSucceeded,
		},
	}

	if shouldRefreshInstanceLiveState(database, launch, false, false) {
		t.Fatal("default instance status/info should not live-refresh for termination intent")
	}
	if !shouldRefreshInstanceLiveState(database, launch, true, false) {
		t.Fatal("--sync should live-refresh a non-terminal launch with termination intent")
	}
}

func TestInstanceStatusNoSyncSkipsLiveRefresh(t *testing.T) {
	database := db.SetupTestDB(t)
	instanceID, _ := createRentalQueuedJobWithInstance(t, database)

	restoreInstanceStatusFlags(t)
	instanceStatusNoSync = true
	daemonLiveFunc = func() bool { return false }

	out := captureStdout(t, func() {
		if err := runInstanceStatus(&cobra.Command{}, []string{ids.FormatInstanceID(instanceID)}); err != nil {
			t.Fatalf("runInstanceStatus: %v", err)
		}
	})

	if !strings.Contains(out, "Instance: (provisioning") {
		t.Fatalf("expected --no-sync cached instance display, got:\n%s", out)
	}
}

func TestShouldRefreshInstanceLiveStateIgnoresDaemonCloudFreshnessByDefault(t *testing.T) {
	database := db.SetupTestDB(t)
	launch := &db.Launch{Status: db.LaunchStatusRunning}
	if _, err := database.Exec(`DELETE FROM host_syncs WHERE name = ?`, db.CloudSyncTargetName); err != nil {
		t.Fatalf("clear cloud sync: %v", err)
	}
	if got := db.GetLastCloudSync(database); !got.IsZero() {
		t.Fatalf("cloud sync after clear = %v, want zero", got)
	}
	if campaign.IsInstanceTerminal(launch.Status) {
		t.Fatalf("launch status %q unexpectedly terminal", launch.Status)
	}

	restoreInstanceStatusFlags(t)
	daemonLiveFunc = func() bool { return true }

	if shouldRefreshInstanceLiveState(database, launch, false, false) {
		t.Fatal("missing cloud sync should not trigger default live refresh")
	}
	if err := db.RecordCloudSync(database, time.Now()); err != nil {
		t.Fatalf("RecordCloudSync: %v", err)
	}
	if shouldRefreshInstanceLiveState(database, launch, false, false) {
		t.Fatal("fresh daemon cloud sync should still use cached default")
	}
	if !shouldRefreshInstanceLiveState(database, launch, true, false) {
		t.Fatal("--sync should force live refresh")
	}
	if shouldRefreshInstanceLiveState(database, launch, true, true) {
		t.Fatal("--no-sync should skip live refresh")
	}
}

func TestRunJobInfoFormatsJobIDWithPrefix(t *testing.T) {
	stubEmptyQueueStatus(t)

	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueuedWithGPU(database, "cool30", "/tmp", "echo hi", "id format", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}

	restoreJobInfoFlags(t)
	jobInfoNoSync = true

	out := captureStdout(t, func() {
		if err := runJobInfo(&cobra.Command{}, []string{fmt.Sprint(jobID)}); err != nil {
			t.Fatalf("runJobInfo: %v", err)
		}
	})
	want := fmt.Sprintf("Job ID:      %s", ids.FormatJobID(jobID))
	if !strings.Contains(out, want) {
		t.Fatalf("missing formatted job ID %q, got:\n%s", want, out)
	}
}

func TestRunJobInfoShowsRentalLifecycleProof(t *testing.T) {
	stubEmptyQueueStatus(t)

	database := db.SetupTestDB(t)
	now := time.Now().Unix()
	started := now - 20
	done := now - 10
	launchID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusCompleted,
		Provider: "vastai",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := db.SetLaunchProviderID(database, launchID, "vast-123"); err != nil {
		t.Fatalf("SetLaunchProviderID: %v", err)
	}
	if err := db.UpdateLaunchTerminationIntent(database, launchID, &instanceintent.Marker{
		State:                  instanceintent.StateSucceeded,
		RequestedAtUnix:        now - 30,
		DestroyStartedAtUnix:   started,
		DestroySucceededAtUnix: done,
	}); err != nil {
		t.Fatalf("UpdateLaunchTerminationIntent: %v", err)
	}
	jobID, err := db.RecordQueuedWithGPU(database, db.LaunchHost(launchID), "/tmp", "echo hi", "lifecycle", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, launchID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	if err := db.UpdateQueuedToRunning(database, jobID); err != nil {
		t.Fatalf("UpdateQueuedToRunning: %v", err)
	}
	exitCode := 0
	if err := db.CloseAttempt(database, jobID, db.StatusCompleted, &exitCode, now); err != nil {
		t.Fatalf("CloseAttempt: %v", err)
	}

	restoreJobInfoFlags(t)
	jobInfoNoSync = true

	out := captureStdout(t, func() {
		if err := runJobInfo(&cobra.Command{}, []string{fmt.Sprint(jobID)}); err != nil {
			t.Fatalf("runJobInfo: %v", err)
		}
	})
	for _, want := range []string{
		"Lifecycle:",
		"target_kind=rental",
		"provider=vastai",
		"instance_id=" + ids.FormatInstanceID(launchID),
		"provider_instance_id=vast-123",
		"teardown_policy=destroy_on_terminal",
		"teardown_started_at=" + formatUnixTime(started),
		"teardown_completed_at=" + formatUnixTime(done),
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("info output missing %q:\n%s", want, out)
		}
	}
}

// An in-flight teardown with failed provider destroys must surface its
// attempts and last error; a bare "completion unknown" hid 45 minutes of
// failing destroys on wi7795 (wb128).
func TestRunJobInfoShowsFailingTeardownDiagnostics(t *testing.T) {
	stubEmptyQueueStatus(t)

	database := db.SetupTestDB(t)
	now := time.Now().Unix()
	started := now - 40
	launchID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "vastai",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := db.SetLaunchProviderID(database, launchID, "vast-stalled"); err != nil {
		t.Fatalf("SetLaunchProviderID: %v", err)
	}
	jobID, err := db.RecordQueuedWithGPU(database, db.LaunchHost(launchID), "/tmp", "echo hi", "stalled teardown", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, launchID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	// Attach the job while the launch is still accepting work, then record
	// the destroying intent: an active intent refuses new job assignments.
	if err := db.UpdateLaunchTerminationIntent(database, launchID, &instanceintent.Marker{
		State:                  instanceintent.StateDestroying,
		TerminalStatus:         db.LaunchStatusFailed,
		TerminationReason:      db.TerminationReasonSpendCapReached,
		RequestedAtUnix:        started - 1,
		DestroyStartedAtUnix:   started,
		DestroySucceededAtUnix: 0,
		DestroyAttempts:        52,
		LastAttemptAtUnix:      now - 3,
		LastError:              "vastai: destroy request timed out",
	}); err != nil {
		t.Fatalf("UpdateLaunchTerminationIntent: %v", err)
	}

	restoreJobInfoFlags(t)
	jobInfoNoSync = true

	out := captureStdout(t, func() {
		if err := runJobInfo(&cobra.Command{}, []string{fmt.Sprint(jobID)}); err != nil {
			t.Fatalf("runJobInfo: %v", err)
		}
	})
	for _, want := range []string{
		"teardown_started_at=" + formatUnixTime(started),
		"teardown_completed_at=unknown",
		"teardown_attempts=52",
		"teardown_last_attempt_at=" + formatUnixTime(now-3),
		`teardown_last_error="vastai: destroy request timed out"`,
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("info output missing %q:\n%s", want, out)
		}
	}
}

func TestRunJobInfoUnplacedQueuedStatusIsDisambiguated(t *testing.T) {
	stubEmptyQueueStatus(t)

	database := db.SetupTestDB(t)

	// Unplaced job: no host, no launch. Bare "queued" next to an attempt
	// table reads as "queued on <last attempt's instance>"; the status
	// line must spell out that the job is not placed.
	unplacedID, err := db.RecordQueued(database, "", "/tmp", "echo hi", "unplaced job")
	if err != nil {
		t.Fatalf("RecordQueued (unplaced): %v", err)
	}
	// Placed job: queued on an inventory host. "queued" is unambiguous
	// here because the Host line names the target, so it stays bare.
	placedID, err := db.RecordQueued(database, "cool30", "/tmp", "echo hi", "placed job")
	if err != nil {
		t.Fatalf("RecordQueued (placed): %v", err)
	}

	restoreJobInfoFlags(t)
	jobInfoNoSync = true

	unplacedOut := captureStdout(t, func() {
		if err := runJobInfo(&cobra.Command{}, []string{fmt.Sprint(unplacedID)}); err != nil {
			t.Fatalf("runJobInfo (unplaced): %v", err)
		}
	})
	if !strings.Contains(unplacedOut, "Status:      queued (unplaced — awaiting placement)") {
		t.Fatalf("unplaced job: status line not disambiguated, got:\n%s", unplacedOut)
	}

	placedOut := captureStdout(t, func() {
		if err := runJobInfo(&cobra.Command{}, []string{fmt.Sprint(placedID)}); err != nil {
			t.Fatalf("runJobInfo (placed): %v", err)
		}
	})
	if !strings.Contains(placedOut, "Status:      queued\n") {
		t.Fatalf("placed job: status line should stay bare, got:\n%s", placedOut)
	}
}

func TestRunJobInfoShowsStructuredPlacementBreakdown(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "", "/tmp", "python train.py", "blocked unplaced")
	if err != nil {
		t.Fatalf("RecordQueued: %v", err)
	}

	flat := "no rental headroom; running instances couldn't accept this job: disk insufficient"
	if err := db.SetJobPlacementReasons(database, jobID, []string{flat}); err != nil {
		t.Fatalf("SetJobPlacementReasons: %v", err)
	}
	// A relaunch.skipped event makes the job render as blocked (queueblock
	// hydration), which is the gate for the Reason breakdown.
	if err := db.InsertLifecycleEvent(database, &db.LifecycleEvent{
		EventKind: db.EventRelaunchSkippedNoOffers,
		JobID:     jobID,
		Detail:    flat,
	}); err != nil {
		t.Fatalf("InsertLifecycleEvent: %v", err)
	}
	structured := (&blockreason.Structured{
		Summary: flat,
		Launch:  "no rental headroom",
		Reuse: []blockreason.ReuseRejection{
			{Instance: "wi1023", Reason: "disk insufficient: need=42GB free=12GB"},
			{Instance: "wi1044", Reason: "GPU class mismatch: job=ampere instance=ada"},
		},
	}).Marshal()
	if err := db.SetJobPlacementBlocked(database, jobID, structured); err != nil {
		t.Fatalf("SetJobPlacementBlocked: %v", err)
	}

	restoreJobInfoFlags(t)
	jobInfoNoSync = true

	out := captureStdout(t, func() {
		if err := runJobInfo(&cobra.Command{}, []string{fmt.Sprint(jobID)}); err != nil {
			t.Fatalf("runJobInfo: %v", err)
		}
	})
	for _, want := range []string{
		"Reason:      " + flat,
		fmt.Sprintf("Queue reason: blocked: %s - see weft diagnose job %s", flat, ids.FormatJobID(jobID)),
		"new instance  no rental headroom",
		"reuse wi1023  disk insufficient: need=42GB free=12GB",
		"reuse wi1044  GPU class mismatch: job=ampere instance=ada",
		fmt.Sprintf("Diagnose:    weft diagnose job %s", ids.FormatJobID(jobID)),
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("missing %q in output:\n%s", want, out)
		}
	}

	restoreStatusFlags(t)
	statusNoSync = true

	statusOut := captureStdout(t, func() {
		if err := runStatus(&cobra.Command{}, []string{fmt.Sprint(jobID)}); err != nil {
			t.Fatalf("runStatus: %v", err)
		}
	})
	for _, want := range []string{
		fmt.Sprintf("Queue reason: blocked: %s - see weft diagnose job %s", flat, ids.FormatJobID(jobID)),
		fmt.Sprintf("Diagnose: weft diagnose job %s", ids.FormatJobID(jobID)),
	} {
		if !strings.Contains(statusOut, want) {
			t.Fatalf("missing %q in status output:\n%s", want, statusOut)
		}
	}
}

func TestRunJobInfoDependencyBlockerSuppressesStalePlacementHistory(t *testing.T) {
	database := db.SetupTestDB(t)
	if err := db.RecordQueuedWithGPUAndID(database, 300, "", "/tmp/root", "python root.py", "root producer", ""); err != nil {
		t.Fatalf("RecordQueuedWithGPUAndID 300: %v", err)
	}
	launchID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai"})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := db.SetJobLaunchID(database, 300, launchID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	now := time.Now().Unix()
	if _, err := database.Exec(`UPDATE job_attempts SET status = ?, start_time = ? WHERE job_id = ?`,
		db.StatusRunning, now-120, 300); err != nil {
		t.Fatalf("set root running: %v", err)
	}
	if err := db.RecordQueuedWithGPUAndID(database, 301, "", "/tmp/mid", "python mid.py", "intermediate", ""); err != nil {
		t.Fatalf("RecordQueuedWithGPUAndID 301: %v", err)
	}
	if err := db.SetJobNeeds(database, 301, []string{"output/root.pt:300"}); err != nil {
		t.Fatalf("SetJobNeeds 301: %v", err)
	}
	if err := db.RecordQueuedWithGPUAndID(database, 302, "", "/tmp/consumer", "python consumer.py", "consumer", ""); err != nil {
		t.Fatalf("RecordQueuedWithGPUAndID 302: %v", err)
	}
	if err := db.SetJobNeeds(database, 302, []string{"output/mid.pt:301"}); err != nil {
		t.Fatalf("SetJobNeeds 302: %v", err)
	}
	stale := "could not reuse wi9999: stale placement failure"
	if err := db.SetJobPlacementReasons(database, 302, []string{stale}); err != nil {
		t.Fatalf("SetJobPlacementReasons: %v", err)
	}

	restoreJobInfoFlags(t)
	jobInfoNoSync = true

	out := captureStdout(t, func() {
		if err := runJobInfo(&cobra.Command{}, []string{"302"}); err != nil {
			t.Fatalf("runJobInfo: %v", err)
		}
	})
	if !strings.Contains(out, `Reason:      waiting for "output/mid.pt" from wj301 (queued)`) {
		t.Fatalf("missing immediate dependency reason, got:\n%s", out)
	}
	if !strings.Contains(out, `root wait: waiting for "output/root.pt" from wj300 (running)`) {
		t.Fatalf("missing root wait, got:\n%s", out)
	}
	if strings.Contains(out, stale) {
		t.Fatalf("stale placement history should not be printed as a live reason, got:\n%s", out)
	}
}

func TestRunStatusShowsBlockedReasonFromQueueState(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueuedWithGPU(database, "cool30", "/tmp", "echo hi", "blocked status", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}

	restoreStatusFlags(t)
	origSyncJob := syncJobForDisplayFunc
	syncJobForDisplayFunc = func(_ *sql.DB, _ *db.Job, _ ops.SyncOptions) (ops.SyncResult, error) {
		return ops.SyncResult{}, nil
	}
	t.Cleanup(func() { syncJobForDisplayFunc = origSyncJob })

	reason := "gpu gate: no GPU matching class ampere+"
	cleanupSSH := ssh.SetRunner(func(_ string, _ string) (string, string, error) {
		return fmt.Sprintf("RUNNER:yes\nCURRENT:\nDEPTH:1\nBLOCKED:%d:%s\nSTOP:no\n", jobID, reason), "", nil
	})
	t.Cleanup(cleanupSSH)

	out := captureStdout(t, func() {
		if err := runStatus(&cobra.Command{}, []string{fmt.Sprint(jobID)}); err != nil {
			t.Fatalf("runStatus: %v", err)
		}
	})
	if !strings.Contains(out, "Status:   blocked") {
		t.Fatalf("missing blocked status, got:\n%s", out)
	}
	if !strings.Contains(out, "Reason:   "+reason) {
		t.Fatalf("missing blocked reason, got:\n%s", out)
	}
	if !strings.Contains(out, fmt.Sprintf("Diagnose: weft diagnose job %s", ids.FormatJobID(jobID))) {
		t.Fatalf("missing diagnose hint, got:\n%s", out)
	}
}

func TestRunStatusDiskFullRentalSuggestsDiskReport(t *testing.T) {
	database := db.SetupTestDB(t)
	now := time.Now().Unix()
	launchID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai"})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := db.UpdateLaunchStatus(database, launchID, db.LaunchStatusFailed, db.TerminationReasonDiskFull); err != nil {
		t.Fatalf("UpdateLaunchStatus: %v", err)
	}
	jobID, err := db.RecordQueuedWithGPU(database, db.LaunchHost(launchID), "/tmp", "echo hi", "disk full status", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, launchID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	if _, err := database.Exec(
		`UPDATE job_attempts
		 SET status = ?, start_time = ?, end_time = ?, exit_code = ?, failure_reason = ?
		 WHERE job_id = ?`,
		db.StatusFailed, now-2, now-1, 2, "exit_2", jobID,
	); err != nil {
		t.Fatalf("set failed attempt: %v", err)
	}

	restoreStatusFlags(t)
	statusNoSync = true

	out := captureStdout(t, func() {
		if err := runStatus(&cobra.Command{}, []string{fmt.Sprint(jobID)}); err != nil {
			t.Fatalf("runStatus: %v", err)
		}
	})
	if !strings.Contains(out, "Explain:  inspect instance disk report or retry") {
		t.Fatalf("missing disk-report explanation, got:\n%s", out)
	}
	if !strings.Contains(out, fmt.Sprintf("Hints:    weft instance disk-report %s", ids.FormatInstanceID(launchID))) {
		t.Fatalf("missing disk-report hint, got:\n%s", out)
	}
	if strings.Contains(out, fmt.Sprintf("weft log %s", ids.FormatJobID(jobID))) {
		t.Fatalf("stale log hint should not be printed, got:\n%s", out)
	}
}

func TestRunStatusHidesMissingPayloadDetailWithoutReportingBug(t *testing.T) {
	database := db.SetupTestDB(t)
	bugDatabase := db.SetupTestBugDB(t)
	jobID, err := db.RecordQueuedWithGPU(database, "cool30", "/tmp", "echo hi", "blocked status", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}

	restoreStatusFlags(t)
	origSyncJob := syncJobForDisplayFunc
	syncJobForDisplayFunc = func(_ *sql.DB, _ *db.Job, _ ops.SyncOptions) (ops.SyncResult, error) {
		return ops.SyncResult{}, nil
	}
	t.Cleanup(func() { syncJobForDisplayFunc = origSyncJob })

	rawReason := "missing queue payload: open /Users/agent/.cache/weft/queue/job-42.json: no such file or directory"
	cleanupSSH := ssh.SetRunner(func(_ string, _ string) (string, string, error) {
		return fmt.Sprintf("RUNNER:yes\nCURRENT:\nDEPTH:1\nBLOCKED:%d:%s\nSTOP:no\n", jobID, rawReason), "", nil
	})
	t.Cleanup(cleanupSSH)

	out := captureStdout(t, func() {
		if err := runStatus(&cobra.Command{}, []string{fmt.Sprint(jobID)}); err != nil {
			t.Fatalf("runStatus: %v", err)
		}
	})
	if strings.Contains(out, "missing queue payload") || strings.Contains(out, "job-42.json") {
		t.Fatalf("raw invariant leaked to user:\n%s", out)
	}
	if strings.Contains(out, "Weft bug wb") {
		t.Fatalf("unexpected bug id in output:\n%s", out)
	}
	if !strings.Contains(out, "temporarily inconsistent") {
		t.Fatalf("missing temporary inconsistency explanation:\n%s", out)
	}
	bugs, err := db.ListBugs(bugDatabase, false)
	if err != nil {
		t.Fatalf("ListBugs: %v", err)
	}
	if len(bugs) != 0 {
		t.Fatalf("len(bugs) = %d, want 0", len(bugs))
	}
}

func TestRunJobInfoShowsBlockedReasonFromQueueState(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueuedWithGPU(database, "cool30", "/tmp", "echo hi", "blocked info", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}

	restoreJobInfoFlags(t)
	jobInfoNoSync = true

	reason := "gpu gate: no GPU matching class ampere+"
	cleanupSSH := ssh.SetRunner(func(_ string, _ string) (string, string, error) {
		return fmt.Sprintf("RUNNER:yes\nCURRENT:\nDEPTH:1\nBLOCKED:%d:%s\nSTOP:no\n", jobID, reason), "", nil
	})
	t.Cleanup(cleanupSSH)

	out := captureStdout(t, func() {
		if err := runJobInfo(&cobra.Command{}, []string{fmt.Sprint(jobID)}); err != nil {
			t.Fatalf("runJobInfo: %v", err)
		}
	})
	if !strings.Contains(out, "Status:      blocked") {
		t.Fatalf("missing blocked status, got:\n%s", out)
	}
	if !strings.Contains(out, "Reason:      "+reason) {
		t.Fatalf("missing blocked reason, got:\n%s", out)
	}
	if !strings.Contains(out, fmt.Sprintf("Diagnose:    weft diagnose job %s", ids.FormatJobID(jobID))) {
		t.Fatalf("missing diagnose hint, got:\n%s", out)
	}
}

func TestRunJobInfoRentalDisplaysHostElapsedEstimateETAAndCost(t *testing.T) {
	database := db.SetupTestDB(t)
	now := time.Now().Unix()
	launchedAt := now - 3600
	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:           db.LaunchStatusRunning,
		Provider:         "vastai",
		GPUSpec:          "RTX_4090",
		CostPerHourCents: 100,
		LaunchedAt:       &launchedAt,
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}

	jobID, err := db.RecordQueuedWithGPU(database, db.LaunchHost(instanceID), "/tmp", "echo hi", "info output", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, instanceID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	if _, err := database.Exec(`UPDATE job_attempts SET status = ?, start_time = ? WHERE job_id = ? AND end_time IS NULL`, db.StatusRunning, now-900, jobID); err != nil {
		t.Fatalf("set running attempt: %v", err)
	}
	if err := db.SetJobPlacementMeta(database, jobID, &db.PlacementMeta{PredictedDurationS: float64PtrSC(1800)}); err != nil {
		t.Fatalf("SetJobPlacementMeta: %v", err)
	}
	if err := db.UpsertJobPhaseTimings(database, &db.JobPhaseTimings{
		JobID:      jobID,
		SetupStart: int64PtrSC(now - 930),
		SetupEnd:   int64PtrSC(now - 900),
		RunStart:   int64PtrSC(now - 900),
	}); err != nil {
		t.Fatalf("UpsertJobPhaseTimings: %v", err)
	}

	restoreJobInfoFlags(t)
	jobInfoNoSync = true

	out := captureStdout(t, func() {
		if err := runJobInfo(&cobra.Command{}, []string{fmt.Sprint(jobID)}); err != nil {
			t.Fatalf("runJobInfo: %v", err)
		}
	})
	if !strings.Contains(out, "Host:        wi") {
		t.Fatalf("missing wi host label, got:\n%s", out)
	}
	if !strings.Contains(out, "Elapsed:") || !strings.Contains(out, "provisional; start time may be reconciled") {
		t.Fatalf("missing provisional elapsed line, got:\n%s", out)
	}
	if !strings.Contains(out, "Est. Time:") {
		t.Fatalf("missing estimate line, got:\n%s", out)
	}
	if !strings.Contains(out, "ETA:") {
		t.Fatalf("missing ETA line, got:\n%s", out)
	}
	if !strings.Contains(out, "Started:") || !strings.Contains(out, "provisional; may be reconciled") {
		t.Fatalf("missing provisional started line, got:\n%s", out)
	}
	if !strings.Contains(out, "Cost:") || !strings.Contains(out, "provisional; instance total to date, finalized after teardown") {
		t.Fatalf("missing provisional instance-total cost line, got:\n%s", out)
	}
}

func TestRunStatusQueuedRentalShowsPlacementAndQueueReason(t *testing.T) {
	database := db.SetupTestDB(t)
	instanceID, jobID := createRentalQueuedJobWithInstance(t, database)

	restoreStatusFlags(t)
	statusNoSync = true

	out := captureStdout(t, func() {
		if err := runStatus(&cobra.Command{}, []string{fmt.Sprint(jobID)}); err != nil {
			t.Fatalf("runStatus: %v", err)
		}
	})
	if !strings.Contains(out, fmt.Sprintf("Placement: assigned to wi%d", instanceID)) {
		t.Fatalf("missing placement line, got:\n%s", out)
	}
	if !strings.Contains(out, "Queue reason: waiting for assigned target to start the job") {
		t.Fatalf("missing queue reason, got:\n%s", out)
	}
}

func TestQueuedPlacementLinesPreferQueueBlockedReason(t *testing.T) {
	job := &db.Job{
		ID:                 4330,
		Status:             db.StatusQueued,
		Host:               "cool30",
		QueueBlockedReason: `r2_isolated_source_fetch_failed: download tarball: exec: "rclone": executable file not found in $PATH`,
	}

	lines := queuedPlacementLines(nil, job)
	var reason string
	for _, line := range lines {
		if line.Label == "Queue reason" {
			reason = line.Value
			break
		}
	}
	if !strings.Contains(reason, "r2_isolated_source_fetch_failed") {
		t.Fatalf("Queue reason = %q, want R2 isolated source failure", reason)
	}
	if strings.Contains(reason, "waiting for assigned target") {
		t.Fatalf("Queue reason = %q, should not fall back to generic assigned-target wait", reason)
	}
}

func TestQueuedPlacementLinesShowNormalRangeAndAction(t *testing.T) {
	job := &db.Job{
		ID:        4730,
		Status:    db.StatusQueued,
		Tags:      []string{db.TagRental},
		CreatedAt: time.Now().Add(-7 * time.Minute).Unix(),
	}

	lines := queuedPlacementLines(nil, job)
	values := map[string]string{}
	for _, line := range lines {
		values[line.Label] = line.Value
	}
	if !strings.Contains(values["Waiting"], "7m") {
		t.Fatalf("Waiting = %q, want elapsed wait", values["Waiting"])
	}
	if !strings.Contains(values["Normal range"], "5-40m") || !strings.Contains(values["Normal range"], "1-6") {
		t.Fatalf("Normal range = %q, want rental placement/startup range", values["Normal range"])
	}
	if !strings.Contains(values["Action"], "weft status wj4730 --wait") {
		t.Fatalf("Action = %q, want job-level wait command", values["Action"])
	}
}

func TestPrintJobStatusLineIncludesQueuedContext(t *testing.T) {
	job := &db.Job{
		ID:        4730,
		Status:    db.StatusQueued,
		Tags:      []string{db.TagRental},
		CreatedAt: time.Now().Add(-7 * time.Minute).Unix(),
	}

	out := captureStdout(t, func() {
		printJobStatusLineWithContext(nil, job)
	})
	for _, want := range []string{
		"Job wj4730: queued",
		"Normal range: rental placement commonly takes 5-40m",
		"Action: wait; autopilot owns placement",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("status line missing %q, got:\n%s", want, out)
		}
	}
	if strings.Contains(out, "()") {
		t.Fatalf("hostless status line contains empty parentheses: %q", out)
	}
}

func TestPrintRunSubmissionExpectation(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueuedWithGPU(database, "", "/tmp", "echo hi", "queued", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	if err := db.SetJobTags(database, jobID, []string{db.TagRental}); err != nil {
		t.Fatalf("SetJobTags: %v", err)
	}

	var out bytes.Buffer
	printRunSubmissionExpectation(&out, database, jobID)
	got := out.String()
	if !strings.Contains(got, "Normal range: rental placement commonly takes 5-40m") {
		t.Fatalf("missing normal range, got:\n%s", got)
	}
	if !strings.Contains(got, fmt.Sprintf("Action: wait; autopilot owns placement, monitor with weft status %s --wait", ids.FormatJobID(jobID))) {
		t.Fatalf("missing action, got:\n%s", got)
	}
}

func TestRunJobInfoQueuedUnplacedShowsPlacement(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueuedWithGPU(database, "", "/tmp", "echo hi", "unplaced", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}

	restoreJobInfoFlags(t)
	jobInfoNoSync = true

	out := captureStdout(t, func() {
		if err := runJobInfo(&cobra.Command{}, []string{fmt.Sprint(jobID)}); err != nil {
			t.Fatalf("runJobInfo: %v", err)
		}
	})
	if !strings.Contains(out, "Placement:   unplaced, awaiting assignment") {
		t.Fatalf("missing unplaced placement line, got:\n%s", out)
	}
}

func TestRunJobInfoQueuedRentalBehindRunningJobShowsQueueReason(t *testing.T) {
	database := db.SetupTestDB(t)
	instanceID, queuedID := createRentalQueuedJobWithInstance(t, database)
	runningID, err := db.RecordQueuedWithGPU(database, db.LaunchHost(instanceID), "/tmp", "echo run", "running", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU(running): %v", err)
	}
	if err := db.SetJobLaunchID(database, runningID, instanceID); err != nil {
		t.Fatalf("SetJobLaunchID(running): %v", err)
	}
	now := time.Now().Unix()
	if _, err := database.Exec(`UPDATE job_attempts SET status = ?, start_time = ? WHERE job_id = ? AND end_time IS NULL`, db.StatusRunning, now, runningID); err != nil {
		t.Fatalf("set running attempt: %v", err)
	}

	restoreJobInfoFlags(t)
	jobInfoNoSync = true

	out := captureStdout(t, func() {
		if err := runJobInfo(&cobra.Command{}, []string{fmt.Sprint(queuedID)}); err != nil {
			t.Fatalf("runJobInfo: %v", err)
		}
	})
	if !strings.Contains(out, fmt.Sprintf("Queue reason: waiting behind %s", ids.FormatJobID(runningID))) {
		t.Fatalf("missing behind-running queue reason, got:\n%s", out)
	}
}

func TestRunJobInfoRentalSharedInstanceUsesSetupAndRunCostBasis(t *testing.T) {
	database := db.SetupTestDB(t)
	now := time.Now().Unix()
	launchedAt := now - 1800
	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:           db.LaunchStatusRunning,
		Provider:         "vastai",
		GPUSpec:          "RTX_4090",
		CostPerHourCents: 240,
		LaunchedAt:       &launchedAt,
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}

	jobID, err := db.RecordQueuedWithGPU(database, db.LaunchHost(instanceID), "/tmp", "echo hi", "shared billing", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, instanceID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	if _, err := database.Exec(`UPDATE job_attempts SET status = ?, start_time = ? WHERE job_id = ? AND end_time IS NULL`, db.StatusRunning, now-600, jobID); err != nil {
		t.Fatalf("set running attempt: %v", err)
	}
	if err := db.UpsertJobPhaseTimings(database, &db.JobPhaseTimings{
		JobID:      jobID,
		SetupStart: int64PtrSC(now - 660),
		SetupEnd:   int64PtrSC(now - 600),
		RunStart:   int64PtrSC(now - 600),
	}); err != nil {
		t.Fatalf("UpsertJobPhaseTimings: %v", err)
	}

	otherID, err := db.RecordQueuedWithGPU(database, db.LaunchHost(instanceID), "/tmp", "echo other", "other job", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU(other): %v", err)
	}
	if err := db.SetJobLaunchID(database, otherID, instanceID); err != nil {
		t.Fatalf("SetJobLaunchID(other): %v", err)
	}

	restoreJobInfoFlags(t)
	jobInfoNoSync = true

	out := captureStdout(t, func() {
		if err := runJobInfo(&cobra.Command{}, []string{fmt.Sprint(jobID)}); err != nil {
			t.Fatalf("runJobInfo: %v", err)
		}
	})
	if !strings.Contains(out, "Cost:") || !strings.Contains(out, "provisional; shared instance: setup + run to date, finalized after teardown") {
		t.Fatalf("missing provisional shared-cost basis line, got:\n%s", out)
	}
}

func TestRunJobInfoCompletedQueuedIntentShowsCompletedAttemptTarget(t *testing.T) {
	database := db.SetupTestDB(t)
	endTime := time.Now().Unix()
	launchedAt := endTime - 120

	jobID, err := db.RecordQueuedWithGPU(database, "", "/tmp", "echo hi", "completed target", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:           db.LaunchStatusCompleted,
		Provider:         "vastai",
		GPUSpec:          "RTX_4090",
		CostPerHourCents: 100,
		LaunchedAt:       &launchedAt,
		EndedAt:          &endTime,
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}

	if _, err := db.AssignJobHost(database, jobID, "cloud"); err != nil {
		t.Fatalf("AssignJobHost: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, instanceID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	if err := db.UpdateQueuedToRunning(database, jobID); err != nil {
		t.Fatalf("UpdateQueuedToRunning: %v", err)
	}
	exitCode := 0
	if err := db.CloseAttempt(database, jobID, db.StatusCompleted, &exitCode, endTime); err != nil {
		t.Fatalf("CloseAttempt: %v", err)
	}
	if err := db.CloseLaunchAttempt(database, jobID, db.AttemptOutcomeCompleted); err != nil {
		t.Fatalf("CloseLaunchAttempt: %v", err)
	}

	restoreJobInfoFlags(t)
	jobInfoNoSync = true

	out := captureStdout(t, func() {
		if err := runJobInfo(&cobra.Command{}, []string{fmt.Sprint(jobID)}); err != nil {
			t.Fatalf("runJobInfo: %v", err)
		}
	})
	if !strings.Contains(out, "Status:      completed") {
		t.Fatalf("missing completed status, got:\n%s", out)
	}
	if !strings.Contains(out, fmt.Sprintf("Host:        wi%d", instanceID)) {
		t.Fatalf("missing completed attempt target, got:\n%s", out)
	}
	if !strings.Contains(out, "Cost:") || !strings.Contains(out, "instance total") {
		t.Fatalf("missing final instance cost, got:\n%s", out)
	}
	if strings.Contains(out, "provisional") {
		t.Fatalf("completed rental fields must not be provisional, got:\n%s", out)
	}
}

func int64PtrSC(v int64) *int64 {
	return &v
}

func float64PtrSC(v float64) *float64 {
	return &v
}

func createRentalQueuedJob(t *testing.T, database *sql.DB) int64 {
	t.Helper()
	_, jobID := createRentalQueuedJobWithInstance(t, database)
	return jobID
}

func createRentalQueuedJobWithInstance(t *testing.T, database *sql.DB) (int64, int64) {
	t.Helper()

	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}

	jobID, err := db.RecordQueuedWithGPU(database, db.LaunchHost(instanceID), "/tmp", "echo hi", "test rental", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, instanceID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	return instanceID, jobID
}

func restoreStatusFlags(t *testing.T) {
	t.Helper()

	origSync := statusSync
	origNoSync := statusNoSync
	origFast := statusFast
	origWait := statusWait
	origJSON := statusJSON
	origWaitTimeout := statusWaitTimeout
	origSSHTimeout := statusSSHTimeout
	origDaemonLive := daemonLiveFunc

	t.Cleanup(func() {
		statusSync = origSync
		statusNoSync = origNoSync
		statusFast = origFast
		statusWait = origWait
		statusJSON = origJSON
		statusWaitTimeout = origWaitTimeout
		statusSSHTimeout = origSSHTimeout
		daemonLiveFunc = origDaemonLive
	})

	statusSync = false
	statusNoSync = false
	statusFast = false
	statusWait = false
	statusJSON = false
	statusWaitTimeout = 0
	statusSSHTimeout = 0
}

func restoreJobInfoFlags(t *testing.T) {
	t.Helper()

	origSync := jobInfoSync
	origNoSync := jobInfoNoSync
	origJSON := jobInfoJSON
	origAllAttempts := jobInfoAllAttempts
	origDaemonLive := daemonLiveFunc

	t.Cleanup(func() {
		jobInfoSync = origSync
		jobInfoNoSync = origNoSync
		jobInfoJSON = origJSON
		jobInfoAllAttempts = origAllAttempts
		daemonLiveFunc = origDaemonLive
	})

	jobInfoSync = false
	jobInfoNoSync = false
	jobInfoJSON = false
	jobInfoAllAttempts = false
}

func restoreInstanceStatusFlags(t *testing.T) {
	t.Helper()

	origSync := instanceStatusSync
	origNoSync := instanceStatusNoSync
	origDaemonLive := daemonLiveFunc

	t.Cleanup(func() {
		instanceStatusSync = origSync
		instanceStatusNoSync = origNoSync
		daemonLiveFunc = origDaemonLive
	})

	instanceStatusSync = false
	instanceStatusNoSync = false
}

// wb193: job info names the physical machine recorded at launch, in the
// Lifecycle line and as structured JSON, so a destroyed rental's machine can
// still be audited or targeted with --avoid/--affinity.
func TestJobInfoReportsRecordedMachineIdentity(t *testing.T) {
	stubEmptyQueueStatus(t)
	database := db.SetupTestDB(t)

	mkJob := func(machineID string) (int64, int64) {
		launchID, err := db.CreateLaunch(database, &db.Launch{
			Status:    db.LaunchStatusCompleted,
			Provider:  "vastai",
			MachineID: machineID,
		})
		if err != nil {
			t.Fatalf("CreateLaunch: %v", err)
		}
		jobID, err := db.RecordQueuedWithGPU(database, db.LaunchHost(launchID), "/tmp", "echo hi", "machine", "")
		if err != nil {
			t.Fatalf("RecordQueuedWithGPU: %v", err)
		}
		if err := db.SetJobLaunchID(database, jobID, launchID); err != nil {
			t.Fatalf("SetJobLaunchID: %v", err)
		}
		return jobID, launchID
	}

	recordedJob, recordedLaunch := mkJob("32831")
	view, err := buildJobInfoPresentation(database, recordedJob)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(view.Text, "machine_id=vastai/32831") {
		t.Fatalf("Lifecycle line missing machine_id:\n%s", view.Text)
	}
	want := &jobMachineView{InstanceID: ids.FormatInstanceID(recordedLaunch), Provider: "vastai", MachineID: "32831", Ref: "vastai/32831", Recorded: true}
	if view.Machine == nil || *view.Machine != *want {
		t.Fatalf("machine = %+v, want %+v", view.Machine, want)
	}

	// An instance with no recorded machine says so, rather than omitting it.
	unrecordedJob, _ := mkJob("")
	view, err = buildJobInfoPresentation(database, unrecordedJob)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(view.Text, "machine_id=not_recorded") {
		t.Fatalf("Lifecycle line should say not_recorded:\n%s", view.Text)
	}
	if view.Machine == nil || view.Machine.Recorded || view.Machine.Ref != "" {
		t.Fatalf("machine = %+v, want present with recorded=false", view.Machine)
	}
	raw, err := json.Marshal(view)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw), `"recorded":false`) {
		t.Fatalf("JSON must state recorded=false explicitly: %s", raw)
	}

	// A job with no rental instance carries no machine object.
	plainJob, err := db.RecordQueuedWithGPU(database, "cool30", "/tmp", "echo hi", "on-prem", "")
	if err != nil {
		t.Fatal(err)
	}
	view, err = buildJobInfoPresentation(database, plainJob)
	if err != nil {
		t.Fatal(err)
	}
	if view.Machine != nil {
		t.Fatalf("on-prem job machine = %+v, want nil", view.Machine)
	}
}

// wb193: instance info names the recorded physical machine, or says none was
// recorded.
func TestInstanceStatusReportsRecordedMachine(t *testing.T) {
	database := db.SetupTestDB(t)
	restoreInstanceStatusFlags(t)
	instanceStatusNoSync = true
	daemonLiveFunc = func() bool { return false }

	for _, tc := range []struct{ machineID, want string }{
		{"32831", "  Machine:  vastai/32831\n"},
		{"", "  Machine:  not recorded\n"},
	} {
		launchID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusCompleted, Provider: "vastai", MachineID: tc.machineID})
		if err != nil {
			t.Fatalf("CreateLaunch: %v", err)
		}
		out := captureStdout(t, func() {
			if err := runInstanceStatus(&cobra.Command{}, []string{ids.FormatInstanceID(launchID)}); err != nil {
				t.Fatalf("runInstanceStatus: %v", err)
			}
		})
		if !strings.Contains(out, tc.want) {
			t.Fatalf("instance info for machine %q missing %q:\n%s", tc.machineID, tc.want, out)
		}
	}
}

// wb214: batched status --no-sync skips queue-block host probes, batches probes
// once per host when syncing, and uses the --fast timeout.
func TestRunStatusNoSyncSkipsQueueBlockProbe(t *testing.T) {
	database := db.SetupTestDB(t)
	job1, err := db.RecordQueuedWithGPU(database, "studio", "/tmp", "echo hi", "job 1", "")
	if err != nil {
		t.Fatal(err)
	}
	job2, err := db.RecordQueuedWithGPU(database, "studio", "/tmp", "echo hi", "job 2", "")
	if err != nil {
		t.Fatal(err)
	}

	restoreStatusFlags(t)
	statusNoSync = true

	probed := false
	restoreFetch := queueblock.SetFetchStatusForTesting(func(host string, timeout time.Duration) (*queuerunner.StatusInfo, error) {
		probed = true
		return &queuerunner.StatusInfo{}, nil
	})
	t.Cleanup(restoreFetch)

	captureStdout(t, func() {
		if err := runStatus(&cobra.Command{}, []string{fmt.Sprint(job1), fmt.Sprint(job2)}); err != nil {
			t.Fatalf("runStatus: %v", err)
		}
	})

	if probed {
		t.Fatal("expected status --no-sync to skip queue-block host probes entirely")
	}
}

func TestRunStatusBatchedQueuedJobsProbesHostOnce(t *testing.T) {
	database := db.SetupTestDB(t)
	job1, err := db.RecordQueuedWithGPU(database, "studio", "/tmp", "echo hi", "job 1", "")
	if err != nil {
		t.Fatal(err)
	}
	job2, err := db.RecordQueuedWithGPU(database, "studio", "/tmp", "echo hi", "job 2", "")
	if err != nil {
		t.Fatal(err)
	}
	job3, err := db.RecordQueuedWithGPU(database, "cool30", "/tmp", "echo hi", "job 3", "")
	if err != nil {
		t.Fatal(err)
	}

	restoreStatusFlags(t)
	statusNoSync = false

	// Suppress targetedSyncJobs by stubbing syncJobForDisplayFunc
	origSyncJob := syncJobForDisplayFunc
	syncJobForDisplayFunc = func(_ *sql.DB, _ *db.Job, _ ops.SyncOptions) (ops.SyncResult, error) {
		return ops.SyncResult{}, nil
	}
	t.Cleanup(func() { syncJobForDisplayFunc = origSyncJob })

	var probedHosts []string
	restoreFetch := queueblock.SetFetchStatusForTesting(func(host string, timeout time.Duration) (*queuerunner.StatusInfo, error) {
		probedHosts = append(probedHosts, host)
		return &queuerunner.StatusInfo{}, nil
	})
	t.Cleanup(restoreFetch)

	captureStdout(t, func() {
		if err := runStatus(&cobra.Command{}, []string{fmt.Sprint(job1), fmt.Sprint(job2), fmt.Sprint(job3)}); err != nil {
			t.Fatalf("runStatus: %v", err)
		}
	})

	// "studio" should be probed exactly once, and "cool30" once, despite 2 jobs on studio.
	if len(probedHosts) != 2 {
		t.Fatalf("expected 2 host probes (1 per host), got %d: %v", len(probedHosts), probedHosts)
	}
}

func TestRunStatusFastUsesFastTimeoutForQueueBlock(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueuedWithGPU(database, "studio", "/tmp", "echo hi", "job 1", "")
	if err != nil {
		t.Fatal(err)
	}

	restoreStatusFlags(t)
	statusNoSync = false
	statusFast = true

	origSyncJob := syncJobForDisplayFunc
	syncJobForDisplayFunc = func(_ *sql.DB, _ *db.Job, _ ops.SyncOptions) (ops.SyncResult, error) {
		return ops.SyncResult{}, nil
	}
	t.Cleanup(func() { syncJobForDisplayFunc = origSyncJob })

	var gotTimeout time.Duration
	restoreFetch := queueblock.SetFetchStatusForTesting(func(host string, timeout time.Duration) (*queuerunner.StatusInfo, error) {
		gotTimeout = timeout
		return &queuerunner.StatusInfo{}, nil
	})
	t.Cleanup(restoreFetch)

	captureStdout(t, func() {
		if err := runStatus(&cobra.Command{}, []string{fmt.Sprint(jobID)}); err != nil {
			t.Fatalf("runStatus: %v", err)
		}
	})

	if gotTimeout != FastSyncTimeout {
		t.Fatalf("queue-block probe timeout = %v, want FastSyncTimeout (%v)", gotTimeout, FastSyncTimeout)
	}
}
