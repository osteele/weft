package db

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
)

func TestLaunchDisplayTerminationReasonDoesNotFallBackToStatus(t *testing.T) {
	launch := &Launch{Status: LaunchStatusRunning}
	if got := launch.DisplayTerminationReason(); got != "" {
		t.Fatalf("DisplayTerminationReason() = %q, want empty for non-terminal launch without termination data", got)
	}
}

func TestLaunchDisplayTerminationReasonPrefersDetail(t *testing.T) {
	launch := &Launch{
		Status:            LaunchStatusFailed,
		TerminationReason: TerminationReasonInfraFailure,
		TerminationDetail: "agent never reached ready",
	}
	if got := launch.DisplayTerminationReason(); got != "agent never reached ready" {
		t.Fatalf("DisplayTerminationReason() = %q, want termination detail", got)
	}
}

func TestGetLaunchJobsIncludingAttempts(t *testing.T) {
	database := setupTestDB(t)

	// Create a cloud instance
	ci := &Launch{
		Status:   LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX 4090",
	}
	instanceID, err := CreateLaunch(database, ci)
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}

	// Insert a job associated with the cloud instance
	insertTestJob(t, database, 1, "echo hello", "/tmp", StatusQueued)
	if err := SetJobLaunchID(database, 1, instanceID); err != nil {
		t.Fatalf("set cloud instance: %v", err)
	}

	// Verify both functions return the job before reset
	jobs, err := GetLaunchJobs(database, instanceID)
	if err != nil {
		t.Fatalf("GetLaunchJobs: %v", err)
	}
	if len(jobs) != 1 {
		t.Fatalf("GetLaunchJobs before reset: got %d jobs, want 1", len(jobs))
	}

	jobsIncl, err := GetLaunchJobsIncludingAttempts(database, instanceID)
	if err != nil {
		t.Fatalf("GetLaunchJobsIncludingAttempts: %v", err)
	}
	if len(jobsIncl) != 1 {
		t.Fatalf("GetLaunchJobsIncludingAttempts before reset: got %d jobs, want 1", len(jobsIncl))
	}

	// Reset the instance's jobs (simulates instance failure)
	n, err := ResetLaunchJobs(database, instanceID, AttemptOutcomeOrphaned)
	if err != nil {
		t.Fatalf("ResetLaunchJobs: %v", err)
	}
	if n != 1 {
		t.Fatalf("ResetLaunchJobs: reset %d jobs, want 1", n)
	}

	// GetLaunchJobs should return 0 jobs (cloud_instance_id was cleared)
	jobs, err = GetLaunchJobs(database, instanceID)
	if err != nil {
		t.Fatalf("GetLaunchJobs after reset: %v", err)
	}

	// GetLaunchJobsIncludingAttempts should still return 1 job
	jobsIncl, err = GetLaunchJobsIncludingAttempts(database, instanceID)
	if err != nil {
		t.Fatalf("GetLaunchJobsIncludingAttempts after reset: %v", err)
	}
	if len(jobsIncl) != 1 {
		t.Fatalf("GetLaunchJobsIncludingAttempts after reset: got %d jobs, want 1", len(jobsIncl))
	}
	if jobsIncl[0].ID != 1 {
		t.Fatalf("GetLaunchJobsIncludingAttempts: got job ID %d, want 1", jobsIncl[0].ID)
	}
}

func TestCloseLaunchAttemptsPreservesReadyCompletedAttempt(t *testing.T) {
	database := setupTestDB(t)
	launchID, err := CreateLaunch(database, &Launch{Status: LaunchStatusRunning, Provider: "vastai", GPUSpec: "A40"})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	insertTestJob(t, database, 175295, "collect", "/tmp", StatusRunning)
	if err := SetJobLaunchID(database, 175295, launchID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	if err := MarkQueuedJobRunning(database, 175295); err != nil {
		t.Fatalf("MarkQueuedJobRunning: %v", err)
	}
	var attemptID int64
	if err := database.QueryRow(`SELECT latest_run_id FROM job_status WHERE id = ?`, 175295).Scan(&attemptID); err != nil {
		t.Fatalf("latest attempt: %v", err)
	}
	if _, err := database.Exec(`UPDATE job_attempts SET exit_code = 0 WHERE id = ?`, attemptID); err != nil {
		t.Fatalf("record successful completion evidence: %v", err)
	}
	readyAt := time.Now().Unix()
	if _, err := UpsertAttemptPublicationState(database, &AttemptPublicationState{
		AttemptID: attemptID, JobID: 175295, Sequence: 3, ObservedAt: readyAt,
		ExecutionState: PublicationExecutionComplete, ExecutionCompletedAt: &readyAt,
		RequiredArtifactsState: PublicationStateReady, RequiredArtifactsReadyAt: &readyAt,
		DrainState: PublicationStateReady, DrainCompletedAt: &readyAt,
	}); err != nil {
		t.Fatalf("UpsertAttemptPublicationState: %v", err)
	}

	if err := CloseLaunchAttempts(database, launchID, AttemptOutcomeOrphaned); err != nil {
		t.Fatalf("CloseLaunchAttempts: %v", err)
	}
	var status, outcome string
	var endTime sql.NullInt64
	if err := database.QueryRow(`SELECT status, COALESCE(cloud_outcome, ''), end_time FROM job_attempts WHERE id = ?`, attemptID).Scan(&status, &outcome, &endTime); err != nil {
		t.Fatalf("read attempt: %v", err)
	}
	if status != StatusRunning || outcome != "" || endTime.Valid {
		t.Fatalf("ready completed attempt rewritten: status=%q outcome=%q end=%v", status, outcome, endTime)
	}
	var jobStatus string
	if err := database.QueryRow(`SELECT status FROM job_status WHERE id = ?`, 175295).Scan(&jobStatus); err != nil {
		t.Fatalf("read job status: %v", err)
	}
	if jobStatus != StatusRunning {
		t.Fatalf("job status = %q, want running (must not requeue published success)", jobStatus)
	}
}

func TestGetLaunchJobsIncludingAttemptsTreatsOpenAttemptsAsCurrent(t *testing.T) {
	database := setupTestDB(t)

	instanceID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "A40",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}

	insertTestJob(t, database, 203, "open attempt current", "/tmp", StatusQueued)
	if err := SetJobLaunchID(database, 203, instanceID); err != nil {
		t.Fatalf("SetJobLaunchID(203): %v", err)
	}

	jobs, err := GetLaunchJobsIncludingAttempts(database, instanceID)
	if err != nil {
		t.Fatalf("GetLaunchJobsIncludingAttempts: %v", err)
	}
	if len(jobs) != 1 {
		t.Fatalf("GetLaunchJobsIncludingAttempts: got %d jobs, want 1", len(jobs))
	}
	if jobs[0].ID != 203 {
		t.Fatalf("job ID = %d, want 203", jobs[0].ID)
	}
	if jobs[0].LaunchID == nil || *jobs[0].LaunchID != instanceID {
		t.Fatalf("cloud_instance_id = %v, want %d", jobs[0].LaunchID, instanceID)
	}
}

func TestGetLaunchJobsIncludingAttemptsIncludesOpenMoveTarget(t *testing.T) {
	database := setupTestDB(t)

	source, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "A100",
	})
	if err != nil {
		t.Fatalf("CreateLaunch source: %v", err)
	}
	target, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "runpod",
		GPUSpec:  "A100",
	})
	if err != nil {
		t.Fatalf("CreateLaunch target: %v", err)
	}

	insertTestJob(t, database, 204, "move target", "/tmp", StatusQueued)
	if err := SetJobLaunchID(database, 204, source); err != nil {
		t.Fatalf("SetJobLaunchID source: %v", err)
	}
	intent, err := CreateMoveIntent(database, CreateMoveIntentParams{
		JobID:          204,
		TargetKind:     MoveTargetNew,
		TargetLaunchID: &target,
	})
	if err != nil {
		t.Fatalf("CreateMoveIntent: %v", err)
	}
	targetAttempt, err := CreateMoveTargetAttempt(database, intent.ID, 204, "", &target, StatusQueued)
	if err != nil {
		t.Fatalf("CreateMoveTargetAttempt: %v", err)
	}

	job, err := GetJobByID(database, 204)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job.LaunchID == nil || *job.LaunchID != source {
		t.Fatalf("global job launch = %v, want source %d", job.LaunchID, source)
	}
	if job.LatestRunID == nil || *job.LatestRunID == targetAttempt {
		t.Fatalf("global latest run = %v, want source attempt before move confirms", job.LatestRunID)
	}

	current, err := GetLaunchJobs(database, target)
	if err != nil {
		t.Fatalf("GetLaunchJobs target: %v", err)
	}
	if len(current) != 0 {
		t.Fatalf("GetLaunchJobs target: got %d current jobs, want 0 before move confirms", len(current))
	}

	jobs, err := GetLaunchJobsIncludingAttempts(database, target)
	if err != nil {
		t.Fatalf("GetLaunchJobsIncludingAttempts target: %v", err)
	}
	if len(jobs) != 1 {
		t.Fatalf("GetLaunchJobsIncludingAttempts target: got %d jobs, want 1", len(jobs))
	}
	got := jobs[0]
	if got.ID != 204 {
		t.Fatalf("job ID = %d, want 204", got.ID)
	}
	if got.LaunchID == nil || *got.LaunchID != target {
		t.Fatalf("membership launch = %v, want target %d", got.LaunchID, target)
	}
	if got.LatestRunID == nil || *got.LatestRunID != targetAttempt {
		t.Fatalf("membership latest run = %v, want target attempt %d", got.LatestRunID, targetAttempt)
	}
	if got.Status != StatusQueued {
		t.Fatalf("membership status = %q, want queued", got.Status)
	}
}

func TestSetLaunchLiveInstancePhasePreservesBootstrapState(t *testing.T) {
	database := setupTestDB(t)

	launchID, err := CreateLaunch(database, &Launch{Status: LaunchStatusLaunching, Provider: "runpod"})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if _, err := UpsertLaunchLiveState(database, LaunchLiveState{
		LaunchID:       launchID,
		BootstrapStage: "agent_installed",
		AgentVersion:   "abc123",
		AgentProtocol:  7,
	}); err != nil {
		t.Fatalf("UpsertLaunchLiveState: %v", err)
	}

	changedAt, err := SetLaunchLiveInstancePhase(database, launchID, "waiting for RunPod SSH readiness")
	if err != nil {
		t.Fatalf("SetLaunchLiveInstancePhase: %v", err)
	}
	if changedAt == nil {
		t.Fatal("phase_changed_at should be set on first phase observation")
	}

	state, err := GetLaunchLiveState(database, launchID)
	if err != nil {
		t.Fatalf("GetLaunchLiveState: %v", err)
	}
	if state.InstancePhase != "waiting for RunPod SSH readiness" {
		t.Fatalf("InstancePhase = %q", state.InstancePhase)
	}
	if state.BootstrapStage != "agent_installed" {
		t.Fatalf("BootstrapStage = %q, want preserved stage", state.BootstrapStage)
	}
	if state.AgentVersion != "abc123" {
		t.Fatalf("AgentVersion = %q, want preserved version", state.AgentVersion)
	}
	if state.AgentProtocol != 7 {
		t.Fatalf("AgentProtocol = %d, want preserved protocol 7", state.AgentProtocol)
	}
}

// TestUpsertLaunchLiveStateRepairsMissingPhaseTimestamp is the regression test
// for legacy live-state rows that recorded setup but not when it began. A
// current observation supplies a conservative lower bound; leaving it null
// forever would disable bounded setup-stall handling.
func TestUpsertLaunchLiveStateRepairsMissingPhaseTimestamp(t *testing.T) {
	database := setupTestDB(t)
	launchID, err := CreateLaunch(database, &Launch{Status: LaunchStatusRunning, Provider: "runpod"})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if _, err := database.Exec(`INSERT INTO launch_live_state
		(launch_id, instance_phase, updated_at) VALUES (?, 'setup:42', ?)`, launchID, int64(100)); err != nil {
		t.Fatalf("insert legacy live state: %v", err)
	}

	const observedAt = int64(1_234)
	changedAt, err := upsertLaunchLiveState(database, LaunchLiveState{
		LaunchID:      launchID,
		InstancePhase: "setup:42",
	}, observedAt)
	if err != nil {
		t.Fatalf("upsertLaunchLiveState: %v", err)
	}
	if changedAt == nil || *changedAt != observedAt {
		t.Fatalf("phase_changed_at = %v, want conservative observation time %d", changedAt, observedAt)
	}
}

func TestUpdateLaunchOfferMetadata(t *testing.T) {
	database := setupTestDB(t)

	instanceID, err := CreateLaunch(database, &Launch{
		Status:            LaunchStatusPlanned,
		Provider:          "vastai",
		GPUSpec:           "RTX_4090",
		ResolvedGPUName:   "RTX_4090",
		CostPerHourCents:  100,
		NumGPUs:           1,
		DLPerf:            10,
		Reliability:       0.98,
		InetDownMbps:      100,
		InetUpMbps:        50,
		CUDAVersion:       12.1,
		DiskGB:            80,
		ProvisionedInputs: []string{"hf:test/model"},
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}

	replacement := cloud.Offer{
		GPUName:           "RTX_5090",
		CostPerHour:       1.24,
		NumGPUs:           2,
		GPUMemGB:          32,
		DLPerf:            42,
		Reliability:       0.995,
		DownloadBandwidth: 500,
		UploadBandwidth:   200,
		CUDAVersion:       12.4,
		DiskSpaceGB:       160,
	}
	if err := UpdateLaunchOfferMetadata(database, instanceID, replacement); err != nil {
		t.Fatalf("UpdateLaunchOfferMetadata: %v", err)
	}

	inst, err := GetLaunch(database, instanceID)
	if err != nil {
		t.Fatalf("GetLaunch: %v", err)
	}
	if inst.ResolvedGPUName != "RTX_5090" || inst.CostPerHourCents != 124 || inst.NumGPUs != 2 {
		t.Fatalf("updated instance metadata = %+v", inst)
	}
	if inst.DiskGB != 160 || inst.CUDAVersion != 12.4 || inst.InetDownMbps != 500 || inst.InetUpMbps != 200 {
		t.Fatalf("updated network/disk metadata = %+v", inst)
	}
	if inst.GPUMemGB != 32 {
		t.Fatalf("updated gpu_mem_gb = %d, want 32", inst.GPUMemGB)
	}
}

func TestLaunchNVLinkBandwidthRoundTrip(t *testing.T) {
	database := setupTestDB(t)
	zero := 0.0
	instanceID, err := CreateLaunch(database, &Launch{
		Status:          LaunchStatusPlanned,
		Provider:        "vastai",
		NVLinkBandwidth: &zero,
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}

	inst, err := GetLaunch(database, instanceID)
	if err != nil {
		t.Fatalf("GetLaunch: %v", err)
	}
	if inst.NVLinkBandwidth == nil || *inst.NVLinkBandwidth != 0 {
		t.Fatalf("NVLinkBandwidth = %v, want reported zero", inst.NVLinkBandwidth)
	}

	positive := 478.116
	if err := UpdateLaunchOfferMetadata(database, instanceID, cloud.Offer{NVLinkBandwidth: &positive}); err != nil {
		t.Fatalf("UpdateLaunchOfferMetadata positive: %v", err)
	}
	inst, err = GetLaunch(database, instanceID)
	if err != nil {
		t.Fatalf("GetLaunch positive: %v", err)
	}
	if inst.NVLinkBandwidth == nil || *inst.NVLinkBandwidth != positive {
		t.Fatalf("NVLinkBandwidth = %v, want %v", inst.NVLinkBandwidth, positive)
	}

	if err := UpdateLaunchOfferMetadata(database, instanceID, cloud.Offer{}); err != nil {
		t.Fatalf("UpdateLaunchOfferMetadata unknown: %v", err)
	}
	inst, err = GetLaunch(database, instanceID)
	if err != nil {
		t.Fatalf("GetLaunch unknown: %v", err)
	}
	if inst.NVLinkBandwidth != nil {
		t.Fatalf("NVLinkBandwidth = %v, want unknown", inst.NVLinkBandwidth)
	}
}

// TestUpdateLaunchOfferMetadata_SwitchesProvider covers the cross-provider
// retry case: a launch row created for one provider must be rewritten when
// the retry chain pivots to a different provider's offer, so downstream
// ShowInstance / DestroyInstance routing uses the correct client.
func TestUpdateLaunchOfferMetadata_SwitchesProvider(t *testing.T) {
	database := setupTestDB(t)
	instanceID, err := CreateLaunch(database, &Launch{
		Status:           LaunchStatusPlanned,
		Provider:         "runpod",
		GPUSpec:          "RTX_4090",
		ResolvedGPUName:  "RTX_4090",
		CostPerHourCents: 30,
		NumGPUs:          1,
		DiskGB:           80,
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}

	replacement := cloud.Offer{
		Provider:    "vastai",
		GPUName:     "RTX_4090",
		CostPerHour: 0.32,
		NumGPUs:     1,
		GPUMemGB:    24,
		DiskSpaceGB: 80,
	}
	if err := UpdateLaunchOfferMetadata(database, instanceID, replacement); err != nil {
		t.Fatalf("UpdateLaunchOfferMetadata: %v", err)
	}

	inst, err := GetLaunch(database, instanceID)
	if err != nil {
		t.Fatalf("GetLaunch: %v", err)
	}
	if inst.Provider != "vastai" {
		t.Fatalf("provider after cross-provider replacement = %q, want vastai", inst.Provider)
	}
}

// TestUpdateLaunchOfferMetadataRefreshesDriverVersion covers both directions of
// the unconditional driver refresh. Clearing the column when the replacement
// offer reports no driver is intended, not a clobber: the retained value would
// describe the failed original offer's machine rather than the one about to be
// rented, and reuse admission enforces the driver-major floor against it.
func TestUpdateLaunchOfferMetadataRefreshesDriverVersion(t *testing.T) {
	for _, tc := range []struct {
		name              string
		initialVersion    string
		replacementOffer  cloud.Offer
		wantDriverVersion string
	}{
		{
			name:           "updates reported driver",
			initialVersion: "535.154.05",
			replacementOffer: cloud.Offer{
				Provider:      "vastai",
				DriverVersion: "550.90.07",
			},
			wantDriverVersion: "550.90.07",
		},
		{
			name:           "clears unknown replacement driver",
			initialVersion: "550.90.07",
			replacementOffer: cloud.Offer{
				Provider:      "runpod",
				DriverVersion: "",
			},
			wantDriverVersion: "",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := setupTestDB(t)
			instanceID, err := CreateLaunch(database, &Launch{
				Status:        LaunchStatusPlanned,
				Provider:      "vastai",
				GPUSpec:       "RTX_4090",
				DriverVersion: tc.initialVersion,
			})
			if err != nil {
				t.Fatalf("CreateLaunch: %v", err)
			}

			if err := UpdateLaunchOfferMetadata(database, instanceID, tc.replacementOffer); err != nil {
				t.Fatalf("UpdateLaunchOfferMetadata: %v", err)
			}

			inst, err := GetLaunch(database, instanceID)
			if err != nil {
				t.Fatalf("GetLaunch: %v", err)
			}
			if inst.DriverVersion != tc.wantDriverVersion {
				t.Fatalf("DriverVersion = %q, want %q", inst.DriverVersion, tc.wantDriverVersion)
			}
		})
	}
}

func TestUpdateLaunchOfferMetadataRefreshesMachineID(t *testing.T) {
	for _, tc := range []struct {
		name             string
		initialMachineID string
		replacementOffer cloud.Offer
		wantMachineID    string
	}{
		{
			name:             "updates reported replacement machine",
			initialMachineID: "140870",
			replacementOffer: cloud.Offer{
				Provider:  "vastai",
				MachineID: "49863",
			},
			wantMachineID: "49863",
		},
		{
			name:             "clears unknown replacement machine",
			initialMachineID: "49863",
			replacementOffer: cloud.Offer{
				Provider:  "vastai",
				MachineID: "",
			},
			wantMachineID: "",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := setupTestDB(t)
			instanceID, err := CreateLaunch(database, &Launch{
				Status:    LaunchStatusPlanned,
				Provider:  "vastai",
				GPUSpec:   "RTX_4090",
				MachineID: tc.initialMachineID,
			})
			if err != nil {
				t.Fatalf("CreateLaunch: %v", err)
			}

			if err := UpdateLaunchOfferMetadata(database, instanceID, tc.replacementOffer); err != nil {
				t.Fatalf("UpdateLaunchOfferMetadata: %v", err)
			}

			inst, err := GetLaunch(database, instanceID)
			if err != nil {
				t.Fatalf("GetLaunch: %v", err)
			}
			if inst.MachineID != tc.wantMachineID {
				t.Fatalf("MachineID = %q, want %q", inst.MachineID, tc.wantMachineID)
			}
		})
	}
}

func TestUpdateLaunchOfferMetadataRefreshesMachineIDBeforePinnedClaim(t *testing.T) {
	database := setupTestDB(t)
	jobID := pinnedTestJob(t, database, `{"machine_affinity":["140870"]}`)
	instanceID, err := CreateLaunch(database, &Launch{
		Status:    LaunchStatusPlanned,
		Provider:  "vastai",
		GPUSpec:   "RTX_4090",
		MachineID: "140870",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}

	if err := UpdateLaunchOfferMetadata(database, instanceID, cloud.Offer{
		Provider:  "vastai",
		MachineID: "49863",
	}); err != nil {
		t.Fatalf("UpdateLaunchOfferMetadata: %v", err)
	}

	if err := SetJobLaunchID(database, jobID, instanceID); !errors.Is(err, ErrJobPinnedToOtherMachine) {
		t.Fatalf("SetJobLaunchID err = %v, want ErrJobPinnedToOtherMachine", err)
	}
}

// TestJobStatusView_CanceledAttemptOnLiveLaunch verifies that an attempt
// closed with status='canceled' on a launch that's still running surfaces as
// 'canceled' rather than the previous 'dead' fallthrough.
func TestJobStatusView_CanceledAttemptOnLiveLaunch(t *testing.T) {
	database := setupTestDB(t)

	launchID, err := CreateLaunch(database, &Launch{Status: LaunchStatusRunning, Provider: "vastai"})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	const jobID = int64(7100)
	insertTestJob(t, database, jobID, "echo hi", "/tmp", StatusQueued, withLaunch(launchID))

	if _, err := database.Exec(
		`UPDATE job_attempts SET status = ?, end_time = ? WHERE job_id = ?`,
		StatusCanceled, time.Now().Unix(), jobID,
	); err != nil {
		t.Fatalf("close attempt as canceled: %v", err)
	}

	var derived string
	if err := database.QueryRow(`SELECT status FROM job_status WHERE id = ?`, jobID).Scan(&derived); err != nil {
		t.Fatalf("read job_status: %v", err)
	}
	if derived != StatusCanceled {
		t.Errorf("derived status = %q, want %q (regression: previously fell through to 'dead')", derived, StatusCanceled)
	}
}

func TestJobOutcomesByLaunchIDs(t *testing.T) {
	database := setupTestDB(t)

	// A launch whose job completed.
	doneLaunch, err := CreateLaunch(database, &Launch{Status: LaunchStatusCompleted, Provider: "vastai"})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	const doneJob = int64(8100)
	insertTestJob(t, database, doneJob, "echo hi", "/tmp", StatusQueued, withLaunch(doneLaunch))
	if _, err := database.Exec(
		`UPDATE job_attempts SET status = 'completed', end_time = ?, exit_code = 0 WHERE job_id = ?`,
		time.Now().Unix(), doneJob,
	); err != nil {
		t.Fatalf("close attempt as completed: %v", err)
	}

	// A launch whose job is still queued.
	queuedLaunch, err := CreateLaunch(database, &Launch{Status: LaunchStatusRunning, Provider: "vastai"})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	const queuedJob = int64(8101)
	insertTestJob(t, database, queuedJob, "echo hi", "/tmp", StatusQueued, withLaunch(queuedLaunch))

	// A launch that never carried a job — a dud.
	dudLaunch, err := CreateLaunch(database, &Launch{Status: LaunchStatusFailed, Provider: "vastai"})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}

	got, err := JobOutcomesByLaunchIDs(database, []int64{doneLaunch, queuedLaunch, dudLaunch})
	if err != nil {
		t.Fatalf("JobOutcomesByLaunchIDs: %v", err)
	}
	if got[doneLaunch].JobID != doneJob || got[doneLaunch].Status != StatusCompleted {
		t.Fatalf("done launch outcome = %+v, want job %d status %q", got[doneLaunch], doneJob, StatusCompleted)
	}
	if got[queuedLaunch].JobID != queuedJob || got[queuedLaunch].Status != StatusQueued {
		t.Fatalf("queued launch outcome = %+v, want job %d status %q", got[queuedLaunch], queuedJob, StatusQueued)
	}
	if _, ok := got[dudLaunch]; ok {
		t.Fatalf("launch with no job should be omitted (a dud), got %+v", got[dudLaunch])
	}
}

func TestCleanupStaleAttempts_ClosesPlainDuplicateOpenAttempts(t *testing.T) {
	database := setupTestDB(t)

	launchID, err := CreateLaunch(database, &Launch{Status: LaunchStatusRunning, Provider: "vastai"})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	const jobID = int64(7101)
	insertTestJob(t, database, jobID, "echo hi", "/tmp", StatusQueued, withLaunch(launchID))

	if _, err := database.Exec(
		`INSERT INTO job_attempts (job_id, attempt_number, host, launch_id, status, queued_at)
		 VALUES (?, 2, '', ?, ?, ?)`,
		jobID, launchID, StatusQueued, time.Now().Unix(),
	); err != nil {
		t.Fatalf("insert duplicate open attempt: %v", err)
	}
	if err := cleanupStaleAttempts(database); err != nil {
		t.Fatalf("cleanupStaleAttempts: %v", err)
	}
	var openCount int
	if err := database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE job_id = ? AND end_time IS NULL`, jobID).Scan(&openCount); err != nil {
		t.Fatalf("count open attempts: %v", err)
	}
	if openCount != 1 {
		t.Fatalf("open attempts after cleanup = %d, want 1", openCount)
	}
}

func TestTerminalLaunchJobDisposition_PreemptedYieldsPreemptedOutcome(t *testing.T) {
	reset, outcome := terminalLaunchJobDisposition(&Launch{
		Status:            LaunchStatusFailed,
		TerminationReason: TerminationReasonPreempted,
	})
	if !reset {
		t.Errorf("preempted launch should reset jobs (retryable)")
	}
	if outcome != AttemptOutcomePreempted {
		t.Errorf("outcome = %q, want %q", outcome, AttemptOutcomePreempted)
	}
}

func TestSetJobLaunchID_LinksPredecessorAttempt(t *testing.T) {
	database := setupTestDB(t)

	firstLaunch, err := CreateLaunch(database, &Launch{Status: LaunchStatusPlanned, Provider: "vastai"})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	const jobID = int64(7001)
	insertTestJob(t, database, jobID, "echo hi", "/tmp", StatusQueued, withLaunch(firstLaunch))

	var firstAttemptID int64
	if err := database.QueryRow(`SELECT id FROM job_attempts WHERE job_id = ? AND launch_id = ?`, jobID, firstLaunch).Scan(&firstAttemptID); err != nil {
		t.Fatalf("read first attempt id: %v", err)
	}

	// Close the first attempt and fail the first launch as preempted so the
	// new SetJobLaunchID accepts the reassignment to a fresh launch.
	if _, err := database.Exec(`UPDATE job_attempts SET end_time = ?, cloud_outcome = ? WHERE id = ?`,
		time.Now().Unix(), AttemptOutcomePreempted, firstAttemptID); err != nil {
		t.Fatalf("close first attempt: %v", err)
	}
	if err := UpdateLaunchStatus(database, firstLaunch, LaunchStatusFailed, TerminationReasonPreempted); err != nil {
		t.Fatalf("fail first launch: %v", err)
	}

	secondLaunch, err := CreateLaunch(database, &Launch{Status: LaunchStatusPlanned, Provider: "vastai"})
	if err != nil {
		t.Fatalf("CreateLaunch second: %v", err)
	}
	if err := SetJobLaunchID(database, jobID, secondLaunch); err != nil {
		t.Fatalf("second SetJobLaunchID: %v", err)
	}

	var predecessorID sql.NullInt64
	if err := database.QueryRow(
		`SELECT predecessor_attempt_id FROM job_attempts WHERE job_id = ? AND launch_id = ?`,
		jobID, secondLaunch).Scan(&predecessorID); err != nil {
		t.Fatalf("read second attempt: %v", err)
	}
	if !predecessorID.Valid || predecessorID.Int64 != firstAttemptID {
		t.Errorf("predecessor_attempt_id = %v, want %d", predecessorID, firstAttemptID)
	}
}

func TestLaunchPausedSeconds(t *testing.T) {
	database := setupTestDB(t)
	id, err := CreateLaunch(database, &Launch{Status: LaunchStatusRunning, Provider: "vastai"})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	now := time.Now()
	// Sequence: running -> stopped (60s) -> running -> stopped (still stopped at ref).
	steps := []struct {
		old, new string
		offset   time.Duration
	}{
		{"created", "running", -300 * time.Second},
		{"running", "stopped", -240 * time.Second},
		{"stopped", "running", -180 * time.Second},
		{"running", "stopped", -60 * time.Second},
	}
	for _, s := range steps {
		if err := RecordProviderStatus(context.Background(), database, id, now.Add(s.offset), s.old, s.new); err != nil {
			t.Fatalf("RecordProviderStatus: %v", err)
		}
	}
	// Closed stop interval: 60s. Open stop interval extends to now: 60s.
	got, err := LaunchPausedSeconds(database, id, now)
	if err != nil {
		t.Fatalf("LaunchPausedSeconds: %v", err)
	}
	if got < 110 || got > 130 {
		t.Errorf("paused seconds = %d, want ~120 (60+60)", got)
	}
}

func TestLastProviderStatusTransitionTime(t *testing.T) {
	database := setupTestDB(t)
	id, err := CreateLaunch(database, &Launch{Status: LaunchStatusRunning, Provider: "vastai"})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}

	// No transitions yet → nil.
	got, err := LastProviderStatusTransitionTime(database, id)
	if err != nil {
		t.Fatalf("LastProviderStatusTransitionTime: %v", err)
	}
	if got != nil {
		t.Errorf("got %v, want nil for launch with no transitions", got)
	}

	// One transition → its observed_at.
	now := time.Now()
	t1 := now.Add(-5 * time.Minute)
	if err := RecordProviderStatus(context.Background(), database, id, t1, "created", "running"); err != nil {
		t.Fatalf("RecordProviderStatus: %v", err)
	}
	got, err = LastProviderStatusTransitionTime(database, id)
	if err != nil {
		t.Fatalf("LastProviderStatusTransitionTime: %v", err)
	}
	if got == nil || got.Unix() != t1.Unix() {
		t.Errorf("got %v, want %v", got, t1)
	}

	// Two transitions → most recent.
	t2 := now.Add(-1 * time.Minute)
	if err := RecordProviderStatus(context.Background(), database, id, t2, "running", "offline"); err != nil {
		t.Fatalf("RecordProviderStatus: %v", err)
	}
	got, err = LastProviderStatusTransitionTime(database, id)
	if err != nil {
		t.Fatalf("LastProviderStatusTransitionTime: %v", err)
	}
	if got == nil || got.Unix() != t2.Unix() {
		t.Errorf("got %v, want %v (most recent)", got, t2)
	}
}

func TestValidateReservedPlacementTags_BenchmarkPreemptibleRejected(t *testing.T) {
	err := validateReservedPlacementTags([]string{TagBenchmark, TagPreemptible})
	if err == nil {
		t.Fatal("expected error for benchmark-isolation + preemptible, got nil")
	}
	// Each tag alone is fine.
	if err := validateReservedPlacementTags([]string{TagBenchmark}); err != nil {
		t.Errorf("benchmark-isolation alone should be valid: %v", err)
	}
	if err := validateReservedPlacementTags([]string{TagPreemptible}); err != nil {
		t.Errorf("preemptible alone should be valid: %v", err)
	}
	if err := validateReservedPlacementTags([]string{"benchmark", TagPreemptible}); err == nil {
		t.Error("benchmark alias must reject preemptible placement")
	}
}

func TestCanonicalizeTag_PreemptibleAlias(t *testing.T) {
	if got := CanonicalizeTag("preemptible"); got != TagInterruptible {
		t.Errorf("CanonicalizeTag(\"preemptible\") = %q, want %q", got, TagInterruptible)
	}
	if got := CanonicalizeTag("interruptible"); got != TagInterruptible {
		t.Errorf("CanonicalizeTag(\"interruptible\") = %q, want %q", got, TagInterruptible)
	}
	if !HasPreemptibleTag([]string{"preemptible"}) {
		t.Error("legacy 'preemptible' tag should canonicalize to interruptible")
	}
	if !HasPreemptibleTag([]string{"interruptible"}) {
		t.Error("'interruptible' tag should be detected")
	}
}

func TestCreateLaunch_RentalTypeMetadata_RoundTrip(t *testing.T) {
	database := setupTestDB(t)

	bid := 145
	ref := 210
	instanceID, err := CreateLaunch(database, &Launch{
		Status:           LaunchStatusPlanned,
		Provider:         "vastai",
		GPUSpec:          "RTX_4090",
		CostPerHourCents: 145,
		InstanceType:     "interruptible",
		MaxBidPriceCents: &bid,
		OnDemandRefCents: &ref,
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	got, err := GetLaunch(database, instanceID)
	if err != nil {
		t.Fatalf("GetLaunch: %v", err)
	}
	if got.InstanceType != "interruptible" {
		t.Errorf("InstanceType = %q, want interruptible", got.InstanceType)
	}
	if got.MaxBidPriceCents == nil || *got.MaxBidPriceCents != bid {
		t.Errorf("MaxBidPriceCents = %v, want %d", got.MaxBidPriceCents, bid)
	}
	if got.OnDemandRefCents == nil || *got.OnDemandRefCents != ref {
		t.Errorf("OnDemandRefCents = %v, want %d", got.OnDemandRefCents, ref)
	}

	// On-demand launch: no bid, no counterfactual.
	onDemandID, err := CreateLaunch(database, &Launch{
		Status:       LaunchStatusPlanned,
		Provider:     "vastai",
		GPUSpec:      "A100",
		InstanceType: "on-demand",
	})
	if err != nil {
		t.Fatalf("CreateLaunch on-demand: %v", err)
	}
	od, err := GetLaunch(database, onDemandID)
	if err != nil {
		t.Fatalf("GetLaunch on-demand: %v", err)
	}
	if od.InstanceType != "on-demand" {
		t.Errorf("on-demand InstanceType = %q", od.InstanceType)
	}
	if od.MaxBidPriceCents != nil {
		t.Errorf("on-demand MaxBidPriceCents = %v, want nil", od.MaxBidPriceCents)
	}
	if od.OnDemandRefCents != nil {
		t.Errorf("on-demand OnDemandRefCents = %v, want nil", od.OnDemandRefCents)
	}
}

func TestCreateLaunch_RunpodCloudTypeRoundTrip(t *testing.T) {
	database := setupTestDB(t)

	instanceID, err := CreateLaunch(database, &Launch{
		Status:          LaunchStatusPlanned,
		Provider:        string(cloud.ProviderRunpod),
		GPUSpec:         "L4",
		RunpodCloudType: cloud.RunpodCloudTypeSecure,
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	got, err := GetLaunch(database, instanceID)
	if err != nil {
		t.Fatalf("GetLaunch: %v", err)
	}
	if got.RunpodCloudType != cloud.RunpodCloudTypeSecure {
		t.Fatalf("RunpodCloudType = %q, want secure", got.RunpodCloudType)
	}
}

func TestJobIsTerminal(t *testing.T) {
	database := setupTestDB(t)

	if JobIsTerminal(database, 999999) {
		t.Fatal("missing job reported terminal")
	}

	jobID, err := RecordQueued(database, "cool30", "/tmp/project", "python train.py", "terminal predicate")
	if err != nil {
		t.Fatalf("RecordQueued: %v", err)
	}
	if JobIsTerminal(database, jobID) {
		t.Fatal("queued job reported terminal")
	}

	if err := RecordCompletionByID(database, jobID, 0, time.Now().Unix()); err != nil {
		t.Fatalf("RecordCompletionByID: %v", err)
	}
	if !JobIsTerminal(database, jobID) {
		t.Fatal("completed job reported non-terminal")
	}
}

func TestCreateLaunch_CPUMetadataRoundTrip(t *testing.T) {
	database := setupTestDB(t)

	instanceID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusPlanned,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
		CPUCores: 24,
		CPUName:  "AMD EPYC 7763",
		RAMGB:    128,
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	got, err := GetLaunch(database, instanceID)
	if err != nil {
		t.Fatalf("GetLaunch: %v", err)
	}
	if got.CPUCores != 24 {
		t.Fatalf("CPUCores = %d, want 24", got.CPUCores)
	}
	if got.CPUName != "AMD EPYC 7763" {
		t.Fatalf("CPUName = %q, want AMD EPYC 7763", got.CPUName)
	}
	if got.RAMGB != 128 {
		t.Fatalf("RAMGB = %d, want 128", got.RAMGB)
	}
}

func TestUpdateLaunchInstanceMetadataStoresRunpodMachineMetadata(t *testing.T) {
	database := setupTestDB(t)

	instanceID, err := CreateLaunch(database, &Launch{
		Status:             LaunchStatusRunning,
		Provider:           "runpod",
		ProviderInstanceID: "pod-123",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := SetLaunchProviderID(database, instanceID, "pod-123"); err != nil {
		t.Fatalf("SetLaunchProviderID: %v", err)
	}
	if err := UpdateLaunchInstanceMetadata(database, instanceID, &cloud.Instance{
		ProviderID: "pod-123",
		Provider:   cloud.ProviderRunpod,
		MachineID:  "machine-9",
		DataCenter: "US-KS-2",
	}); err != nil {
		t.Fatalf("UpdateLaunchInstanceMetadata: %v", err)
	}
	got, err := GetLaunch(database, instanceID)
	if err != nil {
		t.Fatalf("GetLaunch: %v", err)
	}
	if got.MachineID != "machine-9" {
		t.Fatalf("MachineID = %q, want machine-9", got.MachineID)
	}
	if got.DataCenter != "US-KS-2" {
		t.Fatalf("DataCenter = %q, want US-KS-2", got.DataCenter)
	}
}

func TestRunpodReadbackPreservesHourlyRateAfterExit(t *testing.T) {
	database := setupTestDB(t)
	id, err := CreateLaunch(database, &Launch{Status: LaunchStatusRunning, Provider: "runpod", CostPerHourCents: 42})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		status string
		rate   float64
		want   int
	}{
		{"running", 0.75, 75}, {"exited", 0, 75}, {"terminated", 0, 75}, {"running", 0, 75},
	} {
		if err := UpdateLaunchInstanceMetadata(database, id, &cloud.Instance{Provider: cloud.ProviderRunpod, Status: tc.status, CostPerHour: tc.rate}); err != nil {
			t.Fatal(err)
		}
		got, err := GetLaunch(database, id)
		if err != nil {
			t.Fatal(err)
		}
		if got.CostPerHourCents != tc.want {
			t.Fatalf("status %s: cost = %d, want %d", tc.status, got.CostPerHourCents, tc.want)
		}
	}
}

func TestListRunpodLaunchesMissingProviderMetadata(t *testing.T) {
	database := setupTestDB(t)

	missingID, err := CreateLaunch(database, &Launch{
		Status:    LaunchStatusFailed,
		Provider:  "runpod",
		MachineID: "machine-9",
	})
	if err != nil {
		t.Fatalf("CreateLaunch missing: %v", err)
	}
	if err := SetLaunchProviderID(database, missingID, "pod-missing"); err != nil {
		t.Fatalf("SetLaunchProviderID missing: %v", err)
	}
	completeID, err := CreateLaunch(database, &Launch{
		Status:    LaunchStatusFailed,
		Provider:  "runpod",
		MachineID: "machine-10",
	})
	if err != nil {
		t.Fatalf("CreateLaunch complete: %v", err)
	}
	if err := SetLaunchProviderID(database, completeID, "pod-complete"); err != nil {
		t.Fatalf("SetLaunchProviderID complete: %v", err)
	}
	if err := SetLaunchDataCenter(database, completeID, "US-KS-2"); err != nil {
		t.Fatalf("SetLaunchDataCenter complete: %v", err)
	}
	vastaiID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusFailed,
		Provider: "vastai",
	})
	if err != nil {
		t.Fatalf("CreateLaunch vastai: %v", err)
	}
	if err := SetLaunchProviderID(database, vastaiID, "vast-1"); err != nil {
		t.Fatalf("SetLaunchProviderID vastai: %v", err)
	}

	got, err := ListRunpodLaunchesMissingProviderMetadata(database)
	if err != nil {
		t.Fatalf("ListRunpodLaunchesMissingProviderMetadata: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("len = %d, want 1", len(got))
	}
	if got[0].ID != missingID {
		t.Fatalf("ID = %d, want %d", got[0].ID, missingID)
	}
}

func TestGetLaunchJobsIncludingAttemptsSortsByCampaignIndex(t *testing.T) {
	database := setupTestDB(t)

	instanceID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "A40",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}

	insertTestJob(t, database, 249, "historical", "/tmp", StatusQueued)
	insertTestJob(t, database, 203, "open attempt current", "/tmp", StatusQueued)
	insertTestJob(t, database, 199, "current earlier campaign slot", "/tmp", StatusQueued)

	if err := SetJobLaunchID(database, 249, instanceID); err != nil {
		t.Fatalf("SetJobLaunchID(249): %v", err)
	}
	if err := CloseLaunchAttempt(database, 249, AttemptOutcomeFailed); err != nil {
		t.Fatalf("CloseLaunchAttempt(249): %v", err)
	}
	if err := SetJobLaunchID(database, 203, instanceID); err != nil {
		t.Fatalf("SetJobLaunchID(203): %v", err)
	}
	if err := SetJobLaunchID(database, 199, instanceID); err != nil {
		t.Fatalf("SetJobLaunchID(199): %v", err)
	}
	// Mark job 199 as running after placement (simulates agent picking it up)
	if err := MarkQueuedJobRunning(database, 199); err != nil {
		t.Fatalf("MarkQueuedJobRunning(199): %v", err)
	}
	if err := SetJobCampaignIndex(database, 203, 1); err != nil {
		t.Fatalf("SetJobCampaignIndex(203): %v", err)
	}
	if err := SetJobCampaignIndex(database, 199, 0); err != nil {
		t.Fatalf("SetJobCampaignIndex(199): %v", err)
	}

	jobs, err := GetLaunchJobsIncludingAttempts(database, instanceID)
	if err != nil {
		t.Fatalf("GetLaunchJobsIncludingAttempts: %v", err)
	}
	if len(jobs) != 3 {
		t.Fatalf("GetLaunchJobsIncludingAttempts: got %d jobs, want 3", len(jobs))
	}
	if jobs[0].ID != 199 || jobs[1].ID != 203 || jobs[2].ID != 249 {
		t.Fatalf("job order = [%d %d %d], want [199 203 249]", jobs[0].ID, jobs[1].ID, jobs[2].ID)
	}
}

// TestGetLaunchJobsIncludingAttemptsRetainsOrderAfterFailure verifies that
// a failed (historical) job keeps its campaign position instead of moving after
// still-running jobs.
func TestGetLaunchJobsIncludingAttemptsRetainsOrderAfterFailure(t *testing.T) {
	database := setupTestDB(t)

	instanceID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "A100",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}

	// Job 292 (campaign index 0) failed and was reset — cloud_instance_id cleared.
	// Job 293 (campaign index 1) is still running.
	insertTestJob(t, database, 292, "echo first", "/tmp", StatusQueued)
	insertTestJob(t, database, 293, "echo second", "/tmp", StatusQueued)
	if err := SetJobCampaignIndex(database, 292, 0); err != nil {
		t.Fatalf("SetJobCampaignIndex(292): %v", err)
	}
	if err := SetJobCampaignIndex(database, 293, 1); err != nil {
		t.Fatalf("SetJobCampaignIndex(293): %v", err)
	}

	// Place both jobs, then mark 292 as failed (simulates run + failure).
	if err := SetJobLaunchID(database, 292, instanceID); err != nil {
		t.Fatalf("SetJobLaunchID(292): %v", err)
	}
	if err := CloseLaunchAttempt(database, 292, AttemptOutcomeFailed); err != nil {
		t.Fatalf("CloseLaunchAttempt(292): %v", err)
	}
	if err := SetJobLaunchID(database, 293, instanceID); err != nil {
		t.Fatalf("SetJobLaunchID(293): %v", err)
	}
	// Mark 293 as running (simulates agent picking it up)
	if err := MarkQueuedJobRunning(database, 293); err != nil {
		t.Fatalf("MarkQueuedJobRunning(293): %v", err)
	}

	jobs, err := GetLaunchJobsIncludingAttempts(database, instanceID)
	if err != nil {
		t.Fatalf("GetLaunchJobsIncludingAttempts: %v", err)
	}
	if len(jobs) != 2 {
		t.Fatalf("got %d jobs, want 2", len(jobs))
	}
	if jobs[0].ID != 292 || jobs[1].ID != 293 {
		t.Fatalf("job order = [%d %d], want [292 293]", jobs[0].ID, jobs[1].ID)
	}
}

// TestGetLaunchJobsIncludingAttemptsOverridesStatusForHistorical verifies
// that after a job is reset (orphaned), its display status reflects the attempt
// outcome rather than the current global status.
func TestGetLaunchJobsIncludingAttemptsOverridesStatusForHistorical(t *testing.T) {
	database := setupTestDB(t)

	instanceID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusFailed,
		Provider: "vastai",
		GPUSpec:  "RTX 4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}

	// Insert a job, place it on the instance, mark running, then reset (simulating instance failure).
	insertTestJob(t, database, 317, "python train.py", "/tmp", StatusQueued)
	if err := SetJobLaunchID(database, 317, instanceID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	if err := MarkQueuedJobRunning(database, 317); err != nil {
		t.Fatalf("MarkQueuedJobRunning: %v", err)
	}

	// Simulate ResetLaunchJobs: close attempt as orphaned, clear instance assignment, reset to queued.
	n, err := ResetLaunchJobs(database, instanceID, AttemptOutcomeOrphaned)
	if err != nil {
		t.Fatalf("ResetLaunchJobs: %v", err)
	}
	if n != 1 {
		t.Fatalf("reset count = %d, want 1", n)
	}

	// Verify the job's global status is now "queued".
	job, err := GetJobByID(database, 317)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job.Status != StatusQueued {
		t.Fatalf("global status = %q, want %q", job.Status, StatusQueued)
	}

	// GetLaunchJobsIncludingAttempts should preserve "queued" status for
	// orphaned jobs — AttemptDisplayStatus() uses the attempt outcome for display.
	jobs, err := GetLaunchJobsIncludingAttempts(database, instanceID)
	if err != nil {
		t.Fatalf("GetLaunchJobsIncludingAttempts: %v", err)
	}
	if len(jobs) != 1 {
		t.Fatalf("got %d jobs, want 1", len(jobs))
	}
	if jobs[0].Status != StatusQueued {
		t.Fatalf("display status = %q, want %q", jobs[0].Status, StatusQueued)
	}
}

func TestGetLaunchJobsIncludingAttemptsUsesHistoricalAttemptTiming(t *testing.T) {
	database := setupTestDB(t)

	firstInstanceID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX 4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch(first): %v", err)
	}
	secondInstanceID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX 4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch(second): %v", err)
	}

	insertTestJob(t, database, 401, "python train.py", "/tmp", StatusQueued)
	if err := SetJobLaunchID(database, 401, firstInstanceID); err != nil {
		t.Fatalf("SetJobLaunchID(first): %v", err)
	}
	if err := MarkQueuedJobRunning(database, 401); err != nil {
		t.Fatalf("MarkQueuedJobRunning: %v", err)
	}

	var historicalEnd sql.NullInt64
	if _, err := ResetLaunchJobs(database, firstInstanceID, AttemptOutcomeOrphaned); err != nil {
		t.Fatalf("ResetLaunchJobs(first): %v", err)
	}
	if err := database.QueryRow(
		`SELECT end_time FROM job_attempts WHERE job_id = ? AND launch_id = ? ORDER BY attempt_number DESC LIMIT 1`,
		401, firstInstanceID,
	).Scan(&historicalEnd); err != nil {
		t.Fatalf("query historical end_time: %v", err)
	}
	if !historicalEnd.Valid || historicalEnd.Int64 == 0 {
		t.Fatalf("historical end_time = %v, want non-zero", historicalEnd)
	}

	if err := SetJobLaunchID(database, 401, secondInstanceID); err != nil {
		t.Fatalf("SetJobLaunchID(second): %v", err)
	}

	jobs, err := GetLaunchJobsIncludingAttempts(database, firstInstanceID)
	if err != nil {
		t.Fatalf("GetLaunchJobsIncludingAttempts: %v", err)
	}
	if len(jobs) != 1 {
		t.Fatalf("got %d jobs, want 1", len(jobs))
	}
	if jobs[0].EndTime == nil {
		t.Fatal("EndTime = nil, want historical attempt end time")
	}
	if *jobs[0].EndTime != historicalEnd.Int64 {
		t.Fatalf("EndTime = %d, want %d", *jobs[0].EndTime, historicalEnd.Int64)
	}
}

func TestGetLaunchJobsIncludingAttemptsDoesNotUseLaterAttemptState(t *testing.T) {
	database := setupTestDB(t)

	firstInstanceID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusFailed,
		Provider: "vastai",
		GPUSpec:  "RTX 4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch(first): %v", err)
	}
	secondInstanceID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusFailed,
		Provider: "runpod",
		GPUSpec:  "A40",
	})
	if err != nil {
		t.Fatalf("CreateLaunch(second): %v", err)
	}

	insertTestJob(t, database, 402, "python train.py", "/tmp", StatusQueued)
	if err := SetJobLaunchID(database, 402, firstInstanceID); err != nil {
		t.Fatalf("SetJobLaunchID(first): %v", err)
	}
	if err := MarkQueuedJobRunning(database, 402); err != nil {
		t.Fatalf("MarkQueuedJobRunning(first): %v", err)
	}
	if _, err := ResetLaunchJobs(database, firstInstanceID, AttemptOutcomeOrphaned); err != nil {
		t.Fatalf("ResetLaunchJobs(first): %v", err)
	}

	if err := SetJobLaunchID(database, 402, secondInstanceID); err != nil {
		t.Fatalf("SetJobLaunchID(second): %v", err)
	}
	if err := MarkQueuedJobRunning(database, 402); err != nil {
		t.Fatalf("MarkQueuedJobRunning(second): %v", err)
	}
	if _, err := database.Exec(`
		UPDATE job_attempts
		   SET status = ?, end_time = strftime('%s','now'), exit_code = 1,
		       error_message = ?, failure_reason = ?
		 WHERE job_id = ? AND launch_id = ? AND end_time IS NULL`,
		StatusFailed, "later attempt failed", "error", 402, secondInstanceID,
	); err != nil {
		t.Fatalf("fail second attempt: %v", err)
	}

	jobs, err := GetLaunchJobsIncludingAttempts(database, firstInstanceID)
	if err != nil {
		t.Fatalf("GetLaunchJobsIncludingAttempts(first): %v", err)
	}
	if len(jobs) != 1 {
		t.Fatalf("got %d jobs, want 1", len(jobs))
	}
	if jobs[0].LaunchID == nil || *jobs[0].LaunchID != firstInstanceID {
		t.Fatalf("LaunchID = %v, want %d", jobs[0].LaunchID, firstInstanceID)
	}
	if jobs[0].Status != StatusQueued {
		t.Fatalf("historical status = %q, want %q", jobs[0].Status, StatusQueued)
	}
	if jobs[0].ExitCode != nil {
		t.Fatalf("historical exit code = %v, want nil", *jobs[0].ExitCode)
	}
	if strings.Contains(jobs[0].ErrorMessage, "later attempt failed") {
		t.Fatalf("historical error message used later attempt: %q", jobs[0].ErrorMessage)
	}
}

func TestResetOrphanedCloudJobsSetsPlacementReasons(t *testing.T) {
	database := setupTestDB(t)

	insertTestJob(t, database, 1, "echo hello", "/tmp", StatusRunning, withHost("vastai:77"))

	n, err := ResetOrphanedCloudJobs(database)
	if err != nil {
		t.Fatalf("ResetOrphanedCloudJobs: %v", err)
	}
	if n != 1 {
		t.Fatalf("ResetOrphanedCloudJobs reset %d jobs, want 1", n)
	}

	job, err := GetJobByID(database, 1)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job.Host != "" || job.Status != StatusQueued {
		t.Fatalf("job = %+v, want queued unplaced", job)
	}
	if got := strings.Join(job.PlacementReasons, "\n"); got != "cloud instance 77 no longer active; job returned to unplaced queue" {
		t.Fatalf("PlacementReasons = %v", job.PlacementReasons)
	}
}

func TestGetAttemptOutcomesByLaunch(t *testing.T) {
	database := setupTestDB(t)

	// Create a cloud instance and a job
	instanceID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX 4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	insertTestJob(t, database, 1, "echo hello", "/tmp", StatusQueued)
	if err := SetJobLaunchID(database, 1, instanceID); err != nil {
		t.Fatalf("set cloud instance: %v", err)
	}

	// Before closing the attempt, outcomes should be empty
	outcomes, err := GetAttemptOutcomesByLaunch(database, instanceID)
	if err != nil {
		t.Fatalf("GetAttemptOutcomesByLaunch: %v", err)
	}
	if len(outcomes) != 0 {
		t.Fatalf("expected 0 outcomes before closing, got %d", len(outcomes))
	}

	// Close the attempt as orphaned (simulates instance failure + reset)
	if err := CloseLaunchAttempts(database, instanceID, AttemptOutcomeOrphaned); err != nil {
		t.Fatalf("CloseLaunchAttempts: %v", err)
	}

	outcomes, err = GetAttemptOutcomesByLaunch(database, instanceID)
	if err != nil {
		t.Fatalf("GetAttemptOutcomesByLaunch after close: %v", err)
	}
	if len(outcomes) != 1 {
		t.Fatalf("expected 1 outcome, got %d", len(outcomes))
	}
	if outcomes[1] != AttemptOutcomeOrphaned {
		t.Fatalf("expected outcome %q, got %q", AttemptOutcomeOrphaned, outcomes[1])
	}
}

func TestGetAttemptOutcomesByLaunch_NewerOpenAttemptHidesOlderOutcome(t *testing.T) {
	database := setupTestDB(t)

	instanceID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX 4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	insertTestJob(t, database, 1, "echo hello", "/tmp", StatusQueued)

	// First attempt on this launch; mark it superseded as if it was closed
	// and replaced (the SetJobLaunchID code path marks prior closed attempts
	// on any launch as superseded).
	if err := SetJobLaunchID(database, 1, instanceID); err != nil {
		t.Fatalf("set cloud instance (first): %v", err)
	}
	// Close the first attempt and mark it superseded directly.
	now := time.Now().Unix()
	if _, err := database.Exec(
		`UPDATE job_attempts SET end_time = ?, cloud_outcome = ? WHERE job_id = ? AND launch_id = ? AND end_time IS NULL`,
		now, AttemptOutcomeSuperseded, 1, instanceID,
	); err != nil {
		t.Fatalf("mark superseded: %v", err)
	}
	// Re-attach on the same launch; this creates a new open attempt.
	if err := SetJobLaunchID(database, 1, instanceID); err != nil {
		t.Fatalf("set cloud instance (second): %v", err)
	}

	outcomes, err := GetAttemptOutcomesByLaunch(database, instanceID)
	if err != nil {
		t.Fatalf("GetAttemptOutcomesByLaunch: %v", err)
	}
	if got, ok := outcomes[1]; ok {
		t.Fatalf("expected no outcome for job with open latest attempt, got %q", got)
	}
}

func TestCloseLaunchAttempts_CompletedRequeuesOpenAttempts(t *testing.T) {
	database := setupTestDB(t)

	instanceID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusCompleted,
		Provider: "vastai",
		GPUSpec:  "RTX 4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	insertTestJob(t, database, 1, "echo done", "/tmp", StatusRunning, withLaunch(instanceID))

	if err := CloseLaunchAttempts(database, instanceID, AttemptOutcomeCompleted); err != nil {
		t.Fatalf("CloseLaunchAttempts(completed): %v", err)
	}

	job, err := GetJobByID(database, 1)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job.Status != StatusQueued {
		t.Fatalf("job status = %q, want %q", job.Status, StatusQueued)
	}
	if job.ExitCode != nil {
		t.Fatalf("job exit_code = %v, want nil", job.ExitCode)
	}

	var outcome string
	if err := database.QueryRow(
		`SELECT COALESCE(cloud_outcome, '') FROM job_attempts WHERE job_id = ? ORDER BY attempt_number ASC LIMIT 1`,
		1,
	).Scan(&outcome); err != nil {
		t.Fatalf("query cloud_outcome: %v", err)
	}
	if outcome != AttemptOutcomeOrphaned {
		t.Fatalf("cloud_outcome = %q, want %q", outcome, AttemptOutcomeOrphaned)
	}
}

func TestCloseLaunchAttempts_CompletedEndTimeZeroRequeues(t *testing.T) {
	database := setupTestDB(t)

	instanceID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusCompleted,
		Provider: "vastai",
		GPUSpec:  "RTX 4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	insertTestJob(t, database, 1, "echo done", "/tmp", StatusRunning, withLaunch(instanceID))

	// Simulate the bug: set end_time=0 (not NULL) as RecordCloudJobCompletion used to do
	if _, err := database.Exec(
		`UPDATE job_attempts SET end_time = 0 WHERE job_id = 1`,
	); err != nil {
		t.Fatalf("set end_time=0: %v", err)
	}

	if err := CloseLaunchAttempts(database, instanceID, AttemptOutcomeCompleted); err != nil {
		t.Fatalf("CloseLaunchAttempts: %v", err)
	}

	var endTime sql.NullInt64
	if err := database.QueryRow(
		`SELECT end_time FROM job_attempts WHERE job_id = 1 ORDER BY attempt_number ASC LIMIT 1`,
	).Scan(&endTime); err != nil {
		t.Fatalf("query end_time: %v", err)
	}
	if !endTime.Valid || endTime.Int64 == 0 {
		t.Fatalf("closed attempt end_time = %v, want non-zero", endTime)
	}

	job, err := GetJobByID(database, 1)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job.Status != StatusQueued {
		t.Fatalf("job status = %q, want %q", job.Status, StatusQueued)
	}
}

func TestResetLaunchJobs_PreservesCanceledJobs(t *testing.T) {
	database := setupTestDB(t)

	instanceID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX 4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}

	insertTestJob(t, database, 1, "echo canceled", "/tmp", StatusCanceled, withLaunch(instanceID))
	insertTestJob(t, database, 2, "echo running", "/tmp", StatusRunning, withLaunch(instanceID))

	n, err := ResetLaunchJobs(database, instanceID, AttemptOutcomeOrphaned)
	if err != nil {
		t.Fatalf("ResetLaunchJobs: %v", err)
	}
	if n != 1 {
		t.Fatalf("reset count = %d, want 1", n)
	}

	canceledJob, err := GetJobByID(database, 1)
	if err != nil {
		t.Fatalf("GetJobByID(canceled): %v", err)
	}
	if canceledJob.Status != StatusCanceled {
		t.Fatalf("canceled job status = %q, want %q", canceledJob.Status, StatusCanceled)
	}
	if canceledJob.LaunchID == nil || *canceledJob.LaunchID != instanceID {
		t.Fatalf("canceled job cloud_instance_id = %v, want %d", canceledJob.LaunchID, instanceID)
	}
	if canceledJob.Host != "" {
		t.Fatalf("canceled job host = %q, want empty", canceledJob.Host)
	}
	// The durable intent lives on jobs.requested_status; closeAttemptsAndRequeue
	// must not overwrite it. See CancelSurvivesInstanceTermination.
	var requested sql.NullString
	if err := database.QueryRow(`SELECT requested_status FROM jobs WHERE id = 1`).Scan(&requested); err != nil {
		t.Fatalf("read requested_status: %v", err)
	}
	if !requested.Valid || requested.String != StatusCanceled {
		t.Fatalf("canceled job requested_status = %q (valid=%v), want %q",
			requested.String, requested.Valid, StatusCanceled)
	}

	resetJob, err := GetJobByID(database, 2)
	if err != nil {
		t.Fatalf("GetJobByID(reset): %v", err)
	}
	if resetJob.Status != StatusQueued {
		t.Fatalf("reset job status = %q, want %q", resetJob.Status, StatusQueued)
	}
	// After schema refactor: the attempt retains its cloud_instance_id.
	// The job_status view shows the latest attempt's cloud_instance_id.
	if resetJob.Host != "" {
		t.Fatalf("reset job host = %q, want empty", resetJob.Host)
	}
}

func TestResetLaunchJobs_CurrentAttemptMembership(t *testing.T) {
	database := setupTestDB(t)
	resetID, err := CreateLaunch(database, &Launch{
		Status:            LaunchStatusFailed,
		Provider:          "vastai",
		TerminationReason: TerminationReasonProviderFailure,
	})
	if err != nil {
		t.Fatalf("CreateLaunch(reset): %v", err)
	}
	otherID, err := CreateLaunch(database, &Launch{Status: LaunchStatusRunning, Provider: "vastai"})
	if err != nil {
		t.Fatalf("CreateLaunch(other): %v", err)
	}
	resetTargetID, err := ensureExecutionTargetForAttempt(database, "", &resetID)
	if err != nil {
		t.Fatalf("create reset target: %v", err)
	}
	otherTargetID, err := ensureExecutionTargetForAttempt(database, "", &otherID)
	if err != nil {
		t.Fatalf("create other target: %v", err)
	}

	for _, jobID := range []int64{1, 2, 3, 4} {
		insertTestJob(t, database, jobID, "echo membership", "/tmp", StatusRunning, withLaunch(resetID))
	}
	// Jobs 1/3 use attempt launch IDs; jobs 2/4 use target-only bindings.
	if _, err := database.Exec(`UPDATE job_attempts SET target_id = NULL WHERE job_id IN (1, 3)`); err != nil {
		t.Fatalf("set attempt-only bindings: %v", err)
	}
	if _, err := database.Exec(
		`UPDATE job_attempts SET launch_id = NULL, target_id = ? WHERE job_id IN (2, 4)`,
		resetTargetID,
	); err != nil {
		t.Fatalf("set target-only bindings: %v", err)
	}
	// Jobs 3/4 have historical membership on the failed launch, but their
	// current attempts belong to another live launch through either binding.
	now := time.Now().Unix()
	if _, err := database.Exec(
		`UPDATE job_attempts SET status = ?, end_time = ?, exit_code = 0 WHERE job_id IN (3, 4)`,
		StatusCompleted, now,
	); err != nil {
		t.Fatalf("close historical attempts: %v", err)
	}
	if _, err := database.Exec(
		`INSERT INTO job_attempts (job_id, attempt_number, target_id, status, start_time, queued_at)
		 VALUES (3, 2, ?, ?, ?, ?)`,
		otherTargetID, StatusRunning, now, now,
	); err != nil {
		t.Fatalf("insert current target-only attempt: %v", err)
	}
	if _, err := database.Exec(
		`INSERT INTO job_attempts (job_id, attempt_number, launch_id, status, start_time, queued_at)
		 VALUES (4, 2, ?, ?, ?, ?)`,
		otherID, StatusRunning, now, now,
	); err != nil {
		t.Fatalf("insert current attempt-only binding: %v", err)
	}

	for _, jobID := range []int64{1, 2, 3, 4} {
		job, err := GetJobByID(database, jobID)
		if err != nil {
			t.Fatalf("GetJobByID(%d) before reset: %v", jobID, err)
		}
		wantLaunch := resetID
		if jobID >= 3 {
			wantLaunch = otherID
		}
		if job.LaunchID == nil || *job.LaunchID != wantLaunch {
			t.Fatalf("job %d before reset: status=%q launch=%v, want launch %d",
				jobID, job.Status, job.LaunchID, wantLaunch)
		}
	}

	n, err := ResetLaunchJobs(database, resetID, AttemptOutcomeOrphaned)
	if err != nil {
		t.Fatalf("ResetLaunchJobs: %v", err)
	}
	if n != 2 {
		t.Fatalf("reset count = %d, want 2 current members", n)
	}
	for _, jobID := range []int64{1, 2, 3, 4} {
		job, err := GetJobByID(database, jobID)
		if err != nil {
			t.Fatalf("GetJobByID(%d) after reset: %v", jobID, err)
		}
		if jobID <= 2 {
			if job.Status != StatusQueued || job.LaunchID != nil {
				t.Fatalf("reset job %d: status=%q launch=%v, want queued and unplaced",
					jobID, job.Status, job.LaunchID)
			}
		} else if job.Status != StatusRunning || job.LaunchID == nil || *job.LaunchID != otherID {
			t.Fatalf("historical member %d: status=%q launch=%v, want running on %d",
				jobID, job.Status, job.LaunchID, otherID)
		}
	}
}

// TestResetLaunchJobs_CancelWithOpenAttempt reproduces the production bug
// (2026-04-24, wj1383/wj1386/wj1387 on structural-probes): a job is cancelled
// while placed on a rental with an open (non-terminal) attempt; terminating
// the instance must not flip requested_status back to 'queued' and re-expose
// the job to the dispatcher.
func TestResetLaunchJobs_CancelWithOpenAttempt(t *testing.T) {
	database := setupTestDB(t)

	instanceID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX 3090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}

	// Job is placed on the instance with an OPEN attempt (status=running, no end_time).
	insertTestJob(t, database, 1383, "echo placed", "/tmp", StatusRunning, withLaunch(instanceID))

	// Simulate `weft job cancel wj1383`: user cancel while attempt is still open.
	// KillOrCancelCloudJob sets requested_status='canceled' but does not itself
	// close the attempt (the agent does that asynchronously).
	if _, err := database.Exec(`UPDATE jobs SET requested_status = ? WHERE id = ?`, StatusCanceled, 1383); err != nil {
		t.Fatalf("set requested_status: %v", err)
	}

	// Simulate `weft instance terminate wi<instanceID>`.
	if _, err := ResetLaunchJobs(database, instanceID, AttemptOutcomeOrphaned); err != nil {
		t.Fatalf("ResetLaunchJobs: %v", err)
	}

	var requested sql.NullString
	if err := database.QueryRow(`SELECT requested_status FROM jobs WHERE id = ?`, 1383).Scan(&requested); err != nil {
		t.Fatalf("read requested_status: %v", err)
	}
	if !requested.Valid || requested.String != StatusCanceled {
		t.Fatalf("after terminate: requested_status = %q (valid=%v), want %q",
			requested.String, requested.Valid, StatusCanceled)
	}

	job, err := GetJobByID(database, 1383)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job.Status != StatusCanceled {
		t.Fatalf("after terminate: job.Status = %q, want %q", job.Status, StatusCanceled)
	}
}

func TestResetLaunchJobs_DoesNotRewriteCompletedAttempts(t *testing.T) {
	database := setupTestDB(t)

	instanceID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX 4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}

	for _, stmt := range []struct {
		id     int64
		status string
	}{
		{id: 1, status: StatusCompleted},
		{id: 2, status: StatusRunning},
	} {
		insertTestJob(t, database, stmt.id, "echo test", "/tmp", stmt.status, withLaunch(instanceID))
	}
	if err := CloseLaunchAttempt(database, 1, AttemptOutcomeCompleted); err != nil {
		t.Fatalf("CloseLaunchAttempt(completed): %v", err)
	}

	if _, err := ResetLaunchJobs(database, instanceID, AttemptOutcomeOrphaned); err != nil {
		t.Fatalf("ResetLaunchJobs: %v", err)
	}

	outcomes, err := GetAttemptOutcomesByLaunch(database, instanceID)
	if err != nil {
		t.Fatalf("GetAttemptOutcomesByLaunch: %v", err)
	}
	if outcomes[1] != AttemptOutcomeCompleted {
		t.Fatalf("completed job outcome = %q, want %q", outcomes[1], AttemptOutcomeCompleted)
	}
	if outcomes[2] != AttemptOutcomeOrphaned {
		t.Fatalf("reset job outcome = %q, want %q", outcomes[2], AttemptOutcomeOrphaned)
	}
}

func TestResetLaunchJobs_RestoresOpenNoStartMoveTargetToLiveSource(t *testing.T) {
	database := setupTestDB(t)

	src, err := CreateLaunch(database, &Launch{Status: LaunchStatusRunning, Provider: "vastai"})
	if err != nil {
		t.Fatalf("CreateLaunch source: %v", err)
	}
	dst, err := CreateLaunch(database, &Launch{Status: LaunchStatusFailed, Provider: "vastai"})
	if err != nil {
		t.Fatalf("CreateLaunch target: %v", err)
	}
	insertTestJob(t, database, 1201, "python train.py", "/tmp", StatusQueued)
	if err := SetJobLaunchID(database, 1201, src); err != nil {
		t.Fatalf("SetJobLaunchID source: %v", err)
	}
	intent, err := CreateMoveIntent(database, CreateMoveIntentParams{
		JobID:          1201,
		TargetKind:     MoveTargetNew,
		TargetLaunchID: &dst,
		TargetGPUName:  "A100",
		MaxAttempts:    1,
	})
	if err != nil {
		t.Fatalf("CreateMoveIntent: %v", err)
	}
	if err := TransferJobLaunchID(database, 1201, dst); err != nil {
		t.Fatalf("TransferJobLaunchID target: %v", err)
	}

	n, err := ResetLaunchJobs(database, dst, AttemptOutcomeOrphaned)
	if err != nil {
		t.Fatalf("ResetLaunchJobs: %v", err)
	}
	if n != 1 {
		t.Fatalf("reset count = %d, want 1", n)
	}

	job, err := GetJobByID(database, 1201)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job.Status != StatusQueued {
		t.Fatalf("job status = %q, want %q", job.Status, StatusQueued)
	}
	if job.LaunchID == nil || *job.LaunchID != src {
		t.Fatalf("job launch_id = %v, want source %d", job.LaunchID, src)
	}
	gotIntent, err := GetMoveIntent(database, intent.ID)
	if err != nil {
		t.Fatalf("GetMoveIntent: %v", err)
	}
	if gotIntent.State != MoveIntentStateCanceled {
		t.Fatalf("move intent state = %q, want %q", gotIntent.State, MoveIntentStateCanceled)
	}
	outcomes, err := GetAttemptOutcomesByLaunch(database, dst)
	if err != nil {
		t.Fatalf("GetAttemptOutcomesByLaunch: %v", err)
	}
	if outcomes[1201] != AttemptOutcomeOrphaned {
		t.Fatalf("target attempt outcome = %q, want %q", outcomes[1201], AttemptOutcomeOrphaned)
	}
}

func TestResetLaunchJobs_RestoresRetryableNoStartMoveTargetAndKeepsIntentOpen(t *testing.T) {
	database := setupTestDB(t)

	src, err := CreateLaunch(database, &Launch{Status: LaunchStatusRunning, Provider: "vastai"})
	if err != nil {
		t.Fatalf("CreateLaunch source: %v", err)
	}
	dst, err := CreateLaunch(database, &Launch{Status: LaunchStatusFailed, Provider: "vastai"})
	if err != nil {
		t.Fatalf("CreateLaunch target: %v", err)
	}
	insertTestJob(t, database, 1204, "python train.py", "/tmp", StatusQueued)
	if err := SetJobLaunchID(database, 1204, src); err != nil {
		t.Fatalf("SetJobLaunchID source: %v", err)
	}
	intent, err := CreateMoveIntent(database, CreateMoveIntentParams{
		JobID:          1204,
		TargetKind:     MoveTargetNew,
		TargetLaunchID: &dst,
		TargetGPUName:  "A100",
		AttemptCount:   1,
		MaxAttempts:    4,
	})
	if err != nil {
		t.Fatalf("CreateMoveIntent: %v", err)
	}
	if err := TransferJobLaunchID(database, 1204, dst); err != nil {
		t.Fatalf("TransferJobLaunchID target: %v", err)
	}

	n, err := ResetLaunchJobs(database, dst, AttemptOutcomeOrphaned)
	if err != nil {
		t.Fatalf("ResetLaunchJobs: %v", err)
	}
	if n != 1 {
		t.Fatalf("reset count = %d, want 1", n)
	}
	job, err := GetJobByID(database, 1204)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job.LaunchID == nil || *job.LaunchID != src {
		t.Fatalf("job launch_id = %v, want source %d", job.LaunchID, src)
	}
	gotIntent, err := GetMoveIntent(database, intent.ID)
	if err != nil {
		t.Fatalf("GetMoveIntent: %v", err)
	}
	if gotIntent.State != MoveIntentStateOpen {
		t.Fatalf("move intent state = %q, want open", gotIntent.State)
	}
	if gotIntent.AttemptCount != 1 {
		t.Fatalf("attempt_count = %d, want 1 until replacement launch registers", gotIntent.AttemptCount)
	}
}

func TestResetLaunchJobs_AbandonsOpenMoveIntentOnSourceReset(t *testing.T) {
	// wj4620: the reconciler terminated the move SOURCE launch. The requeue
	// closed all of the job's attempts — including the hidden target attempt
	// on another live launch — but left the intent open, hiding the job from
	// the autopilot forever.
	database := setupTestDB(t)

	src, err := CreateLaunch(database, &Launch{Status: LaunchStatusRunning, Provider: "vastai"})
	if err != nil {
		t.Fatalf("CreateLaunch source: %v", err)
	}
	dst, err := CreateLaunch(database, &Launch{Status: LaunchStatusRunning, Provider: "vastai"})
	if err != nil {
		t.Fatalf("CreateLaunch target: %v", err)
	}
	insertTestJob(t, database, 1206, "python train.py", "/tmp", StatusQueued)
	if err := SetJobLaunchID(database, 1206, src); err != nil {
		t.Fatalf("SetJobLaunchID source: %v", err)
	}
	intent, err := CreateMoveIntent(database, CreateMoveIntentParams{
		JobID:          1206,
		TargetKind:     MoveTargetExisting,
		TargetLaunchID: &dst,
	})
	if err != nil {
		t.Fatalf("CreateMoveIntent: %v", err)
	}
	targetAttemptID, err := CreateMoveTargetAttempt(database, intent.ID, 1206, "", &dst, StatusQueued)
	if err != nil {
		t.Fatalf("CreateMoveTargetAttempt: %v", err)
	}

	if _, err := ResetLaunchJobs(database, src, AttemptOutcomeOrphaned); err != nil {
		t.Fatalf("ResetLaunchJobs: %v", err)
	}

	gotIntent, err := GetMoveIntent(database, intent.ID)
	if err != nil {
		t.Fatalf("GetMoveIntent: %v", err)
	}
	if gotIntent.State != MoveIntentStateCanceled {
		t.Fatalf("move intent state = %q, want canceled", gotIntent.State)
	}
	if !strings.Contains(gotIntent.Resolution, "move abandoned") {
		t.Fatalf("resolution = %q, want it to mention move abandoned", gotIntent.Resolution)
	}
	var abandonedReason string
	if err := database.QueryRow(
		`SELECT COALESCE(abandoned_reason, '') FROM job_attempts WHERE id = ?`, targetAttemptID,
	).Scan(&abandonedReason); err != nil {
		t.Fatalf("target abandoned reason: %v", err)
	}
	if abandonedReason != AttemptAbandonedMoveDestinationRejected {
		t.Fatalf("target abandoned reason = %q, want %q", abandonedReason, AttemptAbandonedMoveDestinationRejected)
	}
	var openAttempts int
	if err := database.QueryRow(
		`SELECT COUNT(*) FROM job_attempts WHERE job_id = 1206 AND end_time IS NULL`,
	).Scan(&openAttempts); err != nil {
		t.Fatalf("count open attempts: %v", err)
	}
	if openAttempts != 0 {
		t.Fatalf("open attempts = %d, want 0", openAttempts)
	}
}

func TestHandleMoveTargetFailedBeforeStart_ConsumesStaleClosedTarget(t *testing.T) {
	database := setupTestDB(t)

	src, err := CreateLaunch(database, &Launch{Status: LaunchStatusRunning, Provider: "vastai"})
	if err != nil {
		t.Fatalf("CreateLaunch source: %v", err)
	}
	dst, err := CreateLaunch(database, &Launch{Status: LaunchStatusFailed, Provider: "vastai"})
	if err != nil {
		t.Fatalf("CreateLaunch target: %v", err)
	}
	insertTestJob(t, database, 1205, "python train.py", "/tmp", StatusQueued)
	if err := SetJobLaunchID(database, 1205, src); err != nil {
		t.Fatalf("SetJobLaunchID source: %v", err)
	}
	intent, err := CreateMoveIntent(database, CreateMoveIntentParams{
		JobID:          1205,
		TargetKind:     MoveTargetNew,
		TargetLaunchID: &dst,
		TargetGPUName:  "A100",
		AttemptCount:   1,
		MaxAttempts:    4,
	})
	if err != nil {
		t.Fatalf("CreateMoveIntent: %v", err)
	}
	if err := TransferJobLaunchID(database, 1205, dst); err != nil {
		t.Fatalf("TransferJobLaunchID target: %v", err)
	}
	now := time.Now().Unix()
	if _, err := database.Exec(
		`UPDATE job_attempts SET status = ?, end_time = ?, cloud_outcome = ? WHERE job_id = ? AND launch_id = ? AND end_time IS NULL`,
		StatusCanceled, now, AttemptOutcomeOrphaned, 1205, dst,
	); err != nil {
		t.Fatalf("close target attempt: %v", err)
	}
	if _, err := CreateAttempt(database, 1205, "", &src, StatusQueued); err != nil {
		t.Fatalf("restore source attempt: %v", err)
	}

	transition, err := HandleMoveTargetFailedBeforeStart(database, 1205, dst, AttemptOutcomeOrphaned)
	if err != nil {
		t.Fatalf("HandleMoveTargetFailedBeforeStart: %v", err)
	}
	if !transition.Handled {
		t.Fatal("Handled = false, want true")
	}
	if !transition.Retryable || transition.Exhausted {
		t.Fatalf("transition retryable/exhausted = %t/%t, want true/false", transition.Retryable, transition.Exhausted)
	}
	gotIntent, err := GetMoveIntent(database, intent.ID)
	if err != nil {
		t.Fatalf("GetMoveIntent: %v", err)
	}
	if gotIntent.State != MoveIntentStateOpen {
		t.Fatalf("move intent state = %q, want open", gotIntent.State)
	}
	var openSource int
	if err := database.QueryRow(
		`SELECT COUNT(*) FROM job_attempts WHERE job_id = ? AND launch_id = ? AND end_time IS NULL`,
		1205, src,
	).Scan(&openSource); err != nil {
		t.Fatalf("count source attempts: %v", err)
	}
	if openSource != 1 {
		t.Fatalf("open source attempts = %d, want 1", openSource)
	}
}

func TestFailedMoveTargetMachineIDs_ReturnsNoStartFailures(t *testing.T) {
	database := setupTestDB(t)

	src, err := CreateLaunch(database, &Launch{Status: LaunchStatusRunning, Provider: "runpod"})
	if err != nil {
		t.Fatalf("CreateLaunch source: %v", err)
	}
	dstFailed, err := CreateLaunch(database, &Launch{
		Status:            LaunchStatusFailed,
		Provider:          "vastai",
		MachineID:         "machine-bad",
		TerminationReason: TerminationReasonInfraFailure,
	})
	if err != nil {
		t.Fatalf("CreateLaunch failed target: %v", err)
	}
	dstStarted, err := CreateLaunch(database, &Launch{
		Status:            LaunchStatusFailed,
		Provider:          "vastai",
		MachineID:         "machine-started",
		TerminationReason: TerminationReasonInfraFailure,
	})
	if err != nil {
		t.Fatalf("CreateLaunch started target: %v", err)
	}
	jobID := int64(1206)
	insertTestJob(t, database, jobID, "move target machines", "/tmp", StatusQueued)
	if err := SetJobLaunchID(database, jobID, src); err != nil {
		t.Fatalf("SetJobLaunchID source: %v", err)
	}
	intent, err := CreateMoveIntent(database, CreateMoveIntentParams{
		JobID:       jobID,
		TargetKind:  MoveTargetNew,
		MaxAttempts: 4,
	})
	if err != nil {
		t.Fatalf("CreateMoveIntent: %v", err)
	}
	if err := TransferJobLaunchID(database, jobID, dstFailed); err != nil {
		t.Fatalf("TransferJobLaunchID failed target: %v", err)
	}
	if _, err := database.Exec(
		`UPDATE job_attempts SET status = ?, end_time = ?, cloud_outcome = ? WHERE job_id = ? AND launch_id = ? AND end_time IS NULL`,
		StatusCanceled, time.Now().Unix(), AttemptOutcomeOrphaned, jobID, dstFailed,
	); err != nil {
		t.Fatalf("close failed target attempt: %v", err)
	}
	if err := SetJobLaunchID(database, jobID, src); err != nil {
		t.Fatalf("restore source: %v", err)
	}
	if err := TransferJobLaunchID(database, jobID, dstStarted); err != nil {
		t.Fatalf("TransferJobLaunchID started target: %v", err)
	}
	if _, err := database.Exec(
		`UPDATE job_attempts SET status = ?, start_time = ?, end_time = ?, cloud_outcome = ? WHERE job_id = ? AND launch_id = ? AND end_time IS NULL`,
		StatusCanceled, time.Now().Unix()-10, time.Now().Unix(), AttemptOutcomeOrphaned, jobID, dstStarted,
	); err != nil {
		t.Fatalf("close started target attempt: %v", err)
	}

	got, err := FailedMoveTargetMachineIDs(database, intent)
	if err != nil {
		t.Fatalf("FailedMoveTargetMachineIDs: %v", err)
	}
	if _, ok := got["vastai/machine-bad"]; !ok {
		t.Fatalf("machine-bad missing from failed machines: %#v", got)
	}
	if _, ok := got["vastai/machine-started"]; ok {
		t.Fatalf("started target should not be excluded as no-start failure: %#v", got)
	}
}

func TestFailedGPUAdmissionMachineIDs(t *testing.T) {
	database := setupTestDB(t)

	jobID, err := RecordQueuedWithGPU(database, "", "/tmp/project", "python train.py", "torch job", "l40s")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	badLaunch, err := CreateLaunch(database, &Launch{Status: LaunchStatusFailed, Provider: "vastai", MachineID: "bad-machine"})
	if err != nil {
		t.Fatalf("CreateLaunch bad: %v", err)
	}
	occupiedLaunch, err := CreateLaunch(database, &Launch{Status: LaunchStatusFailed, Provider: "vastai", MachineID: "occupied-machine"})
	if err != nil {
		t.Fatalf("CreateLaunch occupied: %v", err)
	}
	goodLaunch, err := CreateLaunch(database, &Launch{Status: LaunchStatusFailed, Provider: "vastai", MachineID: "good-machine"})
	if err != nil {
		t.Fatalf("CreateLaunch good: %v", err)
	}
	unclassifiedLaunch, err := CreateLaunch(database, &Launch{Status: LaunchStatusFailed, Provider: "vastai", MachineID: "unclassified-machine"})
	if err != nil {
		t.Fatalf("CreateLaunch unclassified: %v", err)
	}
	if _, err := CreateAttempt(database, jobID, "", &badLaunch, StatusFailed); err != nil {
		t.Fatalf("CreateAttempt bad: %v", err)
	}
	if _, err := database.Exec(
		`UPDATE job_attempts SET failure_reason = ? WHERE job_id = ? AND launch_id = ?`,
		FailureReasonInfraTorchPreflightFailed, jobID, badLaunch,
	); err != nil {
		t.Fatalf("mark bad preflight: %v", err)
	}
	if _, err := CreateAttempt(database, jobID, "", &occupiedLaunch, StatusFailed); err != nil {
		t.Fatalf("CreateAttempt occupied: %v", err)
	}
	if _, err := database.Exec(
		`UPDATE job_attempts SET failure_reason = ? WHERE job_id = ? AND launch_id = ?`,
		FailureReasonInfraGPUOccupied, jobID, occupiedLaunch,
	); err != nil {
		t.Fatalf("mark occupied preflight: %v", err)
	}
	if _, err := CreateAttempt(database, jobID, "", &goodLaunch, StatusFailed); err != nil {
		t.Fatalf("CreateAttempt good: %v", err)
	}
	if _, err := database.Exec(
		`UPDATE job_attempts SET failure_reason = ? WHERE job_id = ? AND launch_id = ?`,
		FailureReasonInfraCUDAHardwareFault, jobID, goodLaunch,
	); err != nil {
		t.Fatalf("mark good non-preflight failure: %v", err)
	}
	if _, err := CreateAttempt(database, jobID, "", &unclassifiedLaunch, StatusFailed); err != nil {
		t.Fatalf("CreateAttempt unclassified: %v", err)
	}
	if _, err := database.Exec(
		`UPDATE job_attempts SET failure_reason = ? WHERE job_id = ? AND launch_id = ?`,
		FailureReasonGPUPreflightFailed, jobID, unclassifiedLaunch,
	); err != nil {
		t.Fatalf("mark unclassified preflight: %v", err)
	}

	got, err := FailedGPUAdmissionMachineIDs(database, jobID)
	if err != nil {
		t.Fatalf("FailedGPUAdmissionMachineIDs: %v", err)
	}
	if _, ok := got["vastai/bad-machine"]; !ok {
		t.Fatalf("missing bad-machine exclusion: %#v", got)
	}
	if _, ok := got["vastai/occupied-machine"]; !ok {
		t.Fatalf("missing occupied-machine exclusion: %#v", got)
	}
	if _, ok := got["vastai/good-machine"]; ok {
		t.Fatalf("unexpected non-preflight machine exclusion: %#v", got)
	}
	if _, ok := got["vastai/unclassified-machine"]; ok {
		t.Fatalf("unexpected gpu_preflight_failed machine exclusion: %#v", got)
	}
}

func TestResetLaunchJobs_DoesNotRestoreConfirmedNoStartMoveTarget(t *testing.T) {
	database := setupTestDB(t)

	src, err := CreateLaunch(database, &Launch{Status: LaunchStatusRunning, Provider: "vastai"})
	if err != nil {
		t.Fatalf("CreateLaunch source: %v", err)
	}
	dst, err := CreateLaunch(database, &Launch{Status: LaunchStatusFailed, Provider: "vastai"})
	if err != nil {
		t.Fatalf("CreateLaunch target: %v", err)
	}
	insertTestJob(t, database, 1203, "python train.py", "/tmp", StatusQueued)
	if err := SetJobLaunchID(database, 1203, src); err != nil {
		t.Fatalf("SetJobLaunchID source: %v", err)
	}
	intent, err := CreateMoveIntent(database, CreateMoveIntentParams{
		JobID:          1203,
		TargetKind:     MoveTargetNew,
		TargetLaunchID: &dst,
		TargetGPUName:  "A100",
	})
	if err != nil {
		t.Fatalf("CreateMoveIntent: %v", err)
	}
	if err := TransferJobLaunchID(database, 1203, dst); err != nil {
		t.Fatalf("TransferJobLaunchID target: %v", err)
	}
	if err := ResolveMoveIntent(database, intent.ID, MoveIntentStateConfirmed, "new A100 instance"); err != nil {
		t.Fatalf("ResolveMoveIntent confirmed: %v", err)
	}

	if _, err := ResetLaunchJobs(database, dst, AttemptOutcomeOrphaned); err != nil {
		t.Fatalf("ResetLaunchJobs: %v", err)
	}
	job, err := GetJobByID(database, 1203)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job.LaunchID != nil {
		t.Fatalf("job launch_id = %v, want unplaced so autopilot can resubmit to live capacity", job.LaunchID)
	}
}

func TestResetLaunchJobs_DoesNotRestoreMoveTargetAfterJobStarted(t *testing.T) {
	database := setupTestDB(t)

	src, err := CreateLaunch(database, &Launch{Status: LaunchStatusRunning, Provider: "vastai"})
	if err != nil {
		t.Fatalf("CreateLaunch source: %v", err)
	}
	dst, err := CreateLaunch(database, &Launch{Status: LaunchStatusFailed, Provider: "vastai"})
	if err != nil {
		t.Fatalf("CreateLaunch target: %v", err)
	}
	insertTestJob(t, database, 1202, "python train.py", "/tmp", StatusQueued)
	if err := SetJobLaunchID(database, 1202, src); err != nil {
		t.Fatalf("SetJobLaunchID source: %v", err)
	}
	if _, err := CreateMoveIntent(database, CreateMoveIntentParams{
		JobID:          1202,
		TargetKind:     MoveTargetNew,
		TargetLaunchID: &dst,
		TargetGPUName:  "A100",
	}); err != nil {
		t.Fatalf("CreateMoveIntent: %v", err)
	}
	if err := TransferJobLaunchID(database, 1202, dst); err != nil {
		t.Fatalf("TransferJobLaunchID target: %v", err)
	}
	if _, err := database.Exec(
		`UPDATE job_attempts SET start_time = ? WHERE job_id = ? AND launch_id = ? AND end_time IS NULL`,
		time.Now().Unix(), 1202, dst,
	); err != nil {
		t.Fatalf("set start_time: %v", err)
	}

	if _, err := ResetLaunchJobs(database, dst, AttemptOutcomeOrphaned); err != nil {
		t.Fatalf("ResetLaunchJobs: %v", err)
	}
	job, err := GetJobByID(database, 1202)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job.LaunchID != nil {
		t.Fatalf("job launch_id = %v, want unplaced after started target failed", job.LaunchID)
	}
}

func TestResetLaunchJobs_ArchivesPreviousRun(t *testing.T) {
	t.Skip("job_runs archival removed")
}

func TestGetActiveLaunchJobCounts_OnlyCountsNonTerminalJobs(t *testing.T) {
	database := setupTestDB(t)

	instanceID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX 4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}

	for _, stmt := range []struct {
		id     int64
		status string
	}{
		{id: 1, status: StatusQueued},
		{id: 2, status: StatusRunning},
		{id: 3, status: StatusCompleted},
		{id: 4, status: StatusFailed},
	} {
		insertTestJob(t, database, stmt.id, "echo test", "/tmp", stmt.status, withLaunch(instanceID))
	}

	counts, err := GetActiveLaunchJobCounts(t.Context(), database, []int64{instanceID})
	if err != nil {
		t.Fatalf("GetActiveLaunchJobCounts: %v", err)
	}
	if counts[instanceID] != 2 {
		t.Fatalf("active count = %d, want 2", counts[instanceID])
	}
}

func TestGetActiveLaunchJobCounts_CanonicalTargetScope(t *testing.T) {
	database := setupTestDB(t)
	a, err := CreateLaunch(database, &Launch{Status: LaunchStatusRunning, Provider: "vastai"})
	if err != nil {
		t.Fatal(err)
	}
	b, err := CreateLaunch(database, &Launch{Status: LaunchStatusRunning, Provider: "runpod"})
	if err != nil {
		t.Fatal(err)
	}
	if err := SyncExecutionTargets(database); err != nil {
		t.Fatal(err)
	}
	var targetA, targetB int64
	for launchID, target := range map[int64]*int64{a: &targetA, b: &targetB} {
		if err := database.QueryRow(`SELECT id FROM execution_targets WHERE kind = 'rental_instance' AND launch_id = ?`, launchID).Scan(target); err != nil {
			t.Fatal(err)
		}
	}
	for id := int64(1); id <= 7; id++ {
		state := StatusQueued
		if id == 6 {
			state = StatusDraft
		}
		insertTestJob(t, database, id, "true", t.TempDir(), state, withLaunch(a))
	}
	for _, jobID := range []int64{1, 2} {
		if _, err := database.Exec(`UPDATE job_attempts SET target_id = ? WHERE job_id = ?`, targetA, jobID); err != nil {
			t.Fatal(err)
		}
	}
	// A historical A assignment must not count a job whose current attempt is B.
	now := time.Now().Unix()
	if _, err := database.Exec(`UPDATE job_attempts SET status = 'completed', end_time = ?, exit_code = 0 WHERE job_id = 3`, now); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`INSERT INTO job_attempts(job_id, attempt_number, target_id, status, queued_at) VALUES(3, 2, ?, 'queued', ?)`, targetB, now); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`UPDATE job_attempts SET launch_id = NULL WHERE job_id = 1`); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`UPDATE job_attempts SET target_id = NULL WHERE job_id = 4`); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`UPDATE jobs SET tombstoned = 1 WHERE id = 5`); err != nil {
		t.Fatal(err)
	}
	inventoryTarget, err := database.Exec(`INSERT INTO execution_targets(kind, host, status, created_at, updated_at) VALUES ('inventory_host', 'host-count-scope', 'ready', 1, 1)`)
	if err != nil {
		t.Fatal(err)
	}
	inventoryTargetID, err := inventoryTarget.LastInsertId()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`UPDATE job_attempts SET target_id = ?, launch_id = NULL, host = '' WHERE job_id = 7`, inventoryTargetID); err != nil {
		t.Fatal(err)
	}
	counts, err := GetActiveLaunchJobCounts(t.Context(), database, []int64{a, a})
	if err != nil {
		t.Fatal(err)
	}
	if len(counts) != 1 || counts[a] != 3 {
		t.Fatalf("counts=%v; want only launch %d with its three canonical/legacy assignments", counts, a)
	}
	counts, err = GetActiveLaunchJobCounts(t.Context(), database, nil)
	if err != nil || len(counts) != 0 {
		t.Fatalf("empty scope returned counts=%v error=%v", counts, err)
	}
}

func TestGetActiveLaunchJobCounts_CancellationIsUnknown(t *testing.T) {
	database := setupTestDB(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	counts, err := GetActiveLaunchJobCounts(ctx, database, []int64{1})
	if counts != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled count returned counts=%v error=%v; want unknown, not confirmed zero", counts, err)
	}
}

func TestRecordEmptyLaunchDestroyIntentWaitsForLastTerminalJob(t *testing.T) {
	database := setupTestDB(t)
	instanceID, err := CreateLaunch(database, &Launch{Status: LaunchStatusLaunching, Provider: "vastai"})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	jobIDs := make([]int64, 0, 2)
	for range 2 {
		jobID, err := RecordQueuedWithGPU(database, "", t.TempDir(), "echo test", "test", "")
		if err != nil {
			t.Fatalf("RecordQueuedWithGPU: %v", err)
		}
		if err := SetJobLaunchID(database, jobID, instanceID); err != nil {
			t.Fatalf("SetJobLaunchID: %v", err)
		}
		jobIDs = append(jobIDs, jobID)
	}

	if err := UpdateStatusAndLastSynced(database, jobIDs[0], StatusKilled); err != nil {
		t.Fatalf("kill first job: %v", err)
	}
	if _, requested, err := RecordEmptyLaunchDestroyIntent(database, instanceID, LaunchStatusCancelled, TerminationReasonCancelled, "all jobs stopped"); err != nil || requested {
		t.Fatalf("intent with one queued job = (requested=%v, err=%v), want false, nil", requested, err)
	}

	if err := UpdateStatusAndLastSynced(database, jobIDs[1], StatusKilled); err != nil {
		t.Fatalf("kill second job: %v", err)
	}
	intent, requested, err := RecordEmptyLaunchDestroyIntent(database, instanceID, LaunchStatusCancelled, TerminationReasonCancelled, "all jobs stopped")
	if err != nil || !requested || intent == nil {
		t.Fatalf("intent after last kill = (%+v, %v, %v), want marker, true, nil", intent, requested, err)
	}
	launch, err := GetLaunch(database, instanceID)
	if err != nil {
		t.Fatalf("GetLaunch: %v", err)
	}
	if !launch.HasActiveTerminationIntent() {
		t.Fatalf("launch termination intent = %+v, want active", launch.TerminationIntent)
	}

	newJobID, err := RecordQueuedWithGPU(database, "", t.TempDir(), "echo late", "late", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU(late): %v", err)
	}
	if err := SetJobLaunchID(database, newJobID, instanceID); !errors.Is(err, ErrLaunchNotAcceptingJobs) {
		t.Fatalf("late SetJobLaunchID error = %v, want ErrLaunchNotAcceptingJobs", err)
	}
}

func TestRecordEmptyLaunchDestroyIntentDoesNotCancelJoblessProbe(t *testing.T) {
	database := setupTestDB(t)
	instanceID, err := CreateLaunch(database, &Launch{Status: LaunchStatusLaunching, Provider: "vastai"})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if _, requested, err := RecordEmptyLaunchDestroyIntent(database, instanceID, LaunchStatusCancelled, TerminationReasonCancelled, "all jobs stopped"); err != nil || requested {
		t.Fatalf("jobless intent = (requested=%v, err=%v), want false, nil", requested, err)
	}
}

func TestSetJobLaunchIDFailsClosedOnMalformedTerminationIntent(t *testing.T) {
	database := setupTestDB(t)
	instanceID, err := CreateLaunch(database, &Launch{Status: LaunchStatusLaunching, Provider: "vastai"})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if _, err := database.Exec(`UPDATE launches SET termination_intent_json = '{' WHERE id = ?`, instanceID); err != nil {
		t.Fatalf("write malformed termination intent: %v", err)
	}
	jobID, err := RecordQueuedWithGPU(database, "", t.TempDir(), "echo test", "test", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	if err := SetJobLaunchID(database, jobID, instanceID); err == nil || !strings.Contains(err.Error(), "decode launch") {
		t.Fatalf("SetJobLaunchID error = %v, want malformed intent rejection", err)
	}
}

func TestNormalizeTerminalLaunchJobs_FailedInstanceOrphansRunningJobs(t *testing.T) {
	database := setupTestDB(t)

	instanceID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX 4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := UpdateLaunchStatus(database, instanceID, LaunchStatusFailed, TerminationReasonProviderFailure); err != nil {
		t.Fatalf("UpdateLaunchStatus: %v", err)
	}

	insertTestJob(t, database, 1, "echo running", "/tmp", StatusRunning, withLaunch(instanceID))

	n, err := NormalizeTerminalLaunchJobs(database, instanceID)
	if err != nil {
		t.Fatalf("NormalizeTerminalLaunchJobs: %v", err)
	}
	if n != 1 {
		t.Fatalf("NormalizeTerminalLaunchJobs reset %d jobs, want 1", n)
	}

	job, err := GetJobByID(database, 1)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job.Status != StatusQueued {
		t.Fatalf("job status = %q, want %q", job.Status, StatusQueued)
	}

	outcomes, err := GetAttemptOutcomesByLaunch(database, instanceID)
	if err != nil {
		t.Fatalf("GetAttemptOutcomesByLaunch: %v", err)
	}
	if outcomes[1] != AttemptOutcomeOrphaned {
		t.Fatalf("attempt outcome = %q, want %q", outcomes[1], AttemptOutcomeOrphaned)
	}
}

func TestNormalizeTerminalLaunchJobs_RequeuesPrewarmFailedJobOnInfraFailure(t *testing.T) {
	database := setupTestDB(t)

	instanceID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX 4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := UpdateLaunchStatus(database, instanceID, LaunchStatusFailed, TerminationReasonInfraFailure); err != nil {
		t.Fatalf("UpdateLaunchStatus: %v", err)
	}

	insertTestJob(t, database, 1, "python train.py", "/tmp/project", StatusFailed,
		withLaunch(instanceID),
		withExitCode(1),
		withFailureReason(FailureReasonInfraPrewarmDownloadFailed))

	n, err := NormalizeTerminalLaunchJobs(database, instanceID)
	if err != nil {
		t.Fatalf("NormalizeTerminalLaunchJobs: %v", err)
	}
	if n != 1 {
		t.Fatalf("NormalizeTerminalLaunchJobs reset %d jobs, want 1", n)
	}

	job, err := GetJobByID(database, 1)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job.Status != StatusQueued {
		t.Fatalf("job status = %q, want %q", job.Status, StatusQueued)
	}
	if job.LaunchID != nil {
		t.Fatalf("job launch_id = %v, want nil after requeue", *job.LaunchID)
	}

	attempts, err := ListAttempts(database, 1)
	if err != nil {
		t.Fatalf("ListAttempts: %v", err)
	}
	if len(attempts) != 2 {
		t.Fatalf("attempt count = %d, want 2: %#v", len(attempts), attempts)
	}
	if attempts[0].Status != StatusQueued || attempts[0].LaunchID != nil {
		t.Fatalf("latest attempt = %+v, want queued unplaced retry", attempts[0])
	}
	if attempts[1].Status != StatusFailed || attempts[1].FailureReason != FailureReasonInfraPrewarmDownloadFailed {
		t.Fatalf("prior attempt = %+v, want preserved prewarm failure", attempts[1])
	}
}

func TestNormalizeTerminalLaunchJobs_RequeuesCUDAHardwareFaultOnInfraFailure(t *testing.T) {
	database := setupTestDB(t)

	instanceID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX 4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := UpdateLaunchStatus(database, instanceID, LaunchStatusFailed, TerminationReasonInfraFailure); err != nil {
		t.Fatalf("UpdateLaunchStatus: %v", err)
	}

	insertTestJob(t, database, 1, "python train.py", "/tmp/project", StatusFailed,
		withLaunch(instanceID),
		withExitCode(1),
		withFailureReason(FailureReasonInfraCUDAHardwareFault))

	n, err := NormalizeTerminalLaunchJobs(database, instanceID)
	if err != nil {
		t.Fatalf("NormalizeTerminalLaunchJobs: %v", err)
	}
	if n != 1 {
		t.Fatalf("NormalizeTerminalLaunchJobs reset %d jobs, want 1", n)
	}

	attempts, err := ListAttempts(database, 1)
	if err != nil {
		t.Fatalf("ListAttempts: %v", err)
	}
	if len(attempts) != 2 {
		t.Fatalf("attempt count = %d, want 2: %#v", len(attempts), attempts)
	}
	if attempts[0].Status != StatusQueued || attempts[0].LaunchID != nil {
		t.Fatalf("latest attempt = %+v, want queued unplaced retry", attempts[0])
	}
	if attempts[1].Status != StatusFailed || attempts[1].FailureReason != FailureReasonInfraCUDAHardwareFault {
		t.Fatalf("prior attempt = %+v, want preserved CUDA hardware fault", attempts[1])
	}
}

func TestNormalizeTerminalLaunchJobs_RequeuesTorchPreflightOnInfraFailure(t *testing.T) {
	database := setupTestDB(t)

	instanceID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "L40S",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := UpdateLaunchStatus(database, instanceID, LaunchStatusFailed, TerminationReasonInfraFailure); err != nil {
		t.Fatalf("UpdateLaunchStatus: %v", err)
	}

	insertTestJob(t, database, 1, "python train.py", "/tmp/project", StatusFailed,
		withLaunch(instanceID),
		withExitCode(1),
		withFailureReason(FailureReasonInfraTorchPreflightFailed))

	n, err := NormalizeTerminalLaunchJobs(database, instanceID)
	if err != nil {
		t.Fatalf("NormalizeTerminalLaunchJobs: %v", err)
	}
	if n != 1 {
		t.Fatalf("NormalizeTerminalLaunchJobs reset %d jobs, want 1", n)
	}

	attempts, err := ListAttempts(database, 1)
	if err != nil {
		t.Fatalf("ListAttempts: %v", err)
	}
	if len(attempts) != 2 {
		t.Fatalf("attempt count = %d, want 2: %#v", len(attempts), attempts)
	}
	if attempts[0].Status != StatusQueued || attempts[0].LaunchID != nil {
		t.Fatalf("latest attempt = %+v, want queued unplaced retry", attempts[0])
	}
	if attempts[1].Status != StatusFailed || attempts[1].FailureReason != FailureReasonInfraTorchPreflightFailed {
		t.Fatalf("prior attempt = %+v, want preserved torch preflight failure", attempts[1])
	}
}

func TestNormalizeTerminalLaunchJobs_DoesNotAutoRequeueInfraFailureOverBudget(t *testing.T) {
	database := setupTestDB(t)

	instanceID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX 4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := UpdateLaunchStatus(database, instanceID, LaunchStatusFailed, TerminationReasonInfraFailure); err != nil {
		t.Fatalf("UpdateLaunchStatus: %v", err)
	}

	insertTestJob(t, database, 1, "python train.py", "/tmp/project", StatusFailed,
		withLaunch(instanceID),
		withExitCode(1),
		withFailureReason(FailureReasonInfraCUDAHardwareFault))
	now := time.Now().Unix()
	currentLaunch := instanceID
	for attempt := 2; attempt <= AutoRequeueMaxInfraFailureAttempts; attempt++ {
		retryLaunch, err := CreateLaunch(database, &Launch{
			Status:   LaunchStatusRunning,
			Provider: "vastai",
			GPUSpec:  "RTX 4090",
		})
		if err != nil {
			t.Fatalf("CreateLaunch retry %d: %v", attempt, err)
		}
		if err := UpdateLaunchStatus(database, retryLaunch, LaunchStatusFailed, TerminationReasonInfraFailure); err != nil {
			t.Fatalf("UpdateLaunchStatus retry %d: %v", attempt, err)
		}
		if _, err := database.Exec(`
			INSERT INTO job_attempts (job_id, attempt_number, launch_id, status, queued_at, start_time, end_time, exit_code, failure_reason)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			1, attempt, retryLaunch, StatusFailed, now-20, now-10, now, 1, FailureReasonInfraCUDAHardwareFault); err != nil {
			t.Fatalf("insert repeated infra attempt %d: %v", attempt, err)
		}
		currentLaunch = retryLaunch
	}

	n, err := NormalizeTerminalLaunchJobs(database, currentLaunch)
	if err != nil {
		t.Fatalf("NormalizeTerminalLaunchJobs: %v", err)
	}
	if n != 0 {
		t.Fatalf("NormalizeTerminalLaunchJobs reset %d jobs, want 0", n)
	}

	job, err := GetJobByID(database, 1)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job.Status != StatusFailed {
		t.Fatalf("job status = %q, want %q", job.Status, StatusFailed)
	}
	attempts, err := ListAttempts(database, 1)
	if err != nil {
		t.Fatalf("ListAttempts: %v", err)
	}
	if len(attempts) != AutoRequeueMaxInfraFailureAttempts {
		t.Fatalf("attempt count = %d, want %d", len(attempts), AutoRequeueMaxInfraFailureAttempts)
	}
}

func TestNormalizeTerminalLaunchJobs_CappedTorchFailuresPreserveLaterOutcome(t *testing.T) {
	database := setupTestDB(t)

	instanceID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "L40S",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := UpdateLaunchStatus(database, instanceID, LaunchStatusFailed, TerminationReasonInfraFailure); err != nil {
		t.Fatalf("UpdateLaunchStatus: %v", err)
	}

	insertTestJob(t, database, 1, "python train.py", "/tmp/project", StatusFailed,
		withLaunch(instanceID),
		withExitCode(1),
		withFailureReason(FailureReasonInfraTorchPreflightFailed))
	now := time.Now().Unix()
	currentLaunch := instanceID
	for attempt := 2; attempt <= AutoRequeueMaxInfraFailureAttempts; attempt++ {
		retryLaunch, err := CreateLaunch(database, &Launch{
			Status:   LaunchStatusRunning,
			Provider: "vastai",
			GPUSpec:  "L40S",
		})
		if err != nil {
			t.Fatalf("CreateLaunch retry %d: %v", attempt, err)
		}
		if err := UpdateLaunchStatus(database, retryLaunch, LaunchStatusFailed, TerminationReasonInfraFailure); err != nil {
			t.Fatalf("UpdateLaunchStatus retry %d: %v", attempt, err)
		}
		if _, err := database.Exec(`
			INSERT INTO job_attempts (job_id, attempt_number, launch_id, status, queued_at, start_time, end_time, exit_code, failure_reason)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			1, attempt, retryLaunch, StatusFailed, now-20, now-10, now, 1, FailureReasonInfraTorchPreflightFailed); err != nil {
			t.Fatalf("insert repeated torch preflight attempt %d: %v", attempt, err)
		}
		currentLaunch = retryLaunch
	}

	n, err := NormalizeTerminalLaunchJobs(database, currentLaunch)
	if err != nil {
		t.Fatalf("NormalizeTerminalLaunchJobs: %v", err)
	}
	if n != 0 {
		t.Fatalf("NormalizeTerminalLaunchJobs reset %d jobs, want 0", n)
	}
	job, err := GetJobByID(database, 1)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job.Status != StatusFailed {
		t.Fatalf("job status = %q, want failed", job.Status)
	}
	var attempts int
	if err := database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE job_id = 1`).Scan(&attempts); err != nil {
		t.Fatal(err)
	}
	if attempts != AutoRequeueMaxInfraFailureAttempts {
		t.Fatalf("retry cap changed physical history: attempts=%d", attempts)
	}
	laterLaunch, err := CreateLaunch(database, &Launch{Status: LaunchStatusFailed, Provider: "runpod"})
	if err != nil {
		t.Fatal(err)
	}
	const userError = "scientific apparatus rejected its input"
	if _, err := database.Exec(`
		INSERT INTO job_attempts(job_id, attempt_number, launch_id, status, queued_at, start_time, end_time, exit_code, failure_reason, error_message)
		VALUES(1, ?, ?, ?, ?, ?, ?, 1, 'user_error', ?)`,
		AutoRequeueMaxInfraFailureAttempts+1, laterLaunch, StatusFailed, now, now+1, now+2, userError); err != nil {
		t.Fatal(err)
	}
	if _, err := NormalizeTerminalLaunchJobs(database, currentLaunch); err != nil {
		t.Fatal(err)
	}
	job, err = GetJobByID(database, 1)
	if err != nil {
		t.Fatal(err)
	}
	if job.Status != StatusFailed || job.FailureReason != "user_error" || job.ErrorMessage != userError {
		t.Fatalf("old infrastructure history overwrote the later scientific outcome: %+v", job)
	}
}

func TestNormalizeTerminalLaunchJobs_DoesNotRequeuePrewarmFailedJobOnJobFailure(t *testing.T) {
	database := setupTestDB(t)

	instanceID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX 4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := UpdateLaunchStatus(database, instanceID, LaunchStatusFailed, TerminationReasonJobFailure); err != nil {
		t.Fatalf("UpdateLaunchStatus: %v", err)
	}

	insertTestJob(t, database, 1, "python train.py", "/tmp/project", StatusFailed,
		withLaunch(instanceID),
		withExitCode(1),
		withFailureReason(FailureReasonInfraPrewarmDownloadFailed))

	n, err := NormalizeTerminalLaunchJobs(database, instanceID)
	if err != nil {
		t.Fatalf("NormalizeTerminalLaunchJobs: %v", err)
	}
	if n != 0 {
		t.Fatalf("NormalizeTerminalLaunchJobs reset %d jobs, want 0", n)
	}

	job, err := GetJobByID(database, 1)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job.Status != StatusFailed {
		t.Fatalf("job status = %q, want %q", job.Status, StatusFailed)
	}
}

func TestNormalizeTerminalLaunchJobs_JobFailureClosesAttemptsAsFailed(t *testing.T) {
	database := setupTestDB(t)

	instanceID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX 4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := UpdateLaunchStatus(database, instanceID, LaunchStatusFailed, TerminationReasonJobFailure); err != nil {
		t.Fatalf("UpdateLaunchStatus: %v", err)
	}

	insertTestJob(t, database, 1, "echo running", "/tmp", StatusRunning, withLaunch(instanceID))

	n, err := NormalizeTerminalLaunchJobs(database, instanceID)
	if err != nil {
		t.Fatalf("NormalizeTerminalLaunchJobs: %v", err)
	}
	if n != 0 {
		t.Fatalf("NormalizeTerminalLaunchJobs reset %d jobs, want 0", n)
	}

	job, err := GetJobByID(database, 1)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job.Status != StatusFailed {
		t.Fatalf("job status = %q, want %q", job.Status, StatusFailed)
	}
	if job.LaunchID == nil || *job.LaunchID != instanceID {
		t.Fatalf("job launch_id = %v, want %d", job.LaunchID, instanceID)
	}

	outcomes, err := GetAttemptOutcomesByLaunch(database, instanceID)
	if err != nil {
		t.Fatalf("GetAttemptOutcomesByLaunch: %v", err)
	}
	if outcomes[1] != AttemptOutcomeFailed {
		t.Fatalf("attempt outcome = %q, want %q", outcomes[1], AttemptOutcomeFailed)
	}
}

func TestResetJobsOnTerminalLaunches_SkipsCompletedInstances(t *testing.T) {
	database := setupTestDB(t)

	completedID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusCompleted,
		Provider: "vastai",
		GPUSpec:  "RTX 4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch(completed): %v", err)
	}
	failedID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusFailed,
		Provider: "vastai",
		GPUSpec:  "RTX 4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch(failed): %v", err)
	}

	for _, tc := range []struct {
		jobID      int64
		instanceID int64
	}{
		{jobID: 1, instanceID: completedID},
		{jobID: 2, instanceID: failedID},
	} {
		insertTestJob(t, database, tc.jobID, "echo test", "/tmp", StatusRunning, withLaunch(tc.instanceID))
	}

	resetMap, err := ResetJobsOnTerminalLaunches(database)
	if err != nil {
		t.Fatalf("ResetJobsOnTerminalLaunches: %v", err)
	}
	if len(resetMap) != 1 {
		t.Fatalf("ResetJobsOnTerminalLaunches reset %d jobs, want 1", len(resetMap))
	}
	if instID, ok := resetMap[2]; !ok {
		t.Fatalf("resetMap missing job 2")
	} else if instID != failedID {
		t.Fatalf("resetMap[2] = %d, want %d (failedID)", instID, failedID)
	}

	completedJob, err := GetJobByID(database, 1)
	if err != nil {
		t.Fatalf("GetJobByID(completed): %v", err)
	}
	if completedJob.Status != StatusRunning {
		t.Fatalf("completed-instance job status = %q, want %q", completedJob.Status, StatusRunning)
	}

	failedJob, err := GetJobByID(database, 2)
	if err != nil {
		t.Fatalf("GetJobByID(failed): %v", err)
	}
	if failedJob.Status != StatusQueued {
		t.Fatalf("failed-instance job status = %q, want %q", failedJob.Status, StatusQueued)
	}
}

// TestResetJobsOnTerminalLaunches_ConvergesOnClosedAttempts reproduces the
// non-convergent repair loop: a job whose latest attempt is already closed
// without a decisive record (no exit code, non-terminal status, stale
// cloud_outcome) derives 'orphaned' while its launch is failed, and a repair
// that only updates open attempts never changes anything — the job is
// re-selected by every subsequent repair pass. After one repair pass the job
// must converge (requeued or terminal) and a second pass must find nothing.
func TestResetJobsOnTerminalLaunches_ConvergesOnClosedAttempts(t *testing.T) {
	database := setupTestDB(t)

	// Job 1 (wj889 shape): retryable infra failure, attempt closed as 'dead'
	// with a stale cloud_outcome that neither detaches nor decides.
	infraLaunch, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX 4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch(infra): %v", err)
	}
	if err := UpdateLaunchStatus(database, infraLaunch, LaunchStatusFailed, TerminationReasonInfraFailure); err != nil {
		t.Fatalf("UpdateLaunchStatus(infra): %v", err)
	}
	insertTestJob(t, database, 1, "echo test", "/tmp", StatusDead, withLaunch(infraLaunch))
	if _, err := database.Exec(
		`UPDATE job_attempts SET cloud_outcome = ? WHERE job_id = 1`, AttemptOutcomeFailed); err != nil {
		t.Fatalf("stamp stale cloud_outcome: %v", err)
	}
	if _, err := database.Exec(
		`UPDATE jobs SET requested_status = ? WHERE id = 1`, StatusQueued); err != nil {
		t.Fatalf("set requested_status: %v", err)
	}

	// Job 2 (wj1788 shape): non-retryable launch failure (weft_bug), attempt
	// closed as 'canceled' with a garbage cloud_outcome, no requested_status.
	bugLaunch, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX 4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch(bug): %v", err)
	}
	if err := UpdateLaunchStatus(database, bugLaunch, LaunchStatusFailed, TerminationReasonWeftBug); err != nil {
		t.Fatalf("UpdateLaunchStatus(bug): %v", err)
	}
	insertTestJob(t, database, 2, "echo test", "/tmp", StatusCanceled, withLaunch(bugLaunch))
	if _, err := database.Exec(
		`UPDATE job_attempts SET cloud_outcome = ?, start_time = NULL WHERE job_id = 2`, AttemptOutcomeCompleted); err != nil {
		t.Fatalf("stamp garbage cloud_outcome: %v", err)
	}
	if _, err := database.Exec(
		`UPDATE jobs SET requested_status = NULL WHERE id = 2`); err != nil {
		t.Fatalf("clear requested_status: %v", err)
	}

	// Both jobs must derive non-terminal 'orphaned' before the repair.
	for _, id := range []int64{1, 2} {
		job, err := GetJobByID(database, id)
		if err != nil {
			t.Fatalf("GetJobByID(%d): %v", id, err)
		}
		if job.Status != "orphaned" {
			t.Fatalf("pre-repair job %d status = %q, want %q", id, job.Status, "orphaned")
		}
	}

	if _, err := ResetJobsOnTerminalLaunches(database); err != nil {
		t.Fatalf("ResetJobsOnTerminalLaunches: %v", err)
	}

	// Retryable infra failure → requeued.
	job1, err := GetJobByID(database, 1)
	if err != nil {
		t.Fatalf("GetJobByID(1): %v", err)
	}
	if job1.Status != StatusQueued {
		t.Fatalf("post-repair job 1 status = %q, want %q", job1.Status, StatusQueued)
	}
	// Non-retryable weft_bug → terminal failed.
	job2, err := GetJobByID(database, 2)
	if err != nil {
		t.Fatalf("GetJobByID(2): %v", err)
	}
	if job2.Status != StatusFailed {
		t.Fatalf("post-repair job 2 status = %q, want %q", job2.Status, StatusFailed)
	}

	// Convergence: a second repair pass must find no candidates.
	resetMap, err := ResetJobsOnTerminalLaunches(database)
	if err != nil {
		t.Fatalf("ResetJobsOnTerminalLaunches (second pass): %v", err)
	}
	if len(resetMap) != 0 {
		t.Fatalf("second repair pass reset %d jobs, want 0 (repair did not converge)", len(resetMap))
	}
}

func TestResetJobsOnTerminalLaunches_JobFailureDoesNotMarkForRelaunch(t *testing.T) {
	database := setupTestDB(t)

	instanceID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX 4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := UpdateLaunchStatus(database, instanceID, LaunchStatusFailed, TerminationReasonJobFailure); err != nil {
		t.Fatalf("UpdateLaunchStatus: %v", err)
	}

	insertTestJob(t, database, 1, "echo test", "/tmp", StatusRunning, withLaunch(instanceID))

	resetMap, err := ResetJobsOnTerminalLaunches(database)
	if err != nil {
		t.Fatalf("ResetJobsOnTerminalLaunches: %v", err)
	}
	if len(resetMap) != 0 {
		t.Fatalf("ResetJobsOnTerminalLaunches reset %d jobs, want 0", len(resetMap))
	}

	job, err := GetJobByID(database, 1)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job.Status != StatusFailed {
		t.Fatalf("job status = %q, want %q", job.Status, StatusFailed)
	}

	outcomes, err := GetAttemptOutcomesByLaunch(database, instanceID)
	if err != nil {
		t.Fatalf("GetAttemptOutcomesByLaunch: %v", err)
	}
	if outcomes[1] != AttemptOutcomeFailed {
		t.Fatalf("attempt outcome = %q, want %q", outcomes[1], AttemptOutcomeFailed)
	}
}

func TestIsRetryableTermination(t *testing.T) {
	tests := []struct {
		name   string
		ci     *Launch
		expect bool
	}{
		{"nil instance", nil, false},
		{"running instance", &Launch{Status: LaunchStatusRunning}, false},
		{"completed", &Launch{Status: LaunchStatusCompleted}, false},
		{"canceled", &Launch{Status: LaunchStatusCancelled}, false},
		{"provider failure", &Launch{Status: LaunchStatusFailed, TerminationReason: TerminationReasonProviderFailure}, true},
		{"infra failure", &Launch{Status: LaunchStatusFailed, TerminationReason: TerminationReasonInfraFailure}, true},
		{"failed to launch (empty reason)", &Launch{Status: LaunchStatusFailed, TerminationReason: ""}, true},
		{"job failure", &Launch{Status: LaunchStatusFailed, TerminationReason: TerminationReasonJobFailure}, false},
		{"disk full", &Launch{Status: LaunchStatusFailed, TerminationReason: TerminationReasonDiskFull}, false},
		{"canceled reason", &Launch{Status: LaunchStatusFailed, TerminationReason: TerminationReasonCancelled}, false},
		{"preempted", &Launch{Status: LaunchStatusFailed, TerminationReason: TerminationReasonPreempted}, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := IsRetryableTermination(tt.ci)
			if got != tt.expect {
				t.Errorf("IsRetryableTermination() = %v, want %v", got, tt.expect)
			}
		})
	}
}

func TestCountLaunchAttemptsInCampaign(t *testing.T) {
	database := setupTestDB(t)

	// Create two campaigns (simulating two separate `launch` commands)
	campaign1ID, err := CreateCampaign(database, &Campaign{Status: CampaignStatusRunning})
	if err != nil {
		t.Fatalf("create campaign 1: %v", err)
	}
	campaign2ID, err := CreateCampaign(database, &Campaign{Status: CampaignStatusRunning})
	if err != nil {
		t.Fatalf("create campaign 2: %v", err)
	}

	// Create a job
	jobID, err := RecordQueuedWithGPU(database, "", "/tmp/project", "python train.py", "training", "")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}

	// Launch in campaign 1 (completes successfully)
	inst1ID, err := CreateLaunch(database, &Launch{
		Status:     LaunchStatusCompleted,
		Provider:   "vastai",
		GPUSpec:    "RTX_3090",
		CampaignID: &campaign1ID,
	})
	if err != nil {
		t.Fatalf("create instance 1: %v", err)
	}
	if err := SetJobLaunchID(database, jobID, inst1ID); err != nil {
		t.Fatalf("set job launch 1: %v", err)
	}

	// Launch in campaign 2 (fails, orphaned)
	inst2ID, err := CreateLaunch(database, &Launch{
		Status:     LaunchStatusFailed,
		Provider:   "vastai",
		GPUSpec:    "RTX_3090",
		CampaignID: &campaign2ID,
	})
	if err != nil {
		t.Fatalf("create instance 2: %v", err)
	}
	if _, err := CreateAttempt(database, jobID, "", nil, StatusQueued); err != nil {
		t.Fatalf("create attempt 2: %v", err)
	}
	if err := SetJobLaunchID(database, jobID, inst2ID); err != nil {
		t.Fatalf("set job launch 2: %v", err)
	}

	// Superseded attempts are excluded from retry-budget counting.
	// The first campaign attempt is superseded by the second launch chain.
	total, err := CountLaunchAttempts(database, jobID)
	if err != nil {
		t.Fatalf("count all attempts: %v", err)
	}
	if total != 1 {
		t.Errorf("CountLaunchAttempts = %d, want 1", total)
	}

	// Campaign-scoped counts exclude superseded attempts as well.
	count1, err := CountLaunchAttemptsInCampaign(database, jobID, campaign1ID)
	if err != nil {
		t.Fatalf("count campaign 1 attempts: %v", err)
	}
	if count1 != 0 {
		t.Errorf("CountLaunchAttemptsInCampaign(campaign1) = %d, want 0", count1)
	}

	count2, err := CountLaunchAttemptsInCampaign(database, jobID, campaign2ID)
	if err != nil {
		t.Fatalf("count campaign 2 attempts: %v", err)
	}
	if count2 != 1 {
		t.Errorf("CountLaunchAttemptsInCampaign(campaign2) = %d, want 1", count2)
	}
}

func TestRefineInstanceTerminationReason_DiskFull(t *testing.T) {
	database := setupTestDB(t)

	instanceID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX 4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := UpdateLaunchStatus(database, instanceID, LaunchStatusFailed, TerminationReasonJobFailure); err != nil {
		t.Fatalf("UpdateLaunchStatus: %v", err)
	}

	insertTestJob(t, database, 1, "python train.py", "/tmp", StatusFailed,
		withLaunch(instanceID), withFailureReason(TerminationReasonDiskFull))

	if err := RefineInstanceTerminationReason(database, instanceID); err != nil {
		t.Fatalf("RefineInstanceTerminationReason: %v", err)
	}

	ci, err := GetLaunch(database, instanceID)
	if err != nil {
		t.Fatalf("GetLaunch: %v", err)
	}
	if ci.TerminationReason != TerminationReasonDiskFull {
		t.Fatalf("termination reason = %q, want %q", ci.TerminationReason, TerminationReasonDiskFull)
	}
}

func TestRefineInstanceTerminationReason_OnlyRefinesJobFailure(t *testing.T) {
	database := setupTestDB(t)

	instanceID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX 4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := UpdateLaunchStatus(database, instanceID, LaunchStatusFailed, TerminationReasonInfraFailure); err != nil {
		t.Fatalf("UpdateLaunchStatus: %v", err)
	}

	insertTestJob(t, database, 1, "python train.py", "/tmp", StatusFailed,
		withLaunch(instanceID), withFailureReason(TerminationReasonDiskFull))

	if err := RefineInstanceTerminationReason(database, instanceID); err != nil {
		t.Fatalf("RefineInstanceTerminationReason: %v", err)
	}

	ci, err := GetLaunch(database, instanceID)
	if err != nil {
		t.Fatalf("GetLaunch: %v", err)
	}
	if ci.TerminationReason != TerminationReasonInfraFailure {
		t.Fatalf("termination reason = %q, want %q", ci.TerminationReason, TerminationReasonInfraFailure)
	}
}

func TestRefineInstanceTerminationReason_UsesHistoricalAttempts(t *testing.T) {
	database := setupTestDB(t)

	instanceID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX 4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := UpdateLaunchStatus(database, instanceID, LaunchStatusFailed, TerminationReasonJobFailure); err != nil {
		t.Fatalf("UpdateLaunchStatus: %v", err)
	}

	insertTestJob(t, database, 1, "python train.py", "/tmp", StatusQueued)
	if err := SetJobLaunchID(database, 1, instanceID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	// Simulate the job running and failing with disk-full
	if err := CloseAttempt(database, 1, StatusFailed, nil, 1000); err != nil {
		t.Fatalf("CloseAttempt: %v", err)
	}
	database.Exec(`UPDATE job_attempts SET failure_reason = ? WHERE id = (
		SELECT id FROM job_attempts WHERE job_id = 1 ORDER BY attempt_number DESC LIMIT 1
	)`, TerminationReasonDiskFull)

	if err := RefineInstanceTerminationReason(database, instanceID); err != nil {
		t.Fatalf("RefineInstanceTerminationReason: %v", err)
	}

	ci, err := GetLaunch(database, instanceID)
	if err != nil {
		t.Fatalf("GetLaunch: %v", err)
	}
	if ci.TerminationReason != TerminationReasonDiskFull {
		t.Fatalf("termination reason = %q, want %q", ci.TerminationReason, TerminationReasonDiskFull)
	}
}

func TestLaunchLiveState(t *testing.T) {
	database := setupTestDB(t)

	// Get returns nil for nonexistent row
	got, err := GetLaunchLiveState(database, 999)
	if err != nil {
		t.Fatalf("GetLaunchLiveState: %v", err)
	}
	if got != nil {
		t.Fatalf("expected nil, got %+v", got)
	}

	// Create a launch to reference
	ci := &Launch{Status: LaunchStatusRunning, Provider: "vastai", GPUSpec: "RTX3090"}
	instanceID, err := CreateLaunch(database, ci)
	if err != nil {
		t.Fatalf("InsertLaunch: %v", err)
	}

	// Upsert and read back
	state := LaunchLiveState{
		LaunchID:         instanceID,
		InstancePhase:    "running:42",
		HeartbeatJSON:    `{"ts":1234}`,
		HeartbeatTS:      1234,
		JobProgressPct:   75,
		JobProgressID:    42,
		JobProgressPhase: 3,
		AgentVersion:     "abc123",
		AgentProtocol:    7,
	}
	if _, err := UpsertLaunchLiveState(database, state); err != nil {
		t.Fatalf("UpsertLaunchLiveState: %v", err)
	}

	got, err = GetLaunchLiveState(database, instanceID)
	if err != nil {
		t.Fatalf("GetLaunchLiveState: %v", err)
	}
	if got == nil {
		t.Fatal("expected non-nil")
	}
	if got.InstancePhase != "running:42" {
		t.Errorf("phase = %q, want %q", got.InstancePhase, "running:42")
	}
	if got.JobProgressPct != 75 {
		t.Errorf("progress = %d, want 75", got.JobProgressPct)
	}
	if got.JobProgressPhase != 3 {
		t.Errorf("progress_phase = %d, want 3", got.JobProgressPhase)
	}
	if got.AgentVersion != "abc123" {
		t.Errorf("agent_version = %q, want %q", got.AgentVersion, "abc123")
	}
	if got.AgentProtocol != 7 {
		t.Errorf("agent_protocol = %d, want 7", got.AgentProtocol)
	}
	if got.JobProgressChangedAt == nil {
		t.Fatal("structured progress timestamp was not recorded")
	}
	if got.PhaseChangedAt == nil {
		t.Fatal("phase timestamp was not recorded")
	}
	firstProgressAt := *got.JobProgressChangedAt
	firstPhaseAt := *got.PhaseChangedAt

	if _, err := UpsertLaunchLiveState(database, state); err != nil {
		t.Fatalf("repeat UpsertLaunchLiveState: %v", err)
	}
	got, err = GetLaunchLiveState(database, instanceID)
	if err != nil {
		t.Fatalf("GetLaunchLiveState after repeat: %v", err)
	}
	if got == nil || got.JobProgressChangedAt == nil || *got.JobProgressChangedAt != firstProgressAt {
		t.Fatal("repeating the same structured progress reset its timestamp")
	}
	if got.PhaseChangedAt == nil || *got.PhaseChangedAt != firstPhaseAt {
		t.Fatal("repeating the same instance phase cleared or reset its timestamp")
	}

	state.JobProgressPct = -1
	if _, err := UpsertLaunchLiveState(database, state); err != nil {
		t.Fatalf("unavailable-progress UpsertLaunchLiveState: %v", err)
	}
	got, err = GetLaunchLiveState(database, instanceID)
	if err != nil {
		t.Fatalf("GetLaunchLiveState after unavailable progress: %v", err)
	}
	if got == nil || got.JobProgressPct != 75 || got.JobProgressChangedAt == nil || *got.JobProgressChangedAt != firstProgressAt {
		t.Fatal("an unavailable progress observation erased the last confirmed tuple")
	}

	// Upsert overwrites
	state.InstancePhase = "running:43"
	state.JobProgressID = 43
	state.JobProgressPct = -1
	if _, err := UpsertLaunchLiveState(database, state); err != nil {
		t.Fatalf("UpsertLaunchLiveState: %v", err)
	}
	got, err = GetLaunchLiveState(database, instanceID)
	if err != nil {
		t.Fatalf("GetLaunchLiveState: %v", err)
	}
	if got.InstancePhase != "running:43" {
		t.Errorf("phase = %q, want %q", got.InstancePhase, "running:43")
	}
	if got.JobProgressPct != -1 {
		t.Errorf("progress = %d, want -1", got.JobProgressPct)
	}

}

func TestLaunchLiveStateBootstrapTransitions(t *testing.T) {
	database := setupTestDB(t)

	ci := &Launch{Status: LaunchStatusRunning, Provider: "vastai", GPUSpec: "RTX3090"}
	launchID, err := CreateLaunch(database, ci)
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}

	state := LaunchLiveState{
		LaunchID:       launchID,
		BootstrapStage: "deps_installing",
	}
	if _, err := UpsertLaunchLiveState(database, state); err != nil {
		t.Fatalf("UpsertLaunchLiveState: %v", err)
	}
	if _, err := UpsertLaunchLiveState(database, state); err != nil {
		t.Fatalf("UpsertLaunchLiveState duplicate: %v", err)
	}
	state.BootstrapStage = "agent_starting"
	if _, err := UpsertLaunchLiveState(database, state); err != nil {
		t.Fatalf("UpsertLaunchLiveState changed: %v", err)
	}

	var count int
	if err := database.QueryRow(`SELECT COUNT(*) FROM bootstrap_transitions WHERE launch_id = ?`, launchID).Scan(&count); err != nil {
		t.Fatalf("count transitions: %v", err)
	}
	if count != 2 {
		t.Fatalf("transition count = %d, want 2", count)
	}
	enteredAt, err := LatestBootstrapStageEnteredAt(database, launchID, "agent_starting")
	if err != nil {
		t.Fatalf("LatestBootstrapStageEnteredAt: %v", err)
	}
	if enteredAt <= 0 {
		t.Fatal("agent_starting entered_at was not recorded")
	}
}

func TestLaunchLiveStateBootstrapTransitionFailureRollsBackCache(t *testing.T) {
	database := setupTestDB(t)

	launchID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX3090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if _, err := UpsertLaunchLiveState(database, LaunchLiveState{
		LaunchID:       launchID,
		BootstrapStage: "deps_installing",
	}); err != nil {
		t.Fatalf("seed UpsertLaunchLiveState: %v", err)
	}
	if _, err := database.Exec(`
		CREATE TRIGGER fail_bootstrap_transition
		BEFORE INSERT ON bootstrap_transitions
		WHEN NEW.launch_id = ` + fmt.Sprint(launchID) + `
		BEGIN
			SELECT RAISE(ABORT, 'injected bootstrap transition failure');
		END`); err != nil {
		t.Fatalf("create failure trigger: %v", err)
	}

	if _, err := UpsertLaunchLiveState(database, LaunchLiveState{
		LaunchID:       launchID,
		BootstrapStage: "agent_starting",
	}); err == nil {
		t.Fatal("UpsertLaunchLiveState succeeded despite injected transition failure")
	}

	live, err := GetLaunchLiveState(database, launchID)
	if err != nil {
		t.Fatalf("GetLaunchLiveState: %v", err)
	}
	if live == nil || live.BootstrapStage != "deps_installing" {
		t.Fatalf("bootstrap cache = %+v, want rollback to deps_installing", live)
	}
	var count int
	if err := database.QueryRow(
		`SELECT COUNT(*) FROM bootstrap_transitions WHERE launch_id = ?`,
		launchID,
	).Scan(&count); err != nil {
		t.Fatalf("count bootstrap transitions: %v", err)
	}
	if count != 1 {
		t.Fatalf("bootstrap transition count = %d, want original transition only", count)
	}
}

func TestApplyLaunchTerminalTransition_StaleWriterDoesNotResetCompletedLaunchJobs(t *testing.T) {
	database := setupTestDB(t)

	launchID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX3090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	jobID, err := RecordQueued(database, "", t.TempDir(), "echo test", "test")
	if err != nil {
		t.Fatalf("RecordQueued: %v", err)
	}
	if err := SetJobLaunchID(database, jobID, launchID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	if err := UpdateLaunchStatus(database, launchID, LaunchStatusCompleted, TerminationReasonCompleted); err != nil {
		t.Fatalf("record winning completed transition: %v", err)
	}

	reset, err := ApplyLaunchTerminalTransition(database, launchID, LaunchTerminalTransition{
		Status:            LaunchStatusFailed,
		TerminationReason: TerminationReasonProviderFailure,
		ResetJobs:         true,
		AttemptOutcome:    AttemptOutcomeOrphaned,
	})
	if err != nil {
		t.Fatalf("ApplyLaunchTerminalTransition: %v", err)
	}
	if reset != 0 {
		t.Fatalf("reset jobs = %d, want 0 from stale terminal writer", reset)
	}
	launch, err := GetLaunch(database, launchID)
	if err != nil {
		t.Fatalf("GetLaunch: %v", err)
	}
	if launch.Status != LaunchStatusCompleted || launch.TerminationReason != TerminationReasonCompleted {
		t.Fatalf("launch disposition = (%q, %q), want completed winner", launch.Status, launch.TerminationReason)
	}
	job, err := GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job.LaunchID == nil || *job.LaunchID != launchID {
		t.Fatalf("job launch = %v, want winning completed launch %d", job.LaunchID, launchID)
	}
}

func TestLaunchLiveStateDestroyingOrphansQueuedAttempts(t *testing.T) {
	database := setupTestDB(t)

	ci := &Launch{Status: LaunchStatusRunning, Provider: "vastai", GPUSpec: "RTX3090"}
	instanceID, err := CreateLaunch(database, ci)
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}

	insertTestJob(t, database, 1, "echo hello", "/tmp", StatusQueued)
	if _, err := database.Exec(`UPDATE jobs SET requested_status = ? WHERE id = 1`, StatusQueued); err != nil {
		t.Fatalf("set requested status: %v", err)
	}
	if err := SetJobLaunchID(database, 1, instanceID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}

	var openBefore int
	if err := database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE job_id = 1 AND launch_id = ? AND end_time IS NULL`, instanceID).Scan(&openBefore); err != nil {
		t.Fatalf("count open attempts before: %v", err)
	}
	if openBefore != 1 {
		t.Fatalf("open attempts before = %d, want 1", openBefore)
	}

	if _, err := UpsertLaunchLiveState(database, LaunchLiveState{
		LaunchID:      instanceID,
		InstancePhase: "destroying",
	}); err != nil {
		t.Fatalf("UpsertLaunchLiveState: %v", err)
	}

	job, err := GetJobByID(database, 1)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job.Status != StatusQueued {
		var req sql.NullString
		var latestOutcome sql.NullString
		_ = database.QueryRow(`SELECT requested_status FROM jobs WHERE id = 1`).Scan(&req)
		_ = database.QueryRow(`SELECT cloud_outcome FROM job_attempts WHERE job_id = 1 ORDER BY attempt_number DESC LIMIT 1`).Scan(&latestOutcome)
		t.Fatalf("job status = %q, want %q (requested_status=%q latest_outcome=%q)", job.Status, StatusQueued, req.String, latestOutcome.String)
	}
	if job.LaunchID != nil {
		t.Fatalf("job launch_id = %v, want nil", *job.LaunchID)
	}

	var closedStatus, closedOutcome string
	var closedEnd sql.NullInt64
	if err := database.QueryRow(`
		SELECT status, COALESCE(cloud_outcome, ''), end_time
		FROM job_attempts
		WHERE job_id = 1
		ORDER BY attempt_number DESC
		LIMIT 1`).Scan(&closedStatus, &closedOutcome, &closedEnd); err != nil {
		t.Fatalf("read latest attempt: %v", err)
	}
	if closedStatus != StatusCanceled {
		t.Fatalf("latest attempt status = %q, want %q", closedStatus, StatusCanceled)
	}
	if closedOutcome != AttemptOutcomeOrphaned {
		t.Fatalf("latest attempt outcome = %q, want %q", closedOutcome, AttemptOutcomeOrphaned)
	}
	if !closedEnd.Valid || closedEnd.Int64 == 0 {
		t.Fatal("latest attempt end_time should be set")
	}
}

func TestSetJobLaunchID_NoOpenAttempt(t *testing.T) {
	database := setupTestDB(t)

	ci := &Launch{Status: LaunchStatusRunning, Provider: "vastai", GPUSpec: "RTX 4090"}
	instanceID, err := CreateLaunch(database, ci)
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}

	// Insert a job, then close the attempt to simulate a previous failure.
	insertTestJob(t, database, 1, "echo hello", "/tmp", StatusQueued)
	if err := CloseAttempt(database, 1, StatusFailed, nil, 1000); err != nil {
		t.Fatalf("CloseAttempt: %v", err)
	}

	// SetJobLaunchID creates a fresh placement attempt even with no open attempt.
	err = SetJobLaunchID(database, 1, instanceID)
	if err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}

	job, err := GetJobByID(database, 1)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job.Status != StatusQueued {
		t.Fatalf("status = %q, want %q", job.Status, StatusQueued)
	}
}

func TestSetJobLaunchID_RunningAttempt(t *testing.T) {
	database := setupTestDB(t)

	ci := &Launch{Status: LaunchStatusRunning, Provider: "vastai", GPUSpec: "RTX 4090"}
	instanceID, err := CreateLaunch(database, ci)
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}

	// Insert a job and mark its attempt as running.
	insertTestJob(t, database, 1, "echo hello", "/tmp", StatusQueued)
	if err := MarkQueuedJobRunning(database, 1); err != nil {
		t.Fatalf("MarkQueuedJobRunning: %v", err)
	}

	// SetJobLaunchID closes the running attempt and creates a new placement attempt.
	err = SetJobLaunchID(database, 1, instanceID)
	if err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}

	job, err := GetJobByID(database, 1)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job.Status != StatusQueued {
		t.Fatalf("status = %q, want %q", job.Status, StatusQueued)
	}
}

func TestDisplayGPUBrief_UsesResolvedNameAndActualMem(t *testing.T) {
	ci := &Launch{
		ResolvedGPUName: "RTX 4090",
		GPUSpec:         "NVIDIA ≥20GB",
		GPUMemGB:        24,
		NumGPUs:         1,
	}
	if got := ci.DisplayGPUBrief(); got != "RTX 4090 24GB" {
		t.Fatalf("DisplayGPUBrief() = %q, want %q", got, "RTX 4090 24GB")
	}
}

func TestDisplayGPUBrief_MultiGPUShowsCount(t *testing.T) {
	ci := &Launch{
		ResolvedGPUName: "A100 SXM4",
		GPUMemGB:        80,
		NumGPUs:         4,
	}
	if got := ci.DisplayGPUBrief(); got != "4x A100 SXM4 80GB" {
		t.Fatalf("DisplayGPUBrief() = %q, want %q", got, "4x A100 SXM4 80GB")
	}
}

func TestDisplayGPUDetails_IncludesModelMemCUDA(t *testing.T) {
	ci := &Launch{
		ResolvedGPUName: "A100 NVL",
		GPUMemGB:        80,
		NumGPUs:         2,
		CUDAVersion:     12.4,
	}
	got := ci.DisplayGPUDetails()
	for _, want := range []string{"A100 NVL", "80GB per GPU", "2x GPUs", "CUDA 12.4"} {
		if !strings.Contains(got, want) {
			t.Fatalf("DisplayGPUDetails() = %q, missing %q", got, want)
		}
	}
}

// --- Opslog sync tests ---

func createTerminalLaunch(t *testing.T, database *sql.DB, endedSecondsAgo int64) int64 {
	t.Helper()
	id, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusFailed,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	endedAt := nowUnix() - endedSecondsAgo
	if _, err := database.Exec(`UPDATE launches SET provider_instance_id = '12345', ended_at = ? WHERE id = ?`, endedAt, id); err != nil {
		t.Fatalf("set provider_instance_id/ended_at: %v", err)
	}
	return id
}

func TestListLaunchIDsNeedingOpslogSync_RetriesTimedOutAfterBackoff(t *testing.T) {
	database := setupTestDB(t)

	// Create a terminal launch that ended 1 hour ago
	id := createTerminalLaunch(t, database, 3600)

	// Initially it should need sync
	ids, err := ListLaunchIDsNeedingOpslogSync(database, 7*24*time.Hour) // 7 days as Duration
	if err != nil {
		t.Fatalf("ListLaunchIDsNeedingOpslogSync: %v", err)
	}
	if !containsID(ids, id) {
		t.Fatal("expected launch to need opslog sync before marking timeout")
	}

	// Mark as timed out
	if err := MarkOpslogTimeout(database, id); err != nil {
		t.Fatalf("MarkOpslogTimeout: %v", err)
	}

	if _, err := database.Exec(`UPDATE launches SET oplog_synced_at = ? WHERE id = ?`, nowUnix()-601, id); err != nil {
		t.Fatalf("age timeout marker: %v", err)
	}

	// Timeout means "couldn't look"; after backoff it should be retried.
	ids, err = ListLaunchIDsNeedingOpslogSync(database, 7*24*time.Hour)
	if err != nil {
		t.Fatalf("ListLaunchIDsNeedingOpslogSync: %v", err)
	}
	if !containsID(ids, id) {
		t.Fatal("timed-out launch should be retried after backoff")
	}
}

func TestListLaunchIDsNeedingOpslogSync_TimedOutRecentStillIncluded(t *testing.T) {
	database := setupTestDB(t)

	// Create a launch that ended just 1 second ago
	id := createTerminalLaunch(t, database, 1)

	// Mark timed out immediately (within the 10-minute safety buffer)
	if err := MarkOpslogTimeout(database, id); err != nil {
		t.Fatalf("MarkOpslogTimeout: %v", err)
	}

	// Should still be included because the timeout was set <10min after termination
	ids, err := ListLaunchIDsNeedingOpslogSync(database, 7*24*time.Hour)
	if err != nil {
		t.Fatalf("ListLaunchIDsNeedingOpslogSync: %v", err)
	}
	if !containsID(ids, id) {
		t.Fatal("recently-timed-out launch should still be included (within safety buffer)")
	}
}

func TestListLaunchIDsNeedingOpslogSync_ExcludesConfirmedNotFound(t *testing.T) {
	database := setupTestDB(t)
	id := createTerminalLaunch(t, database, 3600)

	if err := MarkOpslogNotFound(database, id); err != nil {
		t.Fatalf("MarkOpslogNotFound: %v", err)
	}

	ids, err := ListLaunchIDsNeedingOpslogSync(database, 7*24*time.Hour)
	if err != nil {
		t.Fatalf("ListLaunchIDsNeedingOpslogSync: %v", err)
	}
	if containsID(ids, id) {
		t.Fatal("confirmed not-found launch should be excluded from opslog sync")
	}
}

func TestMarkOpslogSynced_ClearsTimeoutFlag(t *testing.T) {
	database := setupTestDB(t)
	id := createTerminalLaunch(t, database, 3600)

	// Mark timed out then synced
	if err := MarkOpslogTimeout(database, id); err != nil {
		t.Fatalf("MarkOpslogTimeout: %v", err)
	}
	if err := MarkOpslogSynced(database, id); err != nil {
		t.Fatalf("MarkOpslogSynced: %v", err)
	}

	// Verify timeout flag is cleared
	var timeout int
	if err := database.QueryRow(`SELECT oplog_timeout FROM launches WHERE id = ?`, id).Scan(&timeout); err != nil {
		t.Fatalf("query: %v", err)
	}
	if timeout != 0 {
		t.Fatalf("oplog_timeout = %d after MarkOpslogSynced, want 0", timeout)
	}
}

func containsID(ids []int64, target int64) bool {
	for _, id := range ids {
		if id == target {
			return true
		}
	}
	return false
}

func nowUnix() int64 {
	return time.Now().Unix()
}

func TestLaunchBootstrapDeadlineAndAgentReady(t *testing.T) {
	database := SetupTestDB(t)
	id, err := CreateLaunch(database, &Launch{Status: LaunchStatusLaunching, Provider: "vastai"})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}

	deadline := time.Now().Add(20 * time.Minute)
	if err := SetLaunchBootstrapDeadline(database, id, deadline); err != nil {
		t.Fatalf("SetLaunchBootstrapDeadline: %v", err)
	}
	got, err := GetLaunch(database, id)
	if err != nil {
		t.Fatalf("GetLaunch: %v", err)
	}
	if got.BootstrapDeadlineUnix == nil || *got.BootstrapDeadlineUnix != deadline.Unix() {
		t.Fatalf("BootstrapDeadlineUnix = %v, want %d", got.BootstrapDeadlineUnix, deadline.Unix())
	}
	if got.BootstrapDeadlineExceeded(time.Now()) {
		t.Errorf("future deadline should not be exceeded")
	}
	if !got.BootstrapDeadlineExceeded(deadline.Add(time.Second)) {
		t.Errorf("past deadline should be exceeded")
	}
	if got.IsAgentReady() {
		t.Errorf("agent should not be ready before SetLaunchAgentReadyAtIfUnset")
	}

	first := time.Unix(1700000000, 0)
	if err := SetLaunchAgentReadyAtIfUnset(database, id, first); err != nil {
		t.Fatalf("SetLaunchAgentReadyAtIfUnset: %v", err)
	}
	got, _ = GetLaunch(database, id)
	if !got.IsAgentReady() || *got.AgentReadyAtUnix != first.Unix() {
		t.Fatalf("AgentReadyAtUnix = %v, want %d", got.AgentReadyAtUnix, first.Unix())
	}

	// Subsequent calls must not overwrite the first transition.
	if err := SetLaunchAgentReadyAtIfUnset(database, id, first.Add(time.Hour)); err != nil {
		t.Fatalf("second SetLaunchAgentReadyAtIfUnset: %v", err)
	}
	got, _ = GetLaunch(database, id)
	if *got.AgentReadyAtUnix != first.Unix() {
		t.Errorf("first transition should win: AgentReadyAtUnix = %d, want %d", *got.AgentReadyAtUnix, first.Unix())
	}
}

func TestJobsWithOrphanStreaks(t *testing.T) {
	database := setupTestDB(t)

	addOrphan := func(jobID int64, attempt int) {
		t.Helper()
		launchID, err := CreateLaunch(database, &Launch{Status: LaunchStatusFailed, Provider: "vastai"})
		if err != nil {
			t.Fatalf("CreateLaunch: %v", err)
		}
		if _, err := database.Exec(
			`INSERT INTO job_attempts (job_id, attempt_number, host, launch_id, status, cloud_outcome, queued_at, end_time)
			 VALUES (?, ?, '', ?, ?, ?, strftime('%s','now'), strftime('%s','now'))`,
			jobID, attempt, launchID, StatusCanceled, AttemptOutcomeOrphaned,
		); err != nil {
			t.Fatalf("insert orphan: %v", err)
		}
	}
	addCompleted := func(jobID int64, attempt int) {
		t.Helper()
		launchID, err := CreateLaunch(database, &Launch{Status: LaunchStatusCompleted, Provider: "vastai"})
		if err != nil {
			t.Fatalf("CreateLaunch: %v", err)
		}
		if _, err := database.Exec(
			`INSERT INTO job_attempts (job_id, attempt_number, host, launch_id, status, cloud_outcome, queued_at, end_time)
			 VALUES (?, ?, '', ?, ?, ?, strftime('%s','now'), strftime('%s','now'))`,
			jobID, attempt, launchID, StatusCompleted, AttemptOutcomeCompleted,
		); err != nil {
			t.Fatalf("insert completed: %v", err)
		}
	}

	// Job A: 3 orphans at tail, queued — should appear (streak=3).
	// Set requested_status='queued' so job_status reports queued even though
	// every closed attempt is an orphan; this mirrors production state after
	// ResetOrphanedCloudJobs has cycled the job back to unplaced.
	insertTestJob(t, database, 5001, "loop", "/tmp", StatusQueued)
	if _, err := database.Exec(`UPDATE jobs SET requested_status = 'queued' WHERE id = 5001`); err != nil {
		t.Fatalf("set requested_status: %v", err)
	}
	for i := 0; i < 3; i++ {
		addOrphan(5001, 100+i)
	}

	// Job B: 4 orphans but status completed — terminal, excluded.
	insertTestJob(t, database, 5002, "done", "/tmp", StatusCompleted)
	for i := 0; i < 4; i++ {
		addOrphan(5002, 200+i)
	}

	// Job C: 5 orphans then a completed attempt at tail — streak broken.
	insertTestJob(t, database, 5003, "recovered", "/tmp", StatusQueued)
	if _, err := database.Exec(`UPDATE jobs SET requested_status = 'queued' WHERE id = 5003`); err != nil {
		t.Fatalf("set requested_status: %v", err)
	}
	for i := 0; i < 5; i++ {
		addOrphan(5003, 300+i)
	}
	addCompleted(5003, 350)

	streaks, err := JobsWithOrphanStreaks(database, 3)
	if err != nil {
		t.Fatalf("JobsWithOrphanStreaks: %v", err)
	}
	var st string
	_ = database.QueryRow(`SELECT status FROM job_status WHERE id = 5001`).Scan(&st)
	if len(streaks) != 1 {
		t.Fatalf("len=%d, want 1; got %+v (job_status[5001]=%q)", len(streaks), streaks, st)
	}
	if streaks[0].JobID != 5001 || streaks[0].OrphanCount != 3 {
		t.Fatalf("got %+v, want job_id=5001 count=3", streaks[0])
	}
}

func TestReclassifyLaunchTerminationReason_HappyPath(t *testing.T) {
	database := setupTestDB(t)

	instanceID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusPlanned,
		Provider: "vastai",
		GPUSpec:  "RTX_3090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := UpdateLaunchStatus(database, instanceID, LaunchStatusFailed,
		TerminationReasonProviderFailure, "provider dead with no completion marker"); err != nil {
		t.Fatalf("UpdateLaunchStatus: %v", err)
	}

	const prefix = "reclassified as account_credit_exhausted at 2026-05-31T00:00:00Z"
	if err := ReclassifyLaunchTerminationReason(database, instanceID,
		TerminationReasonAccountCreditExhausted, prefix); err != nil {
		t.Fatalf("ReclassifyLaunchTerminationReason: %v", err)
	}

	var reason, detail string
	if err := database.QueryRow(
		`SELECT termination_reason, COALESCE(termination_detail, '') FROM launches WHERE id = ?`,
		instanceID,
	).Scan(&reason, &detail); err != nil {
		t.Fatalf("read back: %v", err)
	}
	if reason != TerminationReasonAccountCreditExhausted {
		t.Fatalf("termination_reason = %q, want %q", reason, TerminationReasonAccountCreditExhausted)
	}
	if !strings.HasPrefix(detail, prefix) {
		t.Fatalf("termination_detail = %q, want prefix %q", detail, prefix)
	}
	if !strings.Contains(detail, "provider dead with no completion marker") {
		t.Fatalf("termination_detail = %q, want original detail preserved", detail)
	}
}

func TestReclassifyLaunchTerminationReason_RefusesNonTerminal(t *testing.T) {
	database := setupTestDB(t)

	instanceID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "vastai",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}

	err = ReclassifyLaunchTerminationReason(database, instanceID,
		TerminationReasonAccountCreditExhausted, "manual")
	if err == nil {
		t.Fatalf("expected error reclassifying a running launch, got nil")
	}
	if !strings.Contains(err.Error(), "failed/canceled") {
		t.Fatalf("error = %v, want message about failed/canceled", err)
	}
}

func TestReclassifyLaunchTerminationReason_RefusesIneligibleReason(t *testing.T) {
	database := setupTestDB(t)

	instanceID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusPlanned,
		Provider: "vastai",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := UpdateLaunchStatus(database, instanceID, LaunchStatusFailed,
		TerminationReasonDiskFull, "out of disk"); err != nil {
		t.Fatalf("UpdateLaunchStatus: %v", err)
	}

	err = ReclassifyLaunchTerminationReason(database, instanceID,
		TerminationReasonAccountCreditExhausted, "manual")
	if err == nil {
		t.Fatalf("expected error reclassifying disk_full row, got nil")
	}
	if !strings.Contains(err.Error(), "disk_full") {
		t.Fatalf("error = %v, want message naming disk_full", err)
	}

	// Verify the row was not modified.
	var reason string
	if err := database.QueryRow(
		`SELECT termination_reason FROM launches WHERE id = ?`, instanceID,
	).Scan(&reason); err != nil {
		t.Fatalf("read back: %v", err)
	}
	if reason != TerminationReasonDiskFull {
		t.Fatalf("termination_reason = %q, want unchanged %q", reason, TerminationReasonDiskFull)
	}
}

func TestReclassifyLaunchTerminationReason_NoLaunch(t *testing.T) {
	database := setupTestDB(t)

	err := ReclassifyLaunchTerminationReason(database, 999999,
		TerminationReasonAccountCreditExhausted, "manual")
	if err != sql.ErrNoRows {
		t.Fatalf("error = %v, want sql.ErrNoRows", err)
	}
}

func TestListReclassifyEligibleLaunches_FiltersByWindowAndReason(t *testing.T) {
	database := setupTestDB(t)
	now := time.Now().Unix()

	type fixture struct {
		id     int64
		ended  int64
		reason string
	}
	mk := func(reason string, endedDelta time.Duration) fixture {
		id, err := CreateLaunch(database, &Launch{
			Status:   LaunchStatusPlanned,
			Provider: "vastai",
		})
		if err != nil {
			t.Fatalf("CreateLaunch: %v", err)
		}
		ended := now + int64(endedDelta.Seconds())
		if _, err := database.Exec(
			`UPDATE launches SET status = ?, ended_at = ?, termination_reason = ? WHERE id = ?`,
			LaunchStatusFailed, ended, reason, id,
		); err != nil {
			t.Fatalf("update fixture: %v", err)
		}
		return fixture{id: id, ended: ended, reason: reason}
	}

	recentEligible := mk(TerminationReasonProviderFailure, -10*time.Minute)
	recentIneligible := mk(TerminationReasonDiskFull, -10*time.Minute)
	oldEligible := mk(TerminationReasonInfraFailure, -48*time.Hour)
	recentUnknown := mk(TerminationReasonUnknown, -1*time.Hour)

	sinceUnix := now - int64((6 * time.Hour).Seconds())
	got, err := ListReclassifyEligibleLaunches(database, sinceUnix)
	if err != nil {
		t.Fatalf("ListReclassifyEligibleLaunches: %v", err)
	}

	gotIDs := map[int64]bool{}
	for _, l := range got {
		gotIDs[l.ID] = true
	}
	if !gotIDs[recentEligible.id] {
		t.Errorf("recent eligible launch %d missing from result", recentEligible.id)
	}
	if !gotIDs[recentUnknown.id] {
		t.Errorf("recent unknown-reason launch %d missing from result", recentUnknown.id)
	}
	if gotIDs[recentIneligible.id] {
		t.Errorf("recent ineligible (disk_full) launch %d should be filtered out", recentIneligible.id)
	}
	if gotIDs[oldEligible.id] {
		t.Errorf("old eligible launch %d outside window should be filtered out", oldEligible.id)
	}
}

func TestRecentImagePrestartFailureChain_ReturnsConsecutiveFailures(t *testing.T) {
	database := setupTestDB(t)
	now := time.Now().Unix()
	image := "lmsysorg/sglang:v0.5.10.post1"

	first := insertImageLaunchFixture(t, database, image, LaunchStatusFailed, TerminationReasonInfraFailure, "no agent activity observed", now-30, 0, 0)
	second := insertImageLaunchFixture(t, database, image, LaunchStatusFailed, TerminationReasonInfraFailure, "launching phase exceeded its budget", now-20, 0, 0)
	third := insertImageLaunchFixture(t, database, image, LaunchStatusFailed, TerminationReasonInfraFailure, "no agent activity observed", now-10, 0, 0)

	chain, err := RecentImagePrestartFailureChain(database, image, 3, now-3600)
	if err != nil {
		t.Fatalf("RecentImagePrestartFailureChain: %v", err)
	}
	if chain == nil {
		t.Fatal("chain is nil, want three-launch failure chain")
	}
	if chain.Count != 3 {
		t.Fatalf("Count = %d, want 3", chain.Count)
	}
	wantIDs := []int64{third, second, first}
	for i, want := range wantIDs {
		if chain.LaunchIDs[i] != want {
			t.Fatalf("LaunchIDs[%d] = %d, want %d (all IDs %v)", i, chain.LaunchIDs[i], want, chain.LaunchIDs)
		}
	}
}

// Provider-side "instance never booted" failures (stuck in the provider's
// loading status, no provider progress, or unclassified/empty detail) must NOT
// form an image prestart-failure chain: the container never ran, so the image
// is not implicated. Regression for wj4004, where three consecutive Vast
// stuck-in-loading instances blocked a healthy nvidia/cuda image for 24h.
func TestRecentImagePrestartFailureChain_IgnoresProviderNeverBooted(t *testing.T) {
	database := setupTestDB(t)
	now := time.Now().Unix()
	image := "nvidia/cuda:12.4.1-devel-ubuntu22.04"

	insertImageLaunchFixture(t, database, image, LaunchStatusFailed, TerminationReasonInfraFailure, "provider instance stuck in \"loading\" status for 5m34s", now-30, 0, 0)
	insertImageLaunchFixture(t, database, image, LaunchStatusFailed, TerminationReasonInfraFailure, "no provider progress", now-20, 0, 0)
	insertImageLaunchFixture(t, database, image, LaunchStatusFailed, TerminationReasonInfraFailure, "", now-10, 0, 0)

	chain, err := RecentImagePrestartFailureChain(database, image, 3, now-3600)
	if err != nil {
		t.Fatalf("RecentImagePrestartFailureChain: %v", err)
	}
	if chain != nil {
		t.Fatalf("chain = %+v, want nil: provider-never-booted failures must not blame the image", chain)
	}
}

func TestRecentImagePrestartFailureChain_BreaksOnStartedLaunch(t *testing.T) {
	database := setupTestDB(t)
	now := time.Now().Unix()
	image := "lmsysorg/sglang:v0.5.10.post1"

	insertImageLaunchFixture(t, database, image, LaunchStatusFailed, TerminationReasonInfraFailure, "no agent activity observed", now-30, 0, 0)
	insertImageLaunchFixture(t, database, image, LaunchStatusFailed, TerminationReasonInfraFailure, "no agent activity observed", now-20, 0, 0)
	insertImageLaunchFixture(t, database, image, LaunchStatusFailed, TerminationReasonInfraFailure, "agent reached ready before failure", now-10, now-15, 0)

	chain, err := RecentImagePrestartFailureChain(database, image, 3, now-3600)
	if err != nil {
		t.Fatalf("RecentImagePrestartFailureChain: %v", err)
	}
	if chain != nil {
		t.Fatalf("chain = %+v, want nil after a launch reached agent-ready", chain)
	}
}

func TestRecentImagePrestartFailureChain_RespectsWindow(t *testing.T) {
	database := setupTestDB(t)
	now := time.Now().Unix()
	image := "lmsysorg/sglang:v0.5.10.post1"

	insertImageLaunchFixture(t, database, image, LaunchStatusFailed, TerminationReasonInfraFailure, "no agent activity observed", now-7200, 0, 0)
	insertImageLaunchFixture(t, database, image, LaunchStatusFailed, TerminationReasonInfraFailure, "no agent activity observed", now-20, 0, 0)
	insertImageLaunchFixture(t, database, image, LaunchStatusFailed, TerminationReasonInfraFailure, "no agent activity observed", now-10, 0, 0)

	chain, err := RecentImagePrestartFailureChain(database, image, 3, now-3600)
	if err != nil {
		t.Fatalf("RecentImagePrestartFailureChain: %v", err)
	}
	if chain != nil {
		t.Fatalf("chain = %+v, want nil with only two failures inside window", chain)
	}
}

func insertImageLaunchFixture(t *testing.T, database *sql.DB, image, status, reason, detail string, endedAt, agentReadyAt, onStartSeenAt int64) int64 {
	t.Helper()
	id, err := CreateLaunch(database, &Launch{
		Status:      LaunchStatusLaunching,
		Provider:    "vastai",
		DockerImage: image,
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if _, err := database.Exec(
		`UPDATE launches
		    SET status = ?, ended_at = ?, termination_reason = ?, termination_detail = ?,
		        agent_ready_at_unix = ?, first_onstart_probe_seen_unix = ?
		  WHERE id = ?`,
		status, endedAt, reason, detail, agentReadyAt, onStartSeenAt, id,
	); err != nil {
		t.Fatalf("update launch fixture: %v", err)
	}
	return id
}

func TestIsReclassifyEligibleReason(t *testing.T) {
	eligible := []string{
		"",
		TerminationReasonProviderFailure,
		TerminationReasonInfraFailure,
		TerminationReasonUnknown,
	}
	ineligible := []string{
		TerminationReasonDiskFull,
		TerminationReasonJobFailure,
		TerminationReasonCompleted,
		TerminationReasonCancelled,
		TerminationReasonWeftBug,
		TerminationReasonBootstrapTimeout,
		TerminationReasonPhaseStall,
		TerminationReasonPreempted,
		TerminationReasonProviderTimeout,
		TerminationReasonUploadStall,
		TerminationReasonAccountCreditExhausted,
	}
	for _, r := range eligible {
		if !IsReclassifyEligibleReason(r) {
			t.Errorf("IsReclassifyEligibleReason(%q) = false, want true", r)
		}
	}
	for _, r := range ineligible {
		if IsReclassifyEligibleReason(r) {
			t.Errorf("IsReclassifyEligibleReason(%q) = true, want false", r)
		}
	}
}

func TestClassifyCreditSignal(t *testing.T) {
	cases := []struct {
		detail string
		want   CreditSignal
	}{
		{"instance creation failed: provider returned empty response: provider rejected", CreditSignalStrong},
		{"instance creation failed: insufficient credit for offer", CreditSignalStrong},
		{"instance creation failed: insufficient balance to start", CreditSignalStrong},
		{"vastai cli: account lacks credit", CreditSignalStrong},
		{"create failed: account credit was exhausted", CreditSignalStrong},
		{"PROVIDER RETURNED EMPTY RESPONSE", CreditSignalStrong}, // case-insensitive
		{"provider dead with no completion or intent marker; provider status=destroyed", CreditSignalCluster},
		{"dud provider: 8m20s post-running with no agent activity — terminating", CreditSignalNone},
		{"bootstrap timeout after 1h41m49s", CreditSignalNone},
		{"jobs reached terminal state but self-destruct failed", CreditSignalNone},
		{"create instance: provider command timed out", CreditSignalNone},
		{"", CreditSignalNone},
	}
	for _, tc := range cases {
		got := ClassifyCreditSignal(tc.detail)
		if got != tc.want {
			t.Errorf("ClassifyCreditSignal(%q) = %v, want %v", tc.detail, got, tc.want)
		}
	}
}

// TestConsecutiveInterruptibleOrphans exercises the bid-loss chain counting:
// walking backwards from the most recent attempt, count interruptible-launch
// attempts that ended orphaned/preempted; superseded attempts are skipped;
// anything else (success, on-demand launch, on-prem attempt, open attempt)
// breaks the chain.
func TestConsecutiveInterruptibleOrphans(t *testing.T) {
	// attemptFixture describes one attempt, oldest first.
	type attemptFixture struct {
		instanceType string // "" = on-prem attempt (no launch)
		outcome      string // "" = open attempt (no cloud_outcome)
	}
	cases := []struct {
		name     string
		attempts []attemptFixture
		want     int
	}{
		{
			name: "all interruptible orphans",
			attempts: []attemptFixture{
				{cloud.InstanceTypeInterruptible, AttemptOutcomeOrphaned},
				{cloud.InstanceTypeInterruptible, AttemptOutcomeOrphaned},
				{cloud.InstanceTypeInterruptible, AttemptOutcomeOrphaned},
			},
			want: 3,
		},
		{
			name: "preempted counts as a bid loss",
			attempts: []attemptFixture{
				{cloud.InstanceTypeInterruptible, AttemptOutcomeOrphaned},
				{cloud.InstanceTypeInterruptible, AttemptOutcomePreempted},
			},
			want: 2,
		},
		{
			name: "completed interruptible attempt breaks the chain",
			attempts: []attemptFixture{
				{cloud.InstanceTypeInterruptible, AttemptOutcomeOrphaned},
				{cloud.InstanceTypeInterruptible, AttemptOutcomeCompleted},
				{cloud.InstanceTypeInterruptible, AttemptOutcomeOrphaned},
				{cloud.InstanceTypeInterruptible, AttemptOutcomeOrphaned},
			},
			want: 2,
		},
		{
			name: "on-demand orphan breaks the chain",
			attempts: []attemptFixture{
				{cloud.InstanceTypeInterruptible, AttemptOutcomeOrphaned},
				{cloud.InstanceTypeOnDemand, AttemptOutcomeOrphaned},
				{cloud.InstanceTypeInterruptible, AttemptOutcomeOrphaned},
			},
			want: 1,
		},
		{
			name: "superseded attempts are skipped without breaking",
			attempts: []attemptFixture{
				{cloud.InstanceTypeInterruptible, AttemptOutcomeOrphaned},
				{cloud.InstanceTypeInterruptible, AttemptOutcomeSuperseded},
				{cloud.InstanceTypeInterruptible, AttemptOutcomeOrphaned},
			},
			want: 2,
		},
		{
			name: "on-prem attempt breaks the chain",
			attempts: []attemptFixture{
				{cloud.InstanceTypeInterruptible, AttemptOutcomeOrphaned},
				{"", AttemptOutcomeFailed},
				{cloud.InstanceTypeInterruptible, AttemptOutcomeOrphaned},
			},
			want: 1,
		},
		{
			name: "open attempt breaks the chain",
			attempts: []attemptFixture{
				{cloud.InstanceTypeInterruptible, AttemptOutcomeOrphaned},
				{cloud.InstanceTypeInterruptible, ""},
			},
			want: 0,
		},
		{
			name:     "no attempts",
			attempts: nil,
			want:     0,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			database := setupTestDB(t)
			jobID := int64(9001)
			if _, err := database.Exec(
				`INSERT INTO jobs (id, working_dir, command, tombstoned) VALUES (?, '/tmp', 'echo test', 0)`,
				jobID,
			); err != nil {
				t.Fatalf("insert job: %v", err)
			}
			now := time.Now().Unix()
			for i, a := range tc.attempts {
				var launchID any
				if a.instanceType != "" {
					id, err := CreateLaunch(database, &Launch{
						Status:       LaunchStatusFailed,
						Provider:     "vastai",
						InstanceType: a.instanceType,
					})
					if err != nil {
						t.Fatalf("CreateLaunch: %v", err)
					}
					launchID = id
				}
				status := StatusQueued
				var outcome, endTime, exitCode any
				if a.outcome != "" {
					outcome = a.outcome
					endTime = now
					switch a.outcome {
					case AttemptOutcomeCompleted:
						status = StatusCompleted
						exitCode = 0
					case AttemptOutcomeFailed:
						status = StatusFailed
					default:
						status = StatusCanceled
					}
				}
				if _, err := database.Exec(
					`INSERT INTO job_attempts (job_id, attempt_number, host, launch_id, status, cloud_outcome, queued_at, end_time, exit_code)
					 VALUES (?, ?, '', ?, ?, ?, ?, ?, ?)`,
					jobID, i+1, launchID, status, outcome, now, endTime, exitCode,
				); err != nil {
					t.Fatalf("insert attempt %d: %v", i+1, err)
				}
			}

			got, err := ConsecutiveInterruptibleOrphans(database, jobID)
			if err != nil {
				t.Fatalf("ConsecutiveInterruptibleOrphans: %v", err)
			}
			if got != tc.want {
				t.Errorf("ConsecutiveInterruptibleOrphans = %d, want %d", got, tc.want)
			}
		})
	}
}

// Every termination reason weft writes must pass the launches CHECK
// constraint. UpdateLaunchStatus errors are often discarded at call sites, so
// a reason missing from the CHECK fails silently (spend_cap_reached did).
func TestEveryTerminationReasonPassesLaunchesCheck(t *testing.T) {
	database := SetupTestDB(t)
	for _, reason := range []string{
		TerminationReasonCompleted, TerminationReasonProviderFailure, TerminationReasonJobFailure,
		TerminationReasonDiskFull, TerminationReasonInfraFailure, TerminationReasonBootstrapTimeout,
		TerminationReasonCancelled, TerminationReasonPhaseStall, TerminationReasonSpendCapReached,
		TerminationReasonPreempted, TerminationReasonUnknown, TerminationReasonWeftBug,
		TerminationReasonProviderTimeout, TerminationReasonOfferUnavailable, TerminationReasonUploadStall,
		TerminationReasonAccountCreditExhausted, TerminationReasonInvalidRequest,
	} {
		id, err := CreateLaunch(database, &Launch{Status: LaunchStatusRunning})
		if err != nil {
			t.Fatal(err)
		}
		if err := UpdateLaunchStatus(database, id, LaunchStatusFailed, reason, "test"); err != nil {
			t.Errorf("termination reason %q rejected: %v", reason, err)
		}
	}
}

func TestSetJobLaunchID_ActivatesDraftSubmission(t *testing.T) {
	database := setupTestDB(t)
	launchID, err := CreateLaunch(database, &Launch{Status: LaunchStatusRunning, Provider: "vastai"})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	jobID, err := RecordQueued(database, "", t.TempDir(), "echo test", "draft job")
	if err != nil {
		t.Fatalf("RecordQueued: %v", err)
	}
	if err := SetRequestedStatus(database, jobID, StatusDraft); err != nil {
		t.Fatalf("SetRequestedStatus: %v", err)
	}
	if err := SetJobLaunchID(database, jobID, launchID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	job, err := GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job.Status != StatusQueued {
		t.Fatalf("job status = %q, want %q after explicit submission", job.Status, StatusQueued)
	}
}

func TestSetJobLaunchID_RejectsCanceledOrKilledJob(t *testing.T) {
	database := setupTestDB(t)

	launchID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX3090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}

	// 1. Canceled job via SetRequestedStatus
	canceledJobID, err := RecordQueued(database, "", t.TempDir(), "echo test", "canceled job")
	if err != nil {
		t.Fatalf("RecordQueued: %v", err)
	}
	if err := SetRequestedStatus(database, canceledJobID, StatusCanceled); err != nil {
		t.Fatalf("SetRequestedStatus: %v", err)
	}
	err = SetJobLaunchID(database, canceledJobID, launchID)
	if !errors.Is(err, ErrJobCanceled) {
		t.Fatalf("SetJobLaunchID on canceled job: want ErrJobCanceled, got %v", err)
	}
	// Verify requested_status was not overwritten to NULL
	job, err := GetJobByID(database, canceledJobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job.Status != StatusCanceled {
		t.Fatalf("job status = %q, want %q", job.Status, StatusCanceled)
	}

	// 2. Killed job via SetKillRequestedStatus
	killedJobID, err := RecordQueued(database, "", t.TempDir(), "echo test", "killed job")
	if err != nil {
		t.Fatalf("RecordQueued: %v", err)
	}
	if err := SetKillRequestedStatus(database, killedJobID, "test-user", "stopped", time.Now().Unix()); err != nil {
		t.Fatalf("SetKillRequestedStatus: %v", err)
	}
	err = SetJobLaunchID(database, killedJobID, launchID)
	if !errors.Is(err, ErrJobCanceled) {
		t.Fatalf("SetJobLaunchID on killed job: want ErrJobCanceled, got %v", err)
	}
}

func TestResetLaunchJobs_DoesNotResurrectCanceledJob(t *testing.T) {
	database := setupTestDB(t)

	launchID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "runpod",
		GPUSpec:  "RTX4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}

	jobID, err := RecordQueued(database, "", t.TempDir(), "echo test", "test job")
	if err != nil {
		t.Fatalf("RecordQueued: %v", err)
	}
	if err := SetJobLaunchID(database, jobID, launchID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}

	// User cancels job while launch is running
	if err := SetRequestedStatus(database, jobID, StatusCanceled); err != nil {
		t.Fatalf("SetRequestedStatus: %v", err)
	}

	// Launch fails with provider failure / infra failure
	resetCount, err := ApplyLaunchTerminalTransition(database, launchID, LaunchTerminalTransition{
		Status:            LaunchStatusFailed,
		TerminationReason: TerminationReasonOfferUnavailable,
		ResetJobs:         true,
		AttemptOutcome:    AttemptOutcomeFailed,
	})
	if err != nil {
		t.Fatalf("ApplyLaunchTerminalTransition: %v", err)
	}
	if resetCount != 0 {
		t.Fatalf("resetCount = %d, want 0 (canceled job should not be reset)", resetCount)
	}

	// Verify job remains canceled and was not requeued
	job, err := GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job.Status != StatusCanceled {
		t.Fatalf("job status = %q, want %q", job.Status, StatusCanceled)
	}

	// Verify the attempt was closed
	var openAttempts int
	if err := database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE job_id = ? AND end_time IS NULL`, jobID).Scan(&openAttempts); err != nil {
		t.Fatalf("count open attempts: %v", err)
	}
	if openAttempts != 0 {
		t.Fatalf("open attempts = %d, want 0", openAttempts)
	}
}

func TestLaunchLiveStateDestroyingDoesNotResurrectCanceledJob(t *testing.T) {
	database := setupTestDB(t)

	ci := &Launch{Status: LaunchStatusRunning, Provider: "vastai", GPUSpec: "RTX3090"}
	instanceID, err := CreateLaunch(database, ci)
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}

	insertTestJob(t, database, 10, "echo hello", "/tmp", StatusQueued)
	if err := SetJobLaunchID(database, 10, instanceID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}

	// User cancels the job
	if err := SetRequestedStatus(database, 10, StatusCanceled); err != nil {
		t.Fatalf("SetRequestedStatus: %v", err)
	}

	if _, err := UpsertLaunchLiveState(database, LaunchLiveState{
		LaunchID:      instanceID,
		InstancePhase: "destroying",
	}); err != nil {
		t.Fatalf("UpsertLaunchLiveState: %v", err)
	}

	job, err := GetJobByID(database, 10)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job.Status != StatusCanceled {
		t.Fatalf("job status = %q, want %q", job.Status, StatusCanceled)
	}
}

// TestGetLaunchJobsIncludingAttemptsKeepsAttemptFactsPerInstance walks one job
// through three instances and verifies each instance's membership query still
// reports the attempt that actually ran there. Historical rows must keep their
// own attempt id, timing, and outcome instead of inheriting the newest
// execution's terminal data, the current instance must see the live attempt,
// and jobs placed only on another instance must never leak into the result.
func TestGetLaunchJobsIncludingAttemptsKeepsAttemptFactsPerInstance(t *testing.T) {
	database := setupTestDB(t)

	newInstance := func(provider string) int64 {
		t.Helper()
		id, err := CreateLaunch(database, &Launch{
			Status:   LaunchStatusRunning,
			Provider: provider,
			GPUSpec:  "RTX 4090",
		})
		if err != nil {
			t.Fatalf("CreateLaunch(%s): %v", provider, err)
		}
		return id
	}
	firstInstance := newInstance("vastai")
	secondInstance := newInstance("runpod")
	thirdInstance := newInstance("vastai")

	insertTestJob(t, database, 610, "python train.py", "/tmp", StatusQueued)
	insertTestJob(t, database, 611, "python eval.py", "/tmp", StatusQueued)

	// 610 runs on the first instance and is orphaned with it.
	if err := SetJobLaunchID(database, 610, firstInstance); err != nil {
		t.Fatalf("SetJobLaunchID(first): %v", err)
	}
	if err := MarkQueuedJobRunning(database, 610); err != nil {
		t.Fatalf("MarkQueuedJobRunning(first): %v", err)
	}
	if _, err := ResetLaunchJobs(database, firstInstance, AttemptOutcomeOrphaned); err != nil {
		t.Fatalf("ResetLaunchJobs(first): %v", err)
	}
	var firstAttemptID, firstAttemptEnd int64
	if err := database.QueryRow(
		`SELECT id, end_time FROM job_attempts WHERE job_id = ? AND launch_id = ?`,
		610, firstInstance,
	).Scan(&firstAttemptID, &firstAttemptEnd); err != nil {
		t.Fatalf("query first attempt: %v", err)
	}

	// 610 runs on the second instance and fails there: the run exits non-zero,
	// and the instance reset records the failed outcome on the closed attempt.
	if err := SetJobLaunchID(database, 610, secondInstance); err != nil {
		t.Fatalf("SetJobLaunchID(second): %v", err)
	}
	if err := MarkQueuedJobRunning(database, 610); err != nil {
		t.Fatalf("MarkQueuedJobRunning(second): %v", err)
	}
	if _, err := ResetLaunchJobs(database, secondInstance, AttemptOutcomeFailed); err != nil {
		t.Fatalf("ResetLaunchJobs(second): %v", err)
	}
	if _, err := database.Exec(
		`UPDATE job_attempts SET exit_code = 1 WHERE job_id = ? AND launch_id = ?`,
		610, secondInstance,
	); err != nil {
		t.Fatalf("record second attempt exit code: %v", err)
	}
	var secondAttemptID, secondAttemptEnd int64
	if err := database.QueryRow(
		`SELECT id, end_time FROM job_attempts WHERE job_id = ? AND launch_id = ?`,
		610, secondInstance,
	).Scan(&secondAttemptID, &secondAttemptEnd); err != nil {
		t.Fatalf("query second attempt: %v", err)
	}

	// The third instance is 610's current home; 611 only ever lives here.
	if err := SetJobLaunchID(database, 610, thirdInstance); err != nil {
		t.Fatalf("SetJobLaunchID(third): %v", err)
	}
	if err := MarkQueuedJobRunning(database, 610); err != nil {
		t.Fatalf("MarkQueuedJobRunning(third): %v", err)
	}
	if err := SetJobLaunchID(database, 611, thirdInstance); err != nil {
		t.Fatalf("SetJobLaunchID(611): %v", err)
	}
	var thirdAttemptID int64
	if err := database.QueryRow(
		`SELECT id FROM job_attempts WHERE job_id = ? AND launch_id = ? AND end_time IS NULL`,
		610, thirdInstance,
	).Scan(&thirdAttemptID); err != nil {
		t.Fatalf("query third attempt: %v", err)
	}

	// First instance: historical-only row carrying that instance's own facts.
	jobs, err := GetLaunchJobsIncludingAttempts(database, firstInstance)
	if err != nil {
		t.Fatalf("GetLaunchJobsIncludingAttempts(first): %v", err)
	}
	if len(jobs) != 1 {
		t.Fatalf("first instance: got %d jobs, want 1", len(jobs))
	}
	got := jobs[0]
	if got.ID != 610 {
		t.Fatalf("first instance: job ID = %d, want 610", got.ID)
	}
	if got.LaunchID == nil || *got.LaunchID != firstInstance {
		t.Fatalf("first instance: membership launch = %v, want %d", got.LaunchID, firstInstance)
	}
	if got.Status != StatusQueued {
		t.Fatalf("first instance: orphaned display status = %q, want %q", got.Status, StatusQueued)
	}
	if got.EndTime == nil || *got.EndTime != firstAttemptEnd {
		t.Fatalf("first instance: EndTime = %v, want first attempt end %d", got.EndTime, firstAttemptEnd)
	}
	if got.ExitCode != nil {
		t.Fatalf("first instance: ExitCode = %v, want nil", *got.ExitCode)
	}
	if got.LatestRunID == nil || *got.LatestRunID != firstAttemptID {
		t.Fatalf("first instance: LatestRunID = %v, want first attempt %d", got.LatestRunID, firstAttemptID)
	}

	// Second instance: historical row reflecting the failed outcome there.
	jobs, err = GetLaunchJobsIncludingAttempts(database, secondInstance)
	if err != nil {
		t.Fatalf("GetLaunchJobsIncludingAttempts(second): %v", err)
	}
	if len(jobs) != 1 {
		t.Fatalf("second instance: got %d jobs, want 1", len(jobs))
	}
	got = jobs[0]
	if got.ID != 610 {
		t.Fatalf("second instance: job ID = %d, want 610", got.ID)
	}
	if got.LaunchID == nil || *got.LaunchID != secondInstance {
		t.Fatalf("second instance: membership launch = %v, want %d", got.LaunchID, secondInstance)
	}
	if got.Status != StatusFailed {
		t.Fatalf("second instance: failed display status = %q, want %q", got.Status, StatusFailed)
	}
	if got.EndTime == nil || *got.EndTime != secondAttemptEnd {
		t.Fatalf("second instance: EndTime = %v, want second attempt end %d", got.EndTime, secondAttemptEnd)
	}
	if got.ExitCode == nil || *got.ExitCode != 1 {
		t.Fatalf("second instance: ExitCode = %v, want 1", got.ExitCode)
	}
	if got.LatestRunID == nil || *got.LatestRunID != secondAttemptID {
		t.Fatalf("second instance: LatestRunID = %v, want second attempt %d", got.LatestRunID, secondAttemptID)
	}

	// Third instance: current rows in id order with the live attempt's facts.
	jobs, err = GetLaunchJobsIncludingAttempts(database, thirdInstance)
	if err != nil {
		t.Fatalf("GetLaunchJobsIncludingAttempts(third): %v", err)
	}
	if len(jobs) != 2 {
		t.Fatalf("third instance: got %d jobs, want 2", len(jobs))
	}
	if jobs[0].ID != 610 || jobs[1].ID != 611 {
		t.Fatalf("third instance: job order = [%d %d], want [610 611]", jobs[0].ID, jobs[1].ID)
	}
	current := jobs[0]
	if current.LaunchID == nil || *current.LaunchID != thirdInstance {
		t.Fatalf("third instance: membership launch = %v, want %d", current.LaunchID, thirdInstance)
	}
	if current.Status != StatusRunning {
		t.Fatalf("third instance: status = %q, want %q", current.Status, StatusRunning)
	}
	if current.StartTime <= 0 {
		t.Fatalf("third instance: StartTime = %d, want live attempt start", current.StartTime)
	}
	if current.EndTime != nil {
		t.Fatalf("third instance: EndTime = %v, want nil for open attempt", *current.EndTime)
	}
	if current.LatestRunID == nil || *current.LatestRunID != thirdAttemptID {
		t.Fatalf("third instance: LatestRunID = %v, want third attempt %d", current.LatestRunID, thirdAttemptID)
	}
	if jobs[1].Status != StatusQueued {
		t.Fatalf("third instance: job 611 status = %q, want %q", jobs[1].Status, StatusQueued)
	}
}

// TestGetLaunchJobsIncludingAttemptsPrefersMoveTargetOverHistoricalMembership
// covers a job that qualifies for two membership rows on the same instance: a
// closed attempt from an earlier placement there, plus an open move intent
// whose target attempt now points back at it. The move-target row outranks the
// historical row, so the query must return the job exactly once carrying the
// target attempt's identity, and the source instance must keep its own
// authoritative current row.
func TestGetLaunchJobsIncludingAttemptsPrefersMoveTargetOverHistoricalMembership(t *testing.T) {
	database := setupTestDB(t)

	previous, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "A100",
	})
	if err != nil {
		t.Fatalf("CreateLaunch(previous): %v", err)
	}
	source, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "runpod",
		GPUSpec:  "A100",
	})
	if err != nil {
		t.Fatalf("CreateLaunch(source): %v", err)
	}

	insertTestJob(t, database, 620, "python train.py", "/tmp", StatusQueued)

	// An earlier placement on `previous` that ended: historical membership.
	if err := SetJobLaunchID(database, 620, previous); err != nil {
		t.Fatalf("SetJobLaunchID(previous): %v", err)
	}
	if err := MarkQueuedJobRunning(database, 620); err != nil {
		t.Fatalf("MarkQueuedJobRunning(previous): %v", err)
	}
	if _, err := ResetLaunchJobs(database, previous, AttemptOutcomeOrphaned); err != nil {
		t.Fatalf("ResetLaunchJobs(previous): %v", err)
	}

	// The job now lives on `source`; an open move sends it back to `previous`.
	if err := SetJobLaunchID(database, 620, source); err != nil {
		t.Fatalf("SetJobLaunchID(source): %v", err)
	}
	var liveAttemptID int64
	if err := database.QueryRow(
		`SELECT id FROM job_attempts WHERE job_id = ? AND launch_id = ? AND end_time IS NULL`,
		620, source,
	).Scan(&liveAttemptID); err != nil {
		t.Fatalf("query live attempt: %v", err)
	}
	intent, err := CreateMoveIntent(database, CreateMoveIntentParams{
		JobID:          620,
		TargetKind:     MoveTargetExisting,
		TargetLaunchID: &previous,
	})
	if err != nil {
		t.Fatalf("CreateMoveIntent: %v", err)
	}
	targetAttempt, err := CreateMoveTargetAttempt(database, intent.ID, 620, "", &previous, StatusQueued)
	if err != nil {
		t.Fatalf("CreateMoveTargetAttempt: %v", err)
	}

	// Move target: one row, not a duplicate, and it is the move-target
	// membership (rank 1) rather than the historical row (rank 2) — the row
	// must reference the target attempt, not the earlier placement or the
	// newer attempt running on the source.
	jobs, err := GetLaunchJobsIncludingAttempts(database, previous)
	if err != nil {
		t.Fatalf("GetLaunchJobsIncludingAttempts(previous): %v", err)
	}
	if len(jobs) != 1 {
		t.Fatalf("move target: got %d jobs, want 1", len(jobs))
	}
	got := jobs[0]
	if got.ID != 620 {
		t.Fatalf("move target: job ID = %d, want 620", got.ID)
	}
	if got.LaunchID == nil || *got.LaunchID != previous {
		t.Fatalf("move target: membership launch = %v, want %d", got.LaunchID, previous)
	}
	if got.Status != StatusQueued {
		t.Fatalf("move target: status = %q, want %q", got.Status, StatusQueued)
	}
	if got.LatestRunID == nil || *got.LatestRunID != targetAttempt {
		t.Fatalf("move target: LatestRunID = %v, want target attempt %d", got.LatestRunID, targetAttempt)
	}
	if got.StartTime != 0 || got.EndTime != nil {
		t.Fatalf("move target: timing = (%d, %v), want unset target attempt timing", got.StartTime, got.EndTime)
	}

	// Source instance: the still-authoritative attempt keeps it current there,
	// and the hidden move-target attempt must not hijack the row.
	jobs, err = GetLaunchJobsIncludingAttempts(database, source)
	if err != nil {
		t.Fatalf("GetLaunchJobsIncludingAttempts(source): %v", err)
	}
	if len(jobs) != 1 {
		t.Fatalf("source: got %d jobs, want 1", len(jobs))
	}
	got = jobs[0]
	if got.ID != 620 {
		t.Fatalf("source: job ID = %d, want 620", got.ID)
	}
	if got.LaunchID == nil || *got.LaunchID != source {
		t.Fatalf("source: membership launch = %v, want %d", got.LaunchID, source)
	}
	if got.LatestRunID == nil || *got.LatestRunID != liveAttemptID {
		t.Fatalf("source: LatestRunID = %v, want live attempt %d", got.LatestRunID, liveAttemptID)
	}
}

// TestGetLaunchJobsIncludingAttemptsExcludesTombstonedAttemptHistory verifies
// tombstone handling on top of the attempt-based membership path: a tombstoned
// job stays hidden from both its historical and current instances, and an
// instance with no attempt rows at all returns an empty result.
func TestGetLaunchJobsIncludingAttemptsExcludesTombstonedAttemptHistory(t *testing.T) {
	database := setupTestDB(t)

	historicalInstance, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX 4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch(historical): %v", err)
	}
	currentInstance, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "runpod",
		GPUSpec:  "RTX 4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch(current): %v", err)
	}

	insertTestJob(t, database, 630, "python train.py", "/tmp", StatusQueued)
	if err := SetJobLaunchID(database, 630, historicalInstance); err != nil {
		t.Fatalf("SetJobLaunchID(historical): %v", err)
	}
	if err := MarkQueuedJobRunning(database, 630); err != nil {
		t.Fatalf("MarkQueuedJobRunning: %v", err)
	}
	if _, err := ResetLaunchJobs(database, historicalInstance, AttemptOutcomeOrphaned); err != nil {
		t.Fatalf("ResetLaunchJobs(historical): %v", err)
	}
	if err := SetJobLaunchID(database, 630, currentInstance); err != nil {
		t.Fatalf("SetJobLaunchID(current): %v", err)
	}

	jobs, err := GetLaunchJobsIncludingAttempts(database, historicalInstance)
	if err != nil {
		t.Fatalf("GetLaunchJobsIncludingAttempts(historical): %v", err)
	}
	if len(jobs) != 1 {
		t.Fatalf("before tombstone: got %d jobs on historical instance, want 1", len(jobs))
	}

	if _, err := database.Exec(`UPDATE jobs SET tombstoned = 1 WHERE id = ?`, 630); err != nil {
		t.Fatalf("tombstone job: %v", err)
	}

	jobs, err = GetLaunchJobsIncludingAttempts(database, historicalInstance)
	if err != nil {
		t.Fatalf("GetLaunchJobsIncludingAttempts(historical) after tombstone: %v", err)
	}
	if len(jobs) != 0 {
		t.Fatalf("after tombstone: got %d jobs on historical instance, want 0", len(jobs))
	}

	jobs, err = GetLaunchJobsIncludingAttempts(database, currentInstance)
	if err != nil {
		t.Fatalf("GetLaunchJobsIncludingAttempts(current) after tombstone: %v", err)
	}
	if len(jobs) != 0 {
		t.Fatalf("after tombstone: got %d jobs on current instance, want 0", len(jobs))
	}

	// An instance with no attempt rows at all returns an empty result.
	emptyInstance, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "A40",
	})
	if err != nil {
		t.Fatalf("CreateLaunch(empty): %v", err)
	}
	jobs, err = GetLaunchJobsIncludingAttempts(database, emptyInstance)
	if err != nil {
		t.Fatalf("GetLaunchJobsIncludingAttempts(empty): %v", err)
	}
	if len(jobs) != 0 {
		t.Fatalf("empty instance: got %d jobs, want 0", len(jobs))
	}
}
