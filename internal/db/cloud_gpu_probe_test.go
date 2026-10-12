package db

import (
	"testing"

	"github.com/osteele/weft/internal/compat"
)

func TestLaunchGPUProbeRoundtrip(t *testing.T) {
	database := setupTestDB(t)
	id, err := CreateLaunch(database, &Launch{Status: LaunchStatusRunning, Provider: "runpod", GPUSpec: "RTX_4090"})
	if err != nil {
		t.Fatal(err)
	}
	before, err := GetLaunch(database, id)
	if err != nil || before.GPUProbe != nil {
		t.Fatalf("unrecorded: %+v, %v", before, err)
	}
	p := compat.GPUProbe{Status: "ok", DriverVersion: "570.133.07", CUDADriverVersion: "12.8", GPUs: []compat.ProbedGPU{{Name: "RTX 4090", ComputeCapability: "8.9"}}}
	if err := RecordLaunchGPUProbe(database, id, p); err != nil {
		t.Fatal(err)
	}
	after, err := GetLaunch(database, id)
	if err != nil || after.GPUProbe == nil || after.GPUProbe.DriverVersion != p.DriverVersion || len(after.GPUProbe.GPUs) != 1 {
		t.Fatalf("recorded: %+v, %v", after, err)
	}
	for _, invalid := range []compat.GPUProbe{
		{Status: "ok"},
		{Status: "ok", DriverVersion: "garbled"},
		{Status: "ok", DriverVersion: "570.1", CUDADriverVersion: "unknown"},
		{Status: "failed"},
		{Status: "not_applicable", DriverVersion: "570.1"},
	} {
		if err := RecordLaunchGPUProbe(database, id, invalid); err == nil {
			t.Fatalf("accepted invalid observation: %+v", invalid)
		}
	}
	after, err = GetLaunch(database, id)
	if err != nil || after.GPUProbe == nil || after.GPUProbe.DriverVersion != p.DriverVersion {
		t.Fatalf("invalid observation replaced retained driver: %+v, %v", after, err)
	}
	failed := compat.GPUProbe{Status: "failed", Error: "nvidia-smi missing"}
	if err := RecordLaunchGPUProbe(database, id, failed); err != nil {
		t.Fatal(err)
	}
	after, err = GetLaunch(database, id)
	if err != nil || after.GPUProbe == nil || after.GPUProbe.Status != "failed" || after.GPUProbe.Error != failed.Error || after.GPUProbe.DriverVersion != "" {
		t.Fatalf("failed probe: %+v, %v", after, err)
	}
}

func TestPlacementDefectExcludesMachineFromFreshAndWarmPlacement(t *testing.T) {
	database := setupTestDB(t)
	jobID, err := RecordQueuedWithGPU(database, "", t.TempDir(), "python train.py", "GPU job", "nvidia")
	if err != nil {
		t.Fatal(err)
	}
	launchID, err := CreateLaunch(database, &Launch{Status: LaunchStatusFailed, Provider: "runpod", MachineID: "incompatible"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := CreateAttempt(database, jobID, "", &launchID, StatusFailed); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`UPDATE job_attempts SET failure_reason = ? WHERE job_id = ? AND launch_id = ?`,
		FailureReasonTorchPreflightPlacementDefect, jobID, launchID); err != nil {
		t.Fatal(err)
	}
	machines, err := FailedGPUAdmissionMachineIDs(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := machines["runpod/incompatible"]; !ok {
		t.Fatalf("fresh placement can choose incompatible machine: %v", machines)
	}
	blocked, err := GPUAdmissionBlockedJobs(database, "runpod", "incompatible")
	if err != nil {
		t.Fatal(err)
	}
	if !blocked[jobID] {
		t.Fatalf("warm placement can choose incompatible machine: %v", blocked)
	}
	otherProvider, err := GPUAdmissionBlockedJobs(database, "vastai", "incompatible")
	if err != nil {
		t.Fatal(err)
	}
	if otherProvider[jobID] {
		t.Fatal("RunPod observation blocked an unrelated Vast.ai machine")
	}
	if IsInfraFailureReason(FailureReasonTorchPreflightPlacementDefect) {
		t.Fatal("machine avoidance must not make a placement defect automatically retryable")
	}
}
