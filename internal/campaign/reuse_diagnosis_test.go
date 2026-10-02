package campaign

import (
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
)

// TestMatchJobToInstanceDiagnosed_Codes pins the reuse-mismatch vocabulary:
// every code is produced by at least one fixture, and each rejection carries
// prose alongside its code. Codes are a cross-process contract (they surface
// in placement_diagnosis.rejected_instances[].reason) — this table is the
// executable form of that contract.
func TestMatchJobToInstanceDiagnosed_Codes(t *testing.T) {
	spend := 200
	maxTime := 3600
	cores := 8
	mem := 64
	count2 := 2
	memFloor := 80
	diskFloor := 500

	newCap := func(inst *db.Launch) InstanceCapacity {
		return InstanceCapacity{Instance: inst, DiskFreeGB: 100}
	}

	tests := []struct {
		name string
		job  *db.Job
		cap  InstanceCapacity
		want MismatchCode
	}{
		{
			name: "machine pin with no reported machine",
			job:  jobPinnedTo(1, "49863"),
			cap:  newCap(&db.Launch{ID: 7001, Provider: "runpod", MachineID: ""}),
			want: MismatchMachineAffinityUnknown,
		},
		{
			name: "machine pin on another machine",
			job:  jobPinnedTo(1, "49863"),
			cap:  newCap(&db.Launch{ID: 6268, Provider: "vastai", MachineID: "140870"}),
			want: MismatchMachineAffinity,
		},
		{
			name: "provider mismatch",
			job:  &db.Job{Tags: []string{db.TagProviderVastai}},
			cap:  newCap(&db.Launch{Provider: "runpod", GPUClass: "nvidia", GPUMemGB: 80}),
			want: MismatchProvider,
		},
		{
			name: "spend ceiling missing",
			job:  &db.Job{CLIResourceOverrides: &db.CLIResourceOverrides{MaxSpendCents: &spend}},
			cap:  newCap(&db.Launch{GPUClass: "nvidia", GPUMemGB: 80}),
			want: MismatchSpendCeilingMissing,
		},
		{
			name: "spend ceiling exceeded",
			job:  &db.Job{CLIResourceOverrides: &db.CLIResourceOverrides{MaxSpendCents: &spend}},
			cap:  newCap(&db.Launch{GPUClass: "nvidia", GPUMemGB: 80, MaxSpendCents: 500}),
			want: MismatchSpendCeilingExceeded,
		},
		{
			name: "time ceiling missing",
			job:  &db.Job{CLIResourceOverrides: &db.CLIResourceOverrides{MaxTimeSeconds: &maxTime}},
			cap:  newCap(&db.Launch{GPUClass: "nvidia", GPUMemGB: 80}),
			want: MismatchTimeCeilingMissing,
		},
		{
			name: "time ceiling exceeded",
			job:  &db.Job{CLIResourceOverrides: &db.CLIResourceOverrides{MaxTimeSeconds: &maxTime}},
			cap:  newCap(&db.Launch{GPUClass: "nvidia", GPUMemGB: 80, MaxTimeSeconds: 2 * 3600}),
			want: MismatchTimeCeilingExceeded,
		},
		{
			name: "interruptible instance for a non-interruptible job",
			job:  &db.Job{},
			cap:  newCap(&db.Launch{GPUClass: "nvidia", GPUMemGB: 80, InstanceType: cloud.InstanceTypeInterruptible}),
			want: MismatchInstanceType,
		},
		{
			name: "runpod cloud type requires runpod",
			job:  &db.Job{CLIResourceOverrides: &db.CLIResourceOverrides{RunpodCloudType: cloud.RunpodCloudTypeSecure}},
			cap:  newCap(&db.Launch{Provider: "vastai", GPUClass: "nvidia", GPUMemGB: 80}),
			want: MismatchCloudTypeRequiresRunpod,
		},
		{
			name: "runpod cloud type unknown",
			job:  &db.Job{CLIResourceOverrides: &db.CLIResourceOverrides{RunpodCloudType: cloud.RunpodCloudTypeSecure}},
			cap:  newCap(&db.Launch{Provider: "runpod", GPUClass: "nvidia", GPUMemGB: 80}),
			want: MismatchCloudTypeUnknown,
		},
		{
			name: "runpod cloud type mismatch",
			job:  &db.Job{CLIResourceOverrides: &db.CLIResourceOverrides{RunpodCloudType: cloud.RunpodCloudTypeSecure}},
			cap:  newCap(&db.Launch{Provider: "runpod", GPUClass: "nvidia", GPUMemGB: 80, RunpodCloudType: cloud.RunpodCloudTypeCommunity}),
			want: MismatchCloudType,
		},
		{
			name: "image incompatible",
			job:  &db.Job{WorkingDir: testSGLangProjectDir(t), Command: "python profile_inference_sglang.py", GPUClass: "nvidia"},
			cap: newCap(&db.Launch{Provider: "vastai", GPUClass: "NVIDIA", ResolvedGPUName: "RTX 3090",
				GPUMemGB: 24, DockerImage: "nvidia/cuda:12.8.2-devel-ubuntu22.04"}),
			want: MismatchImage,
		},
		{
			name: "cpu cores unknown",
			job:  &db.Job{CLIResourceOverrides: &db.CLIResourceOverrides{CPUCores: &cores}},
			cap:  newCap(&db.Launch{GPUClass: "nvidia", GPUMemGB: 80, CPUCores: 0}),
			want: MismatchCPUCoresUnknown,
		},
		{
			name: "cpu cores insufficient",
			job:  &db.Job{CLIResourceOverrides: &db.CLIResourceOverrides{CPUCores: &cores}},
			cap:  newCap(&db.Launch{GPUClass: "nvidia", GPUMemGB: 80, CPUCores: 4}),
			want: MismatchCPUCores,
		},
		{
			name: "host ram insufficient",
			job:  &db.Job{CLIResourceOverrides: &db.CLIResourceOverrides{CPUMemGB: &mem}},
			cap:  newCap(&db.Launch{GPUClass: "nvidia", GPUMemGB: 80, RAMGB: 8}),
			want: MismatchHostRAM,
		},
		{
			name: "interconnect mismatch",
			job:  &db.Job{CLIResourceOverrides: &db.CLIResourceOverrides{Interconnect: "nvlink"}},
			cap:  newCap(&db.Launch{GPUClass: "nvidia", GPUMemGB: 80}),
			want: MismatchInterconnect,
		},
		{
			name: "gpu class mismatch",
			job:  &db.Job{GPUClass: "A100"},
			cap:  newCap(&db.Launch{GPUClass: "RTX 4090", ResolvedGPUName: "RTX 4090", GPUMemGB: 24}),
			want: MismatchGPUClass,
		},
		{
			name: "gpu count insufficient",
			job:  &db.Job{CLIResourceOverrides: &db.CLIResourceOverrides{GPUCount: &count2}},
			cap:  newCap(&db.Launch{GPUClass: "nvidia", GPUMemGB: 80, NumGPUs: 1}),
			want: MismatchGPUCount,
		},
		{
			name: "gpu memory insufficient",
			job:  &db.Job{GPUClass: "a100", GPUMemGB: &memFloor},
			cap:  newCap(&db.Launch{GPUClass: "a100", ResolvedGPUName: "A100 PCIE", GPUMemGB: 40}),
			want: MismatchGPUMemory,
		},
		{
			name: "compute capability unknown under max cap",
			job:  &db.Job{GPUClass: "nvidia", MaxComputeCap: "9.0"},
			cap:  newCap(&db.Launch{GPUClass: "nvidia", GPUMemGB: 80, ResolvedGPUName: "Mystery Accelerator Z9"}),
			want: MismatchComputeCapUnknown,
		},
		{
			name: "compute capability too new",
			job:  &db.Job{GPUClass: "h100", MaxComputeCap: "8.0"},
			cap:  newCap(&db.Launch{GPUClass: "h100", ResolvedGPUName: "H100", GPUMemGB: 80, CUDAVersion: 12.8}),
			want: MismatchComputeCapTooNew,
		},
		{
			// The driver meets the floor the CUDA floor derives, so the CUDA
			// floor is the first unmet check and its evidence is what is missing.
			name: "cuda compatibility unknown",
			job:  &db.Job{GPUClass: "nvidia", CLIResourceOverrides: &db.CLIResourceOverrides{MinCUDAVersion: "12.8"}},
			cap:  newCap(&db.Launch{GPUClass: "nvidia", GPUMemGB: 80, DriverVersion: "570.86.15"}),
			want: MismatchCUDAUnknown,
		},
		{
			name: "cuda compatibility insufficient",
			job:  &db.Job{GPUClass: "nvidia", CLIResourceOverrides: &db.CLIResourceOverrides{MinCUDAVersion: "12.8"}},
			cap:  newCap(&db.Launch{GPUClass: "nvidia", GPUMemGB: 80, CUDAVersion: 12.4}),
			want: MismatchCUDA,
		},
		{
			name: "derived driver floor without recorded facts",
			job:  derivedDriverFloorJob(t),
			cap:  newCap(&db.Launch{GPUClass: "nvidia", ResolvedGPUName: "RTX 4090", GPUMemGB: 24}),
			want: MismatchCompatibility,
		},
		{
			name: "broad nvidia job does not reuse a premium accelerator",
			job:  &db.Job{GPUClass: "nvidia"},
			cap:  newCap(&db.Launch{GPUClass: "h100", ResolvedGPUName: "H100 SXM", GPUMemGB: 80}),
			want: MismatchPremiumAccelerator,
		},
		{
			name: "disk floor insufficient",
			job:  &db.Job{GPUClass: "nvidia", Metadata: &db.JobMetadata{Disk: &db.JobDiskMetadata{DiskGB: diskFloor}}},
			cap:  newCap(&db.Launch{GPUClass: "nvidia", GPUMemGB: 80, DiskGB: 100}),
			want: MismatchDisk,
		},
		{
			name: "grace period too short",
			job:  &db.Job{GPUClass: "nvidia"},
			cap:  InstanceCapacity{Instance: &db.Launch{GPUClass: "nvidia", GPUMemGB: 80}, DiskFreeGB: 100, GraceRemaining: time.Minute},
			want: MismatchGrace,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ok, reason, code := MatchJobToInstanceDiagnosed(tt.job, tt.cap)
			if ok {
				t.Fatalf("MatchJobToInstanceDiagnosed() = compatible, want rejection with code %s", tt.want)
			}
			if code != tt.want {
				t.Fatalf("code = %q, want %q (reason %q)", code, tt.want, reason)
			}
			if reason == "" {
				t.Fatalf("rejection with code %s carried no prose reason", tt.want)
			}
		})
	}

	// The WithUV diagnosed variant shares the matcher and vocabulary; exercise
	// its entry point once (nil r2 client skips the UV estimate, as in
	// MatchJobToInstance).
	ok, reason, code := MatchJobToInstanceWithUVDiagnosed(&db.Job{GPUClass: "A100"}, newCap(&db.Launch{GPUClass: "RTX 4090", ResolvedGPUName: "RTX 4090", GPUMemGB: 24}), nil)
	if ok || code != MismatchGPUClass || reason == "" {
		t.Fatalf("MatchJobToInstanceWithUVDiagnosed() = (%v, %q, %q), want gpu_class_mismatch rejection", ok, reason, code)
	}
}
