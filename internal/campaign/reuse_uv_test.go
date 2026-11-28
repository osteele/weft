package campaign

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/dataloc"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/estimate"
)

func writeReuseProject(t *testing.T, deps string) string {
	t.Helper()
	localDir := filepath.Join(t.TempDir(), "proj")
	if err := os.MkdirAll(localDir, 0o755); err != nil {
		t.Fatalf("mkdir local dir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(localDir, "pyproject.toml"), []byte("[project]\ndependencies = ["+deps+"]\n"), 0o644); err != nil {
		t.Fatalf("write pyproject.toml: %v", err)
	}
	if err := os.WriteFile(filepath.Join(localDir, "uv.lock"), []byte("lock\n"), 0o644); err != nil {
		t.Fatalf("write uv.lock: %v", err)
	}
	return localDir
}

func writeReuseTorchLock(t *testing.T, dir, version string) {
	t.Helper()
	lock := "# test project: " + dir + "\n[[package]]\nname = \"torch\"\nversion = \"" + version + "\"\n"
	if err := os.WriteFile(filepath.Join(dir, "uv.lock"), []byte(lock), 0o644); err != nil {
		t.Fatalf("write torch uv.lock: %v", err)
	}
}

func TestMatchGroupToInstance_AccountsForCachedUVSyncDisk(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)

	localDir := filepath.Join(t.TempDir(), "proj")
	if err := os.MkdirAll(localDir, 0o755); err != nil {
		t.Fatalf("mkdir local dir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(localDir, "uv.lock"), []byte("lock\n"), 0o644); err != nil {
		t.Fatalf("write uv.lock: %v", err)
	}

	writeCachedUVManifest(t, home, localDir, &estimate.UVManifestRef{
		LockfileHash: estimate.LockfileHash([]string{localDir})[localDir],
		Platform:     "linux-amd64",
		CollectedAt:  time.Now().UTC(),
		Packages: []estimate.UVPackageRef{
			{Name: "torch", Version: "1.0.0", InstalledBytes: 12_000_000_000},
		},
	})

	group := InstanceGroup{
		Jobs: []*db.Job{
			{ID: 1, WorkingDir: localDir},
		},
	}
	cap := InstanceCapacity{
		Instance:   &db.Launch{DiskGB: 100, GPUMemGB: 24},
		DiskFreeGB: 10,
	}

	ok, reason := MatchGroupToInstance(group, cap)
	if ok {
		t.Fatal("MatchGroupToInstance unexpectedly accepted instance with insufficient disk for uv sync")
	}
	// The attempt holds the 12GB environment's archives in its own private
	// uv cache and installs an independent 12GB copy from them
	// (UV_LINK_MODE=copy); no earlier attempt's cache serves it.
	if reason != "disk insufficient: need=24GB free=10GB" {
		t.Fatalf("reason = %q, want disk insufficiency from the attempt's copied environment plus cache", reason)
	}
}

// A cached manifest whose entries carry no known size must not make the
// attempt's environment look free: reuse admission treats it as missing and
// falls back to the conservative CUDA setup budget instead.
func TestMatchGroupToInstance_SizelessUVManifestIsNotFreeDisk(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)

	localDir := writeReuseProject(t, `"torch"`)
	writeCachedUVManifest(t, home, localDir, &estimate.UVManifestRef{
		LockfileHash: estimate.LockfileHash([]string{localDir})[localDir],
		Platform:     "linux-amd64",
		Packages:     []estimate.UVPackageRef{{Name: "torch", Version: "2.2.1"}},
	})

	group := InstanceGroup{
		Jobs: []*db.Job{
			{ID: 1, WorkingDir: localDir},
		},
	}
	cap := InstanceCapacity{
		Instance: &db.Launch{
			DiskGB:      100,
			GPUMemGB:    24,
			DockerImage: "nvidia/cuda:12.8.1-devel-ubuntu22.04",
		},
		DiskFreeGB: CUDAOverheadGB - 1,
	}

	ok, reason := MatchGroupToInstance(group, cap)
	if ok {
		t.Fatal("sizeless uv manifest made the attempt's environment look free")
	}
	if !strings.Contains(reason, fmt.Sprintf("need=%dGB", CUDAOverheadGB)) || !strings.Contains(reason, "CUDA packages not provided by image") {
		t.Fatalf("reason = %q, want the conservative CUDA setup fallback, not a manifest-sized zero", reason)
	}
}

func TestMatchGroupToInstance_RejectsGroupRequiringVastCapAdd(t *testing.T) {
	group := InstanceGroup{
		VastCapAdd: []string{"SYS_ADMIN"},
		Jobs:       []*db.Job{{ID: 1}},
	}
	cap := InstanceCapacity{
		Instance: &db.Launch{DiskGB: 100, GPUMemGB: 24},
	}

	ok, reason := MatchGroupToInstance(group, cap)
	if ok {
		t.Fatal("MatchGroupToInstance unexpectedly accepted group requiring vast-cap-add")
	}
	if reason != "requires fresh launch with vast-cap-add" {
		t.Fatalf("reason = %q, want capability guard", reason)
	}
}

func TestMatchGroupToInstance_RejectsInsufficientGPUCount(t *testing.T) {
	gpuCount := 2
	group := InstanceGroup{
		GPUClass: "a100",
		NumGPUs:  2,
		Jobs: []*db.Job{{
			ID:                   1,
			GPUClass:             "a100",
			CLIResourceOverrides: &db.CLIResourceOverrides{GPUCount: &gpuCount},
		}},
	}
	cap := InstanceCapacity{
		Instance: &db.Launch{
			GPUClass:        "a100",
			ResolvedGPUName: "A100 SXM4",
			GPUMemGB:        80,
			NumGPUs:         1,
			DiskGB:          120,
		},
		DiskFreeGB: 80,
	}

	ok, reason := MatchGroupToInstance(group, cap)
	if ok {
		t.Fatal("MatchGroupToInstance unexpectedly accepted 2-GPU job on 1-GPU instance")
	}
	if reason != "GPU count insufficient: job=2 instance=1" {
		t.Fatalf("reason = %q, want GPU count insufficiency", reason)
	}
}

func TestMatchGroupToInstance_RejectsCUDASetupOnCUDAOnlyImage(t *testing.T) {
	localDir := writeReuseProject(t, `"torch"`)
	group := InstanceGroup{
		GPUClass: "a100",
		Jobs:     []*db.Job{{ID: 1, WorkingDir: localDir}},
	}
	cap := InstanceCapacity{
		Instance: &db.Launch{
			GPUClass:        "a100",
			ResolvedGPUName: "A100 SXM4",
			DiskGB:          100,
			GPUMemGB:        24,
			DockerImage:     "nvidia/cuda:12.8.1-devel-ubuntu22.04",
		},
		DiskFreeGB: CUDAOverheadGB - 1,
	}

	ok, reason := MatchGroupToInstance(group, cap)
	if ok {
		t.Fatal("MatchGroupToInstance unexpectedly accepted CUDA setup without enough free disk")
	}
	if !strings.Contains(reason, "need=18GB free=17GB") || !strings.Contains(reason, "CUDA packages not provided by image nvidia/cuda:12.8.1-devel-ubuntu22.04") {
		t.Fatalf("reason = %q, want CUDA setup disk rejection", reason)
	}

	cap.DiskFreeGB = CUDAOverheadGB
	ok, reason = MatchGroupToInstance(group, cap)
	if !ok {
		t.Fatalf("MatchGroupToInstance rejected sufficient CUDA setup disk: %s", reason)
	}
}

func TestMatchGroupToInstance_PyTorchImageRequiresFullSetupBudget(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	localDir := writeReuseProject(t, `"torch"`)
	writeReuseTorchLock(t, localDir, "2.7.0")
	if err := os.WriteFile(filepath.Join(localDir, ".python-version"), []byte("3.11\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	group := InstanceGroup{
		GPUClass: "a100",
		Jobs:     []*db.Job{{ID: 1, WorkingDir: localDir, Command: "env -u UV_NO_SYNC uv run --locked train.py"}},
	}
	cap := InstanceCapacity{
		Instance: &db.Launch{
			GPUClass:        "a100",
			ResolvedGPUName: "A100 SXM4",
			DiskGB:          100,
			GPUMemGB:        24,
			DockerImage:     "pytorch/pytorch:2.7.0-cuda12.8-cudnn9-runtime",
		},
		DiskFreeGB: 6,
	}
	if ok, _ := MatchGroupToInstance(group, cap); ok {
		t.Fatal("image tag and matching Python admitted insufficient disk for an unproven Torch shortcut")
	}
}

func TestMatchGroupToInstance_PyTorchShortcutDeclinesUnsafeOrUnprovenEligibility(t *testing.T) {
	for _, tt := range []struct {
		name, command, lockVersion, image string
	}{
		{"command clears UV_NO_SYNC", "env -u UV_NO_SYNC uv run --locked train.py", "2.7.0", "pytorch/pytorch:2.7.0-cuda12.8-cudnn9-runtime"},
		{"lock torch version differs", "python train.py", "2.6.0", "pytorch/pytorch:2.7.0-cuda12.8-cudnn9-runtime"},
		{"image torch version unknown", "python train.py", "2.7.0", "pytorch/pytorch:latest"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			localDir := writeReuseProject(t, `"torch"`)
			writeReuseTorchLock(t, localDir, tt.lockVersion)
			group := InstanceGroup{GPUClass: "a100", Jobs: []*db.Job{{ID: 1, WorkingDir: localDir, Command: tt.command}}}
			cap := InstanceCapacity{
				Instance:   &db.Launch{DiskGB: 100, GPUMemGB: 24, GPUClass: "a100", ResolvedGPUName: "A100 SXM4", DockerImage: tt.image},
				DiskFreeGB: CUDAOverheadWithPyTorchImageGB,
			}
			ok, reason := MatchGroupToInstance(group, cap)
			if ok {
				t.Fatal("MatchGroupToInstance accepted reduced image setup without proven shortcut eligibility")
			}
			if !strings.Contains(reason, "need=18GB free=6GB") {
				t.Fatalf("reason = %q, want full CUDA setup need", reason)
			}
		})
	}
}

func TestMatchGroupToInstance_PyTorchLockMismatchMatchesRuntimeEligibility(t *testing.T) {
	localDir := writeReuseProject(t, `"torch"`)
	writeReuseTorchLock(t, localDir, "2.6.0")
	job := &db.Job{ID: 1, WorkingDir: localDir, Command: "python train.py"}
	evidence := dataloc.TorchShortcutEvidence{
		PythonCompatible:            true,
		InterpreterSelectionMatches: true,
		ImagePackagesMatchLock:      true,
		EffectiveEnvironmentMatches: true,
		// The lock's torch version does not match the image tag.
		LockCurrentAndCanonical: false,
	}
	runtimeEligible := dataloc.SystemTorchShortcutEligible(job.Command, evidence)
	estimateEligible := torchShortcutEligibleForEstimate(job, evidence)
	if estimateEligible != runtimeEligible || estimateEligible {
		t.Fatalf("runtime eligible=%v, estimate eligible=%v for mismatched lock", runtimeEligible, estimateEligible)
	}
	group := InstanceGroup{GPUClass: "a100", Jobs: []*db.Job{job}}
	cap := InstanceCapacity{
		Instance:   &db.Launch{GPUClass: "a100", ResolvedGPUName: "A100 SXM4", DiskGB: 100, GPUMemGB: 24, DockerImage: "pytorch/pytorch:2.7.0-cuda12.8-cudnn9-runtime"},
		DiskFreeGB: CUDAOverheadWithPyTorchImageGB,
	}
	if ok, reason := MatchGroupToInstance(group, cap); ok || !strings.Contains(reason, "need=18GB free=6GB") {
		t.Fatalf("reuse admission = %v, %q; mismatched lock must require full CUDA headroom", ok, reason)
	}
}

func TestMatchGroupToInstance_PyTorchPrivateRegistryRequiresFullDisk(t *testing.T) {
	localDir := writeReuseProject(t, `"torch"`)
	lock := `version = 1
revision = 3
requires-python = ">=3.11"

[[package]]
name = "torch"
version = "2.7.0"
source = { registry = "https://mirror.example.com/simple" }
wheels = [{ url = "https://mirror.example.com/packages/torch-2.7.0.whl", hash = "sha256:00" }]
`
	if err := os.WriteFile(filepath.Join(localDir, "uv.lock"), []byte(lock), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := dataloc.ReadImageTorchLock(filepath.Join(localDir, "uv.lock")); err == nil {
		t.Fatal("private registry lock was accepted as runtime image evidence")
	}
	job := &db.Job{ID: 1, WorkingDir: localDir, Command: "python train.py"}
	evidence := dataloc.TorchShortcutEvidence{PythonCompatible: true, InterpreterSelectionMatches: true, ImagePackagesMatchLock: true, EffectiveEnvironmentMatches: true}
	if torchShortcutEligibleForEstimate(job, evidence) {
		t.Fatal("private registry lock admitted the shared Torch shortcut")
	}
	group := InstanceGroup{GPUClass: "a100", Jobs: []*db.Job{job}}
	cap := InstanceCapacity{
		Instance:   &db.Launch{GPUClass: "a100", ResolvedGPUName: "A100 SXM4", DiskGB: 100, GPUMemGB: 24, DockerImage: "pytorch/pytorch:2.7.0-cuda12.8-cudnn9-runtime"},
		DiskFreeGB: CUDAOverheadWithPyTorchImageGB,
	}
	if ok, reason := MatchGroupToInstance(group, cap); ok || !strings.Contains(reason, "need=18GB free=6GB") {
		t.Fatalf("private-registry reuse admission = %v, %q; want full CUDA headroom", ok, reason)
	}
}

func TestMatchGroupToInstance_PyTorchImageFallsBackWhenShortcutMismatch(t *testing.T) {
	localDir := writeReuseProject(t, `"torch"`)
	writeReuseTorchLock(t, localDir, "2.7.0")
	if err := os.WriteFile(filepath.Join(localDir, ".python-version"), []byte("3.13\n"), 0o644); err != nil {
		t.Fatalf("write .python-version: %v", err)
	}
	group := InstanceGroup{
		GPUClass: "a100",
		Jobs:     []*db.Job{{ID: 1, WorkingDir: localDir}},
	}
	cap := InstanceCapacity{
		Instance: &db.Launch{
			GPUClass:        "a100",
			ResolvedGPUName: "A100 SXM4",
			DiskGB:          100,
			GPUMemGB:        24,
			DockerImage:     "pytorch/pytorch:2.7.0-cuda12.8-cudnn9-runtime",
		},
		DiskFreeGB: CUDAOverheadWithPyTorchImageGB,
	}

	ok, reason := MatchGroupToInstance(group, cap)
	if ok {
		t.Fatal("MatchGroupToInstance unexpectedly accepted PyTorch image when shortcut is not compatible")
	}
	if !strings.Contains(reason, "need=18GB free=6GB") {
		t.Fatalf("reason = %q, want full CUDA setup need", reason)
	}
	if !strings.Contains(reason, "runtime Torch conformance cannot be established") || strings.Contains(reason, "CUDA packages not provided") {
		t.Fatalf("reason = %q, want conservative full-CUDA sizing for unproven image conformance", reason)
	}
}

func TestMatchGroupToInstance_RejectsExplicitRuntimeDisk(t *testing.T) {
	runtimeDisk := 24
	group := InstanceGroup{
		Jobs: []*db.Job{{
			ID: 1,
			CLIResourceOverrides: &db.CLIResourceOverrides{
				RuntimeDiskGB: &runtimeDisk,
			},
		}},
	}
	cap := InstanceCapacity{
		Instance:   &db.Launch{DiskGB: 100, GPUMemGB: 24},
		DiskFreeGB: runtimeDisk - 1,
	}

	ok, reason := MatchGroupToInstance(group, cap)
	if ok {
		t.Fatal("MatchGroupToInstance unexpectedly accepted runtime disk need")
	}
	if reason != "disk insufficient: need=24GB free=23GB" {
		t.Fatalf("reason = %q, want runtime disk rejection", reason)
	}
}

func TestMatchGroupToInstance_RejectsIncrementalIsolatedScriptEnv(t *testing.T) {
	workDir := t.TempDir()
	script := `# /// script
# dependencies = ["vllm==0.19.1", "numpy"]
# ///
print("bench")
`
	if err := os.WriteFile(filepath.Join(workDir, "bench.py"), []byte(script), 0o644); err != nil {
		t.Fatalf("write script: %v", err)
	}
	job := &db.Job{
		ID:         1,
		WorkingDir: workDir,
		Command:    "bench.py",
	}
	group := InstanceGroup{Jobs: []*db.Job{job}}
	scriptEnvGB := commandDepAttemptGB(job)
	freeGB := NonCUDAOverheadGB + scriptEnvGB - 1
	cap := InstanceCapacity{
		Instance:   &db.Launch{DiskGB: 100, GPUMemGB: 24},
		DiskFreeGB: freeGB,
	}

	ok, reason := MatchGroupToInstance(group, cap)
	if ok {
		t.Fatal("MatchGroupToInstance unexpectedly accepted incremental isolated env need")
	}
	want := fmt.Sprintf("need=%dGB free=%dGB", NonCUDAOverheadGB+scriptEnvGB, freeGB)
	if !strings.Contains(reason, want) || !strings.Contains(reason, "isolated script env estimate") {
		t.Fatalf("reason = %q, want %q with isolated env detail", reason, want)
	}
}

func TestMatchGroupToInstance_RejectsExplicitDiskFloorAboveInstance(t *testing.T) {
	diskFloor := 120
	group := InstanceGroup{
		Jobs: []*db.Job{{
			ID: 1,
			CLIResourceOverrides: &db.CLIResourceOverrides{
				DiskGB: &diskFloor,
			},
		}},
	}
	cap := InstanceCapacity{
		Instance:   &db.Launch{DiskGB: 100, GPUMemGB: 24},
		DiskFreeGB: 100,
	}

	ok, reason := MatchGroupToInstance(group, cap)
	if ok {
		t.Fatal("MatchGroupToInstance unexpectedly accepted instance below disk floor")
	}
	if reason != "disk insufficient: disk floor=120GB instance=100GB" {
		t.Fatalf("reason = %q, want disk floor rejection", reason)
	}
}

func TestMatchGroupToInstance_SmallCUDAUVManifestCannotDiscountFullSetup(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	localDir := writeReuseProject(t, `"torch"`)
	writeCachedUVManifest(t, home, localDir, &estimate.UVManifestRef{
		LockfileHash: estimate.LockfileHash([]string{localDir})[localDir],
		Platform:     "linux-amd64",
		CollectedAt:  time.Now().UTC(),
		Packages:     []estimate.UVPackageRef{{Name: "torch", Version: "2.7.0", InstalledBytes: 1_000_000_000}},
	})
	group := InstanceGroup{Jobs: []*db.Job{{ID: 1, WorkingDir: localDir}}}
	cap := InstanceCapacity{
		Instance:   &db.Launch{DiskGB: 100, GPUMemGB: 24, DockerImage: "pytorch/pytorch:2.7.0-cuda12.8-cudnn9-runtime"},
		DiskFreeGB: CUDAOverheadGB - 1,
	}
	if ok, _ := MatchGroupToInstance(group, cap); ok {
		t.Fatal("a small cached image-reuse footprint admitted insufficient disk for a full locked CUDA install")
	}
	cap.DiskFreeGB = CUDAOverheadGB
	if ok, reason := MatchGroupToInstance(group, cap); !ok {
		t.Fatalf("full CUDA setup budget rejected: %s", reason)
	}
}
