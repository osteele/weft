package campaign

import (
	"context"
	"database/sql"
	"encoding/json"
	"github.com/osteele/weft/internal/dataloc"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/estimate"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestEstimateGroupDisk_NoInputs(t *testing.T) {
	group := InstanceGroup{
		Jobs: []*db.Job{{ID: 1, Command: "echo test"}},
	}
	disk, _, _ := EstimateGroupDisk(context.Background(), group, nil, nil)
	if disk != DefaultMinDiskGB {
		t.Errorf("got %d, want %d", disk, DefaultMinDiskGB)
	}
}

func TestEstimateGroupDiskIncludesAdmissionPayloadBytes(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueuedWithGPU(database, "", "/tmp/project", "true", "", "")
	if err != nil {
		t.Fatal(err)
	}
	digest := strings.Repeat("a", 64)
	if err := db.InsertJobPayload(database, db.JobPayload{
		JobID: jobID, Name: "dataset", StoredPath: "payloads/" + digest,
		SizeBytes: 60_000_000_000, SHA256: digest, R2Key: "assets/" + digest,
	}); err != nil {
		t.Fatal(err)
	}
	disk, _, _ := EstimateGroupDisk(context.Background(), InstanceGroup{Jobs: []*db.Job{{ID: jobID, Command: "true"}}}, database, nil)
	if disk < 69 {
		t.Fatalf("disk = %dGB, want at least 69GB including the 60GB payload and base overhead", disk)
	}
}

func TestEstimateGroupDisk_MinFloor(t *testing.T) {
	// Even with small inputs, should return at least DefaultMinDiskGB
	group := InstanceGroup{
		Jobs: []*db.Job{{ID: 1, Inputs: []string{"~/data/file"}}},
	}
	disk, _, _ := EstimateGroupDisk(context.Background(), group, nil, nil)
	if disk < DefaultMinDiskGB {
		t.Errorf("got %d, want >= %d", disk, DefaultMinDiskGB)
	}
}

func TestEstimateGroupEnvironmentBytesPyTorchShortcutRequiresSafeCommand(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "pyproject.toml"), []byte("[project]\ndependencies = [\"torch>=2.6\"]\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		name    string
		command string
		wantGB  int64
	}{
		{"safe command without runtime image evidence", "python train.py", attemptEnvCUDAGB},
		{"command can unset UV_NO_SYNC", "env -u UV_NO_SYNC uv run --locked train.py", attemptEnvCUDAGB},
	} {
		t.Run(tt.name, func(t *testing.T) {
			group := InstanceGroup{
				Image: "pytorch/pytorch:2.6.0-cuda12.4-cudnn9-runtime",
				Jobs: []*db.Job{
					{ID: 1, WorkingDir: dir, Command: tt.command},
					{ID: 2, WorkingDir: dir, Command: tt.command},
				},
			}
			_, details := estimateGroupEnvironmentBytes(context.Background(), group, nil, true)
			if len(details) != 1 {
				t.Fatalf("details = %#v, want one source directory", details)
			}
			want := tt.wantGB * 1_000_000_000
			if details[0].EnvBytes != want {
				t.Fatalf("estimated environment = %d bytes, want %d", details[0].EnvBytes, want)
			}
		})
	}
}

func TestCommandDepHeadroomGB_UVRunWithChargedPerAttempt(t *testing.T) {
	// FR4: heavy frameworks named via `uv run --with` are not in uv.lock, so
	// they must contribute explicit headroom. Every physical attempt builds
	// its own environment with an attempt-private uv cache, so a framework
	// shared by two jobs is charged once per job, not once per instance.
	group := InstanceGroup{Jobs: []*db.Job{
		{ID: 1, Command: "uv run --with vllm --with torch bench.py"},
		{ID: 2, Command: "uv run --with torch other.py"},
	}}
	got := commandDepHeadroomGB(group)
	want := heavyDepAttemptGB["vllm"] + heavyDepAttemptGB["torch"] + heavyDepAttemptGB["torch"]
	if got != want {
		t.Fatalf("commandDepHeadroomGB = %d, want %d (vllm+torch for job 1, torch again for job 2)", got, want)
	}
}

func TestCommandDepHeadroomGB_FromPEP723Script(t *testing.T) {
	// FR4: the reported case — vLLM declared in a PEP-723 block, not pyproject.
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "bench.py"), []byte(`# /// script
# dependencies = ["vllm>=0.5", "numpy"]
# ///
print("bench")
`), 0o644); err != nil {
		t.Fatalf("write script: %v", err)
	}
	group := InstanceGroup{Jobs: []*db.Job{{ID: 1, Command: "uv run bench.py", WorkingDir: dir}}}
	want := heavyDepAttemptGB["vllm"] + heavyDepAttemptGB["torch"]
	if got := commandDepHeadroomGB(group); got != want {
		t.Fatalf("commandDepHeadroomGB = %d, want %d", got, want)
	}
}

func TestCommandDepHeadroomGB_LMCacheIncludesTorch(t *testing.T) {
	group := InstanceGroup{Jobs: []*db.Job{
		{ID: 1, Command: "uv run --with lmcache bench.py"},
	}}
	want := heavyDepAttemptGB["lmcache"] + heavyDepAttemptGB["torch"]
	if got := commandDepHeadroomGB(group); got != want {
		t.Fatalf("commandDepHeadroomGB = %d, want %d (lmcache+torch)", got, want)
	}
	if got := commandDepAttemptGB(group.Jobs[0]); got != want {
		t.Fatalf("commandDepAttemptGB = %d, want %d (lmcache+torch)", got, want)
	}
	if !slices.Contains(dataloc.CUDAProjectPackages, "lmcache") {
		t.Fatal("CUDAProjectPackages missing lmcache")
	}
}

func TestEstimateGroupDisk_CommandHeavyDepsExceedFloor(t *testing.T) {
	// vllm+sglang+torch headroom plus CUDA overhead must push above the 50GB
	// floor, where previously a tiny model input left the env undersized.
	group := InstanceGroup{Jobs: []*db.Job{
		{ID: 1, Command: "uv run --with vllm --with sglang --with torch bench.py"},
	}}
	disk, _, _ := EstimateGroupDisk(context.Background(), group, nil, nil)
	if disk <= DefaultMinDiskGB {
		t.Fatalf("disk = %d, want > %d for a vllm+sglang+torch env", disk, DefaultMinDiskGB)
	}
}

func TestEstimateRuntimeDiskGB_DoesNotInferFromCommand(t *testing.T) {
	job := &db.Job{ID: 1, Command: "uv sync --project scripts/vllm-profiling && python bench.py"}
	if disk := EstimateRuntimeDiskGB(job); disk != 0 {
		t.Fatalf("runtime disk = %d, want 0 without explicit override", disk)
	}
}

func TestEstimateRuntimeDiskGB_UserOverride(t *testing.T) {
	job := &db.Job{
		ID:      1,
		Command: "uv sync --project scripts/vllm-profiling",
		Metadata: &db.JobMetadata{
			Disk: &db.JobDiskMetadata{RuntimeDiskGB: 42},
		},
	}
	if disk := EstimateRuntimeDiskGB(job); disk != 42 {
		t.Fatalf("runtime disk = %d, want override 42", disk)
	}
}

func TestEstimateRuntimeDiskGB_CLIOverrideWinsOverScript(t *testing.T) {
	workDir := t.TempDir()
	script := `# /// script
# [tool.weft]
# runtime-disk = 12
# ///
print("train")
`
	if err := os.WriteFile(filepath.Join(workDir, "train.py"), []byte(script), 0o644); err != nil {
		t.Fatalf("write script: %v", err)
	}
	runtimeDisk := 48
	job := &db.Job{
		ID:         1,
		WorkingDir: workDir,
		Command:    "python train.py",
		CLIResourceOverrides: &db.CLIResourceOverrides{
			RuntimeDiskGB: &runtimeDisk,
		},
	}
	if disk := EstimateRuntimeDiskGB(job); disk != 48 {
		t.Fatalf("runtime disk = %d, want CLI override 48", disk)
	}
}

func TestEstimateGroupDisks_FillsPerJobDisk(t *testing.T) {
	groups := []InstanceGroup{{
		GPUClass: "NVIDIA",
		Jobs: []*db.Job{
			{ID: 1, Metadata: &db.JobMetadata{Disk: &db.JobDiskMetadata{DiskGB: 70}}},
			{ID: 2, Metadata: &db.JobMetadata{Disk: &db.JobDiskMetadata{DiskGB: 72}}},
		},
	}}

	got, _ := EstimateGroupDisks(context.Background(), groups, nil, nil)
	if len(got) != 1 {
		t.Fatalf("groups len = %d, want 1", len(got))
	}
	if got[0].DiskGB != 72 {
		t.Fatalf("group DiskGB = %d, want max floor 72", got[0].DiskGB)
	}
	if got[0].JobDiskGB[1] != 70 || got[0].JobDiskGB[2] != 72 {
		t.Fatalf("JobDiskGB = %v, want 1:70 2:72", got[0].JobDiskGB)
	}
}

func TestEstimateGroupDisk_HonorsDiskFloor(t *testing.T) {
	group := InstanceGroup{
		Jobs: []*db.Job{{
			ID:      1,
			Command: "echo test",
			Metadata: &db.JobMetadata{
				Disk: &db.JobDiskMetadata{DiskGB: 96},
			},
		}},
	}
	if disk, _, _ := EstimateGroupDisk(context.Background(), group, nil, nil); disk != 96 {
		t.Fatalf("disk = %d, want explicit floor 96", disk)
	}
}

func TestEstimateGroupDisk_RereadsScriptDiskFloor(t *testing.T) {
	workDir := t.TempDir()
	script := `# /// script
# [tool.weft]
# disk = 96
# ///
print("train")
`
	if err := os.WriteFile(filepath.Join(workDir, "train.py"), []byte(script), 0o644); err != nil {
		t.Fatalf("write script: %v", err)
	}
	group := InstanceGroup{
		Jobs: []*db.Job{{
			ID:         1,
			WorkingDir: workDir,
			Command:    "python train.py",
		}},
	}
	if disk, _, _ := EstimateGroupDisk(context.Background(), group, nil, nil); disk != 96 {
		t.Fatalf("disk = %d, want current script floor 96", disk)
	}
}

func TestEstimateGroupDisk_CLIDiskFloorWinsOverScript(t *testing.T) {
	workDir := t.TempDir()
	script := `# /// script
# [tool.weft]
# disk = 96
# ///
print("train")
`
	if err := os.WriteFile(filepath.Join(workDir, "train.py"), []byte(script), 0o644); err != nil {
		t.Fatalf("write script: %v", err)
	}
	diskFloor := 200
	group := InstanceGroup{
		Jobs: []*db.Job{{
			ID:         1,
			WorkingDir: workDir,
			Command:    "python train.py",
			CLIResourceOverrides: &db.CLIResourceOverrides{
				DiskGB: &diskFloor,
			},
		}},
	}
	if disk, _, _ := EstimateGroupDisk(context.Background(), group, nil, nil); disk != 200 {
		t.Fatalf("disk = %d, want CLI floor 200", disk)
	}
}

func TestEstimateGroupDisk_UsesExplicitRuntimeDiskHeadroom(t *testing.T) {
	group := InstanceGroup{
		Jobs: []*db.Job{{
			ID:      1,
			Command: "uv sync --project scripts/vllm-profiling && python bench.py",
			Metadata: &db.JobMetadata{
				Disk: &db.JobDiskMetadata{RuntimeDiskGB: 12},
			},
		}},
	}
	if disk, _, _ := EstimateGroupDisk(context.Background(), group, nil, nil); disk != DefaultMinDiskGB {
		t.Fatalf("disk = %d, want floor %d; explicit runtime headroom should not exceed floor here", disk, DefaultMinDiskGB)
	}

	group.Jobs[0].Metadata.Disk.RuntimeDiskGB = 96
	if disk, _, _ := EstimateGroupDisk(context.Background(), group, nil, nil); disk != 105 {
		t.Fatalf("disk = %d, want 105 (base non-CUDA overhead plus explicit runtime headroom)", disk)
	}
}

func TestEstimateGroupDisk_UsesCachedUVManifestsPerAttempt(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	database := db.SetupTestDB(t)

	dirA := filepath.Join(t.TempDir(), "proj-a")
	dirB := filepath.Join(t.TempDir(), "proj-b")
	// The cached-manifest lookup identity is the uv.lock content hash
	// (estimate.LockfileHash), and the cache path under ~/.cache/weft is
	// content-addressable. Two projects locking identical bytes share one
	// cache entry, so the second manifest would overwrite the first instead
	// of sizing a second, distinct environment.
	projects := []struct {
		dir  string
		lock string
	}{
		{dirA, "lock a\n"},
		{dirB, "lock b\n"},
	}
	for _, project := range projects {
		// A genuine repo-rooted project: the source-root component of the
		// estimate measures bytes under publication-use holds bound to the
		// jobs, and the store refuses a job whose row has no verified
		// canonical project_root.
		if err := os.MkdirAll(filepath.Join(project.dir, ".git"), 0o755); err != nil {
			t.Fatalf("mkdir repo marker: %v", err)
		}
		if err := os.WriteFile(filepath.Join(project.dir, "uv.lock"), []byte(project.lock), 0o644); err != nil {
			t.Fatalf("write uv.lock: %v", err)
		}
	}
	jobA := recordQueuedFixtureJob(t, database, dirA, "python train.py", "uv manifest a", "")
	jobB := recordQueuedFixtureJob(t, database, dirB, "python train.py", "uv manifest b", "")

	writeCachedUVManifest(t, home, dirA, &estimate.UVManifestRef{
		LockfileHash: estimate.LockfileHash([]string{dirA})[dirA],
		Platform:     "linux-amd64",
		CollectedAt:  time.Now().UTC(),
		Packages: []estimate.UVPackageRef{
			{Name: "shared", Version: "1.0.0", InstalledBytes: 10_000_000_000},
			{Name: "only-a", Version: "1.0.0", InstalledBytes: 20_000_000_000},
		},
	})
	writeCachedUVManifest(t, home, dirB, &estimate.UVManifestRef{
		LockfileHash: estimate.LockfileHash([]string{dirB})[dirB],
		Platform:     "linux-amd64",
		CollectedAt:  time.Now().UTC(),
		Packages: []estimate.UVPackageRef{
			{Name: "shared", Version: "1.0.0", InstalledBytes: 9_000_000_000},
			{Name: "only-b", Version: "1.0.0", InstalledBytes: 15_000_000_000},
		},
	})

	group := InstanceGroup{
		Jobs: []*db.Job{mustJob(t, database, jobA), mustJob(t, database, jobB)},
	}

	disk, _, _ := EstimateGroupDisk(context.Background(), group, database, nil)

	// No uv cache is shared: each attempt holds its own private cache and
	// its own copied environment inside its exact-attempt tree, so a package
	// both projects use is not deduplicated (A: 2×30, B: 2×24): uv = 108.
	// BaseOverheadGB(6) + NonCUDAOverheadGB(3) + uv(108) + source(1) = 118
	if disk != 118 {
		t.Fatalf("disk = %d, want 118", disk)
	}
}

// Two equal-pin attempts of one project each build their own environment
// from their own private uv cache: the second attempt adds a full cache and a
// full environment copy, and nothing else.
func TestEstimateGroupDisk_ChargesEnvironmentPerAttempt(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	dir := filepath.Join(t.TempDir(), "proj")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "uv.lock"), []byte("proj-lock\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	writeCachedUVManifest(t, home, dir, &estimate.UVManifestRef{
		LockfileHash: estimate.LockfileHash([]string{dir})[dir],
		Platform:     "linux-amd64",
		CollectedAt:  time.Now().UTC(),
		Packages:     []estimate.UVPackageRef{{Name: "big", Version: "1.0.0", InstalledBytes: 30_000_000_000}},
	})
	one, _, _ := EstimateGroupDisk(context.Background(), InstanceGroup{Jobs: []*db.Job{{ID: 1, WorkingDir: dir}}}, nil, nil)
	two, _, _ := EstimateGroupDisk(context.Background(), InstanceGroup{Jobs: []*db.Job{{ID: 1, WorkingDir: dir}, {ID: 2, WorkingDir: dir}}}, nil, nil)
	// The fixture's environment is 30GB installed; the second attempt's own
	// cache holds those bytes again beside its copied environment. One more
	// GB is the second attempt's own rounded source extraction.
	const envGB = 30
	if two-one < 2*envGB {
		t.Fatalf("one attempt = %dGB, two equal-pin attempts = %dGB; the second attempt's private cache and copied environment (2×%dGB) were not both charged", one, two, envGB)
	}
	if two-one > 2*envGB+1 {
		t.Fatalf("one attempt = %dGB, two equal-pin attempts = %dGB; more than one attempt's cache and environment was added", one, two)
	}
}

// A cached manifest whose entries carry no known size must not pass as a
// zero-footprint environment: unknown package sizes must not become free
// disk, so the estimator treats such a manifest as missing and applies the
// same conservative lockfile-count fallback as an absent one.
func TestEstimateGroupDisk_SizelessManifestIsNotFreeDisk(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)

	dir := filepath.Join(t.TempDir(), "proj")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "pyproject.toml"), []byte("[project]\ndependencies = [\"torch>=2.0\"]\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	const pkgCount = 1000
	var lock []byte
	for i := 0; i < pkgCount; i++ {
		lock = append(lock, []byte("[[package]]\nname = \"p\"\nversion = \"1.0\"\n\n")...)
	}
	if err := os.WriteFile(filepath.Join(dir, "uv.lock"), lock, 0o644); err != nil {
		t.Fatal(err)
	}
	writeCachedUVManifest(t, home, dir, &estimate.UVManifestRef{
		LockfileHash: estimate.LockfileHash([]string{dir})[dir],
		Platform:     "linux-amd64",
		Packages:     []estimate.UVPackageRef{{Name: "torch", Version: "2.2.1"}},
	})
	group := InstanceGroup{Jobs: []*db.Job{{ID: 1, WorkingDir: dir}}}
	withSizeless, _, _ := EstimateGroupDisk(context.Background(), group, nil, nil)

	// The identical project with no manifest at all must estimate the same:
	// a sizeless manifest behaves as a missing one, never as zero bytes.
	t.Setenv("HOME", t.TempDir())
	withoutManifest, _, _ := EstimateGroupDisk(context.Background(), group, nil, nil)

	if withSizeless != withoutManifest {
		t.Fatalf("sizeless manifest = %dGB, no manifest = %dGB; unknown package sizes must not become free disk", withSizeless, withoutManifest)
	}
	if withoutManifest <= DefaultMinDiskGB {
		t.Fatalf("no-manifest estimate = %dGB, want above the floor so the fallback is actually exercised", withoutManifest)
	}
}

// TestEstimateGroupDisk_FallsBackToLockfileCountWhenManifestMissing verifies
// the regression case for wj1586: a CUDA project whose uv.lock had no
// corresponding manifest in the local cache or R2 must fall back to a
// per-package estimate, not collapse to overhead-only.
func TestEstimateGroupDisk_FallsBackToLockfileCountWhenManifestMissing(t *testing.T) {
	t.Setenv("HOME", t.TempDir())

	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "pyproject.toml"), []byte(`[project]
dependencies = ["torch>=2.0", "transformer-lens>=2.0"]
`), 0o644); err != nil {
		t.Fatalf("write pyproject.toml: %v", err)
	}
	// Synthesize a large uv.lock with 1000 [[package]] blocks, modeling a
	// heavy ML stack like markov-attention's where torch + nvidia-cu* +
	// transformers + jupyterlab + spacy + wandb + gradio resolve into a
	// long dependency tree.
	const pkgCount = 1000
	var b []byte
	for i := 0; i < pkgCount; i++ {
		b = append(b, []byte("[[package]]\nname = \"p\"\nversion = \"1.0\"\n\n")...)
	}
	if err := os.WriteFile(filepath.Join(dir, "uv.lock"), b, 0o644); err != nil {
		t.Fatalf("write uv.lock: %v", err)
	}

	group := InstanceGroup{Jobs: []*db.Job{{ID: 1, WorkingDir: dir}}}
	disk, _, _ := EstimateGroupDisk(context.Background(), group, nil, nil)

	// Per-package CUDA fallback is 80 MB; 1000 × 80MB = 80 GB.
	// + BaseOverheadGB (6) + CUDAOverheadGB (18) = 104 GB. Must exceed
	// DefaultMinDiskGB by a wide margin to prove the fallback engaged
	// (overhead-only would have been 24 GB, raised to floor 50).
	if disk <= DefaultMinDiskGB {
		t.Fatalf("disk = %d, want > %d (lockfile fallback should escape floor)",
			disk, DefaultMinDiskGB)
	}
	if disk < 100 {
		t.Errorf("disk = %d, want >= ~100 GB for %d-package CUDA lockfile", disk, pkgCount)
	}

	// Tiny lockfile should stay at the floor (no over-provisioning).
	smallDir := t.TempDir()
	os.WriteFile(filepath.Join(smallDir, "pyproject.toml"), []byte("[project]\ndependencies = [\"requests\"]\n"), 0o644)
	os.WriteFile(filepath.Join(smallDir, "uv.lock"), []byte("[[package]]\nname=\"p\"\nversion=\"1\"\n"), 0o644)
	smallGroup := InstanceGroup{Jobs: []*db.Job{{ID: 2, WorkingDir: smallDir}}}
	smallDisk, _, _ := EstimateGroupDisk(context.Background(), smallGroup, nil, nil)
	if smallDisk != DefaultMinDiskGB {
		t.Errorf("small lockfile disk = %d, want %d (floor)", smallDisk, DefaultMinDiskGB)
	}
}

// addHistoricalDiskRecord records a completed job with disk usage for testing empirical disk estimation.
func addHistoricalDiskRecord(t *testing.T, database *sql.DB, project, cmd string, diskBytes int64) {
	t.Helper()
	jobID, err := db.RecordQueued(database, "", "/tmp/project", cmd, "hist")
	if err != nil {
		t.Fatalf("record queued job: %v", err)
	}
	if err := db.SetJobProject(database, jobID, project); err != nil {
		t.Fatalf("set project: %v", err)
	}
	if err := db.UpsertJobPhaseTimings(database, &db.JobPhaseTimings{
		JobID:         jobID,
		DiskUsedBytes: int64Ptr(diskBytes),
	}); err != nil {
		t.Fatalf("upsert phase timings: %v", err)
	}
}

// An inventory host's disk telemetry measures its whole shared volume, not the
// job, so it never sets a command's historical peak; a rental attempt's
// samples do, including raw samples alongside an inventory attempt's summary.
func TestHistoricalPeakIgnoresInventoryHostSamples(t *testing.T) {
	database := db.SetupTestDB(t)
	const project, cmd = "llm-performance-models", "uv run scripts/spikes/transfer_ratio_test.py"
	sig, ok := commandHistorySignature(project, cmd)
	if !ok {
		t.Fatal("no history signature")
	}
	jobID, err := db.RecordQueued(database, "studio", "/tmp/project", cmd, "hist")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobProject(database, jobID, project); err != nil {
		t.Fatal(err)
	}
	// The host's sampler summarizes the shared-volume figure for the
	// inventory attempt.
	if _, err := database.Exec(`INSERT INTO job_timeseries_summaries (job_id, attempt_id, peak_disk_used_bytes, updated_at)
		SELECT job_id, id, 1765600000000, 0 FROM job_attempts WHERE job_id = ?`, jobID); err != nil {
		t.Fatal(err)
	}
	if peak, _, found, err := estimateHistoricalPeakDiskBytes(context.Background(), database, project, cmd, sig); err != nil || found {
		t.Fatalf("inventory-host sample counted as history: peak=%d found=%v err=%v", peak, found, err)
	}

	// A later rental attempt of the same job has only raw samples.
	launchID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusCompleted, Provider: "vastai", GPUSpec: "RTX 4090"})
	if err != nil {
		t.Fatal(err)
	}
	rentalAttempt, err := db.CreateAttempt(database, jobID, db.LaunchHost(launchID), &launchID, db.StatusRunning)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`INSERT INTO job_timeseries (job_id, ts, disk_total_bytes, disk_free_bytes, attempt_id) VALUES (?, 1, ?, ?, ?)`,
		jobID, int64(100_000_000_000), int64(80_000_000_000), rentalAttempt); err != nil {
		t.Fatal(err)
	}
	if peak, _, found, err := estimateHistoricalPeakDiskBytes(context.Background(), database, project, cmd, sig); err != nil || !found || peak != 20_000_000_000 {
		t.Fatalf("rental raw history = %d (found %v, err %v), want 20 GB", peak, found, err)
	}
}

// llmPerfModelsTestGroup returns a two-job group for the llm-performance-models project.
func llmPerfModelsTestGroup() InstanceGroup {
	return InstanceGroup{
		Jobs: []*db.Job{
			{ID: 222, Project: "llm-performance-models", Command: "bash scripts/collect_all.sh --skip-vllm"},
			{ID: 223, Project: "llm-performance-models", Command: "uv run python scripts/calibrate_power.py --duration 10 --sweep"},
		},
	}
}

func TestEstimateGroupDisk_UsesEmpiricalHistoryWhenAllJobsMatch(t *testing.T) {
	database := db.SetupTestDB(t)
	addHistoricalDiskRecord(t, database, "llm-performance-models", "bash scripts/collect_all.sh --skip-vllm", 47_607_521_280)
	addHistoricalDiskRecord(t, database, "llm-performance-models", "uv run python scripts/calibrate_power.py --duration 10 --sweep", 47_607_513_088)

	group := llmPerfModelsTestGroup()
	for _, job := range group.Jobs {
		single, _, _ := EstimateGroupDisk(context.Background(), InstanceGroup{Jobs: []*db.Job{job}}, database, nil)
		if single != 60 {
			t.Fatalf("job %d alone = %dGB, want 60 from its own empirical peak", job.ID, single)
		}
	}
	// Both attempts build their own tree on the rental (the wrapper's
	// hidden uv environments included), so the pair costs more than either
	// alone; see TestEstimateGroupDisk_HistoryChargesEveryAttemptsPrivateTree.
	if disk, _, _ := EstimateGroupDisk(context.Background(), group, database, nil); disk <= 60 {
		t.Fatalf("disk = %d, want more than one attempt's 60GB", disk)
	}
}

// A historical peak covers the rental's shared bytes plus one attempt's own
// tree, including environments a shell wrapper built through uv that no
// input estimate can see. A second attempt of the same command — whose
// private uv cache and environments the agent never shares — adds its own
// tree, but not the shared bytes again.
func TestEstimateGroupDisk_HistoryChargesEveryAttemptsPrivateTree(t *testing.T) {
	database := db.SetupTestDB(t)
	const project, command = "hidden-env-proj", "sh launch.sh"
	const peakBytes int64 = 70_000_000_000
	addHistoricalDiskRecord(t, database, project, command, peakBytes)

	attempt := func(id int64) *db.Job { return &db.Job{ID: id, Project: project, Command: command} }
	one, _, _ := EstimateGroupDisk(context.Background(), InstanceGroup{Jobs: []*db.Job{attempt(1)}}, database, nil)
	two, _, _ := EstimateGroupDisk(context.Background(), InstanceGroup{Jobs: []*db.Job{attempt(1), attempt(2)}}, database, nil)

	// No inputs and the default image: the shared bytes are the base image
	// overhead, so the second attempt's own tree is at least the rest.
	privateGB := int((peakBytes - BaseOverheadGB*1_000_000_000) / 1_000_000_000)
	if two-one < privateGB {
		t.Fatalf("one attempt = %dGB, two = %dGB; the second attempt's %dGB private tree was not charged", one, two, privateGB)
	}
	// Upper bound: the private tree under the same empirical margin, plus
	// rounding slack — less than a whole second peak.
	if limit := int(float64(privateGB)*EmpiricalDiskSafetyMultiplier) + 2; two-one > limit {
		t.Fatalf("one attempt = %dGB, two = %dGB (> %dGB); the second attempt was charged the shared bytes again", one, two, limit)
	}
}

func TestEstimateGroupDisk_FallsBackWhenAnyJobLacksHistory(t *testing.T) {
	database := db.SetupTestDB(t)
	addHistoricalDiskRecord(t, database, "llm-performance-models", "bash scripts/collect_all.sh --skip-vllm", 47_607_521_280)
	// Second job has no history → should fall back

	disk, _, _ := EstimateGroupDisk(context.Background(), llmPerfModelsTestGroup(), database, nil)
	if disk != DefaultMinDiskGB {
		t.Fatalf("disk = %d, want %d", disk, DefaultMinDiskGB)
	}
}

// TestEstimateGroupDisk_UnresolvedInputsGetFallback verifies that when some HF
// refs resolve but one fails (e.g. a gated model, or a dataset ref
// misrouted as a model like "hf:wikitext"), the estimator uses the
// successfully resolved bytes PLUS a per-unresolved-ref fallback budget —
// not zero HF bytes, which was the bug that caused instances to be
// provisioned with too little disk and fail with disk_full.
func TestEstimateGroupDisk_UnresolvedInputsGetFallback(t *testing.T) {
	// Model "good/model" resolves (10 GB); "wikitext" 404s as a model and
	// matches the datasets endpoint (triggering ErrHFRefIsDataset).
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/models/good/model/tree/main":
			w.Header().Set("Content-Type", "application/json")
			w.Write([]byte(`[{"path":"model.bin","size":10000000000}]`))
		case "/api/datasets/wikitext":
			w.WriteHeader(http.StatusOK)
			w.Write([]byte(`{"id":"wikitext"}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	t.Setenv("HOME", t.TempDir())
	t.Cleanup(dataloc.OverrideHFURLsForTesting(server.URL, server.Client()))

	group := InstanceGroup{
		Jobs: []*db.Job{{
			ID:     1,
			Inputs: []string{"hf:good/model", "hf:wikitext"},
		}},
	}
	disk, _, _ := EstimateGroupDisk(context.Background(), group, nil, nil)

	// hfBytes = 10 GB (good/model), unresolvedFallback = 20 GB (hf:wikitext).
	// inputDiskGB = ceil((10 + 20) * 1.5) = 45
	// overhead (default image, non-CUDA) = BaseOverheadGB(6) + NonCUDAOverheadGB(3) = 9
	// total = 45 + 0 (no uv) + 9 = 54
	if disk < 54 {
		t.Fatalf("disk = %d, want >= 54 (resolved + unresolved fallback); "+
			"without the fix this would fall back to %d (overhead only, HF bytes dropped)",
			disk, DefaultMinDiskGB)
	}
}

func TestEstimateGroupDisk_CountsNamedAssetBytes(t *testing.T) {
	database := db.SetupTestDB(t)
	if err := db.UpsertNamedAsset(database, db.NamedAsset{
		Name:        "trace-v1",
		ContentHash: strings.Repeat("a", 64),
		SizeBytes:   40_000_000_000,
		ContentType: string(dataloc.ContentTypeDirectory),
		TargetPath:  "data/trace-v1",
	}); err != nil {
		t.Fatalf("UpsertNamedAsset: %v", err)
	}
	group := InstanceGroup{Jobs: []*db.Job{{
		ID:     1,
		Inputs: []string{"asset:trace-v1"},
	}}}
	disk, _, _ := EstimateGroupDisk(context.Background(), group, database, nil)
	if disk < 69 {
		t.Fatalf("disk = %d, want >= 69 including named asset bytes", disk)
	}
}

func Test_hasCUDAPackages(t *testing.T) {
	dir := t.TempDir()

	tests := []struct {
		name    string
		content string
		want    bool
	}{
		{
			name:    "torch dependency",
			content: "[project]\ndependencies = [\n  \"torch>=2.0\",\n]\n",
			want:    true,
		},
		{
			name:    "no CUDA packages",
			content: "[project]\ndependencies = [\n  \"requests\",\n  \"numpy\",\n]\n",
			want:    false,
		},
		{
			name:    "nvidia package",
			content: "[project]\ndependencies = [\n  \"nvidia-cuda-runtime\",\n]\n",
			want:    true,
		},
		{
			name:    "jax dependency",
			content: "[project]\ndependencies = [\n  \"jax[cuda12]\",\n]\n",
			want:    true,
		},
		{
			name:    "vllm dependency",
			content: "[project]\ndependencies = [\n  \"vllm>=0.6\",\n]\n",
			want:    true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			subdir := filepath.Join(dir, tt.name)
			os.MkdirAll(subdir, 0755)
			os.WriteFile(filepath.Join(subdir, "pyproject.toml"), []byte(tt.content), 0644)

			got := hasCUDAPackages([]string{subdir})
			if got != tt.want {
				t.Errorf("hasCUDAPackages() = %v, want %v", got, tt.want)
			}
		})
	}
}

func Test_hasCUDAPackages_NoPyproject(t *testing.T) {
	dir := t.TempDir()
	if hasCUDAPackages([]string{dir}) {
		t.Error("expected false when no pyproject.toml exists")
	}
}

func writeCachedUVManifest(t *testing.T, home, dir string, manifest *estimate.UVManifestRef) {
	t.Helper()

	hash := estimate.LockfileHash([]string{dir})[dir]
	hashHex := hash[len("sha256:"):]
	cachePath := filepath.Join(home, ".cache", "weft", "uv-manifests", hashHex, "linux-amd64.json")
	if err := os.MkdirAll(filepath.Dir(cachePath), 0o755); err != nil {
		t.Fatalf("mkdir manifest cache: %v", err)
	}
	data, err := json.Marshal(manifest)
	if err != nil {
		t.Fatalf("marshal manifest: %v", err)
	}
	if err := os.WriteFile(cachePath, data, 0o644); err != nil {
		t.Fatalf("write manifest: %v", err)
	}
}

func int64Ptr(v int64) *int64 {
	return &v
}

// A user-declared cap must be able to pull the request BELOW the estimator's
// own floor, including below DefaultMinDiskGB. That is the whole point: disk
// is the one estimated quantity that becomes a server-side placement predicate
// (vast.ai disk_space>=N), so an over-estimate silently shrinks the offer pool.
func TestEstimateGroupDisk_CapLowersBelowDefaultMin(t *testing.T) {
	group := InstanceGroup{Jobs: []*db.Job{{
		ID:                   1,
		Command:              "echo test",
		CLIResourceOverrides: &db.CLIResourceOverrides{DiskMaxGB: intPtr(20)},
	}}}
	disk, _, _ := EstimateGroupDisk(context.Background(), group, nil, nil)
	if disk != 20 {
		t.Fatalf("disk = %d, want 20 (cap must override DefaultMinDiskGB=%d)", disk, DefaultMinDiskGB)
	}
}

// A cap above the estimate is a no-op — it is a ceiling, not a request.
func TestEstimateGroupDisk_CapAboveEstimateIsNoOp(t *testing.T) {
	group := InstanceGroup{Jobs: []*db.Job{{
		ID:                   1,
		Command:              "echo test",
		CLIResourceOverrides: &db.CLIResourceOverrides{DiskMaxGB: intPtr(500)},
	}}}
	disk, _, _ := EstimateGroupDisk(context.Background(), group, nil, nil)
	if disk != DefaultMinDiskGB {
		t.Fatalf("disk = %d, want %d; a cap above the estimate must not raise it", disk, DefaultMinDiskGB)
	}
}

// An explicit floor and an explicit cap are contradictory. The cap is applied
// last and wins: it is the only knob that can lower the request, so letting the
// floor win would make the cap unusable on exactly the jobs that declare both.
func TestEstimateGroupDisk_CapBeatsExplicitFloor(t *testing.T) {
	group := InstanceGroup{Jobs: []*db.Job{{
		ID:      1,
		Command: "echo test",
		CLIResourceOverrides: &db.CLIResourceOverrides{
			DiskGB:    intPtr(300),
			DiskMaxGB: intPtr(80),
		},
	}}}
	disk, _, _ := EstimateGroupDisk(context.Background(), group, nil, nil)
	if disk != 80 {
		t.Fatalf("disk = %d, want 80 (cap applied after floor)", disk)
	}
}

// Across a group the cap is the MINIMUM of the declared ceilings, because
// honoring one job's ceiling means the shared instance cannot exceed it.
// Jobs that declare no cap do not contribute.
func TestEstimateGroupDisk_GroupCapIsMinOfDeclared(t *testing.T) {
	group := InstanceGroup{Jobs: []*db.Job{
		{ID: 1, Command: "echo a", CLIResourceOverrides: &db.CLIResourceOverrides{DiskMaxGB: intPtr(120)}},
		{ID: 2, Command: "echo b", CLIResourceOverrides: &db.CLIResourceOverrides{DiskMaxGB: intPtr(90)}},
		{ID: 3, Command: "echo c"}, // no cap declared — must not contribute
	}}
	if got := groupDiskCapGB(group); got != 90 {
		t.Fatalf("groupDiskCapGB = %d, want 90 (min across declared caps)", got)
	}
}

// A group where nobody declares a cap must report 0 (no cap), not a spurious
// minimum derived from the undeclared jobs.
func TestEstimateGroupDisk_NoCapDeclared(t *testing.T) {
	group := InstanceGroup{Jobs: []*db.Job{
		{ID: 1, Command: "echo a"},
		{ID: 2, Command: "echo b"},
	}}
	if got := groupDiskCapGB(group); got != 0 {
		t.Fatalf("groupDiskCapGB = %d, want 0 when no job declares a cap", got)
	}
}

// Job metadata is the persisted form of the cap (set by --disk-max at submit),
// and must be honored when no CLI override is present.
func TestEstimateGroupDisk_CapFromJobMetadata(t *testing.T) {
	group := InstanceGroup{Jobs: []*db.Job{{
		ID:       1,
		Command:  "echo test",
		Metadata: &db.JobMetadata{Disk: &db.JobDiskMetadata{DiskMaxGB: 30}},
	}}}
	disk, _, _ := EstimateGroupDisk(context.Background(), group, nil, nil)
	if disk != 30 {
		t.Fatalf("disk = %d, want 30 from job metadata", disk)
	}
}

func TestGroupCUDAEnvironmentFloorSurvivesSmallCachedImageFootprint(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	localDir := writeReuseProject(t, `"torch"`)
	writeCachedUVManifest(t, home, localDir, &estimate.UVManifestRef{
		LockfileHash: estimate.LockfileHash([]string{localDir})[localDir],
		Platform:     "linux-amd64",
		CollectedAt:  time.Now().UTC(),
		Packages:     []estimate.UVPackageRef{{Name: "torch", Version: "2.7.0", InstalledBytes: 1_000_000_000}},
	})
	group := InstanceGroup{
		Image: "pytorch/pytorch:2.7.0-cuda12.8-cudnn9-runtime",
		Jobs: []*db.Job{
			{ID: 1, WorkingDir: localDir},
			{ID: 2, WorkingDir: localDir},
			{ID: 3, WorkingDir: localDir},
		},
	}
	got, detail := estimateGroupEnvironmentBytes(context.Background(), group, nil, true)
	want := int64(3 * attemptEnvCUDAGB * 1_000_000_000 * uvCopiesPerAttempt)
	if got != want {
		t.Fatalf("three independent CUDA environments and caches require %d bytes, got %d", want, got)
	}
	for _, dir := range detail {
		if dir.Source != DiskEnvSourceFixedPerAttempt {
			t.Fatalf("a conservative CUDA floor was presented as observed cached bytes: %s", dir.Source)
		}
	}
}
