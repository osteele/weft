package campaign

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/cloudneeds"
	"github.com/osteele/weft/internal/compat"
	"github.com/osteele/weft/internal/controlplane"
	"github.com/osteele/weft/internal/dataloc"
	"github.com/osteele/weft/internal/dataplane"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/instanceintent"
	"github.com/osteele/weft/internal/placement"
	"github.com/osteele/weft/internal/r2"
	weftsync "github.com/osteele/weft/internal/sync"
)

// testProjectDir returns a real working directory for jobs in submit tests:
// the pre-claim source validation walks the tree, so fixtures need one, and
// dispatch-time source reads take publication-use holds bound to the job, so
// it is a genuine repo root whose canonical path can be verified as the
// job's project identity.
func testProjectDir(t *testing.T) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "project")
	if err := os.MkdirAll(filepath.Join(dir, ".git"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "main.py"), []byte("print('ok')\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	return dir
}

// recordQueuedFixtureJob records real admission and the project identity a
// production submission stores, including directories with no VCS root.
func recordQueuedFixtureJob(t *testing.T, database *sql.DB, dir, command, description, gpu string) int64 {
	t.Helper()
	jobID, err := db.RecordQueuedWithGPU(database, "", dir, command, description, gpu)
	if err != nil {
		t.Fatalf("record queued job: %v", err)
	}
	if err := db.SetJobProject(database, jobID, filepath.Base(dir)); err != nil {
		t.Fatalf("record project identity: %v", err)
	}
	return jobID
}

func testSourceUploadResult(sourceDir, key string) weftsync.SourceUploadResult {
	return weftsync.SourceUploadResult{Manifest: weftsync.SourceManifest{Roots: []weftsync.SourceRoot{{
		LocalPath: sourceDir, MountBasename: filepath.Base(sourceDir), R2Key: key,
	}}}}
}

func createReusableTestLaunch(t *testing.T, database *sql.DB, launch *db.Launch) (int64, error) {
	t.Helper()
	id, err := db.CreateLaunch(database, launch)
	if err != nil {
		return 0, err
	}
	if _, err := db.UpsertLaunchLiveState(database, db.LaunchLiveState{
		LaunchID:      id,
		HeartbeatTS:   time.Now().Unix(),
		AgentProtocol: controlplane.AgentProtocolVersion,
	}); err != nil {
		return 0, err
	}
	return id, nil
}

func writeSparseTestFile(t *testing.T, path string, size int64) {
	t.Helper()
	file, err := os.Create(path)
	if err != nil {
		t.Fatalf("create sparse file %s: %v", path, err)
	}
	if err := file.Close(); err != nil {
		t.Fatalf("close sparse file %s: %v", path, err)
	}
	if err := os.Truncate(path, size); err != nil {
		t.Fatalf("truncate sparse file %s: %v", path, err)
	}
}

func testCUDAProjectDir(t *testing.T) string {
	t.Helper()
	dir := testProjectDir(t)
	if err := os.WriteFile(filepath.Join(dir, "pyproject.toml"), []byte("[project]\ndependencies = [\"torch\"]\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	return dir
}

func testSGLangProjectDir(t *testing.T) string {
	t.Helper()
	dir := testProjectDir(t)
	if err := os.WriteFile(filepath.Join(dir, "profile_inference_sglang.py"), []byte("import sglang as sgl\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	return dir
}

func TestMatchPlacementCompatibility_UsesObservedDriverForReuse(t *testing.T) {
	floor := placement.Constraints{MinDriverVersion: 570}
	inst := &db.Launch{
		Provider:      string(cloud.ProviderVastai),
		DriverVersion: "580.12",
		GPUClass:      "RTX_4090",
		NumGPUs:       1,
		GPUProbe:      &compat.GPUProbe{Status: "ok", DriverVersion: "550.127.05"},
	}
	if ok, reason, code := matchPlacementCompatibility(floor, inst); ok || code != MismatchCompatibility {
		t.Fatalf("observed driver below floor accepted: ok=%v reason=%q code=%q", ok, reason, code)
	}
	inst.GPUProbe = &compat.GPUProbe{Status: "ok", DriverVersion: "570.133.07"}
	if ok, reason, _ := matchPlacementCompatibility(floor, inst); !ok {
		t.Fatalf("observed driver at floor rejected: %s", reason)
	}
	for _, probe := range []*compat.GPUProbe{nil, {Status: "failed", Error: "nvidia-smi unavailable"}, {Status: "ok", DriverVersion: "garbled"}} {
		inst.GPUProbe = probe
		if ok, reason, _ := matchPlacementCompatibility(floor, inst); !ok {
			t.Fatalf("missing/unusable probe should use advertised driver: %s", reason)
		}
	}
}

func TestMatchPlacementCompatibility_EnforcesArchFloorWithoutGPURequest(t *testing.T) {
	// A torch job that did not request a GPU still carries a MinComputeCap floor
	// resolved from its torch wheel. Routing must enforce that floor rather than
	// short-circuiting on !NeedsGPU(). Regression for wj3229 (GTX 1080 Ti, sm_61,
	// below the torch sm_75 floor) being routed onto a generic fleet worker.
	floor := placement.Constraints{MinComputeCap: "7.5"}
	if floor.NeedsGPU() {
		t.Fatal("precondition: floored constraints should not request a GPU")
	}

	if ok, reason, code := matchPlacementCompatibility(floor, &db.Launch{ResolvedGPUName: "GTX 1080 Ti"}); ok {
		t.Fatalf("sm_61 GPU accepted for sm_75-floor job; want rejection (reason=%q)", reason)
	} else if code != MismatchComputeCapTooOld {
		t.Fatalf("code = %q, want %q", code, MismatchComputeCapTooOld)
	}
	if ok, reason, _ := matchPlacementCompatibility(floor, &db.Launch{ResolvedGPUName: "A100 PCIE"}); !ok {
		t.Fatalf("sm_80 GPU rejected for sm_75-floor job; want acceptance (reason=%q)", reason)
	}

	// A genuinely unconstrained job (no GPU request, no floor) still matches any
	// worker — the early-return path must be preserved.
	if ok, reason, _ := matchPlacementCompatibility(placement.Constraints{}, &db.Launch{ResolvedGPUName: "GTX 1080 Ti"}); !ok {
		t.Fatalf("unconstrained job rejected from a GPU worker; want acceptance (reason=%q)", reason)
	}
}

// TestMatchPlacementCompatibility_MaxCapFailsClosedOnUnknownInstance is the
// reuse-path half of the wb42 / wj2365 fix: an existing instance whose GPU
// compute capability weft cannot name must not be reused under a MaxComputeCap
// arch cap. An un-nameable card biases newer-than-the-catalog-knows, so reusing
// it risks the same runtime sm_120 kernel crash as fresh placement. Symmetric
// with the MinComputeCap floor enforced in the same function.
func TestMatchPlacementCompatibility_MaxCapFailsClosedOnUnknownInstance(t *testing.T) {
	cap := placement.Constraints{MaxComputeCap: "9.0"}
	if !cap.HasGPURuntimeBounds() {
		t.Fatal("precondition: a MaxComputeCap must count as a GPU runtime bound")
	}

	ok, reason, code := matchPlacementCompatibility(cap, &db.Launch{ResolvedGPUName: "Mystery Accelerator Z9"})
	if ok {
		t.Fatalf("uncatalogued instance reused under sm_9.0 cap; want rejection (reason=%q)", reason)
	}
	if !strings.Contains(reason, "compute capability unknown") {
		t.Errorf("reason %q should flag the unknown compute capability", reason)
	}
	if code != MismatchComputeCapUnknown {
		t.Errorf("code = %q, want %q", code, MismatchComputeCapUnknown)
	}

	// A catalogued sm_9.0 instance is reusable.
	if ok, reason, _ := matchPlacementCompatibility(cap, &db.Launch{ResolvedGPUName: "H100 NVL"}); !ok {
		t.Fatalf("sm_9.0 instance rejected under sm_9.0 cap; want reuse (reason=%q)", reason)
	}

	// A catalogued Blackwell sm_12.0 instance is genuinely too new.
	ok, reason, code = matchPlacementCompatibility(cap, &db.Launch{ResolvedGPUName: "RTX 5090"})
	if ok {
		t.Fatalf("sm_12.0 instance reused under sm_9.0 cap; want rejection (reason=%q)", reason)
	}
	if strings.Contains(reason, "unknown") {
		t.Errorf("reason %q wrongly flags unknown cap for a catalogued too-new GPU", reason)
	}
	if code != MismatchComputeCapTooNew {
		t.Errorf("code = %q, want %q", code, MismatchComputeCapTooNew)
	}
}

func TestMatchJobToInstance_GPUClass(t *testing.T) {
	tests := []struct {
		name         string
		jobClass     string
		instClass    string
		instResolved string
		want         bool
	}{
		{"exact match", "A100", "A100", "", true},
		{"case insensitive", "a100", "A100", "", true},
		{"mismatch", "A100", "RTX_4090", "", false},
		{"empty job class matches anything", "", "A100", "", true},
		{"match against resolved name", "A100", "RTX_4090", "A100", true},
		{"a6000 alias matches RTX_A6000", "a6000", "RTX_A6000", "", true},
		{"rtx-5090 alias matches RTX_5090", "rtx-5090", "RTX_5090", "", true},
		{"rtx-4080 alias matches RTX 4080S resolved", "rtx-4080", "RTX_4080S", "RTX 4080S", true},
		{"rtx-4080-super alias matches RTX 4080S resolved", "rtx-4080-super", "RTX_4080S", "RTX 4080S", true},
		{"volta matches Tesla V100 resolved", "volta", "nvidia", "Tesla V100", true},
		{"h100 broad matches pcie resolved", "h100", "H100", "H100 PCIE", true},
		{"h100 broad matches sxm resolved", "h100", "H100", "H100 SXM", true},
		{"h100 pcie matches pcie resolved", "h100-pcie", "H100", "H100 PCIE", true},
		{"h100 pcie rejects sxm resolved", "h100-pcie", "H100", "H100 SXM", false},
		{"h100 hbm3 matches sxm resolved", "h100-hbm3", "H100", "H100 SXM", true},
		{"h100 hbm3 rejects pcie resolved", "h100-hbm3", "H100", "H100 PCIE", false},
		{"h100 sxm matches hbm3 resolved", "h100-sxm", "H100", "NVIDIA H100 80GB HBM3", true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			job := &db.Job{GPUClass: tt.jobClass}
			cap := InstanceCapacity{
				Instance: &db.Launch{
					GPUClass:        tt.instClass,
					ResolvedGPUName: tt.instResolved,
					GPUMemGB:        80,
				},
				DiskFreeGB: 100,
			}
			got, reason := MatchJobToInstance(job, cap)
			if got != tt.want {
				t.Errorf("MatchJobToInstance() = %v, want %v (reason: %s)", got, tt.want, reason)
			}
		})
	}
}

func TestMatchJobToInstance_BroadNVIDIADoesNotReusePremiumAccelerator(t *testing.T) {
	mem42 := 42
	cap := InstanceCapacity{
		Instance: &db.Launch{
			GPUClass:        "H100",
			ResolvedGPUName: "H100 NVL",
			GPUMemGB:        94,
		},
		DiskFreeGB: 100,
	}

	got, reason := MatchJobToInstance(&db.Job{GPUClass: "nvidia", GPUMemGB: &mem42}, cap)
	if got {
		t.Fatalf("broad NVIDIA job matched H100 reuse; reason=%q", reason)
	}

	got, reason = MatchJobToInstance(&db.Job{GPUClass: "h100", GPUMemGB: &mem42}, cap)
	if !got {
		t.Fatalf("explicit H100 job should match H100 reuse: %s", reason)
	}
}

func TestMatchJobToInstance_RejectsNonInterruptibleJobOnInterruptibleInstance(t *testing.T) {
	cap := InstanceCapacity{
		Instance: &db.Launch{
			Provider:     string(cloud.ProviderVastai),
			GPUClass:     "nvidia",
			GPUMemGB:     24,
			InstanceType: cloud.InstanceTypeInterruptible,
		},
		DiskFreeGB: 100,
	}

	got, reason := MatchJobToInstance(&db.Job{GPUClass: "nvidia"}, cap)
	if got {
		t.Fatalf("non-interruptible job matched interruptible instance; reason=%q", reason)
	}
	if !strings.Contains(reason, "not tagged interruptible") {
		t.Fatalf("reason = %q, want interruptible tag mismatch", reason)
	}

	got, reason = MatchJobToInstance(&db.Job{GPUClass: "nvidia", Tags: []string{db.TagInterruptible}}, cap)
	if !got {
		t.Fatalf("interruptible job rejected from interruptible instance: %s", reason)
	}

	cap.Instance.InstanceType = cloud.InstanceTypeOnDemand
	got, reason = MatchJobToInstance(&db.Job{GPUClass: "nvidia"}, cap)
	if !got {
		t.Fatalf("non-interruptible job rejected from on-demand instance: %s", reason)
	}
}

func TestMatchJobToInstance_RejectsProviderAndRunpodCloudTypeMismatch(t *testing.T) {
	job := &db.Job{
		GPUClass: "nvidia",
		Tags:     []string{"provider:runpod"},
		CLIResourceOverrides: &db.CLIResourceOverrides{
			RunpodCloudType: cloud.RunpodCloudTypeSecure,
		},
	}
	cap := InstanceCapacity{
		Instance: &db.Launch{
			Provider:        string(cloud.ProviderRunpod),
			RunpodCloudType: cloud.RunpodCloudTypeCommunity,
			GPUClass:        "nvidia",
			GPUMemGB:        24,
		},
		DiskFreeGB: 100,
	}

	got, reason := MatchJobToInstance(job, cap)
	if got {
		t.Fatalf("secure RunPod job matched community RunPod instance; reason=%q", reason)
	}
	if !strings.Contains(reason, "RunPod cloud type mismatch") {
		t.Fatalf("reason = %q, want RunPod cloud type mismatch", reason)
	}

	cap.Instance.RunpodCloudType = cloud.RunpodCloudTypeSecure
	got, reason = MatchJobToInstance(job, cap)
	if !got {
		t.Fatalf("secure RunPod job rejected from secure RunPod instance: %s", reason)
	}

	cap.Instance.Provider = string(cloud.ProviderVastai)
	got, reason = MatchJobToInstance(job, cap)
	if got {
		t.Fatalf("RunPod-tagged job matched Vast.ai instance; reason=%q", reason)
	}
	if !strings.Contains(reason, "provider mismatch") {
		t.Fatalf("reason = %q, want provider mismatch", reason)
	}
}

func TestMatchJobToInstance_RejectsRequiredImageMismatch(t *testing.T) {
	job := &db.Job{
		ID:         3451,
		WorkingDir: testSGLangProjectDir(t),
		Command:    "python profile_inference_sglang.py",
		GPUClass:   "nvidia",
	}
	cap := InstanceCapacity{
		Instance: &db.Launch{
			ID:              4231,
			Provider:        string(cloud.ProviderVastai),
			GPUClass:        "NVIDIA",
			ResolvedGPUName: "RTX 3090",
			GPUMemGB:        24,
			DockerImage:     "nvidia/cuda:12.8.2-devel-ubuntu22.04",
		},
		DiskFreeGB: 100,
	}

	got, reason := MatchJobToInstance(job, cap)
	if got {
		t.Fatalf("SGLang job matched CUDA-devel instance; reason=%q", reason)
	}
	if !strings.Contains(reason, "image incompatible") ||
		!strings.Contains(reason, sglangRuntimeImage) ||
		!strings.Contains(reason, "nvidia/cuda:12.8.2-devel-ubuntu22.04") {
		t.Fatalf("reason = %q, want image mismatch with both images", reason)
	}

	cap.Instance.DockerImage = sglangRuntimeImage
	got, reason = MatchJobToInstance(job, cap)
	if !got {
		t.Fatalf("SGLang job rejected from SGLang runtime image: %s", reason)
	}
}

func TestPlanReuse_SkipsRequiredImageMismatch(t *testing.T) {
	job := &db.Job{
		ID:         3451,
		Status:     db.StatusQueued,
		WorkingDir: testSGLangProjectDir(t),
		Command:    "python profile_inference_sglang.py",
		GPUClass:   "nvidia",
	}
	instances := []InstanceCapacity{
		{
			Instance: &db.Launch{
				ID:              4231,
				Status:          db.LaunchStatusRunning,
				Provider:        string(cloud.ProviderVastai),
				GPUClass:        "NVIDIA",
				ResolvedGPUName: "RTX 3090",
				GPUMemGB:        24,
				DockerImage:     "nvidia/cuda:12.8.2-devel-ubuntu22.04",
			},
			DiskFreeGB: 100,
		},
		{
			Instance: &db.Launch{
				ID:              4232,
				Status:          db.LaunchStatusRunning,
				Provider:        string(cloud.ProviderVastai),
				GPUClass:        "NVIDIA",
				ResolvedGPUName: "RTX 3090",
				GPUMemGB:        24,
				DockerImage:     sglangRuntimeImage,
			},
			DiskFreeGB: 100,
		},
	}

	assignments, remaining := PlanReuse([]*db.Job{job}, instances)
	if len(remaining) != 0 {
		t.Fatalf("remaining = %d, want assignment to compatible image", len(remaining))
	}
	if len(assignments) != 1 {
		t.Fatalf("assignments = %d, want 1", len(assignments))
	}
	if assignments[0].Instance.Instance.ID != 4232 {
		t.Fatalf("assigned instance = %d, want 4232", assignments[0].Instance.Instance.ID)
	}
}

func TestMatchJobToInstance_AllowsLongReuseQueue(t *testing.T) {
	mem := 24
	job := &db.Job{GPUClass: "nvidia", GPUMemGB: &mem}
	cap := InstanceCapacity{
		Instance: &db.Launch{
			Status:          db.LaunchStatusRunning,
			GPUClass:        "NVIDIA",
			ResolvedGPUName: "RTX 4090",
			GPUMemGB:        24,
			NumGPUs:         1,
		},
		RunningJobCount: 7,
	}

	got, reason := MatchJobToInstance(job, cap)
	if !got {
		t.Fatalf("MatchJobToInstance() = false, want true for long queue treated as a cost signal: %s", reason)
	}
}

func TestRankForJob_AllowsLongReuseQueue(t *testing.T) {
	mem := 24
	job := &db.Job{GPUClass: "nvidia", GPUMemGB: &mem}
	cap := InstanceCapacity{
		Instance: &db.Launch{
			ID:              5063,
			Status:          db.LaunchStatusRunning,
			GPUClass:        "NVIDIA",
			ResolvedGPUName: "RTX A6000",
			GPUMemGB:        48,
			NumGPUs:         1,
		},
		RunningJobCount: 7,
	}

	got := RankForJob(job, []InstanceCapacity{cap})
	if len(got) != 1 || got[0].Instance.ID != 5063 {
		t.Fatalf("RankForJob = %+v, want long-queue instance retained", got)
	}
}

func TestFindReusableInstances_SkipsLaunchAfterDiskFailure(t *testing.T) {
	database := db.SetupTestDB(t)
	now := time.Now().Unix()
	graceDeadline := now + 3600
	_, err := database.Exec(
		`INSERT INTO launches (id, status, provider, created_at, launched_at, gpu_class, gpu_mem_gb, disk_gb, grace_started_at, grace_deadline)
		 VALUES (1, 'grace', 'runpod', ?, ?, 'nvidia', 48, 120, ?, ?)`,
		now, now, now, graceDeadline,
	)
	if err != nil {
		t.Fatalf("insert launch: %v", err)
	}
	if _, err := db.UpsertLaunchLiveState(database, db.LaunchLiveState{
		LaunchID:      1,
		HeartbeatTS:   now,
		AgentProtocol: controlplane.AgentProtocolVersion,
	}); err != nil {
		t.Fatal(err)
	}
	_, err = database.Exec(
		`INSERT INTO jobs (id, working_dir, command, created_at, tombstoned)
		 VALUES (10, '/workspace/project', 'uv run python train.py', ?, 0)`,
		now,
	)
	if err != nil {
		t.Fatalf("insert job: %v", err)
	}
	_, err = database.Exec(
		`INSERT INTO job_attempts (job_id, attempt_number, launch_id, status, start_time, end_time, exit_code, failure_reason, cloud_outcome)
		 VALUES (10, 1, 1, 'failed', ?, ?, 1, 'disk_full', 'failed')`,
		now, now+10,
	)
	if err != nil {
		t.Fatalf("insert attempt: %v", err)
	}

	instances, err := FindReusableInstances(context.Background(), database)
	if err != nil {
		t.Fatalf("FindReusableInstances: %v", err)
	}
	if len(instances) != 0 {
		t.Fatalf("FindReusableInstances returned %d instances, want 0", len(instances))
	}
}

// addPriorLaunchAttempt records a CUDA-project job that ran on the launch.
// A completed attempt's tree has been released; a running one still holds
// its tree, private uv cache, and copied environment.
func addPriorLaunchAttempt(t *testing.T, database *sql.DB, instanceID int64, completed bool) *db.Job {
	t.Helper()
	now := time.Now().Unix()
	jobID, err := db.RecordQueuedWithGPU(database, "", testCUDAProjectDir(t), "uv run python train.py", "prior", "nvidia")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU prior: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, instanceID); err != nil {
		t.Fatalf("SetJobLaunchID prior: %v", err)
	}
	if completed {
		_, err = database.Exec(
			`UPDATE job_attempts
			    SET status = ?, start_time = ?, end_time = ?, exit_code = 0, cloud_outcome = ?
			  WHERE job_id = ? AND launch_id = ?`,
			db.StatusCompleted, now-120, now-60, db.AttemptOutcomeCompleted, jobID, instanceID,
		)
	} else {
		_, err = database.Exec(
			`UPDATE job_attempts SET status = ?, start_time = ? WHERE job_id = ? AND launch_id = ?`,
			db.StatusRunning, now-120, jobID, instanceID,
		)
	}
	if err != nil {
		t.Fatalf("mark prior attempt: %v", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID prior: %v", err)
	}
	return job
}

func createDiskAccountingLaunch(t *testing.T, database *sql.DB, diskGB int) *db.Launch {
	t.Helper()
	now := time.Now().Unix()
	graceDeadline := now + 3600
	graceStarted := now - 60
	instanceID, err := createReusableTestLaunch(t, database, &db.Launch{
		Status:             db.LaunchStatusGrace,
		Provider:           "vastai",
		GPUClass:           "nvidia",
		GPUMemGB:           24,
		DiskGB:             diskGB,
		GraceStartedAt:     &graceStarted,
		GraceDeadline:      &graceDeadline,
		GracePeriodSeconds: 3600,
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	inst, err := db.GetLaunch(database, instanceID)
	if err != nil {
		t.Fatalf("GetLaunch: %v", err)
	}
	return inst
}

func reusableDiskFreeGB(t *testing.T, database *sql.DB) int {
	t.Helper()
	instances, err := FindReusableInstances(context.Background(), database)
	if err != nil {
		t.Fatalf("FindReusableInstances: %v", err)
	}
	if len(instances) != 1 {
		t.Fatalf("FindReusableInstances returned %d instances, want 1", len(instances))
	}
	return instances[0].DiskFreeGB
}

// Every live attempt on a reused rental holds its own private uv cache and
// copied environment, so a second live attempt costs one more attempt's
// footprint. A completed attempt whose tree was released leaves no uv cache
// behind: no attempt writes the rental's shared uv cache.
func TestFindReusableInstancesChargesEveryLiveAttemptsPrivateEnvironment(t *testing.T) {
	database := db.SetupTestDB(t)
	inst := createDiskAccountingLaunch(t, database, 100)
	baseFree := estimateDiskFree(inst)

	addPriorLaunchAttempt(t, database, inst.ID, true)
	if got := reusableDiskFreeGB(t, database); got != baseFree {
		t.Fatalf("DiskFreeGB = %d after a released attempt, want %d: its private cache went with its tree", got, baseFree)
	}

	live := addPriorLaunchAttempt(t, database, inst.ID, false)
	perAttemptGB, _ := estimateAttemptEnvironmentGB(live, InstanceCapacity{Instance: inst}, nil)
	if perAttemptGB <= 0 {
		t.Fatalf("live attempt environment footprint = %d, want a positive budget", perAttemptGB)
	}
	oneLive := reusableDiskFreeGB(t, database)
	if oneLive != baseFree-perAttemptGB {
		t.Fatalf("DiskFreeGB = %d with one live attempt, want %d - %d", oneLive, baseFree, perAttemptGB)
	}

	addPriorLaunchAttempt(t, database, inst.ID, false)
	if twoLive := reusableDiskFreeGB(t, database); oneLive-twoLive != perAttemptGB {
		t.Fatalf("DiskFreeGB one live = %d, two live = %d; the second attempt's own cache and environment (%dGB) were not charged once", oneLive, twoLive, perAttemptGB)
	}
}

func TestSubmitJobsToInstanceRejectsCumulativeDiskOvercommit(t *testing.T) {
	database := db.SetupTestDB(t)
	inst := createDiskAccountingLaunch(t, database, 55)
	instanceID := inst.ID

	// Two attempts still running on the rental each hold their own
	// environment and private uv cache.
	addPriorLaunchAttempt(t, database, instanceID, false)
	addPriorLaunchAttempt(t, database, instanceID, false)

	jobID, err := db.RecordQueuedWithGPU(database, "", testCUDAProjectDir(t), "uv run python train.py", "new", "nvidia")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU new: %v", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}

	_, err = SubmitJobsToInstance(context.Background(), database, nil, instanceID, []*db.Job{job})
	if err == nil {
		t.Fatal("expected cumulative disk rejection")
	}
	if !strings.Contains(err.Error(), "disk insufficient") {
		t.Fatalf("error = %v, want disk insufficient", err)
	}
}

func TestFormatReuseAssignmentsShowsEstimatedWait(t *testing.T) {
	assignments := []ReuseAssignment{{
		Job: &db.Job{ID: 1877},
		Instance: InstanceCapacity{
			Instance: &db.Launch{
				ID:       2703,
				Status:   db.LaunchStatusRunning,
				GPUSpec:  "A100",
				GPUMemGB: 80,
			},
			RunningJobCount: 11,
		},
	}}

	got := FormatReuseAssignments(assignments)
	if !strings.Contains(got, "10 job(s) ahead") {
		t.Fatalf("missing jobs-ahead detail: %s", got)
	}
	if !strings.Contains(got, "~5h wait") {
		t.Fatalf("missing estimated wait: %s", got)
	}
}

func TestMatchJobToInstance_GPUMemory(t *testing.T) {
	mem24 := 24
	mem80 := 80

	tests := []struct {
		name      string
		jobMemGB  *int
		instMemGB int
		want      bool
	}{
		{"no job mem requirement", nil, 24, true},
		{"exact match", &mem24, 24, true},
		{"sufficient", &mem24, 80, true},
		{"insufficient", &mem80, 24, false},
		// Regression: a running rental with unknown per-GPU memory (0 in DB)
		// is rejected by the matcher. The fix is at launch time — Instance
		// rows must record offer.GPUMemGB so this check has real data.
		{"unknown instance memory rejected", &mem24, 0, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			job := &db.Job{GPUMemGB: tt.jobMemGB}
			cap := InstanceCapacity{
				Instance:   &db.Launch{GPUMemGB: tt.instMemGB},
				DiskFreeGB: 100,
			}
			got, reason := MatchJobToInstance(job, cap)
			if got != tt.want {
				t.Errorf("MatchJobToInstance() = %v, want %v (reason: %s)", got, tt.want, reason)
			}
		})
	}
}

// TestMatchJobToInstance_GPUMemoryRollsBackPostHeadroom is the wj2265
// regression: a job persisted with the submit-time +2GB headroom baked in
// (gpu_class=a100, gpu_mem_gb=82) must still match an A100 80GB instance
// reporting 80GB capacity. StoredMemFloorGB rolls 82 back to 80 before the
// "job <= instance" comparison runs.
func TestMatchJobToInstance_GPUMemoryRollsBackPostHeadroom(t *testing.T) {
	mem82 := 82
	job := &db.Job{GPUClass: "a100", GPUMemGB: &mem82}
	cap := InstanceCapacity{
		Instance: &db.Launch{
			GPUClass:        "a100",
			ResolvedGPUName: "A100 SXM4",
			GPUMemGB:        80,
		},
		DiskFreeGB: 100,
	}
	got, reason := MatchJobToInstance(job, cap)
	if !got {
		t.Fatalf("MatchJobToInstance() = false, want true (reason: %s)", reason)
	}
}

func TestMatchJobToInstance_RejectsCUDAFloorFromPlacementConstraints(t *testing.T) {
	job := &db.Job{
		GPUClass: "nvidia",
		CLIResourceOverrides: &db.CLIResourceOverrides{
			MinCUDAVersion: "12.8",
		},
	}
	cap := InstanceCapacity{
		Instance: &db.Launch{
			GPUClass:        "nvidia",
			GPUMemGB:        80,
			CUDAVersion:     12.4,
			DriverVersion:   "570.86.15",
			ResolvedGPUName: "A100",
		},
		DiskFreeGB: 100,
	}
	got, reason := MatchJobToInstance(job, cap)
	if got {
		t.Fatalf("MatchJobToInstance() = true, want false for CUDA floor")
	}
	if !strings.Contains(reason, "CUDA compatibility insufficient") {
		t.Fatalf("reason = %q, want CUDA compatibility detail", reason)
	}

	cap.Instance.CUDAVersion = 12.8
	got, reason = MatchJobToInstance(job, cap)
	if !got {
		t.Fatalf("MatchJobToInstance() = false, want true after CUDA floor met: %s", reason)
	}
}

func TestMatchJobToInstance_RejectsComputeCapFromPlacementConstraints(t *testing.T) {
	job := &db.Job{
		GPUClass:      "h100",
		MaxComputeCap: "8.0",
	}
	cap := InstanceCapacity{
		Instance: &db.Launch{
			GPUClass:        "h100",
			GPUMemGB:        80,
			CUDAVersion:     12.8,
			ResolvedGPUName: "H100",
		},
		DiskFreeGB: 100,
	}
	got, reason := MatchJobToInstance(job, cap)
	if got {
		t.Fatalf("MatchJobToInstance() = true, want false for compute cap")
	}
	if !strings.Contains(reason, "compute capability too new") {
		t.Fatalf("reason = %q, want compute-cap detail", reason)
	}
}

func TestMatchJobToInstance_DiskCompatibility(t *testing.T) {
	tests := []struct {
		name              string
		jobInputs         []string
		provisionedInputs []string
		diskFreeGB        int
		instDiskGB        int
		want              bool
	}{
		{"no inputs needed", nil, nil, 50, 100, true},
		{"all inputs already cached", []string{"hf:model-a"}, []string{"hf:model-a"}, 0, 100, true},
		{"no disk info skips check", []string{"hf:model-a"}, nil, 0, 0, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			job := &db.Job{Inputs: tt.jobInputs}
			cap := InstanceCapacity{
				Instance:          &db.Launch{DiskGB: tt.instDiskGB},
				ProvisionedInputs: tt.provisionedInputs,
				DiskFreeGB:        tt.diskFreeGB,
			}
			got, _ := MatchJobToInstance(job, cap)
			if got != tt.want {
				t.Errorf("MatchJobToInstance() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestMatchJobToInstance_GraceDeadline(t *testing.T) {
	job := &db.Job{}

	// Grace with enough time remaining
	cap := InstanceCapacity{
		Instance:       &db.Launch{Status: db.LaunchStatusGrace},
		GraceRemaining: 10 * time.Minute,
		DiskFreeGB:     50,
	}
	got, _ := MatchJobToInstance(job, cap)
	if !got {
		t.Error("expected compatible with 10m grace remaining")
	}

	// Grace with too little time
	cap.GraceRemaining = 2 * time.Minute
	got, _ = MatchJobToInstance(job, cap)
	if got {
		t.Error("expected incompatible with 2m grace remaining")
	}

	// Running instance (no grace concern)
	cap.GraceRemaining = 0
	got, _ = MatchJobToInstance(job, cap)
	if !got {
		t.Error("expected compatible with running instance")
	}
}

func TestMatchJobToInstance_ComputeIntensiveCPUFloor(t *testing.T) {
	t.Setenv("WEFT_COMPUTE_CPU_CORES", "16")

	job := &db.Job{Tags: []string{db.TagComputeIntensive}}
	tests := []struct {
		name  string
		cores int
		want  bool
		part  string
	}{
		{"meets floor", 16, true, ""},
		{"below floor", 8, false, "CPU cores insufficient"},
		{"unknown", 0, false, "CPU cores unknown"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, reason := MatchJobToInstance(job, InstanceCapacity{
				Instance:   &db.Launch{CPUCores: tt.cores, GPUMemGB: 80},
				DiskFreeGB: 100,
			})
			if got != tt.want {
				t.Fatalf("MatchJobToInstance = %t, want %t (reason %q)", got, tt.want, reason)
			}
			if tt.part != "" && !strings.Contains(reason, tt.part) {
				t.Fatalf("reason = %q, want containing %q", reason, tt.part)
			}
		})
	}
}

func TestMatchJobToInstance_ComputeIntensiveCPUFloorEnvOverride(t *testing.T) {
	t.Setenv("WEFT_COMPUTE_CPU_CORES", "24")

	job := &db.Job{Tags: []string{db.TagComputeIntensive}}
	got, reason := MatchJobToInstance(job, InstanceCapacity{
		Instance:   &db.Launch{CPUCores: 16, GPUMemGB: 80},
		DiskFreeGB: 100,
	})
	if got {
		t.Fatalf("MatchJobToInstance = true, want false below env floor")
	}
	if !strings.Contains(reason, "need=24") {
		t.Fatalf("reason = %q, want env floor", reason)
	}
}

func TestReuseSource_PreservesComputeIntensiveTags(t *testing.T) {
	t.Setenv("WEFT_COMPUTE_CPU_CORES", "16")
	database := db.SetupTestDB(t)

	_, err := createReusableTestLaunch(t, database, &db.Launch{
		Status:          db.LaunchStatusRunning,
		Provider:        "vastai",
		GPUClass:        "A100",
		GPUMemGB:        80,
		ResolvedGPUName: "A100",
		CPUCores:        8,
		DiskGB:          100,
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	src := &ReuseSource{}
	candidates, err := src.Collect(t.Context(), database, placement.Constraints{
		GPUClass: "A100",
		Tags:     []string{db.TagComputeIntensive},
	}, nil)
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}
	if len(candidates) != 0 {
		t.Fatalf("candidates = %d, want 0 below CPU floor", len(candidates))
	}
}

func TestRankForJob(t *testing.T) {
	job := &db.Job{
		Inputs: []string{"hf:model-a", "hf:model-b"},
	}

	graceInstance := InstanceCapacity{
		Instance: &db.Launch{
			ID:       1,
			Status:   db.LaunchStatusGrace,
			GPUMemGB: 80,
		},
		GraceRemaining:    10 * time.Minute,
		ProvisionedInputs: []string{"hf:model-a"},
		DiskFreeGB:        100,
	}

	runningInstance := InstanceCapacity{
		Instance: &db.Launch{
			ID:       2,
			Status:   db.LaunchStatusRunning,
			GPUMemGB: 80,
		},
		ProvisionedInputs: []string{"hf:model-a", "hf:model-b"},
		DiskFreeGB:        100,
	}

	ranked := RankForJob(job, []InstanceCapacity{runningInstance, graceInstance})

	if len(ranked) != 2 {
		t.Fatalf("expected 2 results, got %d", len(ranked))
	}

	// Grace should come first (free)
	if ranked[0].Instance.ID != 1 {
		t.Errorf("expected grace instance first, got instance %d", ranked[0].Instance.ID)
	}
}

func TestSubtractInputs(t *testing.T) {
	tests := []struct {
		name        string
		jobInputs   []string
		provisioned []string
		want        int
	}{
		{"all new", []string{"a", "b"}, nil, 2},
		{"all cached", []string{"a", "b"}, []string{"a", "b"}, 0},
		{"partial overlap", []string{"a", "b", "c"}, []string{"a"}, 2},
		{"empty job", nil, []string{"a"}, 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := subtractInputs(tt.jobInputs, tt.provisioned)
			if len(result) != tt.want {
				t.Errorf("subtractInputs() returned %d items, want %d", len(result), tt.want)
			}
		})
	}
}

func TestFindReusableInstancesExcludesActiveTerminationIntent(t *testing.T) {
	database := db.SetupTestDB(t)

	runningID, err := createReusableTestLaunch(t, database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "A40",
	})
	if err != nil {
		t.Fatalf("CreateLaunch(running): %v", err)
	}
	terminatingID, err := createReusableTestLaunch(t, database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_3090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch(terminating): %v", err)
	}
	if err := db.UpdateLaunchTerminationIntent(database, terminatingID, &instanceintent.Marker{
		TerminalStatus:       db.LaunchStatusCompleted,
		TerminationReason:    db.TerminationReasonCompleted,
		RequestedAtUnix:      time.Now().Add(-30 * time.Second).Unix(),
		DestroyStartedAtUnix: time.Now().Add(-20 * time.Second).Unix(),
	}); err != nil {
		t.Fatalf("UpdateLaunchTerminationIntent: %v", err)
	}

	instances, err := FindReusableInstances(context.Background(), database)
	if err != nil {
		t.Fatalf("FindReusableInstances: %v", err)
	}

	if len(instances) != 1 {
		t.Fatalf("expected 1 reusable instance, got %d", len(instances))
	}
	if instances[0].Instance.ID != runningID {
		t.Fatalf("reusable instance id = %d, want %d", instances[0].Instance.ID, runningID)
	}
}

func TestFindReusableInstancesExcludesCordoned(t *testing.T) {
	database := db.SetupTestDB(t)

	runningID, err := createReusableTestLaunch(t, database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "A40",
	})
	if err != nil {
		t.Fatalf("CreateLaunch(running): %v", err)
	}
	cordonedID, err := createReusableTestLaunch(t, database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_3090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch(cordoned): %v", err)
	}
	if err := db.SetLaunchCordoned(database, cordonedID, true, "stale agent"); err != nil {
		t.Fatalf("SetLaunchCordoned: %v", err)
	}

	instances, err := FindReusableInstances(context.Background(), database)
	if err != nil {
		t.Fatalf("FindReusableInstances: %v", err)
	}
	if len(instances) != 1 {
		t.Fatalf("expected 1 reusable instance, got %d", len(instances))
	}
	if instances[0].Instance.ID != runningID {
		t.Fatalf("reusable instance id = %d, want %d", instances[0].Instance.ID, runningID)
	}

	if err := db.SetLaunchCordoned(database, cordonedID, false, ""); err != nil {
		t.Fatalf("SetLaunchCordoned(false): %v", err)
	}
	instances, err = FindReusableInstances(context.Background(), database)
	if err != nil {
		t.Fatalf("FindReusableInstances after uncordon: %v", err)
	}
	if len(instances) != 2 {
		t.Fatalf("expected 2 reusable instances after uncordon, got %d", len(instances))
	}
	got, err := db.GetLaunch(database, cordonedID)
	if err != nil || got == nil {
		t.Fatalf("GetLaunch: %v", err)
	}
	if got.Cordoned || got.CordonReason != "" || got.CordonedAt != nil {
		t.Fatalf("uncordon did not clear fields: cordoned=%v reason=%q at=%v",
			got.Cordoned, got.CordonReason, got.CordonedAt)
	}

	if err := db.SetLaunchCordoned(database, 999999, true, ""); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("SetLaunchCordoned on missing id: got %v, want sql.ErrNoRows", err)
	}
}

func TestFindReusableInstancesIncludesNormalGraceAndRunningInstances(t *testing.T) {
	database := db.SetupTestDB(t)

	runningID, err := createReusableTestLaunch(t, database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "A40",
	})
	if err != nil {
		t.Fatalf("CreateLaunch(running): %v", err)
	}
	graceID, err := createReusableTestLaunch(t, database, &db.Launch{
		Status:   db.LaunchStatusGrace,
		Provider: "vastai",
		GPUSpec:  "RTX_3090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch(grace): %v", err)
	}
	if err := db.SetLaunchGraceStarted(database, graceID, time.Now().Add(10*time.Minute).Unix()); err != nil {
		t.Fatalf("SetLaunchGraceStarted: %v", err)
	}

	instances, err := FindReusableInstances(context.Background(), database)
	if err != nil {
		t.Fatalf("FindReusableInstances: %v", err)
	}

	if len(instances) != 2 {
		t.Fatalf("expected 2 reusable instances, got %d", len(instances))
	}
	got := map[int64]bool{}
	for _, inst := range instances {
		got[inst.Instance.ID] = true
	}
	if !got[runningID] || !got[graceID] {
		t.Fatalf("reusable instances = %v, want both running=%d and grace=%d", got, runningID, graceID)
	}
}

func TestFindReusableInstancesExcludesStaleAgentHeartbeat(t *testing.T) {
	database := db.SetupTestDB(t)
	now := time.Now()
	readyAt := now.Add(-30 * time.Minute).Unix()

	freshID, err := createReusableTestLaunch(t, database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "A40",
	})
	if err != nil {
		t.Fatalf("CreateLaunch(fresh): %v", err)
	}
	staleID, err := createReusableTestLaunch(t, database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_A6000",
	})
	if err != nil {
		t.Fatalf("CreateLaunch(stale): %v", err)
	}
	if err := db.SetLaunchAgentReadyAtIfUnset(database, freshID, time.Unix(readyAt, 0)); err != nil {
		t.Fatalf("SetLaunchAgentReadyAtIfUnset(fresh): %v", err)
	}
	if err := db.SetLaunchAgentReadyAtIfUnset(database, staleID, time.Unix(readyAt, 0)); err != nil {
		t.Fatalf("SetLaunchAgentReadyAtIfUnset(stale): %v", err)
	}
	if _, err := db.UpsertLaunchLiveState(database, db.LaunchLiveState{
		LaunchID:      freshID,
		HeartbeatTS:   now.Add(-time.Minute).Unix(),
		AgentProtocol: controlplane.AgentProtocolVersion,
	}); err != nil {
		t.Fatalf("UpsertLaunchLiveState(fresh): %v", err)
	}
	if _, err := db.UpsertLaunchLiveState(database, db.LaunchLiveState{
		LaunchID:      staleID,
		HeartbeatTS:   now.Add(-25 * time.Minute).Unix(),
		AgentProtocol: controlplane.AgentProtocolVersion,
	}); err != nil {
		t.Fatalf("UpsertLaunchLiveState(stale): %v", err)
	}

	instances, err := FindReusableInstances(context.Background(), database)
	if err != nil {
		t.Fatalf("FindReusableInstances: %v", err)
	}
	if len(instances) != 1 {
		t.Fatalf("expected 1 reusable instance, got %d", len(instances))
	}
	if instances[0].Instance.ID != freshID {
		t.Fatalf("reusable instance id = %d, want %d", instances[0].Instance.ID, freshID)
	}
}

func TestPlanReuse_JobIDOrder(t *testing.T) {
	// Jobs with different GPU classes should still be assigned in ID order.
	instances := []InstanceCapacity{{
		Instance: &db.Launch{
			ID:       1,
			Status:   db.LaunchStatusGrace,
			GPUMemGB: 80,
		},
		GraceRemaining: 30 * time.Minute,
		DiskFreeGB:     200,
	}}

	// Submit jobs out of ID order (higher ID first), no GPU class constraint
	jobs := []*db.Job{
		{ID: 408, Status: "queued"},
		{ID: 397, Status: "queued"},
	}

	assignments, remaining := PlanReuse(jobs, instances)
	if len(remaining) != 0 {
		t.Fatalf("expected 0 remaining, got %d", len(remaining))
	}
	if len(assignments) != 2 {
		t.Fatalf("expected 2 assignments, got %d", len(assignments))
	}

	// Assignments should preserve input order (caller is responsible for sorting)
	if assignments[0].Job.ID != 408 || assignments[1].Job.ID != 397 {
		t.Errorf("PlanReuse changed job order: got [%d, %d], want [408, 397]",
			assignments[0].Job.ID, assignments[1].Job.ID)
	}
}

func TestSubmitJobsToInstanceRejectsActiveTerminationIntent(t *testing.T) {
	database := db.SetupTestDB(t)

	instanceID, err := createReusableTestLaunch(t, database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_3090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := db.UpdateLaunchTerminationIntent(database, instanceID, &instanceintent.Marker{
		TerminalStatus:       db.LaunchStatusCompleted,
		TerminationReason:    db.TerminationReasonCompleted,
		RequestedAtUnix:      time.Now().Add(-35 * time.Second).Unix(),
		DestroyStartedAtUnix: time.Now().Add(-25 * time.Second).Unix(),
	}); err != nil {
		t.Fatalf("UpdateLaunchTerminationIntent: %v", err)
	}

	jobID, err := db.RecordQueuedWithGPU(database, "", testProjectDir(t), "python train.py", "queued", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}

	_, err = SubmitJobsToInstance(context.Background(), database, nil, instanceID, []*db.Job{job})
	if err == nil {
		t.Fatal("expected SubmitJobsToInstance to reject self-destructing instance")
	}
}

func TestSubmitJobsToInstanceReportsOnlyClaimedJobs(t *testing.T) {
	for _, mixed := range []bool{false, true} {
		name := "all canceled"
		if mixed {
			name = "mixed canceled and submitted"
		}
		t.Run(name, func(t *testing.T) {
			database := db.SetupTestDB(t)
			instanceID, err := createReusableTestLaunch(t, database, &db.Launch{
				Status: db.LaunchStatusRunning, Provider: "vastai", GPUSpec: "RTX_3090",
			})
			if err != nil {
				t.Fatalf("CreateLaunch: %v", err)
			}
			canceledID := recordQueuedFixtureJob(t, database, testProjectDir(t), "python train.py", "canceled", "")
			if err := db.SetRequestedStatus(database, canceledID, db.StatusCanceled); err != nil {
				t.Fatalf("SetRequestedStatus: %v", err)
			}
			canceled, err := db.GetJobByID(database, canceledID)
			if err != nil {
				t.Fatalf("GetJobByID canceled: %v", err)
			}
			jobs := []*db.Job{canceled}
			var activeID int64
			if mixed {
				activeID = recordQueuedFixtureJob(t, database, testProjectDir(t), "python train.py", "active", "")
				active, err := db.GetJobByID(database, activeID)
				if err != nil {
					t.Fatalf("GetJobByID active: %v", err)
				}
				jobs = append(jobs, active)
			}

			previousUpload := uploadSourceToR2
			previousPut := putGraceJobPayload
			t.Cleanup(func() {
				uploadSourceToR2 = previousUpload
				putGraceJobPayload = previousPut
			})
			uploadSourceToR2 = func(_ context.Context, _ *sql.DB, _ []int64, _ *r2.Client, sourceDir string, _ []string) (weftsync.SourceUploadResult, error) {
				return testSourceUploadResult(sourceDir, "sources/test.tar.gz"), nil
			}
			var payload controlplane.GraceJobsRequest
			putGraceJobPayload = func(_ context.Context, _ controlplane.GraceStore, _ int64, _ string, got controlplane.GraceJobsRequest) error {
				payload = got
				return nil
			}

			result, err := SubmitJobsToInstance(context.Background(), database, nil, instanceID, jobs)
			if !mixed {
				if !errors.Is(err, db.ErrJobCanceled) {
					t.Fatalf("all-canceled error = %v, want ErrJobCanceled", err)
				}
				if len(result.SubmittedJobIDs) != 0 || len(payload.Jobs) != 0 {
					t.Fatalf("all-canceled result = %+v, payload jobs = %d", result, len(payload.Jobs))
				}
			} else {
				if err != nil {
					t.Fatalf("mixed submission: %v", err)
				}
				if len(result.SubmittedJobIDs) != 1 || result.SubmittedJobIDs[0] != activeID {
					t.Fatalf("submitted IDs = %v, want only active job %d", result.SubmittedJobIDs, activeID)
				}
				if len(payload.Jobs) != 1 || payload.Jobs[0].ID != activeID {
					t.Fatalf("payload jobs = %+v, want only active job %d", payload.Jobs, activeID)
				}
			}
			reloaded, err := db.GetJobByID(database, canceledID)
			if err != nil {
				t.Fatalf("reload canceled job: %v", err)
			}
			if reloaded.Status != db.StatusCanceled {
				t.Fatalf("canceled job status = %q, want canceled", reloaded.Status)
			}
		})
	}
}

// graceReuseSubmitFixture submits one job to a grace instance through the
// real submit path. Only the R2 boundary is replaced: the request write is
// captured and ack reads are answered by ackFor (nil = no ack yet).
func graceReuseSubmitFixture(t *testing.T, ackFor func(requestID string) *controlplane.GraceCommandAck) (database *sql.DB, instanceID, jobID int64, result SubmitResult, publishedRequestID *string, err error) {
	t.Helper()
	database = db.SetupTestDB(t)
	graceDeadline := time.Now().Add(MinGraceRemaining + time.Minute).Unix()
	instanceID, err = createReusableTestLaunch(t, database, &db.Launch{
		Status:        db.LaunchStatusGrace,
		Provider:      "vastai",
		GPUSpec:       "RTX_3090",
		GraceDeadline: &graceDeadline,
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	jobID = recordQueuedFixtureJob(t, database, testProjectDir(t), "python train.py", "queued", "")
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}

	prevUpload, prevPut, prevPeek := uploadSourceToR2, putGraceJobPayload, checkGraceCommandAck
	t.Cleanup(func() {
		uploadSourceToR2, putGraceJobPayload, checkGraceCommandAck = prevUpload, prevPut, prevPeek
	})
	uploadSourceToR2 = func(_ context.Context, _ *sql.DB, _ []int64, _ *r2.Client, sourceDir string, _ []string) (weftsync.SourceUploadResult, error) {
		return testSourceUploadResult(sourceDir, "sources/test.tar.gz"), nil
	}
	published := ""
	publishedRequestID = &published
	putGraceJobPayload = func(_ context.Context, _ controlplane.GraceStore, gotInstance int64, requestID string, _ controlplane.GraceJobsRequest) error {
		// The binding must exist before the receiver can see the request.
		pending, listErr := db.ListPendingReuseJobsRequests(database)
		if listErr != nil || len(pending) != 1 || pending[0].RequestID != requestID || pending[0].LaunchID != gotInstance {
			t.Fatalf("request %s published before its durable binding: %+v (%v)", requestID, pending, listErr)
		}
		published = requestID
		return nil
	}
	checkGraceCommandAck = func(_ context.Context, _ controlplane.GraceStore, _ int64, requestID string) (*controlplane.GraceCommandAck, bool, error) {
		ack := ackFor(requestID)
		return ack, ack != nil, nil
	}

	// A one-nanosecond ack bound makes the unknown case deterministic: the
	// first poll finds nothing and the wait ends without sleeping.
	ctx := controlplane.WithGraceAckTimeout(context.Background(), time.Nanosecond)
	result, err = SubmitJobsToInstance(ctx, database, &r2.Client{}, instanceID, []*db.Job{job})
	return database, instanceID, jobID, result, publishedRequestID, err
}

// A grace instance that does not answer within the bound leaves the receipt
// unknown: the claim and its durable binding stay, and no error invites the
// caller to launch the job somewhere else.
func TestSubmitJobsToInstanceKeepsClaimWhenGraceAckIsUnknown(t *testing.T) {
	database, instanceID, jobID, result, published, err := graceReuseSubmitFixture(t, func(string) *controlplane.GraceCommandAck { return nil })
	if err != nil {
		t.Fatalf("SubmitJobsToInstance: %v (an unknown receipt is not a failure)", err)
	}
	if result.ReceiptConfirmed || result.PendingRequestID == "" || result.PendingRequestID != *published {
		t.Fatalf("result = %+v, want unconfirmed receipt for published request %q", result, *published)
	}
	reloaded, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if reloaded.LaunchID == nil || *reloaded.LaunchID != instanceID {
		t.Fatalf("LaunchID = %v, want claim retained on %d", reloaded.LaunchID, instanceID)
	}
	pending, err := db.ListPendingReuseJobsRequests(database)
	if err != nil || len(pending) != 1 || pending[0].Claims[0].JobID != jobID || pending[0].Claims[0].AttemptID != *reloaded.LatestRunID {
		t.Fatalf("pending bindings = %+v (%v), want the claimed attempt bound", pending, err)
	}
}

// An exact negative acknowledgment returns the never-started claim to the
// queue, records the neutral rejection on the attempt, and clears the
// binding.
func TestSubmitJobsToInstanceRollsBackOnGraceNack(t *testing.T) {
	var claimedAttempt int64
	database, instanceID, jobID, _, published, err := graceReuseSubmitFixture(t, func(requestID string) *controlplane.GraceCommandAck {
		return &controlplane.GraceCommandAck{RequestID: requestID, Kind: controlplane.GraceCommandJobs, Accepted: false, Message: "source dir busy"}
	})
	if err == nil {
		t.Fatal("receiver rejection must return an error")
	}
	if *published == "" {
		t.Fatal("request was never published")
	}
	reloaded, getErr := db.GetJobByID(database, jobID)
	if getErr != nil {
		t.Fatal(getErr)
	}
	if reloaded.LaunchID != nil || reloaded.Status != db.StatusQueued {
		t.Fatalf("job after NACK = launch %v status %q, want unplaced queued", reloaded.LaunchID, reloaded.Status)
	}
	if err := database.QueryRow(`SELECT id FROM job_attempts WHERE job_id = ? AND launch_id = ?`, jobID, instanceID).Scan(&claimedAttempt); err != nil {
		t.Fatalf("rejected attempt row: %v", err)
	}
	var reason string
	var start sql.NullInt64
	if err := database.QueryRow(`SELECT COALESCE(abandoned_reason, ''), start_time FROM job_attempts WHERE id = ?`, claimedAttempt).Scan(&reason, &start); err != nil {
		t.Fatal(err)
	}
	if reason != db.AttemptAbandonedReuseDestinationRejected || start.Valid {
		t.Fatalf("rejected attempt reason=%q start=%v, want neutral never-started rejection", reason, start)
	}
	if pending, _ := db.ListPendingReuseJobsRequests(database); len(pending) != 0 {
		t.Fatalf("binding survived the NACK: %+v", pending)
	}
}

// An acknowledgment for a different request or command kind is not evidence
// about this request.
func TestSubmitJobsToInstanceIgnoresUnrelatedGraceAck(t *testing.T) {
	database, instanceID, jobID, result, _, err := graceReuseSubmitFixture(t, func(string) *controlplane.GraceCommandAck {
		return &controlplane.GraceCommandAck{RequestID: "someone-else", Kind: controlplane.GraceCommandJobs, Accepted: false}
	})
	if err != nil || result.ReceiptConfirmed {
		t.Fatalf("err=%v result=%+v, want pending unknown receipt", err, result)
	}
	reloaded, _ := db.GetJobByID(database, jobID)
	if reloaded.LaunchID == nil || *reloaded.LaunchID != instanceID {
		t.Fatalf("unrelated NACK released the claim: launch %v", reloaded.LaunchID)
	}
}

func TestSubmitJobsToInstanceConfirmsGraceAck(t *testing.T) {
	database, instanceID, jobID, result, _, err := graceReuseSubmitFixture(t, func(requestID string) *controlplane.GraceCommandAck {
		return &controlplane.GraceCommandAck{RequestID: requestID, Kind: controlplane.GraceCommandJobs, Accepted: true}
	})
	if err != nil || !result.ReceiptConfirmed {
		t.Fatalf("err=%v result=%+v, want confirmed receipt", err, result)
	}
	reloaded, _ := db.GetJobByID(database, jobID)
	if reloaded.LaunchID == nil || *reloaded.LaunchID != instanceID {
		t.Fatalf("accepted claim lost: launch %v", reloaded.LaunchID)
	}
	if pending, _ := db.ListPendingReuseJobsRequests(database); len(pending) != 0 {
		t.Fatalf("binding survived positive ack: %+v", pending)
	}
}

func TestSubmitJobsToInstanceIncludesArtifactMetadata(t *testing.T) {
	database := db.SetupTestDB(t)

	instanceID, err := createReusableTestLaunch(t, database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_3090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}

	// A completed producer supplies an R2-backed need without participating
	// in the live receiver compatibility check for the consumer's rental.
	producerInstanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusCompleted,
		Provider: "vastai",
		GPUSpec:  "RTX_3090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch producer: %v", err)
	}
	producerID, err := db.RecordQueuedWithGPU(database, "", testProjectDir(t), "echo producer", "producer", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU producer: %v", err)
	}
	if err := db.SetJobLaunchID(database, producerID, producerInstanceID); err != nil {
		t.Fatalf("SetJobLaunchID producer: %v", err)
	}
	exitCode := 0
	if err := db.CloseAttempt(database, producerID, db.StatusCompleted, &exitCode, time.Now().Unix()); err != nil {
		t.Fatalf("CloseAttempt producer: %v", err)
	}

	consumerDir := testProjectDir(t)
	if err := os.MkdirAll(filepath.Join(consumerDir, "data", "conllu"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(consumerDir, "data", "conllu", "en.conllu"), []byte("# sent\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	jobID := recordQueuedFixtureJob(t, database, consumerDir, "python train.py", "queued", "")
	needsSpec := fmt.Sprintf("inputs/data.csv:%d", producerID)
	if err := db.SetJobOutputDirs(database, jobID, []string{"results/"}); err != nil {
		t.Fatalf("SetJobOutputDirs: %v", err)
	}
	if err := db.SetJobProduces(database, jobID, []string{"results/model.pt"}); err != nil {
		t.Fatalf("SetJobProduces: %v", err)
	}
	if err := db.SetJobNeeds(database, jobID, []string{needsSpec}); err != nil {
		t.Fatalf("SetJobNeeds: %v", err)
	}
	if err := db.SetJobInputs(database, jobID, []string{"local:data/conllu/"}); err != nil {
		t.Fatalf("SetJobInputs: %v", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}

	prevUpload := uploadSourceToR2
	prevPut := putGraceJobPayload
	prevResolveCloudNeeds := resolveCloudNeedsFunc
	t.Cleanup(func() {
		uploadSourceToR2 = prevUpload
		putGraceJobPayload = prevPut
		resolveCloudNeedsFunc = prevResolveCloudNeeds
	})

	var uploadedInputs []string
	projectBlobs := []dataplane.SourceBlob{{R2Key: "assets/project-blob", RelPath: "data/large.bin", SHA256: strings.Repeat("a", 64)}}
	siblingBlobs := []dataplane.SourceBlob{{R2Key: "assets/sibling-blob", RelPath: "models/large.bin", SHA256: strings.Repeat("b", 64)}}
	uploadSourceToR2 = func(_ context.Context, _ *sql.DB, _ []int64, _ *r2.Client, sourceDir string, inputs []string) (weftsync.SourceUploadResult, error) {
		uploadedInputs = append([]string(nil), inputs...)
		return weftsync.SourceUploadResult{Manifest: weftsync.SourceManifest{Roots: []weftsync.SourceRoot{
			{LocalPath: sourceDir, MountBasename: filepath.Base(sourceDir), R2Key: "sources/test.tar.gz", Blobs: projectBlobs},
			{LocalPath: filepath.Join(filepath.Dir(sourceDir), "lib"), MountBasename: "lib", R2Key: "sources/lib.tar.gz", Blobs: siblingBlobs},
		}}}, nil
	}

	var got controlplane.GraceJobsRequest
	putGraceJobPayload = func(_ context.Context, _ controlplane.GraceStore, _ int64, _ string, payload controlplane.GraceJobsRequest) error {
		got = payload
		return nil
	}
	resolveCloudNeedsFunc = func(_ context.Context, _ *sql.DB, _ *r2.Client, _ []string) ([]cloud.CloudNeed, error) {
		return []cloud.CloudNeed{{
			Spec:  needsSpec,
			Path:  "inputs/data.csv",
			R2Key: fmt.Sprintf("jobs/%d/runs/0/artifacts/files/inputs/data.csv", producerID),
		}}, nil
	}

	result, err := SubmitJobsToInstance(context.Background(), database, nil, instanceID, []*db.Job{job})
	if err != nil {
		t.Fatalf("SubmitJobsToInstance: %v", err)
	}
	if len(result.SubmittedJobIDs) != 1 || result.SubmittedJobIDs[0] != job.ID {
		t.Fatalf("submitted IDs = %v, want [%d]", result.SubmittedJobIDs, job.ID)
	}
	if len(got.Jobs) != 1 {
		t.Fatalf("jobs len = %d, want 1", len(got.Jobs))
	}
	if got.Jobs[0].RunID <= 0 {
		t.Fatalf("run_id = %d, want non-zero", got.Jobs[0].RunID)
	}
	if !reflect.DeepEqual(got.Jobs[0].OutputDirs, []string{"results/"}) {
		t.Fatalf("output dirs = %v", got.Jobs[0].OutputDirs)
	}
	if !reflect.DeepEqual(got.Jobs[0].Produces, []string{"results/model.pt"}) {
		t.Fatalf("produces = %v", got.Jobs[0].Produces)
	}
	if !reflect.DeepEqual(got.Jobs[0].Needs, []string{needsSpec}) {
		t.Fatalf("needs = %v", got.Jobs[0].Needs)
	}
	if !reflect.DeepEqual(got.Jobs[0].CloudNeeds, []cloud.CloudNeed{{
		Spec:  needsSpec,
		Path:  "inputs/data.csv",
		R2Key: fmt.Sprintf("jobs/%d/runs/0/artifacts/files/inputs/data.csv", producerID),
	}}) {
		t.Fatalf("cloud needs = %v", got.Jobs[0].CloudNeeds)
	}
	if len(got.Sources) != 2 {
		t.Fatalf("sources len = %d, want 2", len(got.Sources))
	}
	if got.Sources[0].R2Key != "sources/test.tar.gz" {
		t.Fatalf("source r2 key = %q", got.Sources[0].R2Key)
	}
	// Reuse extracts into the claimed physical attempt's own tree, with the
	// sibling adjacent to the project inside that tree.
	wantProject, err := cloud.AttemptSourceDir(job.ID, got.Jobs[0].RunID, filepath.Base(consumerDir))
	if err != nil {
		t.Fatalf("AttemptSourceDir: %v", err)
	}
	wantLib, _ := cloud.AttemptSourceDir(job.ID, got.Jobs[0].RunID, "lib")
	if got.Sources[0].RemoteDir != wantProject || got.Jobs[0].Dir != wantProject {
		t.Fatalf("source remote dir = %q, job dir = %q; want exact-attempt project dir %q", got.Sources[0].RemoteDir, got.Jobs[0].Dir, wantProject)
	}
	if !reflect.DeepEqual(got.Sources[0].Blobs, projectBlobs) {
		t.Fatalf("project source blobs = %+v, want %+v", got.Sources[0].Blobs, projectBlobs)
	}
	if got.Sources[1].RemoteDir != wantLib || !reflect.DeepEqual(got.Sources[1].Blobs, siblingBlobs) {
		t.Fatalf("sibling source = %+v, want %s with %+v", got.Sources[1], wantLib, siblingBlobs)
	}
	if !reflect.DeepEqual(got.Jobs[0].SourceMounts[0].Blobs, projectBlobs) || !reflect.DeepEqual(got.Jobs[0].SourceMounts[1].Blobs, siblingBlobs) {
		t.Fatalf("source mount blobs = %+v, want project %+v and sibling %+v", got.Jobs[0].SourceMounts, projectBlobs, siblingBlobs)
	}
	if !reflect.DeepEqual(uploadedInputs, []string{"local:data/conllu/"}) {
		t.Fatalf("uploaded inputs = %v", uploadedInputs)
	}
}

func TestSubmitJobsToInstanceForMoveRejectsIncompleteNeedsBeforeTargetAttempt(t *testing.T) {
	database := db.SetupTestDB(t)
	srcID, err := createReusableTestLaunch(t, database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai"})
	if err != nil {
		t.Fatalf("CreateLaunch src: %v", err)
	}
	dstID, err := createReusableTestLaunch(t, database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai"})
	if err != nil {
		t.Fatalf("CreateLaunch dst: %v", err)
	}
	producerID, err := db.RecordQueuedWithGPU(database, "", testProjectDir(t), "echo producer", "producer", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU producer: %v", err)
	}
	consumerID, err := db.RecordQueuedWithGPU(database, "", testProjectDir(t), "python train.py", "consumer", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU consumer: %v", err)
	}
	if err := db.SetJobLaunchID(database, consumerID, srcID); err != nil {
		t.Fatalf("SetJobLaunchID consumer: %v", err)
	}
	needsSpec := fmt.Sprintf("output/model.pt:%d", producerID)
	if err := db.SetJobNeeds(database, consumerID, []string{needsSpec}); err != nil {
		t.Fatalf("SetJobNeeds consumer: %v", err)
	}
	consumer, err := db.GetJobByID(database, consumerID)
	if err != nil {
		t.Fatalf("GetJobByID consumer: %v", err)
	}
	intent, err := db.CreateMoveIntent(database, db.CreateMoveIntentParams{
		JobID:          consumerID,
		TargetKind:     db.MoveTargetExisting,
		TargetLaunchID: &dstID,
	})
	if err != nil {
		t.Fatalf("CreateMoveIntent: %v", err)
	}

	err = SubmitJobsToInstanceForMove(context.Background(), database, nil, dstID, []*db.Job{consumer})
	if err == nil || !strings.Contains(err.Error(), "has not completed") {
		t.Fatalf("SubmitJobsToInstanceForMove error = %v, want incomplete producer rejection", err)
	}
	gotIntent, err := db.GetMoveIntent(database, intent.ID)
	if err != nil {
		t.Fatalf("GetMoveIntent: %v", err)
	}
	if gotIntent.TargetAttemptID != nil {
		t.Fatalf("target_attempt_id = %v, want nil because needs failed before claim", gotIntent.TargetAttemptID)
	}
	var dstAttempts int
	if err := database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE job_id = ? AND launch_id = ?`, consumerID, dstID).Scan(&dstAttempts); err != nil {
		t.Fatalf("count dst attempts: %v", err)
	}
	if dstAttempts != 0 {
		t.Fatalf("destination attempts = %d, want 0", dstAttempts)
	}
}

func TestValidateJobNeedsReadyForCloud(t *testing.T) {
	database := db.SetupTestDB(t)
	instanceID, err := createReusableTestLaunch(t, database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai"})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	otherInstanceID, err := createReusableTestLaunch(t, database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai"})
	if err != nil {
		t.Fatalf("CreateLaunch other: %v", err)
	}

	newProducer := func(t *testing.T, host string) int64 {
		t.Helper()
		id, err := db.RecordQueuedWithGPU(database, host, testProjectDir(t), "echo producer", "producer", "")
		if err != nil {
			t.Fatalf("RecordQueuedWithGPU producer: %v", err)
		}
		return id
	}
	newConsumer := func(t *testing.T, needs ...string) *db.Job {
		t.Helper()
		id, err := db.RecordQueuedWithGPU(database, "", testProjectDir(t), "python train.py", "consumer", "")
		if err != nil {
			t.Fatalf("RecordQueuedWithGPU consumer: %v", err)
		}
		if err := db.SetJobNeeds(database, id, needs); err != nil {
			t.Fatalf("SetJobNeeds: %v", err)
		}
		job, err := db.GetJobByID(database, id)
		if err != nil {
			t.Fatalf("GetJobByID consumer: %v", err)
		}
		return job
	}

	t.Run("same-instance incomplete producer rejected", func(t *testing.T) {
		producerID := newProducer(t, "")
		if err := db.SetJobLaunchID(database, producerID, instanceID); err != nil {
			t.Fatalf("SetJobLaunchID: %v", err)
		}
		if err := db.UpdateQueuedToRunning(database, producerID); err != nil {
			t.Fatalf("UpdateQueuedToRunning: %v", err)
		}
		consumer := newConsumer(t, fmt.Sprintf("output/model.pt:%d", producerID))
		if err := ValidateJobNeedsReadyForCloud(context.Background(), database, consumer); err == nil {
			t.Fatal("producer on the consumer's rental accepted before publication")
		}
	})

	t.Run("cross-instance incomplete producer rejected", func(t *testing.T) {
		producerID := newProducer(t, "")
		if err := db.SetJobLaunchID(database, producerID, otherInstanceID); err != nil {
			t.Fatalf("SetJobLaunchID: %v", err)
		}
		consumer := newConsumer(t, fmt.Sprintf("output/model.pt:%d", producerID))
		err := ValidateJobNeedsReadyForCloud(context.Background(), database, consumer)
		if err == nil {
			t.Fatal("cross-instance incomplete producer accepted")
		}
	})

	t.Run("cross-instance completed producer accepted", func(t *testing.T) {
		producerID := newProducer(t, "")
		if err := db.SetJobLaunchID(database, producerID, otherInstanceID); err != nil {
			t.Fatalf("SetJobLaunchID: %v", err)
		}
		exitCode := 0
		if err := db.CloseAttempt(database, producerID, db.StatusCompleted, &exitCode, time.Now().Unix()); err != nil {
			t.Fatalf("CloseAttempt: %v", err)
		}
		consumer := newConsumer(t, fmt.Sprintf("output/model.pt:%d", producerID))
		if err := ValidateJobNeedsReadyForCloud(context.Background(), database, consumer); err != nil {
			t.Fatalf("completed producer rejected: %v", err)
		}
	})

	t.Run("inventory producer must complete before rental delivery", func(t *testing.T) {
		producerID := newProducer(t, "host-alpha")
		consumer := newConsumer(t, fmt.Sprintf("output/model.pt:%d", producerID))
		if err := ValidateJobNeedsReadyForCloud(context.Background(), database, consumer); err == nil {
			t.Fatal("incomplete inventory producer accepted for rental delivery")
		}
		exitCode := 0
		if err := db.CloseAttempt(database, producerID, db.StatusCompleted, &exitCode, time.Now().Unix()); err != nil {
			t.Fatal(err)
		}
		if err := ValidateJobNeedsReadyForCloud(context.Background(), database, consumer); err != nil {
			t.Fatalf("completed inventory producer rejected: %v", err)
		}
	})

	t.Run("named asset accepted without producer lookup", func(t *testing.T) {
		consumer := newConsumer(t, "asset:vocab-v2")
		if err := ValidateJobNeedsReadyForCloud(context.Background(), database, consumer); err != nil {
			t.Fatalf("asset need rejected: %v", err)
		}
	})

	t.Run("malformed spec returns ErrMalformedNeedsSpec", func(t *testing.T) {
		consumer := newConsumer(t, "output/model.pt")
		err := ValidateJobNeedsReadyForCloud(context.Background(), database, consumer)
		if !errors.Is(err, ErrMalformedNeedsSpec) {
			t.Fatalf("error = %v, want ErrMalformedNeedsSpec", err)
		}
	})
}

func TestSubmitJobsToInstanceRejectsUnsatisfiedJobDependencyBeforeClaim(t *testing.T) {
	database := db.SetupTestDB(t)
	instanceID, err := createReusableTestLaunch(t, database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	producerID, err := db.RecordJobStarting(database, "cool30", testProjectDir(t), "echo producer", "producer")
	if err != nil {
		t.Fatalf("RecordJobStarting producer: %v", err)
	}
	consumerID, err := db.RecordQueuedWithGPU(database, "", testProjectDir(t), "python train.py", "consumer", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU consumer: %v", err)
	}
	if err := db.SetJobDepSpec(database, consumerID, fmt.Sprintf("%d", producerID)); err != nil {
		t.Fatalf("SetJobDepSpec consumer: %v", err)
	}
	consumer, err := db.GetJobByID(database, consumerID)
	if err != nil {
		t.Fatalf("GetJobByID consumer: %v", err)
	}

	_, err = SubmitJobsToInstance(context.Background(), database, nil, instanceID, []*db.Job{consumer})
	if err == nil {
		t.Fatal("expected unsatisfied dependency rejection")
	}
	if !strings.Contains(err.Error(), "dependency gate is not ready") {
		t.Fatalf("error = %v, want dependency-gate rejection", err)
	}
	reloaded, err := db.GetJobByID(database, consumerID)
	if err != nil {
		t.Fatalf("GetJobByID reload: %v", err)
	}
	if reloaded.LaunchID != nil {
		t.Fatalf("LaunchID = %v, want nil after dependency-gate rejection", *reloaded.LaunchID)
	}
}

func TestSubmitJobsToInstanceKeepsAllClaimsOnUncertainPublication(t *testing.T) {
	database := db.SetupTestDB(t)

	instanceID, err := createReusableTestLaunch(t, database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_3090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}

	jobAID := recordQueuedFixtureJob(t, database, testProjectDir(t), "python a.py", "queued", "")
	jobBID := recordQueuedFixtureJob(t, database, testProjectDir(t), "python b.py", "queued", "")
	jobA, err := db.GetJobByID(database, jobAID)
	if err != nil {
		t.Fatalf("GetJobByID A: %v", err)
	}
	jobB, err := db.GetJobByID(database, jobBID)
	if err != nil {
		t.Fatalf("GetJobByID B: %v", err)
	}

	prevUpload := uploadSourceToR2
	prevPut := putGraceJobPayload
	t.Cleanup(func() {
		uploadSourceToR2 = prevUpload
		putGraceJobPayload = prevPut
	})

	uploadSourceToR2 = func(_ context.Context, _ *sql.DB, _ []int64, _ *r2.Client, sourceDir string, _ []string) (weftsync.SourceUploadResult, error) {
		return testSourceUploadResult(sourceDir, sourceDir+".tar.gz"), nil
	}
	putGraceJobPayload = func(context.Context, controlplane.GraceStore, int64, string, controlplane.GraceJobsRequest) error {
		return errors.New("write failed")
	}

	result, err := SubmitJobsToInstance(context.Background(), database, nil, instanceID, []*db.Job{jobA, jobB})
	if err == nil {
		t.Fatal("unknown publication must surface its error")
	}
	if result.ReceiptConfirmed || result.PendingRequestID == "" || len(result.SubmittedJobIDs) != 0 {
		t.Fatalf("expected an unconfirmed binding without a successful publication claim: %+v", result)
	}

	reloadedA, err := db.GetJobByID(database, jobAID)
	if err != nil {
		t.Fatalf("GetJobByID reload A: %v", err)
	}
	reloadedB, err := db.GetJobByID(database, jobBID)
	if err != nil {
		t.Fatalf("GetJobByID reload B: %v", err)
	}
	if reloadedA.LaunchID == nil || *reloadedA.LaunchID != instanceID {
		t.Fatalf("job A lost its uncertain admission claim: %v", reloadedA.LaunchID)
	}
	if reloadedB.LaunchID == nil || *reloadedB.LaunchID != instanceID {
		t.Fatalf("job B lost its uncertain admission claim: %v", reloadedB.LaunchID)
	}
	pending, err := db.ListPendingReuseJobsRequests(database)
	if err != nil || len(pending) != 1 || pending[0].RequestID != result.PendingRequestID || len(pending[0].Claims) != 2 {
		t.Fatalf("uncertain bundled request lost its claims: %+v (%v)", pending, err)
	}
}

func TestSubmitJobsToInstanceRejectsEmptySourceDirBeforeUpload(t *testing.T) {
	database := db.SetupTestDB(t)
	instanceID, err := createReusableTestLaunch(t, database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	jobID, err := db.RecordQueuedWithGPU(database, "", "", "python train.py", "queued", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}

	prevUpload := uploadSourceToR2
	t.Cleanup(func() { uploadSourceToR2 = prevUpload })
	uploadCalled := false
	uploadSourceToR2 = func(context.Context, *sql.DB, []int64, *r2.Client, string, []string) (weftsync.SourceUploadResult, error) {
		uploadCalled = true
		return weftsync.SourceUploadResult{}, nil
	}

	_, err = SubmitJobsToInstance(context.Background(), database, nil, instanceID, []*db.Job{job})
	if err == nil {
		t.Fatal("expected empty source directory error")
	}
	if !strings.Contains(err.Error(), "has no local source directory") {
		t.Fatalf("unexpected error: %v", err)
	}
	if uploadCalled {
		t.Fatal("uploadSourceToR2 should not be called for empty source directory")
	}
	reloaded, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID reload: %v", err)
	}
	if reloaded.LaunchID != nil {
		t.Fatalf("LaunchID = %v, want nil after rollback", *reloaded.LaunchID)
	}
}

func TestSubmitJobsToInstanceHonorsCanceledContextAfterClaim(t *testing.T) {
	database := db.SetupTestDB(t)
	instanceID, err := createReusableTestLaunch(t, database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	workDir := t.TempDir()
	jobID, err := db.RecordQueuedWithGPU(database, "", workDir, "python train.py", "queued", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}

	prevUpload := uploadSourceToR2
	prevPut := putGraceJobPayload
	t.Cleanup(func() {
		uploadSourceToR2 = prevUpload
		putGraceJobPayload = prevPut
	})
	uploadSourceToR2 = func(ctx context.Context, _ *sql.DB, _ []int64, _ *r2.Client, _ string, _ []string) (weftsync.SourceUploadResult, error) {
		return weftsync.SourceUploadResult{}, ctx.Err()
	}
	putGraceJobPayload = func(context.Context, controlplane.GraceStore, int64, string, controlplane.GraceJobsRequest) error {
		t.Fatal("grace payload should not be sent after canceled upload")
		return nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = SubmitJobsToInstance(ctx, database, nil, instanceID, []*db.Job{job})
	if err == nil {
		t.Fatal("expected canceled context error")
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want context.Canceled", err)
	}
}

func TestSubmitJobsToInstanceForMove_SupersedesActiveSourceClaim(t *testing.T) {
	// Regression: the move-to-existing path skips the explicit "unplace
	// source first" step. SubmitJobsToInstanceForMove must succeed even
	// when the job is currently claimed by an active source launch — the
	// transfer-claim atomically closes the source attempt and creates a
	// new attempt on the destination. See specs/job-move.allium § move
	// flow.
	database := db.SetupTestDB(t)

	src, err := createReusableTestLaunch(t, database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_3090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch source: %v", err)
	}
	dst, err := createReusableTestLaunch(t, database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch dst: %v", err)
	}

	jobID := recordQueuedFixtureJob(t, database, testProjectDir(t), "python train.py", "queued", "")
	if err := db.SetJobLaunchID(database, jobID, src); err != nil {
		t.Fatalf("SetJobLaunchID source: %v", err)
	}
	sourceAttemptID, err := db.GetLatestAttemptID(database, jobID)
	if err != nil {
		t.Fatalf("GetLatestAttemptID source: %v", err)
	}
	intent, err := db.CreateMoveIntent(database, db.CreateMoveIntentParams{
		JobID:          jobID,
		TargetKind:     db.MoveTargetExisting,
		TargetLaunchID: &dst,
	})
	if err != nil {
		t.Fatalf("CreateMoveIntent: %v", err)
	}
	if intent.SourceAttemptID == nil || *intent.SourceAttemptID != sourceAttemptID {
		t.Fatalf("source_attempt_id = %v, want %d", intent.SourceAttemptID, sourceAttemptID)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}

	// Plain SubmitJobsToInstance must reject because the source is active.
	prevUpload := uploadSourceToR2
	prevSendNoAck := sendGraceJobPayloadNoAck
	t.Cleanup(func() {
		uploadSourceToR2 = prevUpload
		sendGraceJobPayloadNoAck = prevSendNoAck
	})
	uploadSourceToR2 = func(_ context.Context, _ *sql.DB, _ []int64, _ *r2.Client, sourceDir string, _ []string) (weftsync.SourceUploadResult, error) {
		return testSourceUploadResult(sourceDir, "sources/x.tar.gz"), nil
	}
	sendGraceJobPayloadNoAck = func(context.Context, controlplane.GraceStore, int64, controlplane.GraceJobsRequest) (string, error) {
		return "req-test", nil
	}

	if _, err := SubmitJobsToInstance(context.Background(), database, nil, dst, []*db.Job{job}); err == nil {
		t.Fatal("plain SubmitJobsToInstance should reject claim of job already on active source")
	}

	if err := SubmitJobsToInstanceForMove(context.Background(), database, nil, dst, []*db.Job{job}); err != nil {
		t.Fatalf("SubmitJobsToInstanceForMove: %v", err)
	}
	reloaded, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID reload: %v", err)
	}
	if reloaded.LaunchID == nil || *reloaded.LaunchID != src {
		t.Fatalf("before target ack: launch_id = %v, want source %d", reloaded.LaunchID, src)
	}
	intent, err = db.GetOpenMoveIntent(database, jobID)
	if err != nil {
		t.Fatalf("GetOpenMoveIntent: %v", err)
	}
	if intent == nil {
		t.Fatal("move intent should remain open until target ack")
	}
	if intent.TargetRequestID != "req-test" {
		t.Fatalf("target request id = %q, want req-test", intent.TargetRequestID)
	}
	var sourceReason string
	if err := database.QueryRow(`SELECT COALESCE(abandoned_reason, '') FROM job_attempts WHERE id = ?`, sourceAttemptID).Scan(&sourceReason); err != nil {
		t.Fatalf("source abandoned reason: %v", err)
	}
	if sourceReason != "" {
		t.Fatalf("source abandoned reason = %q, want pending source", sourceReason)
	}
}

func TestSubmitJobsToInstanceForMove_RunningTargetWaitsForAckBeforeSourceCancel(t *testing.T) {
	// A running destination only drains grace requests between jobs. The
	// source must remain authoritative until sync observes the target ack.
	database := db.SetupTestDB(t)

	src, err := createReusableTestLaunch(t, database, &db.Launch{
		Status: db.LaunchStatusRunning, Provider: "vastai", GPUSpec: "RTX_3090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch source: %v", err)
	}
	dst, err := createReusableTestLaunch(t, database, &db.Launch{
		Status: db.LaunchStatusRunning, Provider: "vastai", GPUSpec: "RTX_4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch dst: %v", err)
	}

	jobID := recordQueuedFixtureJob(t, database, testProjectDir(t), "python train.py", "queued", "")
	if err := db.SetJobLaunchID(database, jobID, src); err != nil {
		t.Fatalf("SetJobLaunchID source: %v", err)
	}
	// Capture the source attempt id so we can assert the marker carried it.
	var srcAttemptID int64
	if err := database.QueryRow(`SELECT id FROM job_attempts WHERE job_id = ? AND end_time IS NULL`, jobID).Scan(&srcAttemptID); err != nil {
		t.Fatalf("source attempt: %v", err)
	}
	intent, err := db.CreateMoveIntent(database, db.CreateMoveIntentParams{
		JobID:          jobID,
		TargetKind:     db.MoveTargetExisting,
		TargetLaunchID: &dst,
	})
	if err != nil {
		t.Fatalf("CreateMoveIntent: %v", err)
	}
	if intent.SourceAttemptID == nil || *intent.SourceAttemptID != srcAttemptID {
		t.Fatalf("source_attempt_id = %v, want %d", intent.SourceAttemptID, srcAttemptID)
	}

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}

	prevUpload := uploadSourceToR2
	prevSendNoAck := sendGraceJobPayloadNoAck
	prevSendCancel := sendGraceCancelAttempts
	t.Cleanup(func() {
		uploadSourceToR2 = prevUpload
		sendGraceJobPayloadNoAck = prevSendNoAck
		sendGraceCancelAttempts = prevSendCancel
	})
	uploadSourceToR2 = func(_ context.Context, _ *sql.DB, _ []int64, _ *r2.Client, sourceDir string, _ []string) (weftsync.SourceUploadResult, error) {
		return testSourceUploadResult(sourceDir, "sources/x.tar.gz"), nil
	}
	sendGraceJobPayloadNoAck = func(context.Context, controlplane.GraceStore, int64, controlplane.GraceJobsRequest) (string, error) {
		return "req-test", nil
	}
	canceledByLaunch := map[int64][]int64{}
	sendGraceCancelAttempts = func(_ context.Context, _ controlplane.GraceStore, instanceID int64, attemptIDs []int64) error {
		canceledByLaunch[instanceID] = append(canceledByLaunch[instanceID], attemptIDs...)
		return nil
	}

	if err := SubmitJobsToInstanceForMove(context.Background(), database, &r2.Client{}, dst, []*db.Job{job}); err != nil {
		t.Fatalf("SubmitJobsToInstanceForMove: %v", err)
	}
	if len(canceledByLaunch) != 0 {
		t.Fatalf("cancel-attempts before target ack = %v, want none", canceledByLaunch)
	}
	intent, err = db.GetOpenMoveIntent(database, jobID)
	if err != nil {
		t.Fatalf("GetOpenMoveIntent: %v", err)
	}
	if intent == nil {
		t.Fatal("move intent should remain open")
	}
	if intent.TargetRequestID != "req-test" {
		t.Fatalf("target request id = %q, want req-test", intent.TargetRequestID)
	}
}

func TestSubmitJobsToInstanceForMove_NoAckStatusFlipStillWaitsForAck(t *testing.T) {
	database := db.SetupTestDB(t)

	src, err := createReusableTestLaunch(t, database, &db.Launch{
		Status: db.LaunchStatusRunning, Provider: "vastai", GPUSpec: "RTX_3090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch source: %v", err)
	}
	dst, err := createReusableTestLaunch(t, database, &db.Launch{
		Status: db.LaunchStatusRunning, Provider: "vastai", GPUSpec: "RTX_4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch dst: %v", err)
	}

	jobID := recordQueuedFixtureJob(t, database, testProjectDir(t), "python train.py", "queued", "")
	if err := db.SetJobLaunchID(database, jobID, src); err != nil {
		t.Fatalf("SetJobLaunchID source: %v", err)
	}
	srcAttemptID, err := db.GetLatestAttemptID(database, jobID)
	if err != nil {
		t.Fatalf("GetLatestAttemptID: %v", err)
	}
	intent, err := db.CreateMoveIntent(database, db.CreateMoveIntentParams{
		JobID:          jobID,
		TargetKind:     db.MoveTargetExisting,
		TargetLaunchID: &dst,
	})
	if err != nil {
		t.Fatalf("CreateMoveIntent: %v", err)
	}
	if intent.SourceAttemptID == nil || *intent.SourceAttemptID != srcAttemptID {
		t.Fatalf("source_attempt_id = %v, want %d", intent.SourceAttemptID, srcAttemptID)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}

	prevUpload := uploadSourceToR2
	prevSendNoAck := sendGraceJobPayloadNoAck
	prevSendCancel := sendGraceCancelAttempts
	t.Cleanup(func() {
		uploadSourceToR2 = prevUpload
		sendGraceJobPayloadNoAck = prevSendNoAck
		sendGraceCancelAttempts = prevSendCancel
	})
	uploadSourceToR2 = func(_ context.Context, _ *sql.DB, _ []int64, _ *r2.Client, sourceDir string, _ []string) (weftsync.SourceUploadResult, error) {
		return testSourceUploadResult(sourceDir, "sources/x.tar.gz"), nil
	}
	sendGraceJobPayloadNoAck = func(context.Context, controlplane.GraceStore, int64, controlplane.GraceJobsRequest) (string, error) {
		if err := db.SetLaunchGraceStarted(database, dst, time.Now().Add(5*time.Minute).Unix()); err != nil {
			t.Fatalf("SetLaunchGraceStarted: %v", err)
		}
		return "req-flip", nil
	}
	canceledByLaunch := map[int64][]int64{}
	sendGraceCancelAttempts = func(_ context.Context, _ controlplane.GraceStore, instanceID int64, attemptIDs []int64) error {
		canceledByLaunch[instanceID] = append(canceledByLaunch[instanceID], attemptIDs...)
		return nil
	}

	if err := SubmitJobsToInstanceForMove(context.Background(), database, &r2.Client{}, dst, []*db.Job{job}); err != nil {
		t.Fatalf("SubmitJobsToInstanceForMove: %v", err)
	}
	if len(canceledByLaunch) != 0 {
		t.Fatalf("cancel-attempts before target ack = %v, want none", canceledByLaunch)
	}
	intent, err = db.GetOpenMoveIntent(database, jobID)
	if err != nil {
		t.Fatalf("GetOpenMoveIntent: %v", err)
	}
	if intent == nil {
		t.Fatal("move intent should remain open")
	}
	if intent.TargetRequestID != "req-flip" {
		t.Fatalf("target request id = %q, want req-flip", intent.TargetRequestID)
	}
}

func TestSubmitJobsToInstanceForMove_PersistsRequestBeforeFinalCheckFailure(t *testing.T) {
	database := db.SetupTestDB(t)

	src, err := createReusableTestLaunch(t, database, &db.Launch{
		Status: db.LaunchStatusRunning, Provider: "vastai", GPUSpec: "RTX_3090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch source: %v", err)
	}
	dst, err := createReusableTestLaunch(t, database, &db.Launch{
		Status: db.LaunchStatusRunning, Provider: "vastai", GPUSpec: "RTX_4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch dst: %v", err)
	}

	jobID := recordQueuedFixtureJob(t, database, testProjectDir(t), "python train.py", "queued", "")
	if err := db.SetJobLaunchID(database, jobID, src); err != nil {
		t.Fatalf("SetJobLaunchID source: %v", err)
	}
	srcAttemptID, err := db.GetLatestAttemptID(database, jobID)
	if err != nil {
		t.Fatalf("GetLatestAttemptID: %v", err)
	}
	intent, err := db.CreateMoveIntent(database, db.CreateMoveIntentParams{
		JobID:          jobID,
		TargetKind:     db.MoveTargetExisting,
		TargetLaunchID: &dst,
	})
	if err != nil {
		t.Fatalf("CreateMoveIntent: %v", err)
	}
	if intent.SourceAttemptID == nil || *intent.SourceAttemptID != srcAttemptID {
		t.Fatalf("source_attempt_id = %v, want %d", intent.SourceAttemptID, srcAttemptID)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}

	prevUpload := uploadSourceToR2
	prevSendNoAck := sendGraceJobPayloadNoAck
	t.Cleanup(func() {
		uploadSourceToR2 = prevUpload
		sendGraceJobPayloadNoAck = prevSendNoAck
	})
	uploadSourceToR2 = func(_ context.Context, _ *sql.DB, _ []int64, _ *r2.Client, sourceDir string, _ []string) (weftsync.SourceUploadResult, error) {
		return testSourceUploadResult(sourceDir, "sources/x.tar.gz"), nil
	}
	sendGraceJobPayloadNoAck = func(context.Context, controlplane.GraceStore, int64, controlplane.GraceJobsRequest) (string, error) {
		if err := db.SetLaunchCordoned(database, dst, true, "operator drain during transfer"); err != nil {
			t.Fatalf("SetLaunchCordoned: %v", err)
		}
		return "req-before-fail", nil
	}

	err = SubmitJobsToInstanceForMove(context.Background(), database, &r2.Client{}, dst, []*db.Job{job})
	if err == nil {
		t.Fatal("expected final live-state check failure")
	}
	intent, getErr := db.GetOpenMoveIntent(database, jobID)
	if getErr != nil {
		t.Fatalf("GetOpenMoveIntent: %v", getErr)
	}
	if intent == nil {
		t.Fatal("move intent should remain open")
	}
	if intent.TargetRequestID != "req-before-fail" {
		t.Fatalf("target request id = %q, want req-before-fail", intent.TargetRequestID)
	}
}

// Regression for the wj2812 churn (wb18): a deterministic source rejection
// (over the size cap) must fail BEFORE any claim, leaving zero attempt rows —
// the claim-then-rollback cycle fabricated two attempt rows per autopilot
// pass for two days.
func TestSubmitJobsToInstanceValidatesSourceBeforeClaiming(t *testing.T) {
	database := db.SetupTestDB(t)

	dir := t.TempDir()
	fileSize := int64(weftsync.LargeSourceBlobThresholdBytes - 1)
	fileCount := int(weftsync.MaxSourceTarballBytes/fileSize) + 1
	for i := range fileCount {
		writeSparseTestFile(t, filepath.Join(dir, fmt.Sprintf("part%d.bin", i)), fileSize)
	}

	instanceID, err := createReusableTestLaunch(t, database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_3090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	jobID, err := db.RecordQueuedWithGPU(database, "", dir, "python train.py", "queued", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	attemptsBefore, err := db.GetLaunchAttempts(database, jobID)
	if err != nil {
		t.Fatalf("GetLaunchAttempts: %v", err)
	}

	_, err = SubmitJobsToInstance(context.Background(), database, nil, instanceID, []*db.Job{job})
	if err == nil {
		t.Fatal("expected submit to reject oversized source")
	}
	if !errors.Is(err, weftsync.ErrSourceTooLarge) {
		t.Fatalf("error = %v, want ErrSourceTooLarge", err)
	}

	attemptsAfter, err := db.GetLaunchAttempts(database, jobID)
	if err != nil {
		t.Fatalf("GetLaunchAttempts: %v", err)
	}
	if len(attemptsAfter) != len(attemptsBefore) {
		t.Fatalf("attempt rows changed %d -> %d; validation must precede claiming", len(attemptsBefore), len(attemptsAfter))
	}
	refreshed, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if refreshed.LaunchID != nil {
		t.Fatal("job was claimed onto the launch despite failing validation")
	}
}

func TestValidateJobSourceForCloudAppliesCapToResidualTarball(t *testing.T) {
	dir := t.TempDir()
	writeSparseTestFile(t, filepath.Join(dir, "diverted.bin"), weftsync.MaxSourceTarballBytes+1)
	database := db.SetupTestDB(t)
	jobID := recordQueuedFixtureJob(t, database, dir, "echo validation", "", "")
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if err := ValidateJobSourceForCloud(context.Background(), database, job); err != nil {
		t.Fatalf("ValidateJobSourceForCloud rejected source whose residual tarball is empty: %v", err)
	}
}

// TestValidateJobSourceForCloudRejectsExternalSymlinkOverCap: content behind
// an out-of-root symlink rides in the residual tarball undiverted, so the
// pre-claim cap must see it. Regression for the reuse-validation gap found by
// the wb122 follow-up review.
func TestValidateJobSourceForCloudRejectsExternalSymlinkOverCap(t *testing.T) {
	external := t.TempDir()
	writeSparseTestFile(t, filepath.Join(external, "big.bin"), weftsync.MaxSourceTarballBytes+1)
	dir := t.TempDir()
	if err := os.Symlink(external, filepath.Join(dir, "link")); err != nil {
		t.Fatal(err)
	}
	database := db.SetupTestDB(t)
	jobID := recordQueuedFixtureJob(t, database, dir, "echo validation", "", "")
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	err = ValidateJobSourceForCloud(context.Background(), database, job)
	if !errors.Is(err, weftsync.ErrSourceTooLarge) {
		t.Fatalf("ValidateJobSourceForCloud accepted out-of-root symlink content over the cap: %v", err)
	}
}

// The reuse matcher must enforce the same axes the offer chain enforces at
// launch: a constraint checked on new instances and dropped on reuse is
// silently unmet whenever a reusable instance happens to be available.
// Interconnect, host RAM, and explicit --cpu-cores were exactly that.

func TestMatchJobToInstance_Interconnect(t *testing.T) {
	positive := 478.116
	zero := 0.0
	tests := []struct {
		name         string
		interconnect string
		instResolved string
		bandwidth    *float64
		want         bool
	}{
		{"no requirement passes", "", "H100 PCIE", nil, true},
		{"any passes", "any", "H100 SXM", nil, true},
		{"nvlink accepts SXM name", "nvlink", "A100-SXM4-80GB", nil, true},
		{"nvlink accepts explicit NVLink name", "nvlink", "H100 NVLINK", nil, true},
		{"nvlink rejects a name with no signal", "nvlink", "RTX 4090", nil, false},
		{"nvlink accepts NVL-bridged name", "nvlink", "H100 NVL", nil, true},
		{"pcie rejects an SXM name", "pcie", "A100 SXM4", nil, false},
		{"pcie rejects NVL-bridged name", "pcie", "H100 NVL", nil, false},
		{"pcie accepts a plain name", "pcie", "A100 PCIE", nil, true},
		{"measured NVLink overrides plain name", "nvlink", "H200", &positive, true},
		{"reported zero overrides SXM name", "nvlink", "A100 SXM4", &zero, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			job := &db.Job{CLIResourceOverrides: &db.CLIResourceOverrides{Interconnect: tt.interconnect}}
			cap := InstanceCapacity{
				Instance:   &db.Launch{GPUClass: "nvidia", ResolvedGPUName: tt.instResolved, GPUMemGB: 80, NVLinkBandwidth: tt.bandwidth},
				DiskFreeGB: 100,
			}
			got, reason := MatchJobToInstance(job, cap)
			if got != tt.want {
				t.Errorf("MatchJobToInstance() = %v, want %v (reason: %s)", got, tt.want, reason)
			}
		})
	}
}

// Unknown instance RAM passes: RunPod launches record none, and a fresh
// launch on the same axis would also accept the pod (filterOffersByHostRAM
// keeps unknowns), so failing closed here would buy a new pod identical to
// the reusable one. Known-insufficient fails.
func TestMatchJobToInstance_HostRAMFloor(t *testing.T) {
	strict := true
	memReq := 100
	tests := []struct {
		name    string
		instRAM int
		want    bool
	}{
		{"insufficient RAM rejects", 64, false},
		{"unknown RAM passes", 0, true},
		{"sufficient RAM passes", 512, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			job := &db.Job{CLIResourceOverrides: &db.CLIResourceOverrides{CPUMemGB: &memReq, CPUMemStrict: &strict}}
			cap := InstanceCapacity{
				Instance:   &db.Launch{GPUClass: "nvidia", GPUMemGB: 80, RAMGB: tt.instRAM},
				DiskFreeGB: 100,
			}
			got, reason := MatchJobToInstance(job, cap)
			if got != tt.want {
				t.Errorf("MatchJobToInstance() = %v, want %v (reason: %s)", got, tt.want, reason)
			}
		})
	}
}

// Unknown instance cores fail closed, mirroring the cpu-intensive tag floor:
// an instance that cannot state its cores is not confirmed to satisfy a floor
// the job explicitly asked for.
func TestMatchJobToInstance_ExplicitCPUCoresFloor(t *testing.T) {
	coresReq := 32
	tests := []struct {
		name      string
		instCores int
		want      bool
	}{
		{"insufficient cores rejects", 16, false},
		{"unknown cores rejects", 0, false},
		{"sufficient cores passes", 64, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			job := &db.Job{CLIResourceOverrides: &db.CLIResourceOverrides{CPUCores: &coresReq}}
			cap := InstanceCapacity{
				Instance:   &db.Launch{GPUClass: "nvidia", GPUMemGB: 80, CPUCores: tt.instCores},
				DiskFreeGB: 100,
			}
			got, reason := MatchJobToInstance(job, cap)
			if got != tt.want {
				t.Errorf("MatchJobToInstance() = %v, want %v (reason: %s)", got, tt.want, reason)
			}
		})
	}
}

// The tag floor and an explicit --cpu-cores compose to the higher bound,
// mirroring offerConstraintsForGroup at launch.
func TestMatchJobToInstance_TagAndExplicitCoresCompose(t *testing.T) {
	coresReq := 4 // below the cpu-intensive default floor of 16
	job := &db.Job{
		Tags:                 []string{db.TagCPUIntensive},
		CLIResourceOverrides: &db.CLIResourceOverrides{CPUCores: &coresReq},
	}
	cap := InstanceCapacity{
		Instance:   &db.Launch{GPUClass: "nvidia", GPUMemGB: 80, CPUCores: 8},
		DiskFreeGB: 100,
	}
	got, reason := MatchJobToInstance(job, cap)
	if got {
		t.Fatalf("8 cores matched a cpu-intensive job; the tag floor (16) must still bind when --cpu-cores is lower (reason: %s)", reason)
	}
}

// The driver-major floor is enforced against recorded launch facts. A
// derived floor can also be evidenced by the launch's recorded driver CUDA
// capability; see specs/campaign-lifecycle.allium InstanceReuseHostAxes.
func TestMatchJobToInstance_DriverFloor(t *testing.T) {
	job := derivedDriverFloorJob(t)
	tests := []struct {
		name       string
		instCUDA   float64
		instDriver string
		want       bool
		wantReason string
	}{
		{"older driver rejects", 12.6, "520.61.05", false, "driver floor"},
		{"newer driver passes", 12.6, "530.30.02", true, ""},
		{"equal major passes", 12.6, "525.125.06", true, ""},
		{"unknown driver passes with satisfying recorded CUDA", 12.6, "", true, ""},
		{"unknown driver and unknown CUDA rejects", 0, "", false, "driver floor: no recorded NVIDIA driver"},
		{"unknown driver with below-floor CUDA rejects on CUDA axis", 11.8, "", false, "CUDA compatibility insufficient"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cap := InstanceCapacity{
				Instance: &db.Launch{
					GPUClass: "nvidia", ResolvedGPUName: "RTX 4090", GPUMemGB: 24,
					CUDAVersion: tt.instCUDA, DriverVersion: tt.instDriver,
				},
				DiskFreeGB: 100,
			}
			got, reason := MatchJobToInstance(job, cap)
			if got != tt.want {
				t.Errorf("MatchJobToInstance() = %v, want %v (reason: %s)", got, tt.want, reason)
			}
			if tt.wantReason != "" && !strings.Contains(reason, tt.wantReason) {
				t.Errorf("reason = %q, want to contain %q", reason, tt.wantReason)
			}
		})
	}
}

func TestMatchJobToInstance_ExplicitDriverFloorRequiresRecordedDriver(t *testing.T) {
	job := explicitDriverFloorJob(t)
	cap := InstanceCapacity{
		Instance: &db.Launch{
			GPUClass: "nvidia", ResolvedGPUName: "RTX 4090", GPUMemGB: 24,
			CUDAVersion: 12.6,
		},
		DiskFreeGB: 100,
	}
	got, reason := MatchJobToInstance(job, cap)
	if got {
		t.Fatalf("MatchJobToInstance() = true, want explicit driver floor to reject without recorded driver")
	}
	if !strings.Contains(reason, "driver floor: no recorded NVIDIA driver") {
		t.Fatalf("reason = %q, want missing-driver rejection", reason)
	}
}

func TestMatchJobToInstance_CUDADriverMinDerivedFloorUsesRecordedCUDA(t *testing.T) {
	job := &db.Job{GPUClass: "nvidia", CLIResourceOverrides: &db.CLIResourceOverrides{MinCUDAVersion: "12.4"}}
	cap := InstanceCapacity{
		Instance: &db.Launch{
			GPUClass: "nvidia", ResolvedGPUName: "RTX 4090", GPUMemGB: 24,
			CUDAVersion: 12.6,
		},
		DiskFreeGB: 100,
	}
	got, reason := MatchJobToInstance(job, cap)
	if !got {
		t.Fatalf("MatchJobToInstance() = false, want cuda-driver-min-derived floor to use recorded CUDA (reason: %s)", reason)
	}
}

func explicitDriverFloorJob(t *testing.T) *db.Job {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, ".weft.toml"), []byte("[cloud]\nmin_driver = \"525\"\n"), 0o644); err != nil {
		t.Fatalf("write .weft.toml: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "train.py"), []byte("print('ok')\n"), 0o644); err != nil {
		t.Fatalf("write train.py: %v", err)
	}
	return &db.Job{GPUClass: "nvidia", WorkingDir: dir, Command: "python train.py"}
}

func derivedDriverFloorJob(t *testing.T) *db.Job {
	t.Helper()
	dir := t.TempDir()
	dataloc.WriteTestTorchPin(t, dir, "2.6.0", "cu128")
	if err := os.WriteFile(filepath.Join(dir, "train.py"), []byte("import torch\n"), 0o644); err != nil {
		t.Fatalf("write train.py: %v", err)
	}
	return &db.Job{GPUClass: "nvidia", WorkingDir: dir, Command: "python train.py"}
}

// TestSubmitJobsToInstanceRefusesConsumerOfUnpublishedSameInstanceProducer:
// a producer queued on the target instance is not a backing. The consumer is
// refused before any claim and receives no producer reference; it remains
// unplaced for a later pass.
func TestSubmitJobsToInstanceRefusesConsumerOfUnpublishedSameInstanceProducer(t *testing.T) {
	database := db.SetupTestDB(t)

	instanceID, err := createReusableTestLaunch(t, database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_3090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}

	producerID := recordCloudQueuedJob(t, database, instanceID, "python producer.py")

	consumerID, err := db.RecordQueuedWithGPU(database, "", testProjectDir(t), "python consumer.py", "consumer", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU consumer: %v", err)
	}
	if err := db.SetJobNeeds(database, consumerID, []string{fmt.Sprintf("output/model.pt:%d", producerID)}); err != nil {
		t.Fatalf("SetJobNeeds consumer: %v", err)
	}
	consumer := mustJob(t, database, consumerID)

	prevUpload := uploadSourceToR2
	prevPut := putGraceJobPayload
	t.Cleanup(func() {
		uploadSourceToR2 = prevUpload
		putGraceJobPayload = prevPut
	})
	uploadSourceToR2 = func(_ context.Context, _ *sql.DB, _ []int64, _ *r2.Client, sourceDir string, _ []string) (weftsync.SourceUploadResult, error) {
		return testSourceUploadResult(sourceDir, sourceDir+".tar.gz"), nil
	}
	published := false
	putGraceJobPayload = func(context.Context, controlplane.GraceStore, int64, string, controlplane.GraceJobsRequest) error {
		published = true
		return nil
	}

	result, err := SubmitJobsToInstance(context.Background(), database, nil, instanceID, []*db.Job{consumer})
	if !errors.Is(err, cloudneeds.ErrArtifactPublicationPending) {
		t.Fatalf("SubmitJobsToInstance error = %v, want pending publication refusal", err)
	}
	if len(result.SubmittedJobIDs) != 0 || published {
		t.Fatalf("submitted IDs = %v published=%t, want no admission", result.SubmittedJobIDs, published)
	}

	reloaded := mustJob(t, database, consumerID)
	if reloaded.LaunchID != nil || reloaded.Status != db.StatusQueued || reloaded.FailureReason != "" {
		t.Fatalf("consumer = launch %v status %q failure %q; want unplaced and waitable", reloaded.LaunchID, reloaded.Status, reloaded.FailureReason)
	}
	if producer := mustJob(t, database, producerID); producer.LaunchID == nil || *producer.LaunchID != instanceID || producer.Status != db.StatusQueued {
		t.Fatalf("producer = launch %v status %q; want untouched on instance %d", producer.LaunchID, producer.Status, instanceID)
	}
}

func TestSubmitJobsToInstanceForMoveRefusesUnpublishedSamePayloadProducer(t *testing.T) {
	database := db.SetupTestDB(t)

	instanceID, err := createReusableTestLaunch(t, database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_3090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}

	projectDir := testProjectDir(t)
	producerID, err := db.RecordQueuedWithGPU(database, "", projectDir, "python producer.py", "producer", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU producer: %v", err)
	}
	if err := db.SetJobPriority(database, producerID, 1); err != nil {
		t.Fatalf("SetJobPriority producer: %v", err)
	}
	if err := db.SetJobLaunchID(database, producerID, instanceID); err != nil {
		t.Fatalf("SetJobLaunchID producer: %v", err)
	}

	consumerID, err := db.RecordQueuedWithGPU(database, "", projectDir, "python consumer.py", "consumer", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU consumer: %v", err)
	}
	if err := db.SetJobPriority(database, consumerID, 10); err != nil {
		t.Fatalf("SetJobPriority consumer: %v", err)
	}
	if err := db.SetJobLaunchID(database, consumerID, instanceID); err != nil {
		t.Fatalf("SetJobLaunchID consumer: %v", err)
	}
	if err := db.SetJobNeeds(database, consumerID, []string{fmt.Sprintf("output/model.pt:%d", producerID)}); err != nil {
		t.Fatalf("SetJobNeeds consumer: %v", err)
	}

	for _, jobID := range []int64{producerID, consumerID} {
		if _, err := db.CreateMoveIntent(database, db.CreateMoveIntentParams{
			JobID:          jobID,
			TargetKind:     db.MoveTargetExisting,
			TargetLaunchID: &instanceID,
		}); err != nil {
			t.Fatalf("CreateMoveIntent job %d: %v", jobID, err)
		}
	}

	producer := mustJob(t, database, producerID)
	consumer := mustJob(t, database, consumerID)

	prevUpload := uploadSourceToR2
	prevSendNoAck := sendGraceJobPayloadNoAck
	t.Cleanup(func() {
		uploadSourceToR2 = prevUpload
		sendGraceJobPayloadNoAck = prevSendNoAck
	})
	uploadSourceToR2 = func(_ context.Context, _ *sql.DB, _ []int64, _ *r2.Client, sourceDir string, _ []string) (weftsync.SourceUploadResult, error) {
		return testSourceUploadResult(sourceDir, sourceDir+".tar.gz"), nil
	}
	sent := false
	sendGraceJobPayloadNoAck = func(_ context.Context, _ controlplane.GraceStore, _ int64, _ controlplane.GraceJobsRequest) (string, error) {
		sent = true
		return "req-test", nil
	}

	countAttempts := func() int {
		t.Helper()
		var n int
		if err := database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE job_id IN (?, ?)`, producerID, consumerID).Scan(&n); err != nil {
			t.Fatalf("count attempts: %v", err)
		}
		return n
	}
	attemptsBefore := countAttempts()

	// A move keeps its batch intact: the unpublished same-payload producer
	// cannot back its consumer, so the move is refused before any target
	// attempt is opened and both jobs keep their source placement.
	err = SubmitJobsToInstanceForMove(context.Background(), database, nil, instanceID, []*db.Job{producer, consumer})
	if !errors.Is(err, cloudneeds.ErrArtifactPublicationPending) {
		t.Fatalf("SubmitJobsToInstanceForMove error = %v, want pending publication refusal", err)
	}
	if sent {
		t.Fatal("move payload sent although the consumer's producer has not published")
	}
	if got := countAttempts(); got != attemptsBefore {
		t.Fatalf("attempts = %d, want %d: no target attempt may be opened", got, attemptsBefore)
	}
	for _, jobID := range []int64{producerID, consumerID} {
		if job := mustJob(t, database, jobID); job.LaunchID == nil || *job.LaunchID != instanceID || job.FailureReason != "" {
			t.Fatalf("job %d = launch %v failure %q; want source placement retained", jobID, job.LaunchID, job.FailureReason)
		}
	}
}

func TestMatchRentalPolicy(t *testing.T) {
	ptr := func(v int) *int { return &v }
	launchedAt := time.Now().Add(-30 * time.Minute).Unix()
	tests := []struct {
		name     string
		job      *db.CLIResourceOverrides
		instance *db.Launch
		want     bool
	}{
		{"job declares nothing", nil, &db.Launch{}, true},
		{"instance ceiling equals the job's", &db.CLIResourceOverrides{MaxSpendCents: ptr(250)}, &db.Launch{MaxSpendCents: 250}, true},
		{"instance ceiling is stricter", &db.CLIResourceOverrides{MaxSpendCents: ptr(250)}, &db.Launch{MaxSpendCents: 100}, true},
		{"instance ceiling is looser", &db.CLIResourceOverrides{MaxSpendCents: ptr(250)}, &db.Launch{MaxSpendCents: 1000}, true},
		{"instance has no spend ceiling", &db.CLIResourceOverrides{MaxSpendCents: ptr(250)}, &db.Launch{}, true},
		{"instance time ceiling is looser", &db.CLIResourceOverrides{MaxTimeSeconds: ptr(18000)}, &db.Launch{MaxTimeSeconds: 36000}, false},
		{"instance has no time ceiling", &db.CLIResourceOverrides{MaxTimeSeconds: ptr(18000)}, &db.Launch{}, false},
		{"instance time ceiling is stricter", &db.CLIResourceOverrides{MaxTimeSeconds: ptr(18000)}, &db.Launch{MaxTimeSeconds: 3600, LaunchedAt: &launchedAt}, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			job := &db.Job{CLIResourceOverrides: tt.job, Metadata: &db.JobMetadata{WallTimeSeconds: 600}}
			got, reason, _ := matchRentalPolicy(job, tt.instance)
			if got != tt.want {
				t.Errorf("matchRentalPolicy = (%v, %q), want %v", got, reason, tt.want)
			}
			if !got && reason == "" {
				t.Error("rejection carried no reason")
			}
		})
	}
}

func TestReuseKeepsPhysicalGPUFloorIndependentOfWorkloadReservation(t *testing.T) {
	reservation := 10
	capacity := 24
	job := &db.Job{GPUClass: "nvidia", GPUMemGB: &reservation, CLIResourceOverrides: &db.CLIResourceOverrides{GPUCapacityGB: &capacity}}
	for _, tc := range []struct {
		total int
		want  bool
	}{{24, true}, {16, false}, {0, false}} {
		instance := InstanceCapacity{Instance: &db.Launch{Status: db.LaunchStatusRunning, GPUClass: "NVIDIA", ResolvedGPUName: "RTX 3090", GPUMemGB: tc.total, NumGPUs: 1}}
		ok, _ := MatchJobToInstance(job, instance)
		if ok != tc.want {
			t.Fatalf("reuse on %d GiB device accepted=%v, want %v", tc.total, ok, tc.want)
		}
	}
}
