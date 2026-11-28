package cmd

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/daemoncontrol"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/inventory"
	"github.com/osteele/weft/internal/placement"
	"github.com/osteele/weft/internal/ssh"
	srcsync "github.com/osteele/weft/internal/sync"
	"github.com/spf13/cobra"
)

func TestBuildQueueEditDependencies(t *testing.T) {
	database := db.SetupTestDB(t)

	targetID, err := db.RecordQueued(database, "hostA", "/tmp", "echo target", "target")
	if err != nil {
		t.Fatalf("record target job: %v", err)
	}
	successID, err := db.RecordQueued(database, "hostA", "/tmp", "echo success", "success")
	if err != nil {
		t.Fatalf("record success job: %v", err)
	}
	anyID, err := db.RecordQueued(database, "hostA", "/tmp", "echo any", "any")
	if err != nil {
		t.Fatalf("record completion job: %v", err)
	}

	deps, cloudAfter, err := buildQueueEditDependencies(database, "hostA", targetID,
		[]string{fmt.Sprintf("%d", successID)},
		[]string{fmt.Sprintf("%d", anyID)},
	)
	if err != nil {
		t.Fatalf("build dependencies: %v", err)
	}
	if len(deps) != 2 {
		t.Fatalf("expected 2 deps, got %d", len(deps))
	}
	if deps[0].JobID != successID || deps[0].AllowFailure {
		t.Fatalf("expected success dep to require success, got %+v", deps[0])
	}
	if deps[1].JobID != anyID || !deps[1].AllowFailure {
		t.Fatalf("expected completion dep to allow failure, got %+v", deps[1])
	}
	if len(cloudAfter) != 0 {
		t.Fatalf("expected no cloud deps, got %+v", cloudAfter)
	}

	// Self-dependency should fail
	if _, _, err := buildQueueEditDependencies(database, "hostA", targetID, []string{fmt.Sprintf("%d", targetID)}, nil); err == nil {
		t.Fatal("expected self-dependency to error")
	}

	// Cross-host dependency should fail
	otherHostID, err := db.RecordQueued(database, "hostB", "/tmp", "echo other", "other")
	if err != nil {
		t.Fatalf("record other host job: %v", err)
	}
	_, _, err = buildQueueEditDependencies(database, "hostA", targetID, []string{fmt.Sprintf("%d", otherHostID)}, nil)
	if err == nil || !errors.Is(err, errCrossHostDep) {
		t.Fatalf("expected errCrossHostDep, got %v", err)
	}

	// Hostless/rental dependency should become cloud dependency metadata
	hostlessID, err := db.RecordQueued(database, "", "/tmp", "echo cloud", "cloud")
	if err != nil {
		t.Fatalf("record hostless job: %v", err)
	}
	deps, cloudAfter, err = buildQueueEditDependencies(database, "hostA", targetID, []string{fmt.Sprintf("%d", hostlessID)}, nil)
	if err != nil {
		t.Fatalf("hostless dependency: %v", err)
	}
	if len(deps) != 0 {
		t.Fatalf("expected no local deps for hostless job, got %+v", deps)
	}
	if len(cloudAfter) != 1 || cloudAfter[0].JobID != hostlessID {
		t.Fatalf("expected cloud dep for hostless job, got %+v", cloudAfter)
	}
}

func TestBuildQueueEditDependenciesModes(t *testing.T) {
	database := db.SetupTestDB(t)
	targetID, err := db.RecordQueued(database, "hostA", "/tmp", "echo target", "target")
	if err != nil {
		t.Fatalf("record target job: %v", err)
	}
	jobA, err := db.RecordQueued(database, "hostA", "/tmp", "echo A", "A")
	if err != nil {
		t.Fatalf("record job A: %v", err)
	}
	jobB, err := db.RecordQueued(database, "hostA", "/tmp", "echo B", "B")
	if err != nil {
		t.Fatalf("record job B: %v", err)
	}

	deps, _, err := buildQueueEditDependencies(database, "hostA", targetID,
		[]string{fmt.Sprintf("%d:any,%d:success", jobA, jobB)},
		nil,
	)
	if err != nil {
		t.Fatalf("build dependencies: %v", err)
	}
	if len(deps) != 2 {
		t.Fatalf("expected 2 deps, got %d", len(deps))
	}
	if deps[0].JobID != jobA || !deps[0].AllowFailure {
		t.Fatalf("expected job A to allow failure, got %+v", deps[0])
	}
	if deps[1].JobID != jobB || deps[1].AllowFailure {
		t.Fatalf("expected job B to require success, got %+v", deps[1])
	}
}

func TestBuildQueueEditDependenciesValidation(t *testing.T) {
	database := db.SetupTestDB(t)
	targetID, err := db.RecordQueued(database, "hostA", "/tmp", "echo target", "target")
	if err != nil {
		t.Fatalf("record target job: %v", err)
	}
	jobA, err := db.RecordQueued(database, "hostA", "/tmp", "echo A", "A")
	if err != nil {
		t.Fatalf("record job A: %v", err)
	}

	// '+' suffix on first entry should set allow-failure
	deps, _, err := buildQueueEditDependencies(database, "hostA", targetID, []string{fmt.Sprintf("%d+", jobA)}, nil)
	if err != nil {
		t.Fatalf("plus suffix: %v", err)
	}
	if len(deps) != 1 || !deps[0].AllowFailure {
		t.Fatalf("expected allow failure from suffix, got %+v", deps)
	}

	// Duplicated entries keep the first interpretation
	deps, _, err = buildQueueEditDependencies(database, "hostA", targetID, []string{fmt.Sprintf("%d,%d+", jobA, jobA)}, nil)
	if err != nil {
		t.Fatalf("dedupe deps: %v", err)
	}
	if len(deps) != 1 {
		t.Fatalf("expected 1 dep after dedupe, got %d", len(deps))
	}
	if deps[0].AllowFailure {
		t.Fatalf("expected first entry to win when deduping")
	}

	// Unknown mode
	_, _, err = buildQueueEditDependencies(database, "hostA", targetID, []string{fmt.Sprintf("%d:bogus", jobA)}, nil)
	if err == nil || !errors.Is(err, errUnknownDepMode) {
		t.Fatalf("expected errUnknownDepMode, got %v", err)
	}

	// Non-numeric ID
	_, _, err = buildQueueEditDependencies(database, "hostA", targetID, []string{"abc"}, nil)
	if err == nil || !errors.Is(err, errInvalidDepJobID) {
		t.Fatalf("expected errInvalidDepJobID, got %v", err)
	}
}

func TestSplitAndFormatDependencies(t *testing.T) {
	values := splitDependencyValues("1, 2 ,\t3")
	if len(values) != 3 || values[1] != "2" {
		t.Fatalf("unexpected split result: %#v", values)
	}
	if result := splitDependencyValues("   "); result != nil {
		t.Fatalf("expected nil result for empty string, got %#v", result)
	}

	deps := []queueDependency{
		{JobID: 10, AllowFailure: false},
		{JobID: 11, AllowFailure: true},
	}
	formatted := formatQueueDependencies(deps)
	if !strings.Contains(formatted, "10 (success)") || !strings.Contains(formatted, "11 (completion)") {
		t.Fatalf("unexpected format: %s", formatted)
	}
	if formatQueueDependencies(nil) != "" {
		t.Fatalf("expected empty string for empty deps")
	}
}

func TestDecodeQueueDependencies(t *testing.T) {
	spec := "10,11:any,foo"
	deps := decodeQueueDependencies(spec)
	if len(deps) != 2 {
		t.Fatalf("expected 2 deps, got %d", len(deps))
	}
	if deps[0].JobID != 10 || deps[0].AllowFailure {
		t.Fatalf("unexpected first dep: %+v", deps[0])
	}
	if deps[1].JobID != 11 || !deps[1].AllowFailure {
		t.Fatalf("unexpected second dep: %+v", deps[1])
	}
	if out := formatQueueDependencies(decodeQueueDependencies("")); out != "" {
		t.Fatalf("expected empty decode, got %s", out)
	}
}

func TestRunEditSchedulingTagsReachQueuedAttempt(t *testing.T) {
	for _, tc := range []struct {
		name    string
		initial []string
		flag    string
		value   string
		want    []string
	}{
		{name: "replace", initial: []string{"old", "train"}, flag: "tag", value: "benchmark-isolation,processed,benchmark-isolation, ", want: []string{db.TagBenchmark, db.ProcessedTag}},
		{name: "clear", initial: []string{db.TagBenchmark, "exp-012"}, flag: "clear-tags", value: "true"},
		{name: "remove isolation", initial: []string{db.TagBenchmark, "exp-012"}, flag: "remove-tag", value: db.TagBenchmark, want: []string{"exp-012"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := db.SetupTestDB(t)
			forbidSourceSync(t)
			job := recordPinnedInventoryJob(t, database, tc.initial)
			attempts := countJobAttempts(t, database, job.ID)
			host := installQueuedDescriptorHost(t, job)
			resetEditState()
			t.Cleanup(resetEditState)
			edit := newEditTestCommand()
			if err := edit.Flags().Set(tc.flag, tc.value); err != nil {
				t.Fatal(err)
			}
			captureStdout(t, func() {
				if err := runEdit(edit, []string{fmt.Sprint(job.ID)}); err != nil {
					t.Fatalf("runEdit: %v", err)
				}
			})
			current := assertSameQueuedAttempt(t, database, job, attempts)
			if !slices.Equal(current.Tags, tc.want) {
				t.Fatalf("stored tags = %v, want %v", current.Tags, tc.want)
			}
			desc := queuedDescriptor(t, host)
			if !slices.Equal(desc.Tags, tc.want) {
				t.Fatalf("receiver tags = %v, want %v", desc.Tags, tc.want)
			}
			assertCanonicalDescriptor(t, desc, job)
		})
	}
}

func stubSourceSync(t *testing.T) {
	t.Helper()
	cleanup := srcsync.SetSyncFunc(func(string, string, string, []string) error {
		return nil
	})
	t.Cleanup(cleanup)
}

func TestRunEditRemovesCanonicalizedTag(t *testing.T) {
	database := db.SetupTestDB(t)

	jobID, err := db.RecordQueued(database, "", "/tmp", "echo test", "test")
	if err != nil {
		t.Fatalf("record queued job: %v", err)
	}
	if err := db.SetJobTags(database, jobID, []string{"rental", "exp-012"}); err != nil {
		t.Fatalf("set initial tags: %v", err)
	}

	resetEditState()
	cmd := newEditTestCommand()
	if err := cmd.Flags().Set("remove-tag", "cloud"); err != nil {
		t.Fatalf("set remove-tag flag: %v", err)
	}

	out := captureStdout(t, func() {
		if err := runEdit(cmd, []string{fmt.Sprintf("%d", jobID)}); err != nil {
			t.Fatalf("runEdit: %v", err)
		}
	})
	if !strings.Contains(out, "tags: exp-012") {
		t.Fatalf("output missing tag update, got %q", out)
	}

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if got := job.Tags; len(got) != 1 || got[0] != "exp-012" {
		t.Fatalf("tags = %v, want [exp-012]", got)
	}
}

func TestRunEditUpdatesGPUMem(t *testing.T) {
	database := db.SetupTestDB(t)

	jobID, err := db.RecordQueued(database, "", "/tmp", "echo test", "test")
	if err != nil {
		t.Fatalf("record queued job: %v", err)
	}

	resetEditState()
	cmd := newEditTestCommand()
	if err := cmd.Flags().Set("gpu-mem", "48"); err != nil {
		t.Fatalf("set gpu-mem flag: %v", err)
	}

	out := captureStdout(t, func() {
		if err := runEdit(cmd, []string{fmt.Sprintf("%d", jobID)}); err != nil {
			t.Fatalf("runEdit: %v", err)
		}
	})
	if !strings.Contains(out, "GPU memory: 48 GB") {
		t.Fatalf("output missing gpu mem update, got %q", out)
	}

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.GPUMemGB == nil || *job.GPUMemGB != 48 {
		t.Fatalf("GPUMemGB = %v, want 48", job.GPUMemGB)
	}
}

func TestRunEditEnvWithoutPinPreservesGPUOverrides(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID := newFailedEditGPUJob(t, database, false, "nvidia>=12GB")

	resetEditState()
	t.Cleanup(resetEditState)
	cmd := newEditTestCommand()
	if err := cmd.Flags().Set("env", "A=1"); err != nil {
		t.Fatal(err)
	}
	if err := cmd.Flags().Set("retry", "true"); err != nil {
		t.Fatal(err)
	}
	captureStdout(t, func() {
		if err := runEdit(cmd, []string{fmt.Sprint(jobID)}); err != nil {
			t.Fatalf("runEdit: %v", err)
		}
	})

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if job.GPU != "" || job.GPUClass != "nvidia" || job.GPUMemGB == nil || *job.GPUMemGB != 8 {
		t.Fatalf("GPU fields changed: GPU=%q class=%q memory=%v", job.GPU, job.GPUClass, job.GPUMemGB)
	}
	if got := job.CLIResourceOverrides; got == nil || got.GPU != "nvidia>=12GB" || got.GPUCapacityGB == nil || *got.GPUCapacityGB != 12 || got.GPUMemGB == nil || *got.GPUMemGB != 8 {
		t.Fatalf("CLI GPU overrides changed: %+v", got)
	}
}

func TestRunEditEnvAddsGPUPin(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID := newFailedEditGPUJob(t, database, false, "nvidia>=12GB")

	resetEditState()
	t.Cleanup(resetEditState)
	cmd := newEditTestCommand()
	if err := cmd.Flags().Set("env", "CUDA_VISIBLE_DEVICES=0"); err != nil {
		t.Fatal(err)
	}
	if err := cmd.Flags().Set("retry", "true"); err != nil {
		t.Fatal(err)
	}
	captureStdout(t, func() {
		if err := runEdit(cmd, []string{fmt.Sprint(jobID)}); err != nil {
			t.Fatalf("runEdit: %v", err)
		}
	})

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if job.GPU != "0" || job.CLIResourceOverrides == nil || job.CLIResourceOverrides.GPU != "0" {
		t.Fatalf("GPU pin not persisted: GPU=%q overrides=%+v", job.GPU, job.CLIResourceOverrides)
	}
	if job.GPUClass != "" || job.CLIResourceOverrides.GPUClass != "" {
		t.Fatalf("GPU class = %q / %q, want cleared", job.GPUClass, job.CLIResourceOverrides.GPUClass)
	}
}

func TestRunEditEnvRemovesGPUPinOnly(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID := newFailedEditGPUJob(t, database, true, "0")

	resetEditState()
	t.Cleanup(resetEditState)
	cmd := newEditTestCommand()
	if err := cmd.Flags().Set("env", "A=1"); err != nil {
		t.Fatal(err)
	}
	if err := cmd.Flags().Set("retry", "true"); err != nil {
		t.Fatal(err)
	}
	captureStdout(t, func() {
		if err := runEdit(cmd, []string{fmt.Sprint(jobID)}); err != nil {
			t.Fatalf("runEdit: %v", err)
		}
	})

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if job.GPU != "" || job.CLIResourceOverrides == nil || job.CLIResourceOverrides.GPU != "" {
		t.Fatalf("GPU pin = %q / %+v, want cleared", job.GPU, job.CLIResourceOverrides)
	}
	if job.GPUClass != "nvidia" || job.CLIResourceOverrides.GPUClass != "nvidia" || job.GPUMemGB == nil || *job.GPUMemGB != 8 {
		t.Fatalf("non-pin GPU fields changed: class=%q overrides=%+v memory=%v", job.GPUClass, job.CLIResourceOverrides, job.GPUMemGB)
	}
	if job.CLIResourceOverrides.GPUCapacityGB == nil || *job.CLIResourceOverrides.GPUCapacityGB != 12 {
		t.Fatalf("GPU capacity = %v, want 12", job.CLIResourceOverrides.GPUCapacityGB)
	}
}

func newFailedEditGPUJob(t *testing.T, database *sql.DB, hasPin bool, gpu string) int64 {
	t.Helper()
	originalEnsure := ensureDaemonStartedFunc
	ensureDaemonStartedFunc = func(daemoncontrol.Paths, time.Duration) (daemoncontrol.Status, daemoncontrol.EnsureAction, error) {
		return daemoncontrol.Status{Live: true}, daemoncontrol.EnsureNoop, nil
	}
	t.Cleanup(func() { ensureDaemonStartedFunc = originalEnsure })
	jobID, err := db.RecordQueued(database, "", "/tmp", "echo test", "test")
	if err != nil {
		t.Fatalf("record queued job: %v", err)
	}
	seedSubmittedSourcePin(t, database, jobID)
	if err := db.SetJobGPUClass(database, jobID, "nvidia"); err != nil {
		t.Fatalf("set GPU class: %v", err)
	}
	capacity, memory := 12, 8
	if err := db.SetJobCLIResourceOverrides(database, jobID, &db.CLIResourceOverrides{
		GPU: gpu, GPUClass: "nvidia", GPUCapacityGB: &capacity, GPUMemGB: &memory,
	}); err != nil {
		t.Fatalf("set CLI GPU overrides: %v", err)
	}
	if err := db.SetJobGPUMemGB(database, jobID, &memory); err != nil {
		t.Fatalf("set GPU memory: %v", err)
	}
	if hasPin {
		if err := db.SetJobGPU(database, jobID, "0"); err != nil {
			t.Fatalf("set GPU pin: %v", err)
		}
		if err := db.SetJobEnvVars(database, jobID, []string{"CUDA_VISIBLE_DEVICES=0"}); err != nil {
			t.Fatalf("set GPU pin environment: %v", err)
		}
	}
	if _, err := database.Exec(`UPDATE job_attempts SET status = ?, pending_status = NULL, end_time = 1234, exit_code = 1 WHERE job_id = ?`, db.StatusFailed, jobID); err != nil {
		t.Fatalf("mark attempt failed: %v", err)
	}
	if _, err := database.Exec(`UPDATE jobs SET requested_status = ? WHERE id = ?`, db.StatusFailed, jobID); err != nil {
		t.Fatalf("mark job failed: %v", err)
	}
	return jobID
}
func TestRunEditClearsScriptGPUMemMaxOverride(t *testing.T) {
	database := db.SetupTestDB(t)
	dir := t.TempDir()
	script := filepath.Join(dir, "train.py")
	if err := os.WriteFile(script, []byte("# /// script\n# [tool.weft]\n# gpu-mem-max = 80\n# ///\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	jobID, err := db.RecordQueued(database, "", dir, "python train.py", "test")
	if err != nil {
		t.Fatalf("record queued job: %v", err)
	}
	if err := db.SetJobPlacementBlocked(database, jobID, `{"reason":"blocked"}`); err != nil {
		t.Fatalf("set placement blocker: %v", err)
	}
	resetEditState()
	cmd := newEditTestCommand()
	if err := cmd.Flags().Set("gpu-mem-max", "0"); err != nil {
		t.Fatalf("set gpu-mem-max flag: %v", err)
	}
	captureStdout(t, func() {
		if err := runEdit(cmd, []string{fmt.Sprintf("%d", jobID)}); err != nil {
			t.Fatalf("runEdit: %v", err)
		}
	})
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("reload job: %v", err)
	}
	if job.GPUMemMaxGB != nil {
		t.Fatalf("persisted GPUMemMaxGB = %v, want nil", job.GPUMemMaxGB)
	}
	if job.CLIResourceOverrides == nil || job.CLIResourceOverrides.GPUMemMaxGB == nil || *job.CLIResourceOverrides.GPUMemMaxGB != 0 {
		t.Fatalf("persisted CLI GPUMemMaxGB = %#v, want explicit zero", job.CLIResourceOverrides)
	}
	if job.PlacementBlockedJSON != "" {
		t.Fatalf("placement blocker = %q, want cleared", job.PlacementBlockedJSON)
	}
	if got := placement.ConstraintsFromJob(job).GPUMemMaxGB; got != 0 {
		t.Fatalf("resolved GPUMemMaxGB = %d, want cleared despite script metadata", got)
	}
}

func TestRunEditRejectsGPUMemMaxChangeOnRunningJob(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "", "/tmp", "echo test", "original")
	if err != nil {
		t.Fatalf("record queued job: %v", err)
	}
	if _, err := db.CreateAttempt(database, jobID, "host-alpha", nil, db.StatusRunning); err != nil {
		t.Fatalf("mark job running: %v", err)
	}
	resetEditState()
	cmd := newEditTestCommand()
	if err := cmd.Flags().Set("gpu-mem-max", "0"); err != nil {
		t.Fatalf("set gpu-mem-max flag: %v", err)
	}
	if err := cmd.Flags().Set("message", "changed"); err != nil {
		t.Fatalf("set message flag: %v", err)
	}
	err = runEdit(cmd, []string{fmt.Sprintf("%d", jobID)})
	if err == nil {
		t.Fatalf("runEdit error = %v, want running-job edit rejection", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("reload job: %v", err)
	}
	if job.Description != "original" || job.GPUMemMaxGB != nil || job.CLIResourceOverrides != nil {
		t.Fatalf("rejected edit mutated job: description=%q ceiling=%v overrides=%#v", job.Description, job.GPUMemMaxGB, job.CLIResourceOverrides)
	}
}

func TestRunEditHostMemPreservesWorkloadRAM(t *testing.T) {
	database := db.SetupTestDB(t)
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "train.py"), []byte("# /// script\n# [tool.weft]\n# host-mem = 64\n# ///\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	jobID, err := db.RecordQueued(database, "", dir, "uv run train.py", "test")
	if err != nil {
		t.Fatalf("record queued job: %v", err)
	}
	cpuMem := 20
	if err := db.SetJobCLIResourceOverrides(database, jobID, &db.CLIResourceOverrides{CPUMemGB: &cpuMem}); err != nil {
		t.Fatalf("set CPU memory override: %v", err)
	}

	resetEditState()
	cmd := newEditTestCommand()
	if err := cmd.Flags().Set("host-mem", "32"); err != nil {
		t.Fatalf("set host-mem flag: %v", err)
	}
	captureStdout(t, func() {
		if err := runEdit(cmd, []string{fmt.Sprintf("%d", jobID)}); err != nil {
			t.Fatalf("runEdit: %v", err)
		}
	})

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get edited job: %v", err)
	}
	if got := job.RequestedHostMemGB(); got != 32 {
		t.Fatalf("RequestedHostMemGB = %d, want 32", got)
	}
	if got := job.RequestedCPUWorkloadMemGB(); got != 20+db.CPUMemHeadroomGB {
		t.Fatalf("RequestedCPUWorkloadMemGB = %d, want %d", got, 20+db.CPUMemHeadroomGB)
	}
	if got := job.RequestedCPUMemGB(); got != 32 {
		t.Fatalf("combined placement floor = %d, want 32", got)
	}
	resetEditState()
	t.Cleanup(resetEditState)
	cmd = newEditTestCommand()
	if err := cmd.Flags().Set("host-mem", "0"); err != nil {
		t.Fatal(err)
	}
	captureStdout(t, func() {
		if err := runEdit(cmd, []string{fmt.Sprintf("%d", jobID)}); err != nil {
			t.Fatal(err)
		}
	})
	job, err = db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if got := placement.ConstraintsFromJob(job).CPUMemGB; got != 22 {
		t.Fatalf("cleared capacity restored script metadata: placement floor = %d, want workload-only 22", got)
	}
}

func TestRunEditUpdatesGPUClassOverride(t *testing.T) {
	database := db.SetupTestDB(t)

	jobID, err := db.RecordQueued(database, "", "/tmp", "echo test", "test")
	if err != nil {
		t.Fatalf("record queued job: %v", err)
	}
	if err := db.SetJobGPUClass(database, jobID, "4090"); err != nil {
		t.Fatalf("set initial gpu class: %v", err)
	}
	if err := db.SetJobCLIResourceOverrides(database, jobID, &db.CLIResourceOverrides{
		GPUClass: "4090",
	}); err != nil {
		t.Fatalf("set cli overrides: %v", err)
	}

	resetEditState()
	cmd := newEditTestCommand()
	if err := cmd.Flags().Set("gpu-class", "ampere+"); err != nil {
		t.Fatalf("set gpu-class flag: %v", err)
	}

	out := captureStdout(t, func() {
		if err := runEdit(cmd, []string{fmt.Sprintf("%d", jobID)}); err != nil {
			t.Fatalf("runEdit: %v", err)
		}
	})
	if !strings.Contains(out, "GPU class: ampere+") {
		t.Fatalf("output missing gpu class update, got %q", out)
	}

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.GPUClass != "ampere+" {
		t.Fatalf("GPUClass = %q, want ampere+", job.GPUClass)
	}
	if job.CLIResourceOverrides == nil || job.CLIResourceOverrides.GPUClass != "ampere+" {
		t.Fatalf("CLI GPUClass override = %+v, want ampere+", job.CLIResourceOverrides)
	}
}

func TestRunEditUpdatesMinSurvivalOverride(t *testing.T) {
	database := db.SetupTestDB(t)

	jobID, err := db.RecordQueued(database, "", "/tmp", "echo test", "test")
	if err != nil {
		t.Fatalf("record queued job: %v", err)
	}

	resetEditState()
	cmd := newEditTestCommand()
	if err := cmd.Flags().Set("min-survival", "0"); err != nil {
		t.Fatalf("set min-survival flag: %v", err)
	}

	out := captureStdout(t, func() {
		if err := runEdit(cmd, []string{fmt.Sprintf("%d", jobID)}); err != nil {
			t.Fatalf("runEdit: %v", err)
		}
	})
	if !strings.Contains(out, "min-survival: disabled") {
		t.Fatalf("output missing min-survival update, got %q", out)
	}

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.CLIResourceOverrides == nil || job.CLIResourceOverrides.MinSurvival == nil {
		t.Fatalf("CLI min-survival override missing: %+v", job.CLIResourceOverrides)
	}
	if *job.CLIResourceOverrides.MinSurvival != 0 {
		t.Fatalf("MinSurvival = %v, want 0", *job.CLIResourceOverrides.MinSurvival)
	}
}

func TestRunEditUpdatesRentalPolicyCaps(t *testing.T) {
	database := db.SetupTestDB(t)

	jobID, err := db.RecordQueued(database, "", "/tmp", "echo test", "test")
	if err != nil {
		t.Fatalf("record queued job: %v", err)
	}

	resetEditState()
	cmd := newEditTestCommand()
	for name, value := range map[string]string{
		"max-hourly-rate": "33.20",
		"max-spend":       "$83",
		"max-time":        "2h30m",
		"grace-period":    "0",
	} {
		if err := cmd.Flags().Set(name, value); err != nil {
			t.Fatalf("set %s: %v", name, err)
		}
	}

	out := captureStdout(t, func() {
		if err := runEdit(cmd, []string{fmt.Sprintf("%d", jobID)}); err != nil {
			t.Fatalf("runEdit: %v", err)
		}
	})
	for _, want := range []string{"max-hourly-rate: $33.20", "max-spend: $83.00", "max-time: 2h30m0s", "grace-period: disabled"} {
		if !strings.Contains(out, want) {
			t.Fatalf("output %q missing %q", out, want)
		}
	}

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	o := job.CLIResourceOverrides
	if o == nil || o.MaxHourlyRateCents == nil || *o.MaxHourlyRateCents != 3320 {
		t.Fatalf("MaxHourlyRateCents = %+v, want 3320", o)
	}
	if o.MaxSpendCents == nil || *o.MaxSpendCents != 8300 {
		t.Fatalf("MaxSpendCents = %+v, want 8300", o.MaxSpendCents)
	}
	if o.MaxTimeSeconds == nil || *o.MaxTimeSeconds != 9000 {
		t.Fatalf("MaxTimeSeconds = %+v, want 9000", o.MaxTimeSeconds)
	}
	if o.GracePeriodSeconds == nil || *o.GracePeriodSeconds != 0 {
		t.Fatalf("GracePeriodSeconds = %+v, want explicit 0", o.GracePeriodSeconds)
	}
}

func TestRunEditUpdatesDraftLocally(t *testing.T) {
	database := db.SetupTestDB(t)

	jobID, err := db.RecordDraftJob(database, "", "/tmp/project", "echo old", "draft", "", "")
	if err != nil {
		t.Fatalf("record draft job: %v", err)
	}

	resetEditState()
	cmd := newEditTestCommand()
	if err := cmd.Flags().Set("message", "edited draft"); err != nil {
		t.Fatalf("set message flag: %v", err)
	}
	if err := cmd.Flags().Set("command", "echo new"); err != nil {
		t.Fatalf("set command flag: %v", err)
	}
	if err := cmd.Flags().Set("env", "FOO=bar"); err != nil {
		t.Fatalf("set env flag: %v", err)
	}
	if err := cmd.Flags().Set("tag", "exp-001"); err != nil {
		t.Fatalf("set tag flag: %v", err)
	}

	out := captureStdout(t, func() {
		if err := runEdit(cmd, []string{fmt.Sprintf("%d", jobID)}); err != nil {
			t.Fatalf("runEdit: %v", err)
		}
	})
	if !strings.Contains(out, fmt.Sprintf("Updated draft job %s", ids.FormatJobID(jobID))) {
		t.Fatalf("output missing draft update, got %q", out)
	}

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.EffectiveStatus() != db.StatusDraft {
		t.Fatalf("status = %q, want draft", job.EffectiveStatus())
	}
	if job.Command != "echo new" || job.Description != "edited draft" {
		t.Fatalf("job fields = command %q description %q", job.Command, job.Description)
	}
	if len(job.EnvVars) != 1 || job.EnvVars[0] != "FOO=bar" {
		t.Fatalf("env vars = %v, want [FOO=bar]", job.EnvVars)
	}
	if len(job.Tags) != 1 || job.Tags[0] != "exp-001" {
		t.Fatalf("tags = %v, want [exp-001]", job.Tags)
	}
}

func TestRunEditRejectsInvalidMinSurvival(t *testing.T) {
	database := db.SetupTestDB(t)

	jobID, err := db.RecordQueued(database, "", "/tmp", "echo test", "test")
	if err != nil {
		t.Fatalf("record queued job: %v", err)
	}

	resetEditState()
	cmd := newEditTestCommand()
	if err := cmd.Flags().Set("min-survival", "1.5"); err != nil {
		t.Fatalf("set min-survival flag: %v", err)
	}

	err = runEdit(cmd, []string{fmt.Sprintf("%d", jobID)})
	if err == nil || !strings.Contains(err.Error(), "--min-survival must be between 0 and 1") {
		t.Fatalf("expected min-survival validation error, got %v", err)
	}
}

func TestRunEditRefusesUnconfirmedInventoryAttemptBeforeMutation(t *testing.T) {
	restoreHosts := inventory.SetHosts([]inventory.HostSpec{{Name: "host-alpha"}})
	t.Cleanup(restoreHosts)
	originalCheck := checkQueuedEditAttempt
	t.Cleanup(func() { checkQueuedEditAttempt = originalCheck })
	for _, tc := range []struct {
		name    string
		reason  string
		wantMsg string
	}{
		{name: "preparing", reason: "attempt 59491 is preparing on host-alpha", wantMsg: "preparing"},
		{name: "unknown", reason: "runner state could not be confirmed on host-alpha: stale state", wantMsg: "runner state could not be confirmed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := db.SetupTestDB(t)
			jobID, err := db.RecordQueued(database, "host-alpha", "/tmp", "echo original", "guarded edit")
			if err != nil {
				t.Fatal(err)
			}
			job, err := db.GetJobByID(database, jobID)
			if err != nil {
				t.Fatal(err)
			}
			beforeRunID := *job.LatestRunID
			checkQueuedEditAttempt = func(*db.Job, time.Duration) error { return errors.New(tc.reason) }
			resetEditState()
			cmd := newEditTestCommand()
			if err := cmd.Flags().Set("command", "echo changed"); err != nil {
				t.Fatal(err)
			}
			err = runEdit(cmd, []string{ids.FormatJobID(jobID)})
			if err == nil || !strings.Contains(err.Error(), tc.wantMsg) || !strings.Contains(err.Error(), "weft replan") {
				t.Fatalf("runEdit error = %v, want refusal containing %q and replan remedy", err, tc.wantMsg)
			}
			after, err := db.GetJobByID(database, jobID)
			if err != nil {
				t.Fatal(err)
			}
			var attempts int
			if err := database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE job_id = ?`, jobID).Scan(&attempts); err != nil {
				t.Fatal(err)
			}
			if after.Command != "echo original" || after.LatestRunID == nil || *after.LatestRunID != beforeRunID || attempts != 1 {
				t.Fatalf("refused edit mutated job: command=%q run=%v attempts=%d", after.Command, after.LatestRunID, attempts)
			}
		})
	}
}

func TestRunEditDisplayOnlyOnRunningJob(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "host-alpha", "/tmp", "echo test", "before")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}
	if err := db.MarkQueuedJobRunning(database, jobID); err != nil {
		t.Fatalf("mark job running: %v", err)
	}
	resetEditState()
	cmd := newEditTestCommand()
	if err := cmd.Flags().Set("message", "display-only update"); err != nil {
		t.Fatal(err)
	}
	if err := runEdit(cmd, []string{ids.FormatJobID(jobID)}); err != nil {
		t.Fatalf("display-only running edit: %v", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if job.EffectiveStatus() != db.StatusRunning || job.Description != "display-only update" {
		t.Fatalf("job after display-only edit: status=%q description=%q", job.EffectiveStatus(), job.Description)
	}
}

func TestRunEditFailedJobSuggestsRetry(t *testing.T) {
	database := db.SetupTestDB(t)

	result, err := database.Exec(`INSERT INTO jobs (working_dir, command, description, tombstoned) VALUES (?, ?, ?, 0)`, "/tmp", "echo test", "test")
	if err != nil {
		t.Fatalf("insert failed job: %v", err)
	}
	jobID, err := result.LastInsertId()
	if err != nil {
		t.Fatalf("get job id: %v", err)
	}
	if _, err := database.Exec(
		`INSERT INTO job_attempts (job_id, attempt_number, status, queued_at, start_time, end_time, exit_code) VALUES (?, 1, ?, 1000, 1100, 1234, 1)`,
		jobID, db.StatusFailed,
	); err != nil {
		t.Fatalf("insert failed attempt: %v", err)
	}

	resetEditState()
	cmd := newEditTestCommand()
	if err := cmd.Flags().Set("gpu-class", "rtx_3090"); err != nil {
		t.Fatalf("set gpu-class flag: %v", err)
	}

	err = runEdit(cmd, []string{fmt.Sprintf("%d", jobID)})
	if err == nil {
		t.Fatal("expected failed-job edit error")
	}
	msg := err.Error()
	for _, want := range []string{
		"only display-only fields (description and display-only tags such as 'processed', excluding execution-affecting tags) can be edited on a running job",
		"Solution:",
		fmt.Sprintf("weft edit %s --retry", ids.FormatJobID(jobID)),
		fmt.Sprintf("weft restart %s", ids.FormatJobID(jobID)),
	} {
		if !strings.Contains(msg, want) {
			t.Fatalf("error %q missing %q", msg, want)
		}
	}
}

func TestRunEditRetryRequeuesTerminalJobWithFreshSource(t *testing.T) {
	database := db.SetupTestDB(t)
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "new.py"), []byte(`# /// script
#
# [tool.weft]
# inputs = ["hf:new-model"]
# ///
print("new")
`), 0o644); err != nil {
		t.Fatal(err)
	}
	result, err := database.Exec(
		`INSERT INTO jobs (working_dir, command, description, tombstoned) VALUES (?, ?, ?, 0)`,
		dir, "uv run old.py", "retry",
	)
	if err != nil {
		t.Fatal(err)
	}
	jobID, err := result.LastInsertId()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(
		`INSERT INTO job_attempts (job_id, attempt_number, status, queued_at, start_time, end_time, exit_code) VALUES (?, 1, ?, 1000, 1100, 1234, 1)`,
		jobID, db.StatusFailed,
	); err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobMetadata(database, jobID, &db.JobMetadata{Source: &db.JobSourceMetadata{
		Pin: &db.JobSourcePinMetadata{Hash: "stale"},
	}}); err != nil {
		t.Fatal(err)
	}
	initial, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if initial.Metadata == nil || initial.Metadata.Source == nil || initial.Metadata.Source.Pin == nil {
		t.Fatalf("initial source metadata = %+v, want pinned source", initial.Metadata)
	}

	resetRunGlobals(t)
	expectedSource, _, err := pinRunSourceSnapshotFunc(context.Background(), database, dir, []string{"hf:new-model"}, []string{"uv run new.py"})
	if err != nil {
		t.Fatalf("capture expected source manifest: %v", err)
	}

	resetEditState()
	edit := newEditTestCommand()
	if err := edit.Flags().Set("retry", "true"); err != nil {
		t.Fatal(err)
	}
	if err := edit.Flags().Set("refresh-source", "true"); err != nil {
		t.Fatal(err)
	}
	if err := edit.Flags().Set("command", "uv run new.py"); err != nil {
		t.Fatal(err)
	}
	if err := edit.Flags().Set("clear-depends", "true"); err != nil {
		t.Fatal(err)
	}
	captureStdout(t, func() {
		if err := runEdit(edit, []string{fmt.Sprintf("%d", jobID)}); err != nil {
			t.Fatalf("runEdit: %v", err)
		}
	})
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if job.Status != db.StatusQueued {
		t.Fatalf("status = %q, want queued", job.Status)
	}
	if job.Command != "uv run new.py" {
		t.Fatalf("command = %q, want updated command", job.Command)
	}
	if got, want := strings.Join(job.Inputs, ","), "hf:new-model"; got != want {
		t.Fatalf("persisted inputs = %q, want %q", got, want)
	}
	if job.Metadata == nil || job.Metadata.Source == nil || job.Metadata.Source.Pin == nil || job.Metadata.Source.Pin.Hash != expectedSource.Pin.Hash {
		t.Fatalf("source pin = %+v, want captured manifest pin %+v", job.Metadata, expectedSource.Pin)
	}
	var attempts int
	if err := database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE job_id = ?`, jobID).Scan(&attempts); err != nil {
		t.Fatal(err)
	}
	if attempts != 2 {
		t.Fatalf("attempts = %d, want 2", attempts)
	}
}

// Command edits retain a pinned source tree; mutable jobs propagate their
// working copy. Both keep the queued attempt and retain an offline update.
func TestRunEditCommandOnlyRespectsSourcePin(t *testing.T) {
	restoreHosts := inventory.SetHosts([]inventory.HostSpec{{Name: "host-alpha"}})
	t.Cleanup(restoreHosts)
	for _, pinned := range []bool{true, false} {
		t.Run(fmt.Sprintf("pinned=%v", pinned), func(t *testing.T) {
			if pinned {
				forbidSourceSync(t)
			}
			database := db.SetupTestDB(t)
			dir := t.TempDir()
			localSource := filepath.Join(dir, "source.py")
			if err := os.WriteFile(localSource, []byte("mutable working copy"), 0644); err != nil {
				t.Fatal(err)
			}
			remoteSource := filepath.Join(t.TempDir(), "source.py")
			if err := os.WriteFile(remoteSource, []byte("immutable pinned snapshot"), 0644); err != nil {
				t.Fatal(err)
			}
			jobID, err := db.RecordQueued(database, "host-alpha", dir, "echo old", "pinned edit")
			if err != nil {
				t.Fatal(err)
			}
			if pinned {
				if err := db.SetJobMetadata(database, jobID, &db.JobMetadata{Source: &db.JobSourceMetadata{
					Pin: &db.JobSourcePinMetadata{Hash: tagTestPinHash, Roots: []db.JobSourcePinRootMetadata{{
						MountBasename: filepath.Base(dir), Hash: strings.Repeat("b", 64), R2Key: "sources/root.tar.gz",
					}}},
				}}); err != nil {
					t.Fatal(err)
				}
			}
			before, err := db.GetJobByID(database, jobID)
			if err != nil {
				t.Fatal(err)
			}
			attempts := countJobAttempts(t, database, jobID)
			originalSync := editSyncSourcesFunc
			t.Cleanup(func() { editSyncSourcesFunc = originalSync })
			copyMutableSource := func() error {
				data, err := os.ReadFile(localSource)
				if err != nil {
					return err
				}
				return os.WriteFile(remoteSource, data, 0644)
			}
			editSyncSourcesFunc = func(_ *sql.DB, _, _, _ string, _ []string, _ []string, _ int64) error {
				return copyMutableSource()
			}
			if !pinned {
				t.Cleanup(srcsync.SetSyncFunc(func(string, string, string, []string) error {
					return copyMutableSource()
				}))
			}
			t.Cleanup(ssh.SetRunner(func(string, string) (string, string, error) {
				return "", "connection timed out", fmt.Errorf("exit status 255")
			}))
			oldCheck := checkQueuedEditAttempt
			checkQueuedEditAttempt = func(*db.Job, time.Duration) error { return nil }
			t.Cleanup(func() { checkQueuedEditAttempt = oldCheck })
			resetEditState()
			t.Cleanup(resetEditState)
			edit := newEditTestCommand()
			if err := edit.Flags().Set("command", "echo repaired"); err != nil {
				t.Fatal(err)
			}
			if err := runEdit(edit, []string{fmt.Sprint(jobID)}); err != nil {
				t.Fatal(err)
			}
			job := assertSameQueuedAttempt(t, database, before, attempts)
			if job.Command != "echo repaired" {
				t.Fatalf("command = %q, want edited command", job.Command)
			}
			if pending, err := db.HasPendingOperation(database, jobID, db.OpUpdateQueuedJob); err != nil || !pending {
				t.Fatalf("offline edited attempt lost its update: pending=%v err=%v", pending, err)
			}
			got, err := os.ReadFile(remoteSource)
			if err != nil {
				t.Fatal(err)
			}
			want := "mutable working copy"
			if pinned {
				want = "immutable pinned snapshot"
				if job.Metadata == nil || job.Metadata.Source == nil || job.Metadata.Source.Pin == nil || job.Metadata.Source.Pin.Hash != tagTestPinHash {
					t.Fatalf("edited command lost its source pin: %+v", job.Metadata)
				}
			}
			if string(got) != want {
				t.Fatalf("execution source = %q, want %q", got, want)
			}
		})
	}
}

func TestRunEditRetryPreservesTarget(t *testing.T) {
	restoreHosts := inventory.SetHosts([]inventory.HostSpec{{Name: "host-alpha"}, {Name: "host-beta"}})
	t.Cleanup(restoreHosts)
	stubSourceSync(t)
	originalEnsure := ensureDaemonStartedFunc
	t.Cleanup(func() { ensureDaemonStartedFunc = originalEnsure })
	ensureDaemonStartedFunc = func(daemoncontrol.Paths, time.Duration) (daemoncontrol.Status, daemoncontrol.EnsureAction, error) {
		return daemoncontrol.Status{Live: true}, daemoncontrol.EnsureNoop, nil
	}

	for _, tc := range []struct {
		name          string
		storedHost    string
		attemptHost   string
		launchStatus  string
		failureReason string
		wantHost      string
		wantLaunch    bool
	}{
		{name: "explicit host", storedHost: "host-alpha", attemptHost: "host-alpha", wantHost: "host-alpha"},
		{name: "stored host after lost assignment", storedHost: "host-alpha", wantHost: "host-alpha"},
		{name: "stored host wins over moved rental", storedHost: "host-alpha", launchStatus: db.LaunchStatusRunning, wantHost: "host-alpha"},
		{name: "current inventory target", attemptHost: "host-beta", wantHost: "host-beta"},
		{name: "unplaced auto placement"},
		{name: "live rental", launchStatus: db.LaunchStatusRunning, wantLaunch: true},
		{name: "terminated rental", launchStatus: db.LaunchStatusFailed},
		{name: "incompatible live rental", launchStatus: db.LaunchStatusRunning, failureReason: db.FailureReasonCUDADriverTooOld},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := db.SetupTestDB(t)
			initialHost := tc.attemptHost
			if initialHost == "" && tc.launchStatus == "" && tc.storedHost != "" {
				initialHost = "host-beta"
			}
			jobID, err := db.RecordQueued(database, initialHost, t.TempDir(), "echo broken", "retry target")
			if err != nil {
				t.Fatal(err)
			}
			// A default retry retains the submitted closure; the subject here is
			// which execution target survives, not the source.
			seedSubmittedSourcePin(t, database, jobID)
			// Placement intent and the last execution target are independent.
			if _, err := database.Exec(`UPDATE jobs SET placement_host = ? WHERE id = ?`, tc.storedHost, jobID); err != nil {
				t.Fatal(err)
			}
			var launchID int64
			if tc.launchStatus != "" {
				launchID, err = db.CreateLaunch(database, &db.Launch{Status: tc.launchStatus, Provider: "vastai", GPUSpec: "H200"})
				if err != nil {
					t.Fatal(err)
				}
				if err := db.SetJobLaunchID(database, jobID, launchID); err != nil {
					t.Fatal(err)
				}
				if err := db.AddJobTag(database, jobID, db.TagRental); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := database.Exec(
				`UPDATE job_attempts SET status = ?, pending_status = NULL, end_time = 1234, exit_code = 1, failure_reason = ?, host = ? WHERE job_id = ?`,
				db.StatusFailed, tc.failureReason, tc.attemptHost, jobID,
			); err != nil {
				t.Fatal(err)
			}
			if _, err := database.Exec(`UPDATE jobs SET requested_status = ? WHERE id = ?`, db.StatusFailed, jobID); err != nil {
				t.Fatal(err)
			}
			before, err := db.GetJobByID(database, jobID)
			if err != nil {
				t.Fatal(err)
			}
			if before.Status != db.StatusFailed {
				t.Fatalf("fixture did not reach terminal status: %+v", before)
			}
			remoteCalls := 0
			t.Cleanup(ssh.SetRunner(func(host, command string) (string, string, error) {
				remoteCalls++
				if tc.wantHost == "" || host != tc.wantHost {
					t.Errorf("retry contacted host %q, want only %q", host, tc.wantHost)
				}
				return "", "connection timed out", fmt.Errorf("exit status 255")
			}))
			resetEditState()
			t.Cleanup(resetEditState)
			edit := newEditTestCommand()
			if err := edit.Flags().Set("retry", "true"); err != nil {
				t.Fatal(err)
			}
			captureStdout(t, func() {
				if err := runEdit(edit, []string{fmt.Sprint(jobID)}); err != nil {
					t.Fatalf("runEdit: %v", err)
				}
			})
			job, err := db.GetJobByID(database, jobID)
			if err != nil {
				t.Fatal(err)
			}
			if job.Status != db.StatusQueued || job.Command != "echo broken" || job.Host != tc.wantHost {
				t.Fatalf("retried job = status %q command %q host %q, want queued with the submitted command on %q", job.Status, job.Command, job.Host, tc.wantHost)
			}
			if tc.wantLaunch {
				if job.LaunchID == nil || *job.LaunchID != launchID || job.TargetKind() != db.JobTargetRentalInstance {
					t.Fatalf("retry target = %s launch %v, want rental %d", job.TargetKind(), job.LaunchID, launchID)
				}
			} else if job.LaunchID != nil {
				t.Fatalf("launch = %v, want no rental assignment", job.LaunchID)
			}
			if got, want := job.IsUnplacedQueued(), tc.wantHost == "" && !tc.wantLaunch; got != want {
				t.Fatalf("eligible for unplaced scheduling = %v, want %v", got, want)
			}
			if tc.wantHost != "" && remoteCalls == 0 {
				t.Fatal("pinned retry never attempted dispatch to its inventory host")
			}
			if before.LatestRunID != nil {
				var previousStatus string
				var previousExit int
				if err := database.QueryRow(`SELECT status, exit_code FROM job_attempts WHERE id = ?`, *before.LatestRunID).Scan(&previousStatus, &previousExit); err != nil {
					t.Fatal(err)
				}
				if previousStatus != db.StatusFailed || previousExit != 1 {
					t.Fatalf("retry overwrote prior outcome: status=%s exit=%d", previousStatus, previousExit)
				}
				if (tc.wantHost != "" || tc.wantLaunch) && (job.LatestRunID == nil || *job.LatestRunID == *before.LatestRunID) {
					t.Fatal("bound retry reused the terminal execution attempt")
				}
			}
		})
	}
}

func TestRunEditRejectsSkyPilotWithoutMutation(t *testing.T) {
	database := db.SetupTestDB(t)
	binding, _, err := db.UpsertExternalJobFromObservation(database, db.ExternalJobObservation{
		Executor: db.ExternalExecutorSkyPilot, ExternalJobID: "42", ExternalTaskID: "task-a",
		RawStatus: "SUCCEEDED", NormalizedStatus: db.StatusCompleted, Command: "python train.py",
	})
	if err != nil {
		t.Fatalf("create external job: %v", err)
	}
	if err := db.AddJobTag(database, binding.JobID, db.ProcessedTag); err != nil {
		t.Fatalf("add processed tag: %v", err)
	}
	var attemptsBefore int
	if err := database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE job_id = ?`, binding.JobID).Scan(&attemptsBefore); err != nil {
		t.Fatalf("count attempts: %v", err)
	}
	resetEditState()
	cmd := newEditTestCommand()
	if err := cmd.Flags().Set("retry", "true"); err != nil {
		t.Fatalf("set retry: %v", err)
	}
	err = runEdit(cmd, []string{fmt.Sprintf("%d", binding.JobID)})
	if err == nil || !strings.Contains(err.Error(), "cannot be edited") {
		t.Fatalf("runEdit error = %v, want external edit refusal", err)
	}
	job, err := db.GetJobByID(database, binding.JobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	var attemptsAfter int
	if err := database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE job_id = ?`, binding.JobID).Scan(&attemptsAfter); err != nil {
		t.Fatalf("count attempts after: %v", err)
	}
	if job.Status != db.StatusCompleted || !job.HasTag(db.ProcessedTag) || attemptsAfter != attemptsBefore {
		t.Fatalf("edit mutated external job: status=%q tags=%v attempts=%d/%d", job.Status, job.Tags, attemptsAfter, attemptsBefore)
	}
}

func TestRunEditRejectsTagAndClearTags(t *testing.T) {
	database := db.SetupTestDB(t)

	jobID, err := db.RecordQueued(database, "hostA", "/tmp", "echo test", "test")
	if err != nil {
		t.Fatalf("record queued job: %v", err)
	}

	resetEditState()
	cmd := newEditTestCommand()
	if err := cmd.Flags().Set("tag", "benchmark-isolation"); err != nil {
		t.Fatalf("set tag flag: %v", err)
	}
	if err := cmd.Flags().Set("clear-tags", "true"); err != nil {
		t.Fatalf("set clear-tags flag: %v", err)
	}

	err = runEdit(cmd, []string{fmt.Sprintf("%d", jobID)})
	if err == nil || !errors.Is(err, errFlagConflict) {
		t.Fatalf("expected errFlagConflict, got %v", err)
	}
}

func TestRunEditRejectsRemoveTagConflicts(t *testing.T) {
	database := db.SetupTestDB(t)

	jobID, err := db.RecordQueued(database, "hostA", "/tmp", "echo test", "test")
	if err != nil {
		t.Fatalf("record queued job: %v", err)
	}

	for _, tc := range []struct {
		name string
		set  func(*cobra.Command)
	}{
		{
			name: "tag",
			set: func(cmd *cobra.Command) {
				if err := cmd.Flags().Set("tag", "exp-012"); err != nil {
					t.Fatalf("set tag flag: %v", err)
				}
			},
		},
		{
			name: "clear-tags",
			set: func(cmd *cobra.Command) {
				if err := cmd.Flags().Set("clear-tags", "true"); err != nil {
					t.Fatalf("set clear-tags flag: %v", err)
				}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resetEditState()
			cmd := newEditTestCommand()
			if err := cmd.Flags().Set("remove-tag", "benchmark-isolation"); err != nil {
				t.Fatalf("set remove-tag flag: %v", err)
			}
			tc.set(cmd)

			err := runEdit(cmd, []string{fmt.Sprintf("%d", jobID)})
			if err == nil || !errors.Is(err, errFlagConflict) {
				t.Fatalf("expected errFlagConflict, got %v", err)
			}
		})
	}
}

func resetEditState() {
	queueEditDepends = nil
	queueEditDependsAny = nil
	queueEditClearDeps = false
	editMessage = ""
	editProject = ""
	editCommand = ""
	editDirectory = ""
	editEnvVars = nil
	editClearEnv = false
	editTags = nil
	editRemoveTags = nil
	editClearTags = false
	editStatus = ""
	editRetry = false
	editGPUClass = ""
	editPlatform = ""
	editGPUMem = 0
	editHostMem = 0
	editMinSurvival = 0
	editMaxHourlyRate = ""
	editMaxSpend = ""
	editMaxTime = ""
	editWallTime = ""
	editGracePeriod = ""
	editProvider = ""
	editRunpodCloudType = ""
	editInputs = nil
	editClearInputs = false
	editNeeds = nil
	editClearNeeds = false
	editProduces = nil
	editClearProduces = false
	editSubmitterSession = ""
}

func TestRunEditRejectsMalformedNeeds(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "", "/tmp/project", "python consume.py", "consumer")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}
	if err := db.SetJobNeeds(database, jobID, []string{"output/old.pt:123"}); err != nil {
		t.Fatalf("set original needs: %v", err)
	}

	resetEditState()
	cmd := newEditTestCommand()
	if err := cmd.Flags().Set("needs", "output/nsweep_reps.tar:wj0"); err != nil {
		t.Fatalf("set needs flag: %v", err)
	}

	err = runEdit(cmd, []string{fmt.Sprintf("%d", jobID)})
	if err == nil {
		t.Fatal("expected malformed needs to be rejected")
	}

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("reload job: %v", err)
	}
	if got, want := strings.Join(job.Needs, ","), "output/old.pt:123"; got != want {
		t.Fatalf("needs = %q, want %q", got, want)
	}
}

// TestRunEditMirrorsNamedAssetInputsIntoNeeds is the regression test for
// `weft edit --input asset:...` updating placement metadata without updating
// the staging metadata consumed by cloud launches.
func TestRunEditMirrorsNamedAssetInputsIntoNeeds(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "", "/tmp/project", "python consume.py", "consumer")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}
	if err := db.SetJobInputs(database, jobID, []string{"asset:old-checkpoint"}); err != nil {
		t.Fatalf("set original inputs: %v", err)
	}
	if err := db.SetJobNeeds(database, jobID, []string{"output/config.json:123", "asset:old-checkpoint"}); err != nil {
		t.Fatalf("set original needs: %v", err)
	}
	if err := db.SetJobPlacementReasons(database, jobID, []string{"no offers satisfy disk_space>=138"}); err != nil {
		t.Fatalf("set stale placement reasons: %v", err)
	}

	resetEditState()
	cmd := newEditTestCommand()
	if err := cmd.Flags().Set("input", "hf:gpt2,asset:new-checkpoint"); err != nil {
		t.Fatalf("set input flag: %v", err)
	}
	if err := runEdit(cmd, []string{fmt.Sprintf("%d", jobID)}); err != nil {
		t.Fatalf("runEdit: %v", err)
	}

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("reload job: %v", err)
	}
	if got, want := strings.Join(job.Inputs, ","), "hf:gpt2,asset:new-checkpoint"; got != want {
		t.Fatalf("inputs = %q, want %q", got, want)
	}
	if got, want := strings.Join(job.Needs, ","), "output/config.json:123,asset:new-checkpoint"; got != want {
		t.Fatalf("needs = %q, want %q", got, want)
	}
	if len(job.PlacementReasons) != 0 {
		t.Fatalf("placement reasons = %v, want stale disk estimate reasons cleared", job.PlacementReasons)
	}
}

func TestRunEditNeedsOnlyRetainsNamedAssetStaging(t *testing.T) {
	for _, tc := range []struct {
		name      string
		flag      string
		value     string
		wantNeeds []string
	}{
		{"replace", "needs", "output/new.json:321", []string{"output/new.json:321", "asset:bound", "asset:vocab"}},
		{"clear", "clear-needs", "true", []string{"asset:bound", "asset:vocab"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := db.SetupTestDB(t)
			jobID, err := db.RecordQueued(database, "", t.TempDir(), "python consume.py", "retained asset inputs")
			if err != nil {
				t.Fatal(err)
			}
			inputs := []string{"asset:bound", "asset:vocab", "hf:gpt2"}
			if err := db.SetJobInputs(database, jobID, inputs); err != nil {
				t.Fatal(err)
			}
			if err := db.SetJobNeeds(database, jobID, []string{"output/old.json:123", "asset:bound", "asset:vocab"}); err != nil {
				t.Fatal(err)
			}
			resetEditState()
			t.Cleanup(resetEditState)
			command := newEditTestCommand()
			if err := command.Flags().Set(tc.flag, tc.value); err != nil {
				t.Fatal(err)
			}
			if err := runEdit(command, []string{fmt.Sprint(jobID)}); err != nil {
				t.Fatal(err)
			}
			job, err := db.GetJobByID(database, jobID)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(job.Inputs, inputs) || !slices.Equal(job.Needs, tc.wantNeeds) {
				t.Fatalf("inputs=%v needs=%v; want inputs=%v needs=%v", job.Inputs, job.Needs, inputs, tc.wantNeeds)
			}
		})
	}
}

func newEditTestCommand() *cobra.Command {
	cmd := &cobra.Command{Use: "edit <job-id>"}
	addEditFlags(cmd)
	cmd.SetContext(context.Background())
	return cmd
}

func TestRunEditProducesReplaceAndClear(t *testing.T) {
	for _, tc := range []struct {
		name, flag, value string
		want              []string
	}{
		{"replace", "produces", "output/new.json:42", []string{"output/new.json:42"}},
		{"clear", "clear-produces", "true", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := db.SetupTestDB(t)
			jobID, err := db.RecordQueued(database, "", t.TempDir(), "python train.py", "producer")
			if err != nil {
				t.Fatal(err)
			}
			if err := db.SetJobProduces(database, jobID, []string{"output/old.json:41"}); err != nil {
				t.Fatal(err)
			}
			resetEditState()
			t.Cleanup(resetEditState)
			cmd := newEditTestCommand()
			if err := cmd.Flags().Set(tc.flag, tc.value); err != nil {
				t.Fatal(err)
			}
			if err := runEdit(cmd, []string{fmt.Sprint(jobID)}); err != nil {
				t.Fatal(err)
			}
			job, err := db.GetJobByID(database, jobID)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(job.Produces, tc.want) {
				t.Fatalf("produces=%v, want %v", job.Produces, tc.want)
			}
		})
	}
}

func TestRunEditProducesRefusedForRunningJob(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "", t.TempDir(), "python train.py", "producer")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.CreateAttempt(database, jobID, "host-alpha", nil, db.StatusRunning); err != nil {
		t.Fatal(err)
	}
	resetEditState()
	t.Cleanup(resetEditState)
	originalSync := editSyncSourcesFunc
	editSyncSourcesFunc = func(_ *sql.DB, _, _, _ string, _ []string, _ []string, _ int64) error { return nil }
	t.Cleanup(func() { editSyncSourcesFunc = originalSync })
	cmd := newEditTestCommand()
	if err := cmd.Flags().Set("produces", "output/new.json"); err != nil {
		t.Fatal(err)
	}
	err = runEdit(cmd, []string{fmt.Sprint(jobID)})
	var decisionErr *jobStateDecisionError
	if !errors.As(err, &decisionErr) {
		t.Fatalf("running job producer edit error = %v, want job-state refusal", err)
	}
}

func TestClaimedRentalProducesEditErrorNamesFlag(t *testing.T) {
	launchID := int64(12)
	err := claimedRentalInputEditError(&db.Job{ID: 34, LaunchID: &launchID})
	if !strings.Contains(err.Error(), "--produces") {
		t.Fatalf("claimed rental producer edit error = %q, want --produces guidance", err)
	}
}
