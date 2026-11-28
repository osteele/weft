package cmd

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/campaign"
	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/daemoncontrol"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/inventory"
	"github.com/osteele/weft/internal/ops"
	"github.com/osteele/weft/internal/placement"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/secrets"
	"github.com/osteele/weft/internal/ssh"
	srcsync "github.com/osteele/weft/internal/sync"
	"github.com/osteele/weft/internal/workdir"
	"github.com/spf13/cobra"
)

func TestRecordQueuedJobSingleWriterUsesDaemonWhenAvailable(t *testing.T) {
	database := db.SetupTestDB(t)

	orig := recordQueuedJobMutationFunc
	t.Cleanup(func() { recordQueuedJobMutationFunc = orig })
	recordQueuedJobMutationFunc = func(_ context.Context, _ *sql.DB, params ops.QueueJobParams) (int64, error) {
		if params.Command != "echo daemon" {
			t.Fatalf("daemon params command = %q", params.Command)
		}
		return 4242, nil
	}

	jobID, err := recordQueuedJobSingleWriter(database, ops.QueueJobParams{
		WorkingDir: "/tmp/project",
		Command:    "echo daemon",
	})
	if err != nil {
		t.Fatalf("recordQueuedJobSingleWriter: %v", err)
	}
	if jobID != 4242 {
		t.Fatalf("jobID = %d, want daemon result", jobID)
	}
}

func TestRecordQueuedJobSingleWriterFallsBackWithoutDaemon(t *testing.T) {
	database := db.SetupTestDB(t)

	orig := recordQueuedJobMutationFunc
	t.Cleanup(func() { recordQueuedJobMutationFunc = orig })
	recordQueuedJobMutationFunc = func(_ context.Context, database *sql.DB, params ops.QueueJobParams) (int64, error) {
		return ops.RecordQueuedJob(database, params)
	}

	jobID, err := recordQueuedJobSingleWriter(database, ops.QueueJobParams{
		WorkingDir:  "/tmp/project",
		Command:     "echo fallback",
		Description: "fallback",
	})
	if err != nil {
		t.Fatalf("recordQueuedJobSingleWriter: %v", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job == nil || job.Command != "echo fallback" {
		t.Fatalf("job = %+v", job)
	}
}

func TestParseCdPrefix(t *testing.T) {
	tests := []struct {
		name     string
		command  string
		wantDir  string
		wantRest string
	}{
		{"unquoted with &&", "cd /path/to/dir && python train.py", "/path/to/dir", "python train.py"},
		{"unquoted with semicolon", "cd /path/to/dir; python train.py", "/path/to/dir", "python train.py"},
		{"single-quoted path", "cd '/path/to my dir' && python train.py", "/path/to my dir", "python train.py"},
		{"double-quoted path", `cd "/path/to my dir" && python train.py`, "/path/to my dir", "python train.py"},
		{"no cd prefix", "python train.py", "", "python train.py"},
		{"cd only no separator", "cd /path/to/dir", "", "cd /path/to/dir"},
		{"tilde path", "cd ~/projects && make", "~/projects", "make"},
		{"leading whitespace", "  cd /foo && bar", "/foo", "bar"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir, rest := parseCdPrefix(tt.command)
			if dir != tt.wantDir || rest != tt.wantRest {
				t.Errorf("parseCdPrefix(%q) = (%q, %q), want (%q, %q)",
					tt.command, dir, rest, tt.wantDir, tt.wantRest)
			}
		})
	}
}

func TestShellQuote(t *testing.T) {
	tests := []struct {
		name  string
		input string
		want  string
	}{
		{"safe string", "hello", "hello"},
		{"empty string", "", "''"},
		{"spaces", "hello world", "'hello world'"},
		{"special chars", "foo$bar", "'foo$bar'"},
		{"inner single quotes", "it's", "'it'\"'\"'s'"},
		{"tilde", "~/path", "'~/path'"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := shellQuote(tt.input)
			if got != tt.want {
				t.Errorf("shellQuote(%q) = %q, want %q", tt.input, got, tt.want)
			}
		})
	}
}

func TestFastSubmitPendingReasonForRecentOnPrem(t *testing.T) {
	const current = "placement pending"
	unplaced := &placement.PlacementPlan{Unplaced: true}

	if got := fastSubmitPendingReasonForRecentOnPrem(current, []string{"EXP-127"}, true, unplaced); got != current {
		t.Fatalf("cloud-eligible reason = %q, want %q", got, current)
	}
	if got := fastSubmitPendingReasonForRecentOnPrem(current, []string{db.TagInventory}, true, unplaced); got != "waiting for an eligible on-prem host" {
		t.Fatalf("inventory unplaced reason = %q", got)
	}
	if got := fastSubmitPendingReasonForRecentOnPrem(current, []string{db.TagInventory}, false, nil); got != "recent host state unavailable" {
		t.Fatalf("inventory stale reason = %q", got)
	}
}

func TestShouldValidateRentalJobImage(t *testing.T) {
	tests := []struct {
		name   string
		host   string
		tags   []string
		draft  bool
		dryRun bool
		want   bool
	}{
		{name: "auto rental", want: true},
		{name: "launch host", host: db.LaunchHost(42), want: true},
		{name: "inventory tag", tags: []string{db.TagInventory}, want: false},
		{name: "on-prem host", host: "cool30", want: false},
		{name: "draft", draft: true, want: false},
		{name: "dry run", dryRun: true, want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := shouldValidateRentalJobImage(tt.host, tt.tags, tt.draft, tt.dryRun); got != tt.want {
				t.Fatalf("shouldValidateRentalJobImage() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestRunSourcePinFailureRefusalReceipt(t *testing.T) {
	for _, tc := range []struct {
		name   string
		json   bool
		online bool
	}{
		{name: "json receipt", json: true},
		{name: "non-json diagnostic"},
		{name: "if-online receipt", json: true, online: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := db.SetupTestDB(t)
			resetRunGlobals(t)
			configDir := t.TempDir()
			configPath := filepath.Join(configDir, "config.toml")
			if err := os.WriteFile(configPath, nil, 0o600); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(config.SetConfigPathsForTesting(configPath, ""))
			// An unmapped cwd resolves to the empty remote working directory. The
			// production pin function's missing-local-directory guard must fail
			// before admission, without constructing an R2 client.
			cwd := t.TempDir()
			oldWD, err := os.Getwd()
			if err != nil {
				t.Fatal(err)
			}
			if err := os.Chdir(cwd); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.Chdir(oldWD) })
			if got, err := workdir.ResolveWorkingDir("", nil); err != nil || got != "" {
				t.Fatalf("test cwd must be unmapped: working dir=%q err=%v", got, err)
			}
			host := inventory.HostSpec{Name: "host-alpha", CPUCores: 8, Memory: "32GB"}
			t.Cleanup(inventory.SetHosts([]inventory.HostSpec{host}))
			oldHost, oldProject := runHost, runProject
			runHost, runProject = "host-alpha", "agent-execution"
			runIdempotencyKey = "source-pin-refusal-key"
			runJSON, runIfOnline = tc.json, tc.online
			t.Cleanup(func() {
				runHost, runProject = oldHost, oldProject
				runJSON, runIfOnline, runIdempotencyKey = false, false, ""
			})
			pinRunSourceSnapshotFunc = pinRunSourceSnapshot
			if tc.online {
				t.Cleanup(ssh.SetRunner(func(_, _ string) (string, string, error) { return "", "", nil }))
				oldEvaluate, oldEnsure := evaluateRunPlacementFunc, ensureDaemonStartedFunc
				t.Cleanup(func() { evaluateRunPlacementFunc, ensureDaemonStartedFunc = oldEvaluate, oldEnsure })
				evaluateRunPlacementFunc = func(context.Context, placement.EvaluateRequest) (*placement.PlacementPlan, error) {
					return &placement.PlacementPlan{Unplaced: true}, nil

				}
				ensureDaemonStartedFunc = func(daemoncontrol.Paths, time.Duration) (daemoncontrol.Status, daemoncontrol.EnsureAction, error) {
					return daemoncontrol.Status{Live: true}, daemoncontrol.EnsureNoop, nil
				}
			}
			database.Close()

			cmd := newRunTestCommand()
			var stdout, stderr bytes.Buffer
			cmd.SetOut(&stdout)
			cmd.SetErr(&stderr)
			err = runRun(cmd, []string{"true"})
			if err == nil || !strings.Contains(err.Error(), "--directory") {
				t.Fatalf("runRun error = %v, want source pin diagnostic recommending --directory", err)
			}
			readDB, err := db.Open()
			if err != nil {
				t.Fatal(err)
			}
			defer readDB.Close()
			var count int
			if err := readDB.QueryRow(`SELECT COUNT(*) FROM jobs`).Scan(&count); err != nil {
				t.Fatal(err)
			}
			if count != 0 {
				t.Fatalf("source pin refusal admitted %d jobs", count)
			}

			if !tc.json {
				if stdout.Len() != 0 || strings.Contains(stdout.String()+stderr.String(), `"api_version"`) {
					t.Fatalf("non-JSON output stdout=%q stderr=%q", stdout.String(), stderr.String())
				}
				return
			}
			if strings.Count(stdout.String(), "\n") != 1 {
				t.Fatalf("stdout must contain exactly one receipt line, got %q", stdout.String())
			}
			var receipt runSubmissionReceipt
			if err := json.Unmarshal(stdout.Bytes(), &receipt); err != nil {
				t.Fatalf("invalid receipt: %v; stdout=%q", err, stdout.String())
			}
			if receipt.APIVersion != runReceiptAPIVersion || receipt.PlacementDecision != "not_accepted" || receipt.JobID != "" || receipt.AcceptedImmediately || receipt.Deduplicated {
				t.Fatalf("unsafe refusal receipt: %+v", receipt)
			}
			if receipt.SelectedHost != "host-alpha" || receipt.IdempotencyKey != "source-pin-refusal-key" {
				t.Fatalf("receipt lost submission identity: %+v", receipt)
			}
			if receipt.Rejection == nil || receipt.Rejection.Code != "source_pin_failed" || !strings.Contains(receipt.Rejection.Detail, "--directory") {
				t.Fatalf("source pin rejection = %+v", receipt.Rejection)
			}
		})
	}
}

func TestRunRunValidatesRentalImageBeforeRecordingJob(t *testing.T) {
	database := db.SetupTestDB(t)
	database.Close()

	dir := t.TempDir()
	resetRunGlobals(t)
	origRecord := recordQueuedJobMutationFunc
	t.Cleanup(func() {
		recordQueuedJobMutationFunc = origRecord
		validateRentalJobImageFunc = campaign.ValidateJobImageAvailability
	})
	recordQueuedJobMutationFunc = func(_ context.Context, database *sql.DB, params ops.QueueJobParams) (int64, error) {
		return ops.RecordQueuedJob(database, params)
	}
	runDir = dir
	runDescription = "image probe failure"
	runGPU = "nvidia>=24GB"

	sentinel := errors.New("image denied")
	called := false
	validateRentalJobImageFunc = func(ctx context.Context, cfg *config.Config, localDir, command string) error {
		called = true
		if localDir != dir {
			t.Fatalf("localDir = %q, want %q", localDir, dir)
		}
		if command != "python train.py" {
			t.Fatalf("command = %q, want python train.py", command)
		}
		return sentinel
	}

	cmd := newRunTestCommand()
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)

	err := runRun(cmd, []string{"python train.py"})
	if !errors.Is(err, sentinel) {
		t.Fatalf("runRun error = %v, want sentinel\noutput:\n%s", err, out.String())
	}
	if !called {
		t.Fatal("validateRentalJobImageFunc was not called")
	}

	readDB, err := db.Open()
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer readDB.Close()
	jobs, err := db.ListJobsWithMaxAge(readDB, "", "", 10, 0, nil, "")
	if err != nil {
		t.Fatalf("list jobs: %v", err)
	}
	if len(jobs) != 0 {
		t.Fatalf("jobs len = %d, want 0 when image validation fails", len(jobs))
	}
}

func TestRunRunPersistsAfterForUnplacedRentalJob(t *testing.T) {
	database := db.SetupTestDB(t)
	database.Close()

	dir := t.TempDir()
	resetRunGlobals(t)
	origRecord := recordQueuedJobMutationFunc
	t.Cleanup(func() {
		recordQueuedJobMutationFunc = origRecord
		validateRentalJobImageFunc = campaign.ValidateJobImageAvailability
	})
	recordQueuedJobMutationFunc = func(_ context.Context, database *sql.DB, params ops.QueueJobParams) (int64, error) {
		return ops.RecordQueuedJob(database, params)
	}
	runDir = dir
	runTags = []string{db.TagRental}
	runAfterRaw = []string{"123"}
	runGPUClass = "a40"
	validateRentalJobImageFunc = func(context.Context, *config.Config, string, string) error {
		return nil
	}

	cmd := newRunTestCommand()
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)

	if err := runRun(cmd, []string{"python train.py"}); err != nil {
		t.Fatalf("runRun: %v\noutput:\n%s", err, out.String())
	}

	readDB, err := db.Open()
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer readDB.Close()
	jobs, err := db.ListJobsWithMaxAge(readDB, "", "", 10, 0, nil, "")
	if err != nil {
		t.Fatalf("list jobs: %v", err)
	}
	if len(jobs) != 1 {
		t.Fatalf("jobs len = %d, want 1", len(jobs))
	}
	if jobs[0].DepSpec != "123" {
		t.Fatalf("DepSpec = %q, want 123", jobs[0].DepSpec)
	}
}

func TestRunRunPinsSourceSnapshotAtSubmission(t *testing.T) {
	database := db.SetupTestDB(t)

	dir := t.TempDir()
	tracked := filepath.Join(dir, "version.txt")
	if err := os.WriteFile(tracked, []byte("job-a\n"), 0o644); err != nil {
		t.Fatalf("write job A source: %v", err)
	}
	wantA := cloudSourceManifestHash(t, database, dir, "python train.py")

	resetRunGlobals(t)
	runDraft = true
	runDir = dir
	cmdA := newRunTestCommand()
	var outA bytes.Buffer
	cmdA.SetOut(&outA)
	cmdA.SetErr(&outA)
	if err := runRun(cmdA, []string{"python train.py"}); err != nil {
		t.Fatalf("submit job A: %v\noutput:\n%s", err, outA.String())
	}

	if err := os.WriteFile(tracked, []byte("job-b\n"), 0o644); err != nil {
		t.Fatalf("write job B source: %v", err)
	}
	wantB := cloudSourceManifestHash(t, database, dir, "python train.py")
	cmdB := newRunTestCommand()
	var outB bytes.Buffer
	cmdB.SetOut(&outB)
	cmdB.SetErr(&outB)
	if err := runRun(cmdB, []string{"python train.py"}); err != nil {
		t.Fatalf("submit job B: %v\noutput:\n%s", err, outB.String())
	}

	readDB, err := db.Open()
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer readDB.Close()
	jobA, err := db.GetJobByID(readDB, 1)
	if err != nil {
		t.Fatalf("load job A: %v", err)
	}
	jobB, err := db.GetJobByID(readDB, 2)
	if err != nil {
		t.Fatalf("load job B: %v", err)
	}
	if got := pinnedSourceHash(jobA); got != wantA {
		t.Fatalf("job A pin = %q, want pre-edit manifest %q", got, wantA)
	}
	if got := pinnedSourceHash(jobB); got != wantB {
		t.Fatalf("job B pin = %q, want post-edit manifest %q", got, wantB)
	}
	if wantA == wantB {
		t.Fatalf("pre-edit and post-edit manifests are equal: %q", wantA)
	}
}

func TestRunRunSubmitPathsPersistSourcePin(t *testing.T) {
	tests := []struct {
		name      string
		configure func(*testing.T, *sql.DB)
	}{
		{name: "ordinary placed", configure: func(t *testing.T, _ *sql.DB) {
			inventory.UseTestHosts(t)
			runHost = "host-alpha"
			runNoSync = true
		}},
		{name: "ordinary unplaced", configure: func(_ *testing.T, _ *sql.DB) {
			runTags = []string{db.TagRental}
		}},
		{name: "draft", configure: func(_ *testing.T, _ *sql.DB) {
			runDraft = true
		}},
		{name: "dependency unplaced", configure: func(_ *testing.T, _ *sql.DB) {
			runTags = []string{db.TagRental}
			runAfterRaw = []string{"123"}
		}},
		{name: "dependency placed", configure: func(t *testing.T, database *sql.DB) {
			inventory.UseTestHosts(t)
			runHost = "host-alpha"
			runNoSync = true
			runAfterRaw = []string{"123"}
			if err := db.RecordQueuedWithGPUAndID(database, 123, "host-alpha", "/tmp/upstream", "echo upstream", "", ""); err != nil {
				t.Fatalf("record upstream: %v", err)
			}
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			database := db.SetupTestDB(t)
			resetRunGlobals(t)
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, "main.py"), []byte("print('pinned')\n"), 0o644); err != nil {
				t.Fatalf("write source: %v", err)
			}
			runDir = dir
			validateRentalJobImageFunc = func(context.Context, *config.Config, string, string) error { return nil }
			originalRecord := recordQueuedJobMutationFunc
			t.Cleanup(func() { recordQueuedJobMutationFunc = originalRecord })
			recordQueuedJobMutationFunc = func(_ context.Context, database *sql.DB, params ops.QueueJobParams) (int64, error) {
				return ops.RecordQueuedJob(database, params)
			}
			pinSnapshot := pinRunSourceSnapshotFunc
			pinCalls := 0
			pinRunSourceSnapshotFunc = func(ctx context.Context, database *sql.DB, localDir string, inputs []string, commands []string) (*db.JobSourceMetadata, *db.PublicationAdmissionMetadata, error) {
				pinCalls++
				return pinSnapshot(ctx, database, localDir, inputs, commands)
			}
			tt.configure(t, database)
			database.Close()

			command := "echo submit-" + strings.ReplaceAll(tt.name, " ", "-")
			cmd := newRunTestCommand()
			var out bytes.Buffer
			cmd.SetOut(&out)
			cmd.SetErr(&out)
			if err := runRun(cmd, []string{command}); err != nil {
				t.Fatalf("runRun: %v\noutput:\n%s", err, out.String())
			}
			if pinCalls != 1 {
				t.Fatalf("pin calls = %d, want 1", pinCalls)
			}

			readDB, err := db.Open()
			if err != nil {
				t.Fatalf("open db: %v", err)
			}
			defer readDB.Close()
			jobs, err := db.ListJobsWithMaxAge(readDB, "", "", 1000, 0, nil, "")
			if err != nil {
				t.Fatalf("list jobs: %v", err)
			}
			var submitted *db.Job
			for _, job := range jobs {
				if job.Command == command {
					submitted = job
					break
				}
			}
			if submitted == nil {
				t.Fatalf("submitted job with command %q not found", command)
			}
			if got := pinnedSourceHash(submitted); got == "" {
				t.Fatalf("submitted job has no source pin: %#v", submitted.Metadata)
			}
		})
	}
}

func cloudSourceManifestHash(t *testing.T, database *sql.DB, dir, command string) string {
	t.Helper()
	manifest, tmpPaths, err := srcsync.BuildCloudSourceManifestForInputsAndCommands(context.Background(), database, dir, nil, []string{command})
	if err != nil {
		t.Fatalf("build cloud source manifest: %v", err)
	}
	for _, tmpPath := range tmpPaths {
		_ = os.Remove(tmpPath)
	}
	return manifest.Hash
}

func pinnedSourceHash(job *db.Job) string {
	if job == nil || job.Metadata == nil || job.Metadata.Source == nil || job.Metadata.Source.Pin == nil {
		return ""
	}
	return job.Metadata.Source.Pin.Hash
}

func TestPathHasHomePrefix(t *testing.T) {
	home, err := os.UserHomeDir()
	if err != nil {
		t.Skip("no home directory")
	}

	tests := []struct {
		name string
		dir  string
		home string
		want bool
	}{
		{"exact match", home, home, true},
		{"subdirectory", filepath.Join(home, "projects"), home, true},
		{"sibling", home + "-other", home, false},
		{"unrelated", "/tmp/foo", home, false},
		{"trailing slash cleaned", home + "/", home, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := pathHasHomePrefix(tt.dir, tt.home)
			if got != tt.want {
				t.Errorf("pathHasHomePrefix(%q, %q) = %v, want %v", tt.dir, tt.home, got, tt.want)
			}
		})
	}
}

func TestRejectUnlockedTorchCloudRuntimeRejectsPyprojectRange(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "pyproject.toml"), []byte(`
[project]
dependencies = ["torch>=2.5"]
`), 0o644); err != nil {
		t.Fatal(err)
	}
	err := rejectUnlockedTorchCloudRuntime(dir, "", "", "", nil, nil, true)
	if err == nil {
		t.Fatal("expected unlocked torch range to be rejected")
	}
	if got := err.Error(); !strings.Contains(got, "torch >=2.5") || !strings.Contains(got, "uv.lock is missing") {
		t.Fatalf("error = %q, want torch range and missing lockfile", got)
	}
}

func TestRejectUnlockedTorchCloudRuntimeAllowsPinnedHost(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "pyproject.toml"), []byte(`
[project]
dependencies = ["torch>=2.5"]
`), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := rejectUnlockedTorchCloudRuntime(dir, "", "cool30", "", nil, nil, true); err != nil {
		t.Fatalf("pinned host rejected: %v", err)
	}
}

func TestRejectUnlockedTorchCloudRuntimeRequiresCUDAFloorForExactPyprojectPin(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "pyproject.toml"), []byte(`
[project]
dependencies = ["torch==2.6.0"]
`), 0o644); err != nil {
		t.Fatal(err)
	}
	err := rejectUnlockedTorchCloudRuntime(dir, "", "", "", nil, nil, true)
	if err == nil {
		t.Fatal("expected exact pyproject pin without CUDA variant to be rejected")
	}
	if !strings.Contains(err.Error(), "does not expose the CUDA wheel variant") {
		t.Fatalf("error = %q, want CUDA wheel variant diagnosis", err.Error())
	}
	if err := rejectUnlockedTorchCloudRuntime(dir, "", "", "12.4", nil, nil, true); err != nil {
		t.Fatalf("explicit CUDA floor rejected: %v", err)
	}
}

func TestRejectUnlockedTorchCloudRuntimeRejectsLockWithoutCUDAVariant(t *testing.T) {
	dir := t.TempDir()
	// pyproject proves the project uses torch (ProjectUsesTorch reads it, not
	// uv.lock).
	if err := os.WriteFile(filepath.Join(dir, "pyproject.toml"), []byte(`
[project]
dependencies = ["torch"]
`), 0o644); err != nil {
		t.Fatal(err)
	}
	// A uv.lock exists, but its torch is a CPU/macOS wheel: no /whl/cuXXX URL
	// and no nvidia-*-cuNN runtime deps, so no CUDA variant (driver floor) is
	// derivable, and auto cloud placement must be rejected at submit.
	if err := os.WriteFile(filepath.Join(dir, "uv.lock"), []byte(`
[[package]]
name = "torch"
version = "2.6.0"
source = { registry = "https://pypi.org/simple" }
`), 0o644); err != nil {
		t.Fatal(err)
	}
	err := rejectUnlockedTorchCloudRuntime(dir, "", "", "", nil, nil, true)
	if err == nil {
		t.Fatal("expected uv.lock without a derivable CUDA variant to be rejected")
	}
	if !strings.Contains(err.Error(), "cannot derive a CUDA wheel variant") {
		t.Fatalf("error = %q, want CUDA-variant-underivable diagnosis", err.Error())
	}
	// An explicit driver floor unblocks it.
	if err := rejectUnlockedTorchCloudRuntime(dir, "", "", "12.8", nil, nil, true); err != nil {
		t.Fatalf("explicit CUDA floor rejected: %v", err)
	}
	// A no-GPU job in the same torch project is exempt: it is CPU-placed, so
	// the driver-floor gate has nothing to protect (regression for the
	// mental-spaces API-only PEP 723 script report).
	if err := rejectUnlockedTorchCloudRuntime(dir, "", "", "", nil, nil, false); err != nil {
		t.Fatalf("no-GPU job in a torch project should be allowed: %v", err)
	}
}

func TestRejectUnlockedTorchCloudRuntimeAllowsLockWithCUDAVariant(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "pyproject.toml"), []byte(`
[project]
dependencies = ["torch"]
`), 0o644); err != nil {
		t.Fatal(err)
	}
	// uv.lock resolves a CUDA torch stack (nvidia-*-cu12 runtime deps), from
	// which weft derives a cu124 variant and hence a driver floor — placement
	// can proceed.
	if err := os.WriteFile(filepath.Join(dir, "uv.lock"), []byte(`
[[package]]
name = "torch"
version = "2.6.0"
source = { registry = "https://pypi.org/simple" }

[[package]]
name = "nvidia-cublas-cu12"
version = "12.4.5.8"
`), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := rejectUnlockedTorchCloudRuntime(dir, "", "", "", nil, nil, true); err != nil {
		t.Fatalf("lock with derivable CUDA variant should be allowed: %v", err)
	}
}

func TestRejectUnlockedTorchCloudRuntimeAllowsScriptTorchRange(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "pyproject.toml"), []byte(`
[project]
dependencies = ["torch==2.6.0"]
`), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "train.py"), []byte(`# /// script
# dependencies = ["torch>=2.2", "transformers>=4.44"]
# ///
import torch
`), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := rejectUnlockedTorchCloudRuntime(dir, "uv run train.py", "", "", nil, nil, true); err != nil {
		t.Fatalf("script torch range should be handled by inferred floor: %v", err)
	}
}

func TestSubmitJobToCloudReuse_AckReceived(t *testing.T) {
	prev := submitJobsToInstanceFunc
	t.Cleanup(func() { submitJobsToInstanceFunc = prev })

	submitJobsToInstanceFunc = func(context.Context, *sql.DB, *r2.Client, int64, []*db.Job) (campaign.SubmitResult, error) {
		return campaign.SubmitResult{SubmittedJobIDs: []int64{1}}, nil
	}

	outcome, _, err := submitJobToCloudReuse(nil, nil, 42, &db.Job{ID: 1})
	if err != nil {
		t.Fatalf("submitJobToCloudReuse: %v", err)
	}
	if outcome != cloudReuseAckReceived {
		t.Fatalf("outcome = %v, want %v", outcome, cloudReuseAckReceived)
	}
}

func TestSubmitJobToCloudReuse_AckNotObserved(t *testing.T) {
	prev := submitJobsToInstanceFunc
	t.Cleanup(func() { submitJobsToInstanceFunc = prev })

	submitJobsToInstanceFunc = func(context.Context, *sql.DB, *r2.Client, int64, []*db.Job) (campaign.SubmitResult, error) {
		return campaign.SubmitResult{}, context.DeadlineExceeded
	}

	outcome, _, err := submitJobToCloudReuse(nil, nil, 42, &db.Job{ID: 1})
	if err != nil {
		t.Fatalf("submitJobToCloudReuse: %v", err)
	}
	if outcome != cloudReuseAckNotObserved {
		t.Fatalf("outcome = %v, want %v", outcome, cloudReuseAckNotObserved)
	}
}

func TestSubmitJobToCloudReuse_SubmitFailure(t *testing.T) {
	prev := submitJobsToInstanceFunc
	t.Cleanup(func() { submitJobsToInstanceFunc = prev })

	wantErr := errors.New("r2 unavailable")
	submitJobsToInstanceFunc = func(context.Context, *sql.DB, *r2.Client, int64, []*db.Job) (campaign.SubmitResult, error) {
		return campaign.SubmitResult{}, wantErr
	}

	outcome, _, err := submitJobToCloudReuse(nil, nil, 42, &db.Job{ID: 1})
	if !errors.Is(err, wantErr) {
		t.Fatalf("err = %v, want %v", err, wantErr)
	}
	if outcome != cloudReuseSubmitFailed {
		t.Fatalf("outcome = %v, want %v", outcome, cloudReuseSubmitFailed)
	}
}

func TestSameRetryCommandShape(t *testing.T) {
	tests := []struct {
		name string
		a    string
		b    string
		want bool
	}{
		{
			name: "exact command",
			a:    "uv run python train.py --lr 1e-4",
			b:    "uv run python train.py --lr 1e-4",
			want: true,
		},
		{
			name: "same script different args",
			a:    "uv run python train.py --lr 1e-4",
			b:    "uv run python train.py --lr 5e-5",
			want: true,
		},
		{
			name: "same script different runner",
			a:    "python train.py",
			b:    "uv run python train.py",
			want: true,
		},
		{
			name: "different script",
			a:    "python train.py",
			b:    "python eval.py",
			want: false,
		},
		{
			name: "ambiguous multiple scripts",
			a:    "python train.py && python eval.py",
			b:    "python train.py",
			want: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := sameRetryCommandShape(tt.a, tt.b); got != tt.want {
				t.Fatalf("sameRetryCommandShape(%q, %q) = %v, want %v", tt.a, tt.b, got, tt.want)
			}
		})
	}
}

func TestFindGraceRetryCandidate_MatchesFailedSameScript(t *testing.T) {
	database := db.SetupTestDB(t)
	now := time.Now()
	deadline := now.Add(5 * time.Minute).Unix()
	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:        db.LaunchStatusGrace,
		Provider:      "vastai",
		GPUClass:      "a100",
		GPUMemGB:      80,
		GraceDeadline: &deadline,
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}

	priorID, err := db.RecordQueued(database, "", "/tmp/project", "uv run python serve.py --old", "failed")
	if err != nil {
		t.Fatalf("RecordQueued prior: %v", err)
	}
	if err := db.SetJobLaunchID(database, priorID, instanceID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	ended := now.Add(-time.Minute).Unix()
	if _, err := database.Exec(
		`UPDATE job_attempts SET status = ?, end_time = ?, exit_code = 1, cloud_outcome = ? WHERE job_id = ? AND launch_id = ?`,
		db.StatusFailed, ended, db.AttemptOutcomeFailed, priorID, instanceID,
	); err != nil {
		t.Fatalf("mark prior failed: %v", err)
	}

	jobID, err := db.RecordQueued(database, "", "/tmp/project", "python serve.py --fixed", "retry")
	if err != nil {
		t.Fatalf("RecordQueued retry: %v", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	inst, prior, err := findGraceRetryCandidate(database, job, now)
	if err != nil {
		t.Fatalf("findGraceRetryCandidate: %v", err)
	}
	if inst == nil || inst.ID != instanceID {
		t.Fatalf("instance = %#v, want id %d", inst, instanceID)
	}
	if prior == nil || prior.ID != priorID {
		t.Fatalf("prior = %#v, want id %d", prior, priorID)
	}
}

func TestFindGraceRetryCandidate_IgnoresExpiredGrace(t *testing.T) {
	database := db.SetupTestDB(t)
	now := time.Now()
	deadline := now.Add(-time.Minute).Unix()
	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:        db.LaunchStatusGrace,
		Provider:      "vastai",
		GPUClass:      "a100",
		GPUMemGB:      80,
		GraceDeadline: &deadline,
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}

	priorID, err := db.RecordQueued(database, "", "/tmp/project", "python train.py", "failed")
	if err != nil {
		t.Fatalf("RecordQueued prior: %v", err)
	}
	if err := db.SetJobLaunchID(database, priorID, instanceID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	if _, err := database.Exec(
		`UPDATE job_attempts SET status = ?, end_time = ?, exit_code = 1, cloud_outcome = ? WHERE job_id = ? AND launch_id = ?`,
		db.StatusFailed, now.Add(-2*time.Minute).Unix(), db.AttemptOutcomeFailed, priorID, instanceID,
	); err != nil {
		t.Fatalf("mark prior failed: %v", err)
	}

	jobID, err := db.RecordQueued(database, "", "/tmp/project", "python train.py", "retry")
	if err != nil {
		t.Fatalf("RecordQueued retry: %v", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	inst, prior, err := findGraceRetryCandidate(database, job, now)
	if err != nil {
		t.Fatalf("findGraceRetryCandidate: %v", err)
	}
	if inst != nil || prior != nil {
		t.Fatalf("candidate = (%#v, %#v), want nil", inst, prior)
	}
}

func TestScanRunScriptMetaRejectsMalformedPEP723(t *testing.T) {
	dir := t.TempDir()
	script := filepath.Join(dir, "train.py")
	if err := os.WriteFile(script, []byte(`# /// script
# [tool.weft]
# note = "contains / and never closes
# inputs = ["hf:gpt2"]
# ///
print("hello")
`), 0o644); err != nil {
		t.Fatalf("write script: %v", err)
	}

	_, err := scanRunScriptMeta(dir, "uv run python train.py")
	if err == nil {
		t.Fatal("expected malformed metadata to fail")
	}
	if !strings.Contains(err.Error(), "invalid script metadata") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestWarnPEP723ScriptEnvironmentMismatchForUVRunPython(t *testing.T) {
	dir := t.TempDir()
	content := `# /// script
# dependencies = ["torch>=2.5", "transformers>=4.44"]
# ///
print("train")
`
	if err := os.WriteFile(filepath.Join(dir, "train.py"), []byte(content), 0o644); err != nil {
		t.Fatalf("write script: %v", err)
	}

	var out bytes.Buffer
	if !warnPEP723ScriptEnvironmentMismatch(&out, dir, "uv run python train.py --epochs 1") {
		t.Fatal("expected uv run python to warn about the environment mismatch")
	}
	if got := out.String(); !strings.Contains(got, "project uv.lock") || !strings.Contains(got, "uv run train.py") {
		t.Fatalf("unexpected warning: %q", got)
	}
}

func TestWarnPEP723ScriptEnvironmentMismatchAllowsUVRunScript(t *testing.T) {
	dir := t.TempDir()
	content := `# /// script
# dependencies = ["torch>=2.5"]
# ///
print("train")
`
	if err := os.WriteFile(filepath.Join(dir, "train.py"), []byte(content), 0o644); err != nil {
		t.Fatalf("write script: %v", err)
	}

	var out bytes.Buffer
	if warnPEP723ScriptEnvironmentMismatch(&out, dir, "uv run train.py --epochs 1") {
		t.Fatalf("unexpected warning: %q", out.String())
	}
}

func TestWarnPEP723ScriptEnvironmentMismatchEvenWithExplicitUVWith(t *testing.T) {
	dir := t.TempDir()
	content := `# /// script
# dependencies = ["torch>=2.5", "transformers>=4.44"]
# ///
print("train")
`
	if err := os.WriteFile(filepath.Join(dir, "train.py"), []byte(content), 0o644); err != nil {
		t.Fatalf("write script: %v", err)
	}

	command := "uv run --with 'torch>=2.5' --with transformers>=4.44 python train.py"
	var out bytes.Buffer
	if !warnPEP723ScriptEnvironmentMismatch(&out, dir, command) {
		t.Fatal("expected warning because --with does not select the script lock")
	}
	if !strings.Contains(out.String(), "adjacent script lock") {
		t.Fatalf("unexpected warning: %q", out.String())
	}
}

func TestWarnPEP723ScriptEnvironmentMismatchWithoutDependencies(t *testing.T) {
	dir := t.TempDir()
	content := `# /// script
# requires-python = ">=3.12"
# ///
print("train")
`
	if err := os.WriteFile(filepath.Join(dir, "train.py"), []byte(content), 0o644); err != nil {
		t.Fatalf("write script: %v", err)
	}

	var out bytes.Buffer
	if !warnPEP723ScriptEnvironmentMismatch(&out, dir, "uv run python -u train.py") {
		t.Fatal("expected warning for a PEP 723 block without dependencies")
	}
}

func TestWarnPEP723ScriptEnvironmentMismatchIgnoresPlainScript(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "train.py"), []byte("print(\"train\")\n"), 0o644); err != nil {
		t.Fatalf("write script: %v", err)
	}

	var out bytes.Buffer
	if warnPEP723ScriptEnvironmentMismatch(&out, dir, "uv run python train.py") {
		t.Fatalf("unexpected warning: %q", out.String())
	}
}

func TestHasEnvAssignment(t *testing.T) {
	if !hasEnvAssignment([]string{"HF_HUB_OFFLINE=0"}, "HF_HUB_OFFLINE") {
		t.Fatal("expected exact env assignment to match")
	}
	if hasEnvAssignment([]string{"MY_HF_HUB_OFFLINE=0"}, "HF_HUB_OFFLINE") {
		t.Fatal("expected prefixed env name not to match")
	}
}

func TestCommandRecommendationsSuppressVLLMWhenPEP723RunsViaUVScriptShebang(t *testing.T) {
	dir := t.TempDir()
	scriptDir := filepath.Join(dir, "scripts")
	if err := os.Mkdir(scriptDir, 0o755); err != nil {
		t.Fatalf("mkdir scripts: %v", err)
	}
	script := filepath.Join(scriptDir, "profile_inference_vllm.py")
	content := `#!/usr/bin/env -S uv run --script
# /// script
# dependencies = ["vllm==0.19.1", "pynvml>=12.0"]
# ///
import vllm
`
	if err := os.WriteFile(script, []byte(content), 0o755); err != nil {
		t.Fatalf("write script: %v", err)
	}

	got := commandRecommendations("scripts/profile_inference_vllm.py --models mistralai/Mixtral-8x7B-v0.1", dir)
	if len(got) != 0 {
		t.Fatalf("recommendations = %v, want none", got)
	}
}

func TestCommandRecommendationsWarnVLLMWhenPEP723RunsThroughPython(t *testing.T) {
	dir := t.TempDir()
	script := filepath.Join(dir, "profile_inference_vllm.py")
	content := `#!/usr/bin/env python3
# /// script
# dependencies = ["vllm==0.19.1"]
# ///
import vllm
`
	if err := os.WriteFile(script, []byte(content), 0o644); err != nil {
		t.Fatalf("write script: %v", err)
	}

	got := commandRecommendations("uv run python profile_inference_vllm.py", dir)
	if len(got) != 1 || !strings.Contains(got[0], "vLLM jobs should declare vllm") {
		t.Fatalf("recommendations = %v, want vLLM runtime tip", got)
	}
}

func TestCommandRecommendationsSuppressVLLMWhenPyprojectRunsViaUV(t *testing.T) {
	dir := t.TempDir()
	pyproject := `[project]
name = "example"
version = "0.0.0"
dependencies = ["vllm==0.19.1"]
`
	if err := os.WriteFile(filepath.Join(dir, "pyproject.toml"), []byte(pyproject), 0o644); err != nil {
		t.Fatalf("write pyproject: %v", err)
	}

	got := commandRecommendations("uv run python scripts/profile_inference_vllm.py", dir)
	if len(got) != 0 {
		t.Fatalf("recommendations = %v, want none", got)
	}
}

func TestCommandRecommendationsSuppressSGLangWhenPEP723RunsViaUVScriptShebang(t *testing.T) {
	dir := t.TempDir()
	script := filepath.Join(dir, "serve_sglang.py")
	content := `#!/usr/bin/env -S uv run --script
# /// script
# dependencies = ["sglang==0.5.10.post1"]
# ///
import sglang
`
	if err := os.WriteFile(script, []byte(content), 0o755); err != nil {
		t.Fatalf("write script: %v", err)
	}

	got := commandRecommendations("serve_sglang.py --model Qwen/Qwen2-7B", dir)
	if len(got) != 0 {
		t.Fatalf("recommendations = %v, want none", got)
	}
}

func TestPersistDraftArtifactFields(t *testing.T) {
	database := db.SetupTestDB(t)

	jobID, err := db.RecordDraftJobWithGPU(database, "cool30", "/tmp/project", "echo hello", "draft", "")
	if err != nil {
		t.Fatalf("RecordDraftJobWithGPU: %v", err)
	}

	inputs := []string{"hf-dataset:allenai/c4"}
	outputs := []string{"output/representations/model_a_train.pkl"}
	outputDirs := []string{"output/representations"}
	produces := []string{"output/representations/model_a_train.pkl"}
	needs := []string{
		"output/representations/model_b_train.pkl:1285",
		"output/representations/model_b_dev.pkl:1285",
	}

	if err := persistDraftArtifactFields(database, jobID, inputs, outputs, outputDirs, produces, needs); err != nil {
		t.Fatalf("persistDraftArtifactFields: %v", err)
	}

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if !reflect.DeepEqual(job.Inputs, inputs) {
		t.Fatalf("Inputs = %v, want %v", job.Inputs, inputs)
	}
	if !reflect.DeepEqual(job.Outputs, outputs) {
		t.Fatalf("Outputs = %v, want %v", job.Outputs, outputs)
	}
	if !reflect.DeepEqual(job.OutputDirs, outputDirs) {
		t.Fatalf("OutputDirs = %v, want %v", job.OutputDirs, outputDirs)
	}
	if !reflect.DeepEqual(job.Produces, produces) {
		t.Fatalf("Produces = %v, want %v", job.Produces, produces)
	}
	if !reflect.DeepEqual(job.Needs, needs) {
		t.Fatalf("Needs = %v, want %v", job.Needs, needs)
	}
}

func TestHFOfflineEnvVarsModelOnly(t *testing.T) {
	got := hfOfflineEnvVars([]string{"hf:gpt2"})
	if !reflect.DeepEqual(got, []string{"TRANSFORMERS_OFFLINE=1"}) {
		t.Fatalf("hfOfflineEnvVars = %v, want transformers-only offline", got)
	}
}

func TestHFOfflineEnvVarsDatasetOnlyDoesNotForceDatasetsOffline(t *testing.T) {
	got := hfOfflineEnvVars([]string{"hf-dataset:wikitext"})
	if len(got) != 0 {
		t.Fatalf("hfOfflineEnvVars = %v, want no blanket dataset offline env", got)
	}
}

func TestRunDraftWithoutHostRecordsDraft(t *testing.T) {
	database := db.SetupTestDB(t)
	database.Close()

	dir := t.TempDir()
	resetRunGlobals(t)
	runDraft = true
	runDir = dir
	runDescription = "draft without host"
	runGPU = "a100>=80GB"
	runSubmitterSessionOverride = "agent-review-daemon/v1/draft-42"

	cmd := newRunTestCommand()
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)

	if err := runRun(cmd, []string{"python train.py"}); err != nil {
		t.Fatalf("runRun: %v\noutput:\n%s", err, out.String())
	}

	readDB, err := db.Open()
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer readDB.Close()
	jobs, err := db.ListJobsWithMaxAge(readDB, "", "", 10, 0, nil, "")
	if err != nil {
		t.Fatalf("list jobs: %v", err)
	}
	if len(jobs) != 1 {
		t.Fatalf("jobs len = %d, want 1", len(jobs))
	}
	job := jobs[0]
	if job.Status != db.StatusDraft {
		t.Fatalf("status = %q, want %q", job.Status, db.StatusDraft)
	}
	if job.Host != "" {
		t.Fatalf("host = %q, want empty", job.Host)
	}
	if job.Project != filepath.Base(dir) {
		t.Fatalf("project = %q, want %q", job.Project, filepath.Base(dir))
	}
	session, err := db.JobSubmitterSession(readDB, job.ID)
	if err != nil {
		t.Fatalf("job submitter session: %v", err)
	}
	if session != runSubmitterSessionOverride {
		t.Fatalf("submitter session = %q, want %q", session, runSubmitterSessionOverride)
	}
	if job.GPUClass != "a100" {
		t.Fatalf("gpu_class = %q, want a100", job.GPUClass)
	}
	if job.GPUMemGB == nil || *job.GPUMemGB != 80 {
		t.Fatalf("gpu_mem_gb = %v, want 80", job.GPUMemGB)
	}
	if !strings.Contains(out.String(), "Draft job #") {
		t.Fatalf("output missing draft confirmation:\n%s", out.String())
	}
}

func TestRunRejectsRentalIntentOnExplicitInventoryHost(t *testing.T) {
	database := db.SetupTestDB(t)
	database.Close()
	inventory.UseTestHosts(t)
	dir := t.TempDir()
	var out bytes.Buffer
	submit := func(tags []string) error {
		resetRunGlobals(t)
		runDraft = true
		runDir = dir
		runTags = tags
		cmd := newRunTestCommand()
		cmd.SetOut(&out)
		cmd.SetErr(&out)
		return runRun(cmd, []string{"host-alpha", "echo placement"})
	}
	if err := submit(nil); err != nil {
		t.Fatalf("ordinary inventory submission: %v\n%s", err, &out)
	}
	if err := submit([]string{db.TagRental}); err == nil {
		t.Fatal("rental-tagged submission to an explicit inventory host was accepted")
	}
	readDB, err := db.Open()
	if err != nil {
		t.Fatal(err)
	}
	defer readDB.Close()
	jobs, err := db.ListJobsWithMaxAge(readDB, "", "", 10, 0, nil, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(jobs) != 1 || jobs[0].Host != "host-alpha" || jobs[0].Status != db.StatusDraft || db.HasRentalTag(jobs[0].Tags) {
		t.Fatalf("refused rental submission changed the admitted inventory job set: %+v", jobs)
	}
}

func TestRunExplicitInputsReplaceScriptInputsAndKeepProjectInputs(t *testing.T) {
	database := db.SetupTestDB(t)
	database.Close()

	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, ".weft.toml"), []byte("inputs = [\"hf:project/data\"]\n"), 0o644); err != nil {
		t.Fatalf("write project config: %v", err)
	}
	script := `# /// script
# [tool.weft]
# inputs = ["hf:script/model-a", "hf:script/model-b"]
# ///
print("train")
`
	if err := os.WriteFile(filepath.Join(dir, "train.py"), []byte(script), 0o644); err != nil {
		t.Fatalf("write script: %v", err)
	}

	resetRunGlobals(t)
	runDraft = true
	runDir = dir
	runDescription = "input precedence"
	cmd := newRunTestCommand()
	for _, input := range []string{"hf:Qwen/Qwen2.5-0.5B", "hf-dataset:allenai/c4"} {
		if err := cmd.Flags().Set("input", input); err != nil {
			t.Fatalf("set --input %q: %v", input, err)
		}
	}
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	if err := runRun(cmd, []string{"python train.py"}); err != nil {
		t.Fatalf("runRun: %v\noutput:\n%s", err, out.String())
	}

	readDB, err := db.Open()
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer readDB.Close()
	jobs, err := db.ListJobsWithMaxAge(readDB, "", "", 10, 0, nil, "")
	if err != nil {
		t.Fatalf("list jobs: %v", err)
	}
	if len(jobs) != 1 {
		t.Fatalf("jobs len = %d, want 1", len(jobs))
	}
	want := []string{"hf:project/data", "hf:Qwen/Qwen2.5-0.5B", "hf-dataset:allenai/c4"}
	if !reflect.DeepEqual(jobs[0].Inputs, want) {
		t.Fatalf("Inputs = %v, want %v", jobs[0].Inputs, want)
	}
}

func TestRunDraftWithPositionalHostRecordsHost(t *testing.T) {
	database := db.SetupTestDB(t)
	database.Close()

	dir := t.TempDir()
	resetRunGlobals(t)
	runDraft = true
	runDir = dir
	runDescription = "draft positional host"
	runGPU = "nvidia>=24GB"

	cmd := newRunTestCommand()
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)

	if err := runCmd.Args(cmd, []string{"cool30", "python train.py"}); err != nil {
		t.Fatalf("run args: %v", err)
	}
	if err := runRun(cmd, []string{"cool30", "python train.py"}); err != nil {
		t.Fatalf("runRun: %v\noutput:\n%s", err, out.String())
	}

	readDB, err := db.Open()
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer readDB.Close()
	jobs, err := db.ListJobsWithMaxAge(readDB, "", "", 10, 0, nil, "")
	if err != nil {
		t.Fatalf("list jobs: %v", err)
	}
	if len(jobs) != 1 {
		t.Fatalf("jobs len = %d, want 1", len(jobs))
	}
	job := jobs[0]
	if job.Host != "cool30" {
		t.Fatalf("host = %q, want cool30", job.Host)
	}
	if job.GPUClass != "nvidia" {
		t.Fatalf("gpu_class = %q, want nvidia", job.GPUClass)
	}
	if job.GPUMemGB == nil || *job.GPUMemGB != 24 {
		t.Fatalf("gpu_mem_gb = %v, want 24", job.GPUMemGB)
	}
	if job.GPUMemMaxGB != nil {
		t.Fatalf("gpu_mem_max_gb = %v, want no maximum for --gpu nvidia>=24GB", *job.GPUMemMaxGB)
	}
	constraints := placement.ConstraintsFromJob(job)
	for _, memoryGB := range []int{40, 80} {
		verdict := placement.EvaluateEligibility(constraints, placement.TargetSpec{
			Devices: []placement.TargetDevice{{
				Name:     "NVIDIA A100",
				Class:    "a100",
				Family:   "nvidia",
				MemoryGB: memoryGB,
			}},
		})
		if !verdict.Eligible {
			t.Errorf("%dGB NVIDIA GPU rejected for --gpu nvidia>=24GB: %v", memoryGB, verdict.Messages())
		}
	}
	if job.CLIResourceOverrides == nil || job.CLIResourceOverrides.Host != "cool30" {
		t.Fatalf("cli host override = %#v, want cool30", job.CLIResourceOverrides)
	}
	if !strings.Contains(out.String(), "saved for cool30") {
		t.Fatalf("output missing host confirmation:\n%s", out.String())
	}
}

func TestRunDraftScriptMetadataFloatableGPUMemHardwareFloor(t *testing.T) {
	database := db.SetupTestDB(t)
	database.Close()

	dir := t.TempDir()
	script := `# /// script
# [tool.weft]
# gpu = "ampere+"
# gpu-mem = 24
# ///
print("train")
`
	if err := os.WriteFile(filepath.Join(dir, "train.py"), []byte(script), 0o644); err != nil {
		t.Fatalf("write script: %v", err)
	}
	resetRunGlobals(t)
	runDraft = true
	runDir = dir
	runDescription = "script metadata hardware floor"

	cmd := newRunTestCommand()
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)

	if err := runRun(cmd, []string{"python train.py"}); err != nil {
		t.Fatalf("runRun: %v\noutput:\n%s", err, out.String())
	}

	readDB, err := db.Open()
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer readDB.Close()
	jobs, err := db.ListJobsWithMaxAge(readDB, "", "", 10, 0, nil, "")
	if err != nil {
		t.Fatalf("list jobs: %v", err)
	}
	if len(jobs) != 1 {
		t.Fatalf("jobs len = %d, want 1", len(jobs))
	}
	job := jobs[0]
	if job.GPUClass != "ampere+" {
		t.Fatalf("gpu_class = %q, want ampere+", job.GPUClass)
	}
	if job.GPUMemGB == nil || *job.GPUMemGB != 24 {
		t.Fatalf("gpu_mem_gb = %v, want 24", job.GPUMemGB)
	}
}

func TestRunForwardsDashPassthroughArgs(t *testing.T) {
	database := db.SetupTestDB(t)
	database.Close()

	dir := t.TempDir()
	resetRunGlobals(t)
	runDraft = true
	runDir = dir
	runDescription = "dash passthrough"

	cmd := newRunTestCommand()
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)

	// Drive the flagset so cobra records ArgsLenAtDash, mirroring how the real
	// command parses `weft run uv run x.py -- --models gpt2`.
	argv := []string{"uv", "run", "scripts/profile.py", "--", "--models", "gpt2", "--max-model-len", "4096"}
	if err := cmd.Flags().Parse(argv); err != nil {
		t.Fatalf("parse flags: %v", err)
	}
	args := cmd.Flags().Args()
	if got := cmd.ArgsLenAtDash(); got != 3 {
		t.Fatalf("ArgsLenAtDash = %d, want 3", got)
	}

	// Regression: the Args validator previously rejected >2 positionals, so the
	// dashed form printed help instead of submitting.
	if err := runCmd.Args(cmd, args); err != nil {
		t.Fatalf("run args rejected dashed form: %v", err)
	}
	if err := runRun(cmd, args); err != nil {
		t.Fatalf("runRun: %v\noutput:\n%s", err, out.String())
	}

	readDB, err := db.Open()
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer readDB.Close()
	jobs, err := db.ListJobsWithMaxAge(readDB, "", "", 10, 0, nil, "")
	if err != nil {
		t.Fatalf("list jobs: %v", err)
	}
	if len(jobs) != 1 {
		t.Fatalf("jobs len = %d, want 1", len(jobs))
	}
	job := jobs[0]
	want := "uv run scripts/profile.py --models gpt2 --max-model-len 4096"
	if job.Command != want {
		t.Fatalf("command = %q, want %q", job.Command, want)
	}
	// No positional host: the dashed form leaves placement to auto-select.
	if job.Host != "" {
		t.Fatalf("host = %q, want empty (auto-place)", job.Host)
	}
}

func TestEvaluateRecentOnPremPlacementRequiresFreshMetrics(t *testing.T) {
	database := db.SetupTestDB(t)
	inventory.UseTestHosts(t)

	plan, recent, err := evaluateRecentOnPremPlacement(context.Background(), database, placement.Constraints{GPUClass: "a100", GPUMemGB: 80})
	if err != nil {
		t.Fatalf("evaluateRecentOnPremPlacement: %v", err)
	}
	if recent || plan != nil {
		t.Fatalf("got recent=%v plan=%#v, want stale/no plan", recent, plan)
	}
}

func TestEvaluateRecentOnPremPlacementUsesDBMetricsOnly(t *testing.T) {
	database := db.SetupTestDB(t)
	inventory.UseTestHosts(t)
	now := time.Now().Unix()
	for _, host := range []string{"host-alpha", "host-beta", "host-gamma"} {
		_, err := database.Exec(`INSERT INTO host_contention_obs (host, gpu_pct, cpu_pct, queue_depth, gpu_jobs_queued, observed_at)
			VALUES (?, ?, ?, ?, ?, ?)`, host, 5, 10, 0, 0, now)
		if err != nil {
			t.Fatalf("insert contention obs: %v", err)
		}
	}

	plan, recent, err := evaluateRecentOnPremPlacement(context.Background(), database, placement.Constraints{GPUClass: "a100", GPUMemGB: 80})
	if err != nil {
		t.Fatalf("evaluateRecentOnPremPlacement: %v", err)
	}
	if !recent {
		t.Fatal("recent = false, want true")
	}
	if plan == nil || plan.Fast == nil || plan.Fast.OnPrem == nil {
		t.Fatalf("plan missing on-prem candidate: %#v", plan)
	}
	if got := plan.Fast.OnPrem.Host; got != "host-alpha" {
		t.Fatalf("selected host = %q, want host-alpha", got)
	}
}

func TestEvaluateRecentOnPremPlacementSkipsRentalTaggedJobs(t *testing.T) {
	database := db.SetupTestDB(t)
	inventory.UseTestHosts(t)
	now := time.Now().Unix()
	for _, host := range []string{"host-alpha", "host-beta", "host-gamma"} {
		_, err := database.Exec(`INSERT INTO host_contention_obs (host, gpu_pct, cpu_pct, queue_depth, gpu_jobs_queued, observed_at)
			VALUES (?, ?, ?, ?, ?, ?)`, host, 5, 10, 0, 0, now)
		if err != nil {
			t.Fatalf("insert contention obs: %v", err)
		}
	}

	tests := []struct {
		name        string
		constraints placement.Constraints
	}{
		{
			name:        "rental tag",
			constraints: placement.Constraints{GPUClass: "a100", GPUMemGB: 80, Tags: []string{db.TagRental}},
		},
		{
			name:        "provider tag",
			constraints: placement.Constraints{GPUClass: "a100", GPUMemGB: 80, Tags: []string{db.TagProviderVastai}, Provider: "vastai"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			plan, recent, err := evaluateRecentOnPremPlacement(context.Background(), database, tt.constraints)
			if err != nil {
				t.Fatalf("evaluateRecentOnPremPlacement: %v", err)
			}
			if !recent {
				t.Fatal("recent = false, want true")
			}
			if plan == nil || !plan.Unplaced {
				t.Fatalf("plan = %#v, want unplaced", plan)
			}
			if plan.Fast != nil || plan.Cheap != nil || plan.Fastest != nil {
				t.Fatalf("plan selected on-prem candidate despite rental/provider constraint: %#v", plan)
			}
		})
	}
}

func TestEvaluateRecentOnPremPlacementEnforcesGPUCount(t *testing.T) {
	// wb41 regression on the fast-submit path: the fast-submit scorer must
	// apply the same GPU-count eligibility guard as PlaceOnPrem. host-alpha
	// holds 2x A100, so a 3x A100 job must stay unplaced instead of being
	// dispatched and failing the runner preflight after prewarm spend.
	database := db.SetupTestDB(t)
	inventory.UseTestHosts(t)
	now := time.Now().Unix()
	for _, host := range []string{"host-alpha", "host-beta", "host-gamma"} {
		_, err := database.Exec(`INSERT INTO host_contention_obs (host, gpu_pct, cpu_pct, queue_depth, gpu_jobs_queued, observed_at)
			VALUES (?, ?, ?, ?, ?, ?)`, host, 5, 10, 0, 0, now)
		if err != nil {
			t.Fatalf("insert contention obs: %v", err)
		}
	}

	plan, recent, err := evaluateRecentOnPremPlacement(context.Background(), database, placement.Constraints{GPUClass: "a100", NumGPUs: 3})
	if err != nil {
		t.Fatalf("evaluateRecentOnPremPlacement: %v", err)
	}
	if !recent {
		t.Fatal("recent = false, want true")
	}
	if plan == nil || !plan.Unplaced {
		t.Fatalf("plan = %#v, want unplaced for 3x a100", plan)
	}

	plan, recent, err = evaluateRecentOnPremPlacement(context.Background(), database, placement.Constraints{GPUClass: "a100", NumGPUs: 2})
	if err != nil {
		t.Fatalf("evaluateRecentOnPremPlacement: %v", err)
	}
	if !recent {
		t.Fatal("recent = false, want true")
	}
	if plan == nil || plan.Fast == nil || plan.Fast.OnPrem == nil || plan.Fast.OnPrem.Host != "host-alpha" {
		t.Fatalf("plan = %#v, want host-alpha for 2x a100", plan)
	}
}

func TestRunHFTokenFromEnvDoesNotMutateSharedSecret(t *testing.T) {
	t.Run("rejected draft follow", func(t *testing.T) {
		db.SetupTestDB(t)
		resetRunGlobals(t)
		useCommandSecretStore(t)
		if err := secrets.Set("hf", "old"); err != nil {
			t.Fatalf("seed hf: %v", err)
		}
		storePath := os.Getenv("WEFT_SECRET_STORE")
		before, err := os.ReadFile(storePath)
		if err != nil {
			t.Fatalf("read stored secrets: %v", err)
		}
		t.Setenv("WEFT_DIAGNOSTIC_DUMMY", "new")
		runDraft = true
		runFollow = true
		runHFTokenFrom = "env:WEFT_DIAGNOSTIC_DUMMY"
		cmd := newRunTestCommand()
		err = runRun(cmd, []string{"true"})
		if err == nil || !strings.Contains(err.Error(), "--draft cannot be combined with --follow") {
			t.Fatalf("runRun error = %v, want rejected draft/follow combination", err)
		}
		after, err := os.ReadFile(storePath)
		if err != nil {
			t.Fatalf("read stored secrets after rejection: %v", err)
		}
		if string(after) != string(before) {
			t.Fatalf("stored secret bytes changed on rejection: before %q, after %q", before, after)
		}
		stored, err := secrets.Get("hf")
		if err != nil {
			t.Fatalf("read hf after rejection: %v", err)
		}
		if stored != "old" {
			t.Fatalf("stored hf = %q, want old", stored)
		}

	})

	t.Run("admitted job imports alias and persists reference", func(t *testing.T) {
		database := db.SetupTestDB(t)
		database.Close()
		resetRunGlobals(t)
		useCommandSecretStore(t)
		if err := secrets.Set("hf", "old"); err != nil {
			t.Fatalf("seed hf: %v", err)
		}
		t.Setenv("WEFT_DIAGNOSTIC_DUMMY", "new")
		runDraft = true
		runDir = t.TempDir()
		runDescription = "env credential alias import"
		runHFTokenFrom = "env:WEFT_DIAGNOSTIC_DUMMY"
		cmd := newRunTestCommand()
		if err := runRun(cmd, []string{"true"}); err != nil {
			t.Fatalf("runRun: %v", err)
		}
		stored, err := secrets.Get("hf")
		if err != nil || stored != "new" {
			t.Fatalf("stored hf = %q, err %v; want imported env value", stored, err)
		}

		readDB, err := db.Open()
		if err != nil {
			t.Fatalf("open db: %v", err)
		}
		defer readDB.Close()
		jobs, err := db.ListJobsWithMaxAge(readDB, "", "", 10, 0, nil, "")
		if err != nil {
			t.Fatalf("list jobs: %v", err)
		}
		if len(jobs) != 1 {
			t.Fatalf("jobs len = %d, want 1", len(jobs))
		}
		if !slices.Contains(jobs[0].EnvVars, "HF_TOKEN=secret:hf") {
			t.Fatalf("job env = %v, want HF_TOKEN=secret:hf", jobs[0].EnvVars)
		}
		persistedJob, err := json.Marshal(jobs[0])
		if err != nil {
			t.Fatalf("marshal persisted job: %v", err)
		}
		if strings.Contains(string(persistedJob), "new") {
			t.Fatalf("persisted job contains raw credential: %s", persistedJob)
		}
		delivered, err := secrets.ResolveEnvVars(jobs[0].EnvVars)
		if err != nil {
			t.Fatalf("resolve job env: %v", err)
		}
		if !slices.Contains(delivered, "HF_TOKEN=new") {
			t.Fatalf("resolved job env = %v, want HF_TOKEN=new", delivered)
		}
	})
}

func TestRunRunPersistsWallTime(t *testing.T) {
	database := db.SetupTestDB(t)
	database.Close()

	resetRunGlobals(t)
	runDir = t.TempDir()
	runDraft = true
	runWallTime = "3m"

	cmd := newRunTestCommand()
	if err := cmd.Flags().Set("wall-time", runWallTime); err != nil {
		t.Fatalf("set wall-time: %v", err)
	}
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	if err := runRun(cmd, []string{"echo ready"}); err != nil {
		t.Fatalf("runRun: %v\noutput:\n%s", err, out.String())
	}

	readDB, err := db.Open()
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer readDB.Close()
	jobs, err := db.ListJobsWithMaxAge(readDB, "", "", 10, 0, nil, "")
	if err != nil {
		t.Fatalf("list jobs: %v", err)
	}
	if len(jobs) != 1 || jobs[0].Metadata == nil || jobs[0].Metadata.WallTimeSeconds != 180 {
		t.Fatalf("persisted jobs = %#v, want wall_time_seconds=180", jobs)
	}
}

func newRunTestCommand() *cobra.Command {
	cmd := &cobra.Command{}
	cmd.SetContext(context.Background())
	cmd.Flags().String("provider", "", "")
	cmd.Flags().StringArrayVar(&runInputs, "input", nil, "")
	cmd.Flags().Int("disk", 0, "")
	cmd.Flags().Int("runtime-disk", 0, "")
	cmd.Flags().String("wall-time", "", "")
	cmd.Flags().BoolVar(&runNoScriptTags, "no-script-tags", false, "")
	cmd.Flags().StringVar(&runDistinctGroup, "distinct-group", "", "")
	return cmd
}

func resetRunGlobals(t *testing.T) {
	t.Helper()
	// Submission fixtures own a private database, not an external daemon.
	originalEnsureDaemon := ensureDaemonStartedFunc
	t.Cleanup(func() { ensureDaemonStartedFunc = originalEnsureDaemon })
	ensureDaemonStartedFunc = func(daemoncontrol.Paths, time.Duration) (daemoncontrol.Status, daemoncontrol.EnsureAction, error) {
		return daemoncontrol.Status{Live: true}, daemoncontrol.EnsureNoop, nil
	}
	originalEdgeSubmit := activeEdgeSubmit
	t.Cleanup(func() { activeEdgeSubmit = originalEdgeSubmit })
	activeEdgeSubmit = nil
	originalPinSource := pinRunSourceSnapshotFunc
	t.Cleanup(func() { pinRunSourceSnapshotFunc = originalPinSource })
	pinRunSourceSnapshotFunc = func(_ context.Context, database *sql.DB, localDir string, inputs []string, commands []string) (*db.JobSourceMetadata, *db.PublicationAdmissionMetadata, error) {
		manifest, tmpPaths, err := srcsync.BuildCloudSourceManifestForInputsAndCommands(context.Background(), database, localDir, inputs, commands)
		if err != nil {
			return nil, nil, err
		}
		for _, tmpPath := range tmpPaths {
			_ = os.Remove(tmpPath)
		}
		return jobSourceMetadataFromManifest(manifest, true), manifest.Publication, nil
	}
	runPublicationCaptureTokens = nil
	runHost = ""
	runDir = ""
	runDescription = ""
	runProject = ""
	runSubmitterSessionOverride = ""
	runDraft = false
	runFollow = false
	runWait = false
	runNoWait = false
	runKillJobID = 0
	runKillJobIDRaw = ""
	runFrom = 0
	runFromRaw = ""
	runSourceOf = 0
	runSourceOfRaw = ""
	runSourceAttempt = 0
	runSourceAttemptRaw = ""
	runEnvVars = nil
	runTags = nil
	runNoScriptTags = false
	runDistinctGroup = ""
	runAfter = nil
	runAfterRaw = nil
	runDependsOnRaw = nil
	runAfterAny = nil
	runAfterAnyRaw = nil
	runGPU = ""
	runGPUCount = 0
	runGPUMem = 0
	runGPUMemStrict = false
	runInterconnect = ""
	runPlatform = ""
	runCPUCores = 0
	runCPUReserve = 0
	runSetupPolicy = ""
	runCPUMem = 0
	runHostMem = 0
	runCPUMemStrict = false
	runDiskGB = 0
	runRuntimeDiskGB = 0
	runGPUClass = ""
	runCUDADriverMin = ""
	runProvider = ""
	runWallTime = ""
	runRunpodCloudType = ""
	runInputs = nil
	runNoAutoInputs = false
	runOutputs = nil
	runProduces = nil
	runNeeds = nil
	runAttrs = nil
	runAttributes = nil
	runDryRun = false
	runNoSync = false
	runHFToken = false
	runHFTokenFrom = ""
	runSecretVars = nil
	runPayloads = nil
	runIdempotencyKey = ""
	runJSON = false
	validateRentalJobImageFunc = campaign.ValidateJobImageAvailability
}

func TestBestEffortAutoDetectedInputsExcludesExplicitRefs(t *testing.T) {
	got := bestEffortAutoDetectedInputs(
		[]string{"hf:org/explicit", "hf:gpt2", "hf:org/auto"},
		[]string{"hf:gpt2", "hf:org/auto"},
		[]string{"hf:org/explicit", "hf:gpt2"},
	)
	want := []string{"hf:org/auto"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("bestEffortAutoDetectedInputs = %v, want %v", got, want)
	}
}

func TestBestEffortAutoDetectedInputsIgnoresDroppedRefs(t *testing.T) {
	got := bestEffortAutoDetectedInputs(
		[]string{"hf:org/real"},
		[]string{"hf:gpt2"},
		[]string{"hf:org/real"},
	)
	if len(got) != 0 {
		t.Fatalf("bestEffortAutoDetectedInputs = %v, want empty", got)
	}
}

func TestAutoDetectedInputsForCommandRequiresRepoShape(t *testing.T) {
	got := autoDetectedInputsForCommand("", "python train.py --model gpt2 --base-model Qwen/Qwen2.5-7B", nil)
	want := []string{"hf:Qwen/Qwen2.5-7B"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("autoDetectedInputsForCommand = %v, want %v", got, want)
	}
}

func TestAutoDetectedInputsForCommandExplicitInputsWin(t *testing.T) {
	got := autoDetectedInputsForCommand(
		"",
		"python train.py --model-name tiny-random-llama --base-model Qwen/Qwen2.5-7B",
		[]string{"hf:hf-internal-testing/tiny-random-LlamaForCausalLM"},
	)
	if len(got) != 0 {
		t.Fatalf("autoDetectedInputsForCommand = %v, want empty when explicit inputs are declared", got)
	}
}

func TestNormalizeInterconnectAcceptsUniform(t *testing.T) {
	for _, tc := range []struct{ in, want string }{
		{"", ""},
		{"any", "any"},
		{"none", "any"},
		{"pcie", "pcie"},
		{"nvlink", "nvlink"},
		{"nvlink-uniform", "nvlink-uniform"},
		{"NVLink-Uniform", "nvlink-uniform"},
		{"  nvlink-uniform  ", "nvlink-uniform"},
	} {
		got, err := normalizeInterconnect(tc.in)
		if err != nil {
			t.Fatalf("normalizeInterconnect(%q): %v", tc.in, err)
		}
		if got != tc.want {
			t.Fatalf("normalizeInterconnect(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
	// The error names every accepted value, so a typo tells the user what the
	// stricter option is actually called.
	_, err := normalizeInterconnect("nvlink_uniform")
	if err == nil {
		t.Fatal("expected an error for an unknown interconnect value")
	}
	if !strings.Contains(err.Error(), "nvlink-uniform") {
		t.Fatalf("error %q does not name nvlink-uniform", err)
	}
}

func TestValidateRunResourceFlags(t *testing.T) {
	if err := validateRunResourceFlags(4, 32, 2, 0); err != nil {
		t.Fatalf("valid values rejected: %v", err)
	}
	for _, tt := range []struct {
		name             string
		cpuCores, cpuMem int
		cpuReserve       int
		hostMem          int
		want             string
	}{
		{"negative cpu-cores", -1, 0, 0, 0, "--cpu-cores"},
		{"negative cpu-mem", 0, -1, 0, 0, "--cpu-mem"},
		{"negative cpu-reserve", 0, 0, -1, 0, "--cpu-reserve"},
		{"negative host-mem", 0, 0, 0, -1, "--host-mem"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			err := validateRunResourceFlags(tt.cpuCores, tt.cpuMem, tt.cpuReserve, tt.hostMem)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("validateRunResourceFlags() = %v, want %s error", err, tt.want)
			}
		})
	}
}

func TestValidateRunInterpreterScopeAdmission(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "pyproject.toml"), []byte("[project]\ndependencies = [\"torch\"]\n"), 0o644); err != nil {
		t.Fatalf("write project metadata: %v", err)
	}
	unsupported := "env -u UV_NO_SYNC uv run --locked pytest tests/test.py && env -u UV_NO_SYNC uv run --locked python scripts/diagnostic.py"
	for _, setup := range []string{"auto", "none"} {
		if err := validateRunInterpreterScope(dir, unsupported, nil, setup, nil, false, true); err == nil {
			t.Fatalf("GPU admission accepted an unresolved compound interpreter scope with setup %q", setup)
		}
	}
	for _, tc := range []struct {
		name        string
		command     string
		setup       string
		cpuOnly     bool
		requestsGPU bool
	}{
		{"supported single scope", "env -u UV_NO_SYNC uv run --locked python train.py", "auto", false, true},
		{"shared locked project", "env -u UV_NO_SYNC uv run --locked python check.py && env -u UV_NO_SYNC uv run --locked python train.py", "auto", false, true},
		{"CPU command needs no CUDA scope", unsupported, "auto", true, true},
		{"no GPU request", unsupported, "auto", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := validateRunInterpreterScope(dir, tc.command, nil, tc.setup, nil, tc.cpuOnly, tc.requestsGPU); err != nil {
				t.Fatalf("validateRunInterpreterScope() = %v, want nil", err)
			}
		})
	}
}

func TestRunRunInterpreterScopeUsesSelectedSourceAndGPUMemory(t *testing.T) {
	for _, reuse := range []bool{false, true} {
		t.Run(strconv.FormatBool(reuse), func(t *testing.T) {
			database := db.SetupTestDB(t)
			h := newSourceOfHarness(t)
			project := t.TempDir()
			writeSourceOfProject(t, project, "scope", 0, "1m")
			if err := os.WriteFile(filepath.Join(project, "pyproject.toml"), []byte("[project]\nname='scope-fixture'\nversion='0.0.0'\ndependencies=['torch']\n"), 0o644); err != nil {
				t.Fatal(err)
			}
			for _, name := range []string{"check.py", "diagnostic.py"} {
				if err := os.WriteFile(filepath.Join(project, name), []byte("print(1)\n"), 0o644); err != nil {
					t.Fatal(err)
				}
			}
			command := "uv run --locked python check.py && uv run --locked --python 3.12 python diagnostic.py"
			var sourceID int64
			if reuse {
				source := captureSourceOfFixture(t, database, h.store, project, command)
				sourceID = recordSourceJob(t, database, project, command, "scope", withVerifiedExecution(source))
				if err := os.WriteFile(filepath.Join(project, "pyproject.toml"), []byte("[project]\nname='scope-fixture'\nversion='0.0.0'\ndependencies=[]\n"), 0o644); err != nil {
					t.Fatal(err)
				}
			}
			database.Close()
			for _, refusal := range []bool{true, false} {
				h.begin(t)
				runHost = "host-alpha"
				runDir = project
				runDryRun = true
				if reuse {
					runGPU = "nvidia"
					runSourceOfRaw = strconv.FormatInt(sourceID, 10)
				} else {
					runGPUMem = 1
				}
				submitted := command
				if !refusal {
					submitted = "uv run --locked python diagnostic.py"
				}
				out, err := runSourceOfCommand(t, submitted)
				if refusal && err == nil {
					t.Fatalf("accepted unresolved GPU scope (source reuse=%t): %s", reuse, out)
				}
				if !refusal && err != nil {
					t.Fatalf("single-scope control failed (source reuse=%t): %v\n%s", reuse, err, out)
				}
				h.assertViewCleaned(t)
			}
		})
	}
}

func TestValidateSetupPolicy(t *testing.T) {
	for _, valid := range []string{"", "auto", "none"} {
		if err := validateSetupPolicy(valid); err != nil {
			t.Fatalf("validateSetupPolicy(%q) = %v, want nil", valid, err)
		}
	}
	err := validateSetupPolicy("uv sync")
	if err == nil || !strings.Contains(err.Error(), "--setup") {
		t.Fatalf("validateSetupPolicy(uv sync) = %v, want --setup error", err)
	}
}

func TestRunRunOnlineOnlyRejectionReceipts(t *testing.T) {
	for _, outcome := range []string{
		"inventory_target_required", "placement_evaluation_failed", "no_eligible_online_host",
		"host_constraints_unsatisfied", "host_offline", "admission_race_lost",
		"immediate_dispatch_failed", "dispatch_not_acknowledged",
		"started", "cleanup_failed", "admission_cleanup_failed", "acknowledged", "deduplicated",
	} {
		t.Run(outcome, func(t *testing.T) {
			database := db.SetupTestDB(t)
			resetRunGlobals(t)
			runDir = t.TempDir()
			runHost = "host-alpha"
			runIfOnline, runJSON = true, true
			runAgent = "codex"
			runIdempotencyKey = "receipt-contract"
			var intakeDir string
			if outcome == "admission_race_lost" || outcome == "immediate_dispatch_failed" || outcome == "dispatch_not_acknowledged" {
				intakeDir = useTempPendingSubmissionsDir(t)
			}
			t.Cleanup(func() {
				runIfOnline, runJSON = false, false
				runAgent, runIdempotencyKey = "", ""
				runCapabilities = nil
			})
			host := inventory.HostSpec{
				Name: "host-alpha", CPUCores: 8, Memory: "32GB",
				Capabilities: []string{"agent:codex"}, AgentConcurrency: map[string]int{"codex": 1},
			}
			t.Cleanup(inventory.SetHosts([]inventory.HostSpec{host}))
			t.Cleanup(ssh.SetRunner(func(_, _ string) (string, string, error) {
				if outcome == "host_offline" {
					return "", "", errors.New("offline")
				}
				return "", "", nil
			}))
			oldEvaluate, oldSync, oldRecord, oldEnsure := evaluateRunPlacementFunc, syncRunHostFunc, recordQueuedJobMutationFunc, ensureDaemonStartedFunc
			t.Cleanup(func() {
				evaluateRunPlacementFunc, syncRunHostFunc, recordQueuedJobMutationFunc, ensureDaemonStartedFunc = oldEvaluate, oldSync, oldRecord, oldEnsure
			})
			ensureDaemonStartedFunc = func(daemoncontrol.Paths, time.Duration) (daemoncontrol.Status, daemoncontrol.EnsureAction, error) {
				return daemoncontrol.Status{Live: true}, daemoncontrol.EnsureNoop, nil
			}
			evaluateRunPlacementFunc = func(context.Context, placement.EvaluateRequest) (*placement.PlacementPlan, error) {
				if outcome == "placement_evaluation_failed" {
					return nil, errors.New("placement inventory unavailable")
				}
				return &placement.PlacementPlan{Unplaced: true}, nil

			}
			recordOccupant := func(database *sql.DB) {
				t.Helper()
				id, err := db.RecordQueued(database, host.Name, "/tmp/occupant", "true", "occupant")
				if err != nil {
					t.Fatal(err)
				}
				if err := db.SetJobMetadata(database, id, &db.JobMetadata{Agent: &db.JobAgentMetadata{RequiredCapabilities: []string{"agent:codex"}}}); err != nil {
					t.Fatal(err)
				}
			}
			blockCleanup := func(database *sql.DB) {
				t.Helper()
				if _, err := database.Exec(`CREATE TRIGGER block_receipt_cleanup BEFORE DELETE ON jobs BEGIN SELECT RAISE(ABORT, 'cleanup blocked'); END`); err != nil {
					t.Fatal(err)
				}
			}
			var submittedID int64
			recordQueuedJobMutationFunc = func(ctx context.Context, database *sql.DB, params ops.QueueJobParams) (int64, error) {
				if outcome == "admission_race_lost" || outcome == "admission_cleanup_failed" {
					recordOccupant(database)
					if outcome == "admission_cleanup_failed" {
						blockCleanup(database)
					}
				}
				id, err := ops.RecordQueuedJob(database, params)
				submittedID = id
				return id, err
			}
			syncRunHostFunc = func(database *sql.DB, _ string, _ ops.HostSyncOptions, _ ops.EnsureQueueRunnerFunc) (ops.HostSyncResult, error) {
				switch outcome {
				case "started":
					if _, err := database.Exec(`UPDATE job_attempts SET status = 'running', start_time = 1 WHERE job_id = ?`, submittedID); err != nil {
						t.Fatal(err)
					}
				case "acknowledged":
					if err := db.UpdateLastSyncedStatus(database, submittedID, db.StatusQueued); err != nil {
						t.Fatal(err)
					}
				case "cleanup_failed":
					blockCleanup(database)
				case "dispatch_not_acknowledged":
					return ops.HostSyncResult{HostContacted: true}, nil
				}
				return ops.HostSyncResult{}, errors.New("dispatch transport unavailable")
			}
			switch outcome {
			case "inventory_target_required":
				runHost = ""
				runTags = []string{db.TagRental}
			case "placement_evaluation_failed", "no_eligible_online_host":
				runHost = ""
			case "host_constraints_unsatisfied":
				recordOccupant(database)
			}
			database.Close()
			cmd := newRunTestCommand()
			var out, stderr bytes.Buffer
			cmd.SetOut(&out)
			cmd.SetErr(&stderr)
			if outcome == "deduplicated" {
				syncRunHostFunc = func(database *sql.DB, _ string, _ ops.HostSyncOptions, _ ops.EnsureQueueRunnerFunc) (ops.HostSyncResult, error) {
					err := db.UpdateLastSyncedStatus(database, submittedID, db.StatusQueued)
					return ops.HostSyncResult{HostContacted: true}, err
				}
				if err := runRun(cmd, []string{"echo receipt"}); err != nil {
					t.Fatalf("initial admission: %v", err)
				}
				out.Reset()
			}
			err := runRun(cmd, []string{"echo receipt"})
			accepted := outcome == "started" || outcome == "acknowledged" || outcome == "deduplicated"
			if (err == nil) != accepted {
				t.Fatalf("runRun error = %v, accepted = %t; stdout=%s stderr=%s", err, accepted, &out, &stderr)
			}
			readDB, openErr := db.Open()
			if openErr != nil {
				t.Fatal(openErr)
			}
			defer readDB.Close()
			if outcome == "cleanup_failed" || outcome == "admission_cleanup_failed" {
				if out.Len() != 0 {
					t.Fatalf("cleanup ambiguity emitted a receipt: %s", &out)
				}
				if _, err := db.GetJobByID(readDB, submittedID); err != nil {
					t.Fatalf("cleanup failure lost provisional job: %v", err)
				}
				return
			}
			var receipt runSubmissionReceipt
			if decodeErr := json.Unmarshal(out.Bytes(), &receipt); decodeErr != nil {
				t.Fatalf("receipt JSON: %v; run error=%v; stdout=%s", decodeErr, err, &out)
			}
			if accepted {
				wantDecision := "accepted_immediately"
				if outcome == "deduplicated" {
					wantDecision = "deduplicated"
				}
				if receipt.PlacementDecision != wantDecision || receipt.Rejection != nil || receipt.JobID == "" {
					t.Fatalf("accepted receipt = %+v", receipt)
				}
				if _, err := db.GetJobByID(readDB, submittedID); err != nil {
					t.Fatalf("accepted job missing: %v", err)
				}
				return
			}
			if receipt.APIVersion != runReceiptAPIVersion || receipt.PlacementDecision != "not_accepted" || receipt.JobID != "" || receipt.AcceptedImmediately || receipt.Deduplicated {
				t.Fatalf("unsafe refusal: %+v", receipt)
			}
			if receipt.Rejection == nil || receipt.Rejection.Code != outcome || receipt.Rejection.Detail != err.Error() {
				t.Fatalf("rejection = %+v, error = %v", receipt.Rejection, err)
			}
			if outcome == "admission_race_lost" || outcome == "immediate_dispatch_failed" || outcome == "dispatch_not_acknowledged" {
				name, ok := pendingSubmissionName(idempotencySubmitToken(runIdempotencyKey), true)
				if !ok {
					t.Fatal("could not derive keyed intake record name")
				}
				data, readErr := os.ReadFile(filepath.Join(intakeDir, name+".json"))
				if readErr != nil {
					t.Fatalf("read durable intake record: %v", readErr)
				}
				var record pendingRunSubmissionRecord
				if err := json.Unmarshal(data, &record); err != nil {
					t.Fatalf("decode durable intake record: %v", err)
				}
				if record.Phase != "rejected" || record.Rejection != outcome || record.JobID != 0 {
					t.Fatalf("durable intake record = %+v; want rejected(%s) without job ID", record, outcome)
				}
			}
			if receipt.IdempotencyKey != "receipt-contract" || (outcome != "inventory_target_required" && receipt.SourcePin == "") {
				t.Fatalf("refusal lost submission identity: %+v", receipt)
			}
			var count int
			if err := readDB.QueryRow(`SELECT COUNT(*) FROM jobs WHERE command = 'echo receipt'`).Scan(&count); err != nil {
				t.Fatal(err)
			}
			if count != 0 {
				t.Fatalf("safe refusal left %d durable jobs", count)
			}
		})
	}
}

// An immediate dispatch whose sync never reached the host inside its budget
// has observed nothing about the host, so the job must survive for the daemon
// to finish dispatching. Deleting it converted a slow sync into lost work: the
// budget is 10s while a real source sync measured 34-580s, and one consumer's
// request spent all six attempts refusing this way while the host was healthy.
func TestRunImmediateDispatchKeepsJobWhenHostWasNeverContacted(t *testing.T) {
	database := db.SetupTestDB(t)
	resetRunGlobals(t)
	runDir = t.TempDir()
	runHost = "host-alpha"
	runIfOnline, runJSON = true, true
	runAgent = "codex"
	runIdempotencyKey = "uncontacted-retention"
	t.Cleanup(func() {
		runIfOnline, runJSON = false, false
		runAgent, runIdempotencyKey = "", ""
		runCapabilities = nil
	})
	host := inventory.HostSpec{
		Name: "host-alpha", CPUCores: 8, Memory: "32GB",
		Capabilities: []string{"agent:codex"}, AgentConcurrency: map[string]int{"codex": 1},
	}
	t.Cleanup(inventory.SetHosts([]inventory.HostSpec{host}))
	t.Cleanup(ssh.SetRunner(func(_, _ string) (string, string, error) { return "", "", nil }))
	oldEvaluate, oldSync, oldRecord, oldEnsure := evaluateRunPlacementFunc, syncRunHostFunc, recordQueuedJobMutationFunc, ensureDaemonStartedFunc
	t.Cleanup(func() {
		evaluateRunPlacementFunc, syncRunHostFunc, recordQueuedJobMutationFunc, ensureDaemonStartedFunc = oldEvaluate, oldSync, oldRecord, oldEnsure
	})
	recordQueuedJobMutationFunc = func(ctx context.Context, database *sql.DB, params ops.QueueJobParams) (int64, error) {
		return ops.RecordQueuedJob(database, params)
	}
	ensureDaemonStartedFunc = func(daemoncontrol.Paths, time.Duration) (daemoncontrol.Status, daemoncontrol.EnsureAction, error) {
		return daemoncontrol.Status{Live: true}, daemoncontrol.EnsureNoop, nil
	}
	evaluateRunPlacementFunc = func(context.Context, placement.EvaluateRequest) (*placement.PlacementPlan, error) {
		return &placement.PlacementPlan{Unplaced: true}, nil

	}
	// The budget elapsed without reaching the host: no error, not contacted.
	syncRunHostFunc = func(*sql.DB, string, ops.HostSyncOptions, ops.EnsureQueueRunnerFunc) (ops.HostSyncResult, error) {
		return ops.HostSyncResult{HostContacted: false}, nil
	}
	database.Close()

	cmd := newRunTestCommand()
	var out, stderr bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&stderr)

	if err := runRun(cmd, []string{"echo retain"}); err != nil {
		t.Fatalf("unobserved dispatch refused instead of queueing: %v; stderr=%s", err, &stderr)
	}

	var receipt runSubmissionReceipt
	if decodeErr := json.Unmarshal(out.Bytes(), &receipt); decodeErr != nil {
		t.Fatalf("receipt JSON: %v; stdout=%s", decodeErr, &out)
	}
	if receipt.PlacementDecision != "queued" || receipt.Rejection != nil {
		t.Fatalf("unobserved dispatch receipt = %+v, want queued with no rejection", receipt)
	}
	if receipt.JobID == "" {
		t.Fatalf("queued receipt lost its job id: %+v", receipt)
	}

	readDB, openErr := db.Open()
	if openErr != nil {
		t.Fatal(openErr)
	}
	defer readDB.Close()
	var count int
	if err := readDB.QueryRow(`SELECT COUNT(*) FROM jobs WHERE command = 'echo retain'`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("unobserved dispatch left %d durable jobs, want 1", count)
	}
}

func TestRunFromInheritsOnlyExplicitHostIntent(t *testing.T) {
	tests := []struct {
		name        string
		donorPinned bool
		derivedHost string
		wantHost    string
	}{
		{name: "auto-placed donor stays unpinned"},
		{name: "explicit donor pin is inherited", donorPinned: true, wantHost: "studio"},
		{name: "explicit derived host wins", donorPinned: true, derivedHost: "atlas", wantHost: "atlas"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			database := db.SetupTestDB(t)
			donorOverrides := (*db.CLIResourceOverrides)(nil)
			if tt.donorPinned {
				donorOverrides = &db.CLIResourceOverrides{Host: "studio"}
			}
			donorID, err := ops.RecordQueuedJob(database, ops.QueueJobParams{
				Host: "studio", WorkingDir: t.TempDir(), Command: "python train.py", CLIOverrides: donorOverrides,
			})
			if err != nil {
				t.Fatalf("record donor: %v", err)
			}
			if err := database.Close(); err != nil {
				t.Fatal(err)
			}

			resetRunGlobals(t)
			runDraft = true
			runDir = t.TempDir()
			runFromRaw = strconv.FormatInt(donorID, 10)
			cmd := newRunTestCommand()
			cmd.Flags().StringVar(&runHost, "host", "", "")
			if tt.derivedHost != "" {
				if err := cmd.Flags().Set("host", tt.derivedHost); err != nil {
					t.Fatal(err)
				}
			}
			if err := runRun(cmd, nil); err != nil {
				t.Fatalf("run --from: %v", err)
			}
			readDB, err := db.Open()
			if err != nil {
				t.Fatal(err)
			}
			defer readDB.Close()
			var derivedID int64
			if err := readDB.QueryRow(`SELECT MAX(id) FROM jobs`).Scan(&derivedID); err != nil {
				t.Fatal(err)
			}
			derived, err := db.GetJobByID(readDB, derivedID)
			if err != nil {
				t.Fatal(err)
			}
			if derived.Host != tt.wantHost {
				t.Errorf("derived host = %q, want %q", derived.Host, tt.wantHost)
			}
			gotOverride := ""
			if derived.CLIResourceOverrides != nil {
				gotOverride = derived.CLIResourceOverrides.Host
			}
			if gotOverride != tt.wantHost {
				t.Errorf("derived cli_overrides.host = %q, want %q", gotOverride, tt.wantHost)
			}
		})
	}
}

func TestRunDraftPreservesIndependentGPUCapacityAndWorkload(t *testing.T) {
	database := db.SetupTestDB(t)
	database.Close()
	resetRunGlobals(t)
	runDraft = true
	runDir = t.TempDir()
	runGPU = "nvidia>=24GB"
	runGPUMem = 8
	cmd := newRunTestCommand()
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	if err := runRun(cmd, []string{"python train.py"}); err != nil {
		t.Fatalf("draft submit: %v, output: %s", err, out.String())
	}
	readDB, err := db.Open()
	if err != nil {
		t.Fatal(err)
	}
	defer readDB.Close()
	jobs, err := db.ListJobsWithMaxAge(readDB, "", "", 10, 0, nil, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(jobs) != 1 {
		t.Fatalf("draft jobs = %d, want 1", len(jobs))
	}
	job := jobs[0]
	if job.RequestedGPUCapacityGB() != 24 || job.GPUMemGB == nil || *job.GPUMemGB != 10 {
		t.Fatalf("draft GPU constraints: capacity=%d reservation=%v", job.RequestedGPUCapacityGB(), job.GPUMemGB)
	}
	constraints := placement.ConstraintsFromJob(job)
	for _, tc := range []struct {
		mem  int
		want bool
	}{{24, true}, {16, false}} {
		target := placement.TargetSpec{GPUInventoryKnown: true, Devices: []placement.TargetDevice{{Name: "NVIDIA sample", Class: "rtx3090", Family: "nvidia", MemoryGB: tc.mem, Count: 1}}}
		if got := placement.EvaluateEligibility(constraints, target).Eligible; got != tc.want {
			t.Fatalf("%d GiB target eligible=%v, want %v", tc.mem, got, tc.want)
		}
	}
}

// writeCUDATorchProject lays out a torch project whose uv.lock resolves a
// CUDA wheel stack, so submission derives real Torch CUDA/driver bounds for
// the job. script is the train.py body (optionally with PEP 723 metadata).
func writeCUDATorchProject(t *testing.T, script string) string {
	t.Helper()
	dir := t.TempDir()
	files := map[string]string{
		"pyproject.toml": "[project]\ndependencies = [\"torch\"]\n",
		"uv.lock": `
[[package]]
name = "torch"
version = "2.6.0"
source = { registry = "https://pypi.org/simple" }

[[package]]
name = "nvidia-cublas-cu12"
version = "12.4.5.8"
`,
		"train.py": script,
	}
	for name, body := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o644); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
	}
	return dir
}

// cpuIntentHosts are inventory shapes for production eligibility checks: a
// Studio-class Apple host, a GPU-less Linux host, and NVIDIA hosts whose
// driver/CUDA compatibility is below and above a cu124 torch floor.
func cpuIntentHosts() (studio, cpuBox, oldNVIDIA, newNVIDIA inventory.HostSpec) {
	rtx3090 := []inventory.GPUSpec{{Name: "NVIDIA GeForce RTX 3090", Class: "rtx3090", Memory: "24GB", Indices: []int{0}}}
	studio = inventory.HostSpec{Name: "studio", OS: "darwin", Arch: "arm64", GPUs: []inventory.GPUSpec{{
		Name: "Apple M2 Max (38 cores)", Class: "m2max", Memory: "64GB", Indices: []int{0},
	}}}
	cpuBox = inventory.HostSpec{Name: "cpu-box", OS: "linux", Arch: "amd64"}
	oldNVIDIA = inventory.HostSpec{Name: "old-driver", OS: "linux", Arch: "amd64", NVIDIADriverVersion: "450.80.02", CUDAVersion: "11.0", GPUs: rtx3090}
	newNVIDIA = inventory.HostSpec{Name: "new-driver", OS: "linux", Arch: "amd64", NVIDIADriverVersion: "570.86.15", CUDAVersion: "12.8", GPUs: rtx3090}
	return studio, cpuBox, oldNVIDIA, newNVIDIA
}

// runDraftAndListJobs submits through runRun's draft persistence path and
// returns the jobs the database holds afterwards, with the submit error.
func runDraftAndListJobs(t *testing.T, command string, noScriptTags ...bool) ([]*db.Job, error) {
	t.Helper()
	cmd := newRunTestCommand()
	if len(noScriptTags) > 0 {
		flagValue := "false"
		if noScriptTags[0] {
			flagValue = "true"
		}
		if err := cmd.Flags().Set("no-script-tags", flagValue); err != nil {
			t.Fatalf("set --no-script-tags: %v", err)
		}
	}
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	runErr := runRun(cmd, []string{command})
	readDB, err := db.Open()
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer readDB.Close()
	jobs, err := db.ListJobsWithMaxAge(readDB, "", "", 10, 0, nil, "")
	if err != nil {
		t.Fatalf("list jobs: %v", err)
	}
	return jobs, runErr
}

func resetRunGPUMemMax(t *testing.T) {
	t.Helper()
	original := runGPUMemMax
	t.Cleanup(func() { runGPUMemMax = original })
	runGPUMemMax = 0
}

// requireCanonicalNoGPUJob checks the persisted and production-resolved
// resource contract of a CPU-only job.
func requireCanonicalNoGPUJob(t *testing.T, job *db.Job) {
	t.Helper()
	if job.GPUClass != "" || job.GPU != "" || job.GPUMemGB != nil || job.GPUMemMaxGB != nil || job.RequestsGPU() {
		t.Fatalf("persisted GPU request: class=%q gpu=%q mem=%v max=%v", job.GPUClass, job.GPU, job.GPUMemGB, job.GPUMemMaxGB)
	}
	constraints := placement.ConstraintsFromJob(job)
	if constraints.NeedsGPU() || constraints.GPUClass != "" || constraints.GPUMemGB != 0 || constraints.GPUMemMaxGB != 0 || constraints.GPUCapacityGB != 0 {
		t.Fatalf("resolved constraints request a GPU: %+v", constraints)
	}
	studio, cpuBox, oldNVIDIA, _ := cpuIntentHosts()
	for _, host := range []inventory.HostSpec{studio, cpuBox} {
		if verdict := placement.CheckHostConstraints(host, constraints); !verdict.Eligible {
			t.Fatalf("CPU-only job rejected on %s: %v", host.Name, verdict.Messages())
		}
	}
	// The torch project's CUDA bounds still bind where torch would use CUDA.
	if verdict := placement.CheckHostConstraints(oldNVIDIA, constraints); verdict.Eligible {
		t.Fatalf("torch project CUDA floor no longer binds a CPU-only job on %s", oldNVIDIA.Name)
	}
}

func requireRetryReplayKeepsNoGPU(t *testing.T, jobID int64) {
	t.Helper()
	readDB, err := db.Open()
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer readDB.Close()
	job, err := db.GetJobByID(readDB, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if _, err := applyScriptGPUDefaults(readDB, job, nil); err != nil {
		t.Fatalf("retry replay: %v", err)
	}
	replayed, err := db.GetJobByID(readDB, jobID)
	if err != nil {
		t.Fatalf("get replayed job: %v", err)
	}
	requireCanonicalNoGPUJob(t, replayed)
}

func TestRunCLICPUIntentPersistsCanonicalNoGPURequest(t *testing.T) {
	database := db.SetupTestDB(t)
	database.Close()
	// Script GPU metadata is lower precedence than the explicit CLI selector.
	dir := writeCUDATorchProject(t, `# /// script
# [tool.weft]
# gpu = "a100"
# gpus = 2
# gpu-mem = 40
# gpu-mem-max = 48
# ///
import torch
`)
	resetRunGlobals(t)
	resetRunGPUMemMax(t)
	runDraft = true
	runDir = dir
	runGPU = "cpu"
	runTags = []string{"cpu-intensive"}

	jobs, err := runDraftAndListJobs(t, "python train.py")
	if err != nil {
		t.Fatalf("runRun --gpu cpu: %v", err)
	}
	if len(jobs) != 1 {
		t.Fatalf("jobs = %d, want 1", len(jobs))
	}
	job := jobs[0]
	requireCanonicalNoGPUJob(t, job)
	if !job.HasTag(db.TagCPUIntensive) {
		t.Fatalf("cpu-intensive tag lost: %v", job.Tags)
	}
	if !slices.Contains(placement.ConstraintsFromJob(job).Tags, db.TagCPUIntensive) {
		t.Fatalf("cpu-intensive tag missing from resolved constraints")
	}
	requireRetryReplayKeepsNoGPU(t, job.ID)
}

func TestRunPEP723CPUIntentPersistsCanonicalNoGPURequest(t *testing.T) {
	database := db.SetupTestDB(t)
	database.Close()
	dir := writeCUDATorchProject(t, `# /// script
# [tool.weft]
# gpu = "cpu"
# tags = ["cpu-intensive"]
# ///
import torch
`)
	resetRunGlobals(t)
	resetRunGPUMemMax(t)
	runDraft = true
	runDir = dir

	jobs, err := runDraftAndListJobs(t, "python train.py")
	if err != nil {
		t.Fatalf("runRun with PEP 723 gpu = \"cpu\": %v", err)
	}
	if len(jobs) != 1 {
		t.Fatalf("jobs = %d, want 1", len(jobs))
	}
	requireCanonicalNoGPUJob(t, jobs[0])
	if !jobs[0].HasTag(db.TagCPUIntensive) {
		t.Fatalf("cpu-intensive tag lost: %v", jobs[0].Tags)
	}
	requireRetryReplayKeepsNoGPU(t, jobs[0].ID)
}

func TestRunNoScriptTagsKeepsExplicitTagsAndOtherMetadata(t *testing.T) {
	database := db.SetupTestDB(t)
	database.Close()
	dir := writeCUDATorchProject(t, `# /// script
# [tool.weft]
# gpu = "a100"
# gpu-mem = 72
# tags = ["benchmark-isolation", "pilot", "EXP-569"]
# preemptible = true
# outputs = ["checkpoint:qualification"]
# env = { QUALIFICATION_MODE = "pilot" }
# ///
import torch
`)
	resetRunGlobals(t)
	resetRunGPUMemMax(t)
	runDraft = true
	runDir = dir
	runGPU = "cpu"
	runTags = []string{"manual"}

	jobs, err := runDraftAndListJobs(t, "uv lock --script train.py", true)
	if err != nil {
		t.Fatalf("runRun --gpu cpu --no-script-tags: %v", err)
	}
	if len(jobs) != 1 {
		t.Fatalf("jobs = %d, want 1", len(jobs))
	}
	job := jobs[0]
	requireCanonicalNoGPUJob(t, job)
	for _, tag := range []string{"benchmark-isolation", "pilot", "EXP-569", db.TagInterruptible} {
		if job.HasTag(tag) {
			t.Fatalf("script tag %q survived opt-out: %v", tag, job.Tags)
		}
	}
	if !job.HasTag("manual") {
		t.Fatalf("explicit tags were lost: %v", job.Tags)
	}
	if job.CLIResourceOverrides == nil || !job.CLIResourceOverrides.NoScriptTags {
		t.Fatalf("no-script-tags intent was not persisted: %#v", job.CLIResourceOverrides)
	}
	if !slices.Contains(job.Outputs, "checkpoint:qualification") {
		t.Fatalf("unrelated script output metadata was lost: %v", job.Outputs)
	}
	if !slices.Contains(job.EnvVars, "QUALIFICATION_MODE=pilot") {
		t.Fatalf("unrelated script environment metadata was lost: %v", job.EnvVars)
	}

	sourceID := job.ID
	refreshedScript := "# /// script\n# [tool.weft]\n# gpu = \"a100\"\n# gpu-mem = 72\n# tags = [\"new-script\"]\n# preemptible = true\n# ///\nimport torch\n"
	if err := os.WriteFile(filepath.Join(dir, "train.py"), []byte(refreshedScript), 0o644); err != nil {
		t.Fatal(err)
	}

	resetRunGlobals(t)
	runDraft = true
	runDir = dir
	runFromRaw = "wj" + strconv.FormatInt(sourceID, 10)
	inherited, err := runDraftAndListJobs(t, "uv lock --script train.py")
	if err != nil {
		t.Fatalf("copy opted-out submission: %v", err)
	}
	requireCanonicalNoGPUJob(t, inherited[0])
	if inherited[0].HasTag("new-script") || inherited[0].HasTag(db.TagInterruptible) || !inherited[0].HasTag("manual") {
		t.Fatalf("--from did not preserve script-tag opt-out: %v", inherited[0].Tags)
	}

	resetRunGlobals(t)
	runDraft = true
	runDir = dir
	runFromRaw = "wj" + strconv.FormatInt(sourceID, 10)
	restored, err := runDraftAndListJobs(t, "uv lock --script train.py", false)
	if err != nil {
		t.Fatalf("copy with explicit script-tag opt-in: %v", err)
	}
	requireCanonicalNoGPUJob(t, restored[0])
	if !restored[0].HasTag("new-script") || !restored[0].HasTag(db.TagInterruptible) || !restored[0].HasTag("manual") {
		t.Fatalf("explicit false did not restore only script-tag inheritance: %v", restored[0].Tags)
	}
}

func TestRunFromNoScriptTagsPreservesCopiedTagsAndHonorsExplicitEmptyTags(t *testing.T) {
	database := db.SetupTestDB(t)
	database.Close()
	dir := writeCUDATorchProject(t, `# /// script
# [tool.weft]
# gpu = "a100"
# tags = ["cpu-intensive", "pilot"]
# preemptible = true
# ///
import torch
`)
	resetRunGlobals(t)
	resetRunGPUMemMax(t)
	runDraft = true
	runDir = dir
	runGPU = "cpu"
	runTags = []string{"manual"}
	sources, err := runDraftAndListJobs(t, "uv lock --script train.py")
	if err != nil {
		t.Fatal(err)
	}
	source := sources[0]
	copiedTags := []string{"manual", db.TagCPUIntensive, "pilot", db.TagInterruptible}
	for _, tag := range copiedTags {
		if !source.HasTag(tag) {
			t.Fatalf("normal source lacks tag %q: %v", tag, source.Tags)
		}
	}
	for _, clearCopied := range []bool{false, true} {
		t.Run(strconv.FormatBool(clearCopied), func(t *testing.T) {
			resetRunGlobals(t)
			runDraft = true
			runDir = dir
			runFromRaw = "wj" + strconv.FormatInt(source.ID, 10)
			cmd := newRunTestCommand()
			if err := cmd.Flags().Set("no-script-tags", "true"); err != nil {
				t.Fatal(err)
			}
			if clearCopied {
				cmd.Flags().StringSlice("tag", nil, "")
				if err := cmd.Flags().Set("tag", ""); err != nil {
					t.Fatal(err)
				}
			}
			var output bytes.Buffer
			cmd.SetOut(&output)
			cmd.SetErr(&output)
			if err := runRun(cmd, []string{"uv lock --script train.py"}); err != nil {
				t.Fatalf("copy normal source: %v", err)
			}
			readDB, err := db.Open()
			if err != nil {
				t.Fatal(err)
			}
			defer readDB.Close()
			jobs, err := db.ListJobsWithMaxAge(readDB, "", "", 10, 0, nil, "")
			if err != nil {
				t.Fatal(err)
			}
			copy := jobs[0]
			requireCanonicalNoGPUJob(t, copy)
			for _, tag := range copiedTags {
				if copy.HasTag(tag) == clearCopied {
					t.Fatalf("explicit empty=%v, copied tag %q: %v", clearCopied, tag, copy.Tags)
				}
			}
			if copy.CLIResourceOverrides == nil || !copy.CLIResourceOverrides.NoScriptTags {
				t.Fatal("copy lost its future script-tag inference policy")
			}
		})
	}
}

func TestRunNVIDIASubmissionKeepsGPURequestAndRuntimeBounds(t *testing.T) {
	database := db.SetupTestDB(t)
	database.Close()
	dir := writeCUDATorchProject(t, "import torch\n")
	resetRunGlobals(t)
	resetRunGPUMemMax(t)
	runDraft = true
	runDir = dir
	runGPU = "nvidia"

	jobs, err := runDraftAndListJobs(t, "python train.py")
	if err != nil {
		t.Fatalf("runRun --gpu nvidia: %v", err)
	}
	if len(jobs) != 1 {
		t.Fatalf("jobs = %d, want 1", len(jobs))
	}
	job := jobs[0]
	if job.GPUClass != "nvidia" || !job.RequestsGPU() || job.GPUMemGB == nil || *job.GPUMemGB <= 0 {
		t.Fatalf("NVIDIA request not persisted: class=%q mem=%v", job.GPUClass, job.GPUMemGB)
	}
	constraints := placement.ConstraintsFromJob(job)
	if !constraints.NeedsGPU() || constraints.MinCUDAVersion == "" {
		t.Fatalf("NVIDIA constraints lost GPU request or torch CUDA floor: %+v", constraints)
	}
	studio, cpuBox, oldNVIDIA, newNVIDIA := cpuIntentHosts()
	for _, host := range []inventory.HostSpec{studio, cpuBox, oldNVIDIA} {
		if verdict := placement.CheckHostConstraints(host, constraints); verdict.Eligible {
			t.Fatalf("NVIDIA job admitted on incompatible host %s", host.Name)
		}
	}
	if verdict := placement.CheckHostConstraints(newNVIDIA, constraints); !verdict.Eligible {
		t.Fatalf("NVIDIA job rejected on compatible host: %v", verdict.Messages())
	}
}

func TestRunRejectsContradictoryCPUIntent(t *testing.T) {
	const plain = "print('work')\n"
	for _, tc := range []struct {
		name   string
		script string
		set    func()
	}{
		{"cli gpu-mem", plain, func() { runGPU, runGPUMem = "cpu", 8 }},
		{"cli gpus", plain, func() { runGPU, runGPUCount = "cpu", 1 }},
		{"cli gpu-mem-max", plain, func() { runGPU, runGPUMemMax = "cpu", 48 }},
		{"cli memory selector", plain, func() { runGPU = "cpu>=24GB" }},
		{"cli selector conflict", plain, func() { runGPU, runGPUClass = "a100", "cpu" }},
		{"cli device pin", plain, func() {
			runGPU = "cpu"
			runEnvVars = []string{"CUDA_VISIBLE_DEVICES=0"}
		}},
		{"script gpu-mem", "# /// script\n# [tool.weft]\n# gpu = \"cpu\"\n# gpu-mem = 8\n# ///\n" + plain, func() {}},
		{"script selector conflict", "# /// script\n# [tool.weft]\n# gpu = \"cpu\"\n# gpu-class = \"a100\"\n# ///\n" + plain, func() {}},
		{"script cpu with cli gpus", "# /// script\n# [tool.weft]\n# gpu = \"cpu\"\n# ///\n" + plain, func() { runGPUCount = 2 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := db.SetupTestDB(t)
			database.Close()
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, "train.py"), []byte(tc.script), 0o644); err != nil {
				t.Fatal(err)
			}
			resetRunGlobals(t)
			resetRunGPUMemMax(t)
			runDraft = true
			runDir = dir
			tc.set()

			jobs, err := runDraftAndListJobs(t, "python train.py")
			if err == nil {
				t.Fatal("contradictory CPU/GPU request accepted")
			}
			if len(jobs) != 0 {
				t.Fatalf("contradictory request persisted %d job(s): class=%q mem=%v", len(jobs), jobs[0].GPUClass, jobs[0].GPUMemGB)
			}
		})
	}
}

func TestRunFromEffectiveMemoryPreservesPlacementIntent(t *testing.T) {
	for _, tc := range []struct {
		name              string
		ceilingGB         int
		wantCeilingGB     int
		strictReservation bool
		clearCeiling      bool
		wantL40S          bool
	}{
		{name: "reservation without ceiling", wantL40S: true},
		{name: "explicit ceiling remains binding", ceilingGB: 32, wantCeilingGB: 32},
		{name: "strict reservation retains ceiling", strictReservation: true, wantCeilingGB: 26},
		{name: "strict reservation with cleared ceiling", strictReservation: true, clearCeiling: true, wantL40S: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := db.SetupTestDB(t)
			database.Close()
			dir := t.TempDir()
			script := "# /// script\n# [tool.weft]\n# gpu-mem = 24\n"
			if tc.clearCeiling {
				script += "# gpu-mem-max = 32\n"
			}
			script += "# ///\n"
			if err := os.WriteFile(filepath.Join(dir, "source.py"), []byte(script), 0o644); err != nil {
				t.Fatal(err)
			}

			var fromID int64
			for _, command := range []string{
				"python source.py --base",
				"python source.py --first-copy",
				"python source.py --second-copy",
			} {
				resetRunGlobals(t)
				resetRunGPUMemMax(t)
				runDraft, runDir, runGPUClass = true, dir, "l40s"
				if fromID > 0 {
					runFromRaw = strconv.FormatInt(fromID, 10)
				}
				if fromID == 0 {
					runGPUMemMax = tc.ceilingGB
				}
				cmd := newRunTestCommand()
				cmd.Flags().String("gpu-class", "", "")
				cmd.Flags().Int("gpu-mem", 0, "")
				cmd.Flags().Bool("gpu-mem-strict", false, "")
				cmd.Flags().Int("gpu-mem-max", 0, "")
				if err := cmd.Flags().Set("gpu-class", "l40s"); err != nil {
					t.Fatal(err)
				}
				if fromID == 0 {
					if tc.strictReservation {
						runGPUMem, runGPUMemStrict = 26, true
						if err := cmd.Flags().Set("gpu-mem", "26"); err != nil {
							t.Fatal(err)
						}
						if err := cmd.Flags().Set("gpu-mem-strict", "true"); err != nil {
							t.Fatal(err)
						}
					}
					if tc.ceilingGB > 0 || tc.clearCeiling {
						if err := cmd.Flags().Set("gpu-mem-max", strconv.Itoa(tc.ceilingGB)); err != nil {
							t.Fatal(err)
						}
					}
				}
				var out bytes.Buffer
				cmd.SetOut(&out)
				cmd.SetErr(&out)
				if err := runRun(cmd, []string{command}); err != nil {
					t.Fatalf("submit from %d: %v\n%s", fromID, err, out.String())
				}
				readDB, err := db.Open()
				if err != nil {
					t.Fatal(err)
				}
				jobs, listErr := db.ListJobsWithMaxAge(readDB, "", "", 1, 0, nil, "")
				readDB.Close()
				if listErr != nil {
					t.Fatal(listErr)
				}
				if len(jobs) != 1 || jobs[0].Command != command {
					t.Fatalf("missing submitted draft %q: %+v", command, jobs)
				}
				job := jobs[0]
				constraints := placement.ConstraintsFromJob(job)
				target := campaign.TargetSpecFromOffer(cloud.Offer{
					Provider: "vastai", GPUName: "L40S",
					GPUMemGB: 44.98828125, NumGPUs: 1,
				})
				verdict := placement.EvaluateEligibility(constraints, target)
				if verdict.Eligible != tc.wantL40S {
					t.Fatalf("%q from %d: L40S eligible=%v, want %v; constraints=%+v reasons=%v",
						command, fromID, verdict.Eligible, tc.wantL40S, constraints, verdict.Reasons)
				}
				if constraints.GPUMemGB != 26 || constraints.GPUMemMaxGB != tc.wantCeilingGB {
					t.Fatalf("%q changed the effective reservation or ceiling: %+v", command, constraints)
				}
				fromID = job.ID
			}
		})
	}
}

func TestRunFromPreservesSetupOwnershipAndExplicitOverrides(t *testing.T) {
	for _, tc := range []struct {
		name     string
		original string
		explicit bool
		override string
		want     string
	}{
		{name: "job-owned setup remains job-owned", original: "none", want: "none"},
		{name: "automatic setup remains automatic"},
		{name: "explicit job-owned setup", explicit: true, override: "none", want: "none"},
		{name: "explicit automatic setup", original: "none", explicit: true, override: "auto", want: "auto"},
		{name: "explicit empty clears job ownership", original: "none", explicit: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := db.SetupTestDB(t)
			database.Close()
			dir := t.TempDir()
			submit := func(fromID int64, policy string, explicit bool, command string) *db.Job {
				t.Helper()
				resetRunGlobals(t)
				runDraft, runDir = true, dir
				if fromID != 0 {
					runFromRaw = strconv.FormatInt(fromID, 10)
				}
				cmd := newRunTestCommand()
				cmd.Flags().StringVar(&runSetupPolicy, "setup", "", "")
				if explicit {
					if err := cmd.Flags().Set("setup", policy); err != nil {
						t.Fatal(err)
					}
				}
				var out bytes.Buffer
				cmd.SetOut(&out)
				cmd.SetErr(&out)
				if err := runRun(cmd, []string{command}); err != nil {
					t.Fatalf("submit from %d: %v\n%s", fromID, err, out.String())
				}
				readDB, err := db.Open()
				if err != nil {
					t.Fatal(err)
				}
				defer readDB.Close()
				jobs, err := db.ListJobsWithMaxAge(readDB, "", "", 1, 0, nil, "")
				if err != nil {
					t.Fatal(err)
				}
				if len(jobs) != 1 || jobs[0].Command != command {
					t.Fatalf("missing submitted draft %q: %+v", command, jobs)
				}
				return jobs[0]
			}
			original := submit(0, tc.original, true, "echo original")
			if original.SetupPolicy != tc.original {
				t.Fatalf("draft lost declared environment ownership: got %q, want %q", original.SetupPolicy, tc.original)
			}
			copy := submit(original.ID, tc.override, tc.explicit, "echo copied")
			if copy.SetupPolicy != tc.want {
				t.Fatalf("copied environment ownership = %q, want %q", copy.SetupPolicy, tc.want)
			}
			readDB, err := db.Open()
			if err != nil {
				t.Fatal(err)
			}
			defer readDB.Close()
			retained, err := db.GetJobByID(readDB, original.ID)
			if err != nil {
				t.Fatal(err)
			}
			if retained == nil || retained.SetupPolicy != original.SetupPolicy {
				t.Fatalf("copy changed original environment ownership: %+v", retained)
			}
		})
	}
}

func TestRunFromDoesNotInheritProduces(t *testing.T) {
	database := db.SetupTestDB(t)
	donorID, err := ops.RecordQueuedJob(database, ops.QueueJobParams{WorkingDir: t.TempDir(), Command: "python train.py"})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobProduces(database, donorID, []string{"output/old/results.json"}); err != nil {
		t.Fatal(err)
	}
	if err := database.Close(); err != nil {
		t.Fatal(err)
	}
	resetRunGlobals(t)
	runDraft = true
	runDir = t.TempDir()
	runFromRaw = strconv.FormatInt(donorID, 10)
	if err := runRun(newRunTestCommand(), nil); err != nil {
		t.Fatalf("run --from: %v", err)
	}
	readDB, err := db.Open()
	if err != nil {
		t.Fatal(err)
	}
	defer readDB.Close()
	var id int64
	if err := readDB.QueryRow(`SELECT MAX(id) FROM jobs`).Scan(&id); err != nil {
		t.Fatal(err)
	}
	derived, err := db.GetJobByID(readDB, id)
	if err != nil {
		t.Fatal(err)
	}
	if len(derived.Produces) != 0 {
		t.Fatalf("derived produces=%v, want none", derived.Produces)
	}
}
