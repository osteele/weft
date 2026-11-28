package ops

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/opsqueue"
)

func TestRecordQueuedJob_Basic(t *testing.T) {
	database := db.SetupTestDB(t)

	params := QueueJobParams{
		Host:        "test-host",
		WorkingDir:  "/tmp/project",
		Command:     "echo hello",
		Description: "test job",
		EnvVars:     []string{"FOO=bar"},
		Tags:        []string{"gpu"},
	}

	jobID, err := RecordQueuedJob(database, params)
	if err != nil {
		t.Fatalf("RecordQueuedJob failed: %v", err)
	}
	if jobID <= 0 {
		t.Fatalf("expected positive job ID, got %d", jobID)
	}

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.Status != db.StatusQueued {
		t.Errorf("expected status=queued, got %q", job.Status)
	}
	if job.Host != "test-host" {
		t.Errorf("expected host=test-host, got %q", job.Host)
	}
	if job.Command != "echo hello" {
		t.Errorf("expected command='echo hello', got %q", job.Command)
	}
	if len(job.Tags) != 1 || job.Tags[0] != "gpu" {
		t.Errorf("expected tags=[gpu], got %v", job.Tags)
	}
}

func TestRecordQueuedJobRepositoryDiscoveryDoesNotHoldWriter(t *testing.T) {
	for _, mode := range []string{"queued", "draft", "mirrored"} {
		t.Run(mode, func(t *testing.T) {
			database := db.SetupTestDB(t)
			root := filepath.Join(t.TempDir(), "baseline-owner")
			if err := os.MkdirAll(filepath.Join(root, ".git"), 0o755); err != nil {
				t.Fatal(err)
			}
			baselineID, err := RecordQueuedJob(database, QueueJobParams{
				Host: "host-alpha", WorkingDir: root, Command: "true", Project: "baseline-owner",
				Description: "before",
			})
			if err != nil {
				t.Fatal(err)
			}

			bin := t.TempDir()
			started := filepath.Join(t.TempDir(), "started")
			released := filepath.Join(t.TempDir(), "released")
			t.Setenv("WEFT_TEST_ROOT_STARTED", started)
			t.Setenv("WEFT_TEST_ROOT_RELEASED", released)
			t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
			for _, name := range []string{"jj", "repo", "git"} {
				script := "#!/bin/sh\nexit 1\n"
				if name == "jj" {
					script = "#!/bin/sh\nset -eu\nprintf started > \"$WEFT_TEST_ROOT_STARTED\"\nwhile [ ! -f \"$WEFT_TEST_ROOT_RELEASED\" ]; do /bin/sleep 0.01; done\nexit 1\n"
				}
				if err := os.WriteFile(filepath.Join(bin, name), []byte(script), 0o755); err != nil {
					t.Fatal(err)
				}
			}

			params := QueueJobParams{
				Host: "host-alpha", WorkingDir: t.TempDir(), Command: "true",
				Project: "explicit-logical-project",
			}
			var jobID int64
			var submitErr error
			finished := make(chan struct{})
			go func() {
				defer close(finished)
				switch mode {
				case "draft":
					jobID, submitErr = RecordDraftJob(database, params)
				case "mirrored":
					jobID = 50000
					submitErr = MirrorQueuedJobWithID(database, jobID, params)
				default:
					jobID, submitErr = RecordQueuedJob(database, params)
				}
			}()
			release := func() {
				if err := os.WriteFile(released, nil, 0o600); err != nil {
					t.Error(err)
				}
			}
			t.Cleanup(func() {
				release()
				select {
				case <-finished:
				case <-time.After(10 * time.Second):
					t.Error("submission did not finish after repository discovery was released")
				}
			})
			deadline := time.NewTimer(10 * time.Second)
			defer deadline.Stop()
			tick := time.NewTicker(10 * time.Millisecond)
			defer tick.Stop()
			for {
				if _, err := os.Stat(started); err == nil {
					break
				} else if !os.IsNotExist(err) {
					t.Fatal(err)
				}
				select {
				case <-finished:
					t.Fatalf("submission finished before repository discovery blocked: %v", submitErr)
				case <-deadline.C:
					t.Fatal("repository discovery did not start")
				case <-tick.C:
				}
			}

			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			if _, err := database.ExecContext(ctx, `UPDATE jobs SET description = ? WHERE id = ?`, "independent writer committed", baselineID); err != nil {
				t.Fatalf("repository discovery blocked an unrelated job update: %v", err)
			}
			// Completion gets its own budget after the blocked discovery phase.
			deadline.Reset(10 * time.Second)
			release()
			select {
			case <-finished:
			case <-deadline.C:
				t.Fatal("submission did not finish")
			}
			if submitErr != nil {
				t.Fatal(submitErr)
			}
			baseline, err := db.GetJobByID(database, baselineID)
			if err != nil || baseline.Description != "independent writer committed" {
				t.Fatalf("unrelated job update was not preserved: job=%+v, error=%v", baseline, err)
			}
			var project string
			var projectRoot sql.NullString
			if err := database.QueryRow(`SELECT project, project_root FROM jobs WHERE id = ?`, jobID).Scan(&project, &projectRoot); err != nil {
				t.Fatal(err)
			}
			if project != params.Project || projectRoot.Valid {
				t.Fatalf("submission ownership = %q, %+v; want logical project with unknown root", project, projectRoot)
			}
		})
	}
}

func TestRecordQueuedJobPayloadFailureRollsBackJob(t *testing.T) {
	database := db.SetupTestDB(t)
	if _, err := database.Exec(`CREATE TRIGGER reject_payload BEFORE INSERT ON job_payloads BEGIN SELECT RAISE(ABORT, 'payload rejected'); END`); err != nil {
		t.Fatal(err)
	}
	_, err := RecordQueuedJob(database, QueueJobParams{
		Host: "host-alpha", WorkingDir: "/tmp/project", Command: "true",
		Payloads: []db.JobPayload{{Name: "config", StoredPath: "payloads/hash", SizeBytes: 1, SHA256: strings.Repeat("a", 64), R2Key: "assets/hash"}},
	})
	if err == nil {
		t.Fatal("RecordQueuedJob succeeded")
	}
	var count int
	if err := database.QueryRow(`SELECT COUNT(*) FROM jobs`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("jobs after failed payload admission = %d", count)
	}
}

func TestRecordQueuedJobIdempotencyRequiresMatchingPayload(t *testing.T) {
	database := db.SetupTestDB(t)
	base := QueueJobParams{
		Host: "host-alpha", WorkingDir: "/tmp/project", Command: "true", SubmitToken: "payload-token",
		Payloads: []db.JobPayload{{Name: "config", StoredPath: "payloads/hash", SizeBytes: 1, SHA256: strings.Repeat("a", 64), R2Key: "assets/hash"}},
	}
	first, err := RecordQueuedJob(database, base)
	if err != nil {
		t.Fatal(err)
	}
	second, err := RecordQueuedJob(database, base)
	if err != nil || second != first {
		t.Fatalf("matching resubmission = %d, %v", second, err)
	}
	base.Payloads[0].SHA256 = strings.Repeat("b", 64)
	if _, err := RecordQueuedJob(database, base); err == nil || !strings.Contains(err.Error(), "different payload") {
		t.Fatalf("changed resubmission error = %v", err)
	}
}

func TestRecordQueuedJob_PersistsBestEffortInputs(t *testing.T) {
	database := db.SetupTestDB(t)

	jobID, err := RecordQueuedJob(database, QueueJobParams{
		Host:             "test-host",
		WorkingDir:       "/tmp/project",
		Command:          "python train.py",
		Inputs:           []string{"hf:org/explicit", "hf:org/auto"},
		BestEffortInputs: []string{"hf:org/auto"},
	})
	if err != nil {
		t.Fatalf("RecordQueuedJob failed: %v", err)
	}

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if got, want := job.BestEffortInputs, []string{"hf:org/auto"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("BestEffortInputs = %v, want %v", got, want)
	}
	if job.Metadata == nil || !reflect.DeepEqual(job.Metadata.BestEffortInputs, []string{"hf:org/auto"}) {
		t.Fatalf("metadata best-effort inputs not persisted: %#v", job.Metadata)
	}
}

func TestRecordQueuedJobRejectsExplicitHFModelAlias(t *testing.T) {
	database := db.SetupTestDB(t)

	_, err := RecordQueuedJob(database, QueueJobParams{
		WorkingDir: "/tmp/project",
		Command:    "python train.py",
		Inputs:     []string{"hf:llama-3.1-8b"},
	})
	if err == nil {
		t.Fatal("expected input validation error")
	}
	if !strings.Contains(err.Error(), "hf:meta-llama/Llama-3.1-8B") {
		t.Fatalf("error should suggest canonical repo, got %v", err)
	}
	jobs, listErr := db.ListJobsWithMaxAge(database, "", "", 10, 0, nil, "")
	if listErr != nil {
		t.Fatalf("ListJobsWithMaxAge: %v", listErr)
	}
	if len(jobs) != 0 {
		t.Fatalf("jobs len = %d, want 0", len(jobs))
	}
}

func TestRecordQueuedJobRejectsMissingNamedAssetInput(t *testing.T) {
	database := db.SetupTestDB(t)

	_, err := RecordQueuedJob(database, QueueJobParams{
		WorkingDir: "/tmp/project",
		Command:    "python train.py",
		Inputs:     []string{"asset:output/exp359/mooncake_toolagent_admission_schedule.jsonl"},
	})
	if err == nil {
		t.Fatal("expected named asset validation error")
	}
	if !strings.Contains(err.Error(), `named asset "output/exp359/mooncake_toolagent_admission_schedule.jsonl" not found`) {
		t.Fatalf("unexpected error: %v", err)
	}
	if !strings.Contains(err.Error(), "not a file path") {
		t.Fatalf("path-like asset error should explain asset:NAME semantics: %v", err)
	}
	jobs, listErr := db.ListJobsWithMaxAge(database, "", "", 10, 0, nil, "")
	if listErr != nil {
		t.Fatalf("ListJobsWithMaxAge: %v", listErr)
	}
	if len(jobs) != 0 {
		t.Fatalf("jobs len = %d, want 0", len(jobs))
	}
}

func TestRecordQueuedJobAllowsPublishedNamedAsset(t *testing.T) {
	database := db.SetupTestDB(t)
	if err := db.UpsertNamedAsset(database, db.NamedAsset{
		Name:        "trace-v1",
		ContentHash: "abc123",
		SizeBytes:   123,
		TargetPath:  "data/trace.jsonl",
	}); err != nil {
		t.Fatalf("UpsertNamedAsset: %v", err)
	}

	jobID, err := RecordQueuedJob(database, QueueJobParams{
		WorkingDir: "/tmp/project",
		Command:    "python train.py",
		Inputs:     []string{"asset:trace-v1"},
		Needs:      []string{"asset:trace-v1"},
	})
	if err != nil {
		t.Fatalf("RecordQueuedJob: %v", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if got, want := job.Inputs, []string{"asset:trace-v1"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("Inputs = %v, want %v", got, want)
	}
	if got, want := job.Needs, []string{"asset:trace-v1"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("Needs = %v, want %v", got, want)
	}
}

func TestRecordQueuedJob_PersistsSubmitMetadataAtomically(t *testing.T) {
	database := db.SetupTestDB(t)

	gpuMem := 24
	overrides := &db.CLIResourceOverrides{
		GPUClass: "ampere+",
		GPUMemGB: &gpuMem,
	}
	jobID, err := RecordQueuedJob(database, QueueJobParams{
		WorkingDir:    "/tmp/project",
		Command:       "python train.py",
		Description:   "metadata-rich submit",
		CLIOverrides:  overrides,
		MaxComputeCap: "12.0",
		SubmitToken:   "submit-token-1",
	})
	if err != nil {
		t.Fatalf("RecordQueuedJob failed: %v", err)
	}

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.CLIResourceOverrides == nil || job.CLIResourceOverrides.GPUClass != "ampere+" {
		t.Fatalf("CLI overrides = %#v, want gpu class", job.CLIResourceOverrides)
	}
	if job.MaxComputeCap != "12.0" {
		t.Fatalf("MaxComputeCap = %q, want 12.0", job.MaxComputeCap)
	}
	gotID, ok, err := db.FindJobIDBySubmitToken(database, "submit-token-1")
	if err != nil {
		t.Fatalf("FindJobIDBySubmitToken: %v", err)
	}
	if !ok || gotID != jobID {
		t.Fatalf("submit token lookup = %d,%v; want %d,true", gotID, ok, jobID)
	}
}

func TestRecordQueuedJob_SubmitTokenReturnsExistingJob(t *testing.T) {
	database := db.SetupTestDB(t)

	params := QueueJobParams{
		WorkingDir:  "/tmp/project",
		Command:     "python first.py",
		Description: "first",
		SubmitToken: "submit-token-2",
	}
	firstID, err := RecordQueuedJob(database, params)
	if err != nil {
		t.Fatalf("first RecordQueuedJob: %v", err)
	}
	params.Command = "python duplicate.py"
	secondID, err := RecordQueuedJob(database, params)
	if err != nil {
		t.Fatalf("second RecordQueuedJob: %v", err)
	}
	if secondID != firstID {
		t.Fatalf("duplicate submit token returned job %d, want %d", secondID, firstID)
	}
	var count int
	if err := database.QueryRow(`SELECT COUNT(*) FROM jobs WHERE submit_token = ?`, params.SubmitToken).Scan(&count); err != nil {
		t.Fatalf("count jobs: %v", err)
	}
	if count != 1 {
		t.Fatalf("jobs with submit token = %d, want 1", count)
	}
}

func TestRecordQueuedJob_RollsBackPartialRecordOnLateError(t *testing.T) {
	database := db.SetupTestDB(t)

	if _, err := database.Exec(`
		CREATE TEMP TRIGGER fail_dep_spec_update
		BEFORE UPDATE OF dep_spec ON jobs
		BEGIN
			SELECT RAISE(FAIL, 'forced dep_spec failure');
		END`); err != nil {
		t.Fatalf("create trigger: %v", err)
	}

	gpuMemGB := 30
	_, err := RecordQueuedJob(database, QueueJobParams{
		Host:        "test-host",
		WorkingDir:  "/tmp/project",
		Command:     "python replay.py",
		Description: "metadata-rich submit",
		Tags:        []string{"benchmark", "EXP-358"},
		GPUClass:    "ampere+",
		GPUMemGB:    &gpuMemGB,
		Inputs:      []string{"hf:Qwen/Qwen2.5-7B"},
		DepSpec:     "123",
	})
	if err == nil {
		t.Fatal("expected forced dep_spec failure")
	}
	if !strings.Contains(err.Error(), "forced dep_spec failure") {
		t.Fatalf("unexpected error: %v", err)
	}

	var count int
	if err := database.QueryRow(`SELECT COUNT(*) FROM jobs WHERE command = ?`, "python replay.py").Scan(&count); err != nil {
		t.Fatalf("count jobs: %v", err)
	}
	if count != 0 {
		t.Fatalf("partial job row survived failed submit; count=%d", count)
	}
}

func TestRecordQueuedJob_RejectsMalformedNeedsBeforePersisting(t *testing.T) {
	database := db.SetupTestDB(t)

	_, err := RecordQueuedJob(database, QueueJobParams{
		Host:        "test-host",
		WorkingDir:  "/tmp/project",
		Command:     "python consume.py",
		Description: "bad needs submit",
		Needs:       []string{"output/nsweep_reps.tar:wj0"},
	})
	if err == nil {
		t.Fatal("expected malformed needs to be rejected")
	}

	var count int
	if err := database.QueryRow(`SELECT COUNT(*) FROM jobs WHERE command = ?`, "python consume.py").Scan(&count); err != nil {
		t.Fatalf("count jobs: %v", err)
	}
	if count != 0 {
		t.Fatalf("persisted jobs = %d, want 0", count)
	}
}

func TestRecordQueuedJob_CloudRequiresWorkingDir(t *testing.T) {
	database := db.SetupTestDB(t)

	_, err := RecordQueuedJob(database, QueueJobParams{
		Command:     "echo hello",
		Description: "cloud job",
	})
	if err == nil {
		t.Fatal("expected missing working directory error")
	}
	if !strings.Contains(err.Error(), "cloud jobs require a local working directory") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestRecordQueuedJob_GPUFromEnvVars(t *testing.T) {
	database := db.SetupTestDB(t)

	params := QueueJobParams{
		Host:       "test-host",
		WorkingDir: "/tmp",
		Command:    "train.py",
		EnvVars:    []string{"CUDA_VISIBLE_DEVICES=0,1"},
	}

	jobID, err := RecordQueuedJob(database, params)
	if err != nil {
		t.Fatalf("RecordQueuedJob failed: %v", err)
	}

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.GPU != "0,1" {
		t.Errorf("expected GPU=0,1, got %q", job.GPU)
	}
}

func TestRecordQueuedJob_DefaultGPUMem(t *testing.T) {
	database := db.SetupTestDB(t)

	params := QueueJobParams{
		Host:       "test-host",
		WorkingDir: "/tmp",
		Command:    "train.py",
		GPUClass:   "a100",
	}

	jobID, err := RecordQueuedJob(database, params)
	if err != nil {
		t.Fatalf("RecordQueuedJob failed: %v", err)
	}

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.GPUMemGB == nil || *job.GPUMemGB != opsqueue.DefaultGPUMemGB {
		t.Errorf("expected GPUMemGB=%d, got %v", opsqueue.DefaultGPUMemGB, job.GPUMemGB)
	}
}

func TestRecordQueuedJob_NoSSHCalls(t *testing.T) {
	database := db.SetupTestDB(t)

	// No SSH mock — this should work purely with the DB
	params := QueueJobParams{
		Host:       "unreachable-host",
		WorkingDir: "/tmp",
		Command:    "echo test",
	}

	jobID, err := RecordQueuedJob(database, params)
	if err != nil {
		t.Fatalf("RecordQueuedJob should not require SSH, got: %v", err)
	}
	if jobID <= 0 {
		t.Fatalf("expected positive job ID, got %d", jobID)
	}

	// Job should have no LastSyncedStatus (not yet pushed)
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.LastSyncedStatus != "" {
		t.Errorf("expected empty LastSyncedStatus, got %q", job.LastSyncedStatus)
	}
}

func TestRecordQueuedJob_ExplicitProject(t *testing.T) {
	database := db.SetupTestDB(t)

	params := QueueJobParams{
		Host:       "test-host",
		WorkingDir: "/tmp/project/subdir",
		Command:    "echo test",
		Project:    "explicit-project",
	}

	jobID, err := RecordQueuedJob(database, params)
	if err != nil {
		t.Fatalf("RecordQueuedJob failed: %v", err)
	}

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.Project != "explicit-project" {
		t.Errorf("expected Project=%q, got %q", "explicit-project", job.Project)
	}
}

// TestRecordQueuedJob_PersistsCloudNeedsMetadata verifies that CloudNeeds/CloudAfter
// metadata is persisted as part of RecordQueuedJob itself. Prior to this fix the
// caller was responsible for a follow-up SetJobMetadata call, which left a race
// window in which the background sync worker could pick up the freshly-queued
// job and dispatch it without staging its cloud artifacts — the wj1088 incident.
func TestRecordQueuedJob_PersistsCloudNeedsMetadata(t *testing.T) {
	database := db.SetupTestDB(t)

	meta := &db.JobMetadata{
		Dependencies: &db.JobDependencyMetadata{
			CloudNeeds: []string{"output/exp_004/ise_masked_checkpoint.pt:1046"},
			CloudAfter: []db.JobDependencyRef{{JobID: 1046}},
		},
	}
	params := QueueJobParams{
		Host:       "test-host",
		WorkingDir: "/tmp/project",
		Command:    "echo hi",
		Metadata:   meta,
	}

	jobID, err := RecordQueuedJob(database, params)
	if err != nil {
		t.Fatalf("RecordQueuedJob failed: %v", err)
	}

	// Fetching the job immediately (as the sync worker would) must see the
	// cloud dependency metadata — no race window between job insert and
	// metadata write.
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.Metadata == nil || job.Metadata.Dependencies == nil {
		t.Fatalf("expected metadata.Dependencies, got %+v", job.Metadata)
	}
	if got := job.Metadata.Dependencies.CloudNeeds; len(got) != 1 || got[0] != meta.Dependencies.CloudNeeds[0] {
		t.Errorf("CloudNeeds: want %v, got %v", meta.Dependencies.CloudNeeds, got)
	}
	if got := job.Metadata.Dependencies.CloudAfter; len(got) != 1 || got[0].JobID != 1046 {
		t.Errorf("CloudAfter: want JobID=1046, got %v", got)
	}
}

func TestRecordQueuedJob_DotProjectFallsBackToDirectory(t *testing.T) {
	database := db.SetupTestDB(t)

	params := QueueJobParams{
		Host:       "",
		WorkingDir: "/Users/example/code/research/adaptive-escalation",
		Command:    "uv run python scripts/run_backtracking_search.py --resume",
		Project:    ".",
		Tags:       []string{"cloud"},
	}

	jobID, err := RecordQueuedJob(database, params)
	if err != nil {
		t.Fatalf("RecordQueuedJob failed: %v", err)
	}

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.Project != "adaptive-escalation" {
		t.Errorf("expected Project=%q, got %q", "adaptive-escalation", job.Project)
	}
}
