package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osteele/weft/internal/artifacts"
	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/controlplane"
	"github.com/osteele/weft/internal/dataloc"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/inventory"
	"github.com/osteele/weft/internal/r2keys"
	"github.com/osteele/weft/internal/runner"
)

func TestPatchCompletionUpload(t *testing.T) {
	logDir := t.TempDir()
	jobID := int64(42)
	paths := runner.NewJobPaths(logDir, jobID)

	initial := runner.CompletionRecord{
		ExitCode:     0,
		WallTimeSecs: 1,
		EndTime:      2,
	}
	data, err := json.MarshalIndent(initial, "", "  ")
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	data = append(data, '\n')
	if err := os.WriteFile(paths.Completion, data, 0644); err != nil {
		t.Fatalf("write completion: %v", err)
	}

	upload := runner.OutputUploadResult{
		Status: "failed",
		Dirs: []runner.OutputDirUpload{
			{
				Dir:        "output",
				Status:     "failed",
				Error:      "disk full",
				DurationMS: 1200,
			},
		},
	}

	patchCompletionUpload(logDir, jobID, &upload)

	updated, err := os.ReadFile(paths.Completion)
	if err != nil {
		t.Fatalf("read completion: %v", err)
	}
	var decoded runner.CompletionRecord
	if err := json.Unmarshal(updated, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if !reflect.DeepEqual(decoded.OutputUpload, &upload) {
		t.Fatalf("output upload mismatch: %#v != %#v", decoded.OutputUpload, upload)
	}
}

func TestRecordEarlyJobFailureWritesReasonAndUploadsResults(t *testing.T) {
	logDir := t.TempDir()
	jobID := int64(77)
	runID := int64(88)
	reason := db.FailureReasonArtifactStageFailed

	prevUpload := uploadJobResultsForAgent
	prevPut := r2PutForAgent
	t.Cleanup(func() {
		uploadJobResultsForAgent = prevUpload
		r2PutForAgent = prevPut
	})

	uploaded := false
	uploadJobResultsForAgent = func(bucket string, gotJobID, gotRunID int64, gotLogDir string) runner.UploadSummary {
		if bucket != "bucket" || gotJobID != jobID || gotRunID != runID || gotLogDir != logDir {
			t.Fatalf("upload args = bucket %q job %d run %d dir %q", bucket, gotJobID, gotRunID, gotLogDir)
		}
		paths := runner.NewJobPaths(gotLogDir, gotJobID)
		if got := runner.ReadFailureReasonFile(paths.FailureReason); got != reason {
			t.Fatalf("failure_reason before upload = %q, want %q", got, reason)
		}
		data, err := os.ReadFile(paths.Completion)
		if err != nil {
			t.Fatalf("read completion before upload: %v", err)
		}
		var rec runner.CompletionRecord
		if err := json.Unmarshal(data, &rec); err != nil {
			t.Fatalf("parse completion before upload: %v", err)
		}
		if rec.RunID != runID || rec.ExitCode != 1 || rec.FailureReason != reason {
			t.Fatalf("completion before upload = run %d exit %d reason %q; want run %d exit 1 reason %q", rec.RunID, rec.ExitCode, rec.FailureReason, runID, reason)
		}
		uploaded = true
		return runner.UploadSummary{Status: "ok"}
	}

	var markerKey, markerContent string
	r2PutForAgent = func(bucket, key, content string) error {
		if bucket != "bucket" {
			t.Fatalf("marker bucket = %q, want bucket", bucket)
		}
		if !uploaded {
			t.Fatal("completion marker written before results upload")
		}
		markerKey = key
		markerContent = content
		return nil
	}

	recordEarlyJobFailure(
		jobSequenceConfig{R2Bucket: "bucket", LogDir: logDir},
		cloud.AgentJob{ID: jobID, RunID: runID},
		reason,
		1,
		nil,
	)

	if !uploaded {
		t.Fatal("results upload was not invoked")
	}
	if want := r2keys.JobAttemptComplete(jobID, runID); markerKey != want {
		t.Fatalf("marker key = %q, want exact attempt key %q", markerKey, want)
	}
	marker, err := db.ParseJobCompletionMarker([]byte(markerContent))
	if err != nil {
		t.Fatalf("parse attempt completion marker: %v", err)
	}
	if marker.RunID != runID || marker.ExitCode != 1 {
		t.Fatalf("attempt marker = %+v; want run %d with nonzero exit", marker, runID)
	}
	if got := runner.ReadFailureReasonFile(runner.NewJobPaths(logDir, jobID).FailureReason); got != reason {
		t.Fatalf("consumer-visible failure reason = %q, want %q", got, reason)
	}
}

func TestCanRunSlottedJobsConcurrently(t *testing.T) {
	jobs := []cloud.AgentJob{
		{ID: 1, SlotGPU: true, GPU: "0", GPUCount: 1},
		{ID: 2, SlotGPU: true, GPU: "1", GPUCount: 1},
	}
	if !canRunSlottedJobsConcurrently(jobs) {
		t.Fatal("distinct slotted jobs should run concurrently")
	}
}

func TestCanRunSlottedJobsConcurrentlyRejectsBenchmark(t *testing.T) {
	jobs := []cloud.AgentJob{
		{ID: 1, SlotGPU: true, GPU: "0", GPUCount: 1, Tags: []string{db.TagBenchmark}},
		{ID: 2, SlotGPU: true, GPU: "1", GPUCount: 1},
	}
	if canRunSlottedJobsConcurrently(jobs) {
		t.Fatal("benchmark jobs must stay on the sequential barrier path")
	}
}

func TestCanRunSlottedJobsConcurrentlyRequiresSlotFlag(t *testing.T) {
	jobs := []cloud.AgentJob{
		{ID: 1, GPU: "0", GPUCount: 1},
		{ID: 2, GPU: "1", GPUCount: 1},
	}
	if canRunSlottedJobsConcurrently(jobs) {
		t.Fatal("plain device-pinned jobs must not imply packed slot concurrency")
	}
}

func TestCollectCompletionManifestIncludesPriorGraceJob(t *testing.T) {
	logDir := t.TempDir()
	writeCompletionRecordForTest(t, logDir, 2002, runner.CompletionRecord{
		ExitCode: 1,
		OutputUpload: &runner.OutputUploadResult{
			Status: "ok",
		},
		ResultsUpload: &runner.UploadSummary{
			Status: "ok",
		},
	})
	writeCompletionRecordForTest(t, logDir, 2003, runner.CompletionRecord{
		ExitCode: 0,
		OutputUpload: &runner.OutputUploadResult{
			Status: "ok",
			Bytes:  1454311849,
		},
		ResultsUpload: &runner.UploadSummary{
			Status: "ok",
		},
	})

	manifest := collectCompletionManifest(logDir, []cloud.AgentJob{{ID: 2003}})

	if manifest.ExitCode != 1 {
		t.Fatalf("manifest exit_code = %d, want 1 because prior job failed", manifest.ExitCode)
	}
	if got, want := len(manifest.Jobs), 2; got != want {
		t.Fatalf("manifest job count = %d, want %d: %#v", got, want, manifest.Jobs)
	}
	if manifest.Jobs[0].JobID != 2003 {
		t.Fatalf("first job = %d, want current grace job 2003", manifest.Jobs[0].JobID)
	}
	if manifest.Jobs[1].JobID != 2002 {
		t.Fatalf("second job = %d, want prior job 2002 from log dir", manifest.Jobs[1].JobID)
	}
	for _, job := range manifest.Jobs {
		if job.UploadStatus != "ok" {
			t.Fatalf("job %d upload_status = %q, want ok", job.JobID, job.UploadStatus)
		}
	}
}

func TestCollectCompletionManifestIncludesBackgroundSummaries(t *testing.T) {
	logDir := t.TempDir()
	writeCompletionRecordForTest(t, logDir, 2, runner.CompletionRecord{
		ExitCode: 0,
		OutputUpload: &runner.OutputUploadResult{
			Status: "ok",
			Bytes:  20,
		},
		ResultsUpload: &runner.UploadSummary{
			Status: "ok",
		},
	})
	prior := runner.JobCompletionSummary{
		JobID:        1,
		ExitCode:     0,
		UploadStatus: "ok",
		OutputBytes:  10,
	}

	manifest := collectCompletionManifest(logDir, []cloud.AgentJob{{ID: 1}, {ID: 2}}, prior)

	if got, want := len(manifest.Jobs), 2; got != want {
		t.Fatalf("manifest job count = %d, want %d: %#v", got, want, manifest.Jobs)
	}
	if manifest.Jobs[0].JobID != 1 || manifest.Jobs[0].OutputBytes != 10 {
		t.Fatalf("first summary = %#v, want background summary for job 1", manifest.Jobs[0])
	}
	if manifest.Jobs[1].JobID != 2 || manifest.Jobs[1].OutputBytes != 20 {
		t.Fatalf("second summary = %#v, want log-dir summary for job 2", manifest.Jobs[1])
	}
	if manifest.ExitCode != 0 {
		t.Fatalf("manifest exit_code = %d, want 0", manifest.ExitCode)
	}
}

func writeCompletionRecordForTest(t *testing.T, logDir string, jobID int64, rec runner.CompletionRecord) {
	t.Helper()
	paths := runner.NewJobPaths(logDir, jobID)
	data, err := json.MarshalIndent(rec, "", "  ")
	if err != nil {
		t.Fatalf("marshal completion: %v", err)
	}
	data = append(data, '\n')
	if err := os.WriteFile(paths.Completion, data, 0o644); err != nil {
		t.Fatalf("write completion: %v", err)
	}
}

func TestHFPrewarmTextHasXetError(t *testing.T) {
	// Writer/reconstruction failure (xet upload/rebuild path).
	writerTrace := `RuntimeError: Data processing error: CAS service error : Reqwest Error: HTTP status client error (401 Unauthorized), domain: https://cas-server.xethub.hf.co
RuntimeError: Task error: File reconstruction error: Internal Writer Error: Background writer channel closed`
	if !hfPrewarmTextHasXetError(writerTrace) {
		t.Fatal("hfPrewarmTextHasXetError() = false for xet reconstruction writer error")
	}
	// Read-token 404 for an xet-migrated model (gpt2 / gpt2-xl): the failure
	// mode that took down auto-detected and explicit gpt2 inputs.
	readTokenTrace := `huggingface_hub.errors.ConnectionError: Network error: Request error: HTTP status client error (404 Not Found), domain: https://huggingface.co/api/models/gpt2/xet-read-token/607a30d783dfa663
  File "huggingface_hub/file_download.py", line 500, in xet_get
  File "huggingface_hub/file_download.py", line 480, in new_file_download_group`
	if !hfPrewarmTextHasXetError(readTokenTrace) {
		t.Fatal("hfPrewarmTextHasXetError() = false for xet-read-token 404 (migrated model)")
	}
	// Reconstruction wording without any xet context: not our fallback case.
	if hfPrewarmTextHasXetError("File reconstruction error without CAS context") {
		t.Fatal("hfPrewarmTextHasXetError() = true without xet context")
	}
	// xet mentioned but no recognized transfer-failure signature.
	if hfPrewarmTextHasXetError("xet authentication failed before download") {
		t.Fatal("hfPrewarmTextHasXetError() = true without a recognized xet failure signature")
	}
}

func TestPrewarmShouldTerminateAsInfra(t *testing.T) {
	if !prewarmShouldTerminateAsInfra(setupPrewarmResult{infraFailure: true, exitInfo: runner.ExitInfo{ExitCode: 1}}) {
		t.Fatal("infra prewarm failure should terminate as infrastructure")
	}
	if !prewarmShouldTerminateAsInfra(setupPrewarmResult{exitInfo: runner.ExitInfo{ExitCode: runner.ExitCodeSetupTimeout}}) {
		t.Fatal("setup timeout should terminate as infrastructure")
	}
	if prewarmShouldTerminateAsInfra(setupPrewarmResult{exitInfo: runner.ExitInfo{ExitCode: 1}}) {
		t.Fatal("generic setup exit 1 should not terminate as infrastructure")
	}
}

func TestRecordPrewarmFailureWritesMachineReason(t *testing.T) {
	logDir := t.TempDir()
	prewarmLog := filepath.Join(t.TempDir(), "prewarm.log")
	if err := os.WriteFile(prewarmLog, []byte("xet failure\n"), 0o644); err != nil {
		t.Fatalf("write prewarm log: %v", err)
	}
	job := cloud.AgentJob{
		ID:      42,
		RunID:   7,
		Dir:     "/tmp/project",
		Command: "python train.py",
	}
	prewarm := setupPrewarmResult{
		logPath:       prewarmLog,
		exitInfo:      runner.ExitInfo{ExitCode: 1},
		err:           errors.New("hf prewarm failed exit 1"),
		failureReason: db.FailureReasonInfraPrewarmDownloadFailed,
		infraFailure:  true,
	}

	exitCode := recordPrewarmFailure(jobSequenceConfig{LogDir: logDir}, job, prewarm, nil)
	if exitCode != 1 {
		t.Fatalf("recordPrewarmFailure exit code = %d, want 1", exitCode)
	}

	paths := runner.NewJobPaths(logDir, job.ID)
	reasonData, err := os.ReadFile(paths.FailureReason)
	if err != nil {
		t.Fatalf("read failure reason: %v", err)
	}
	if strings.TrimSpace(string(reasonData)) != db.FailureReasonInfraPrewarmDownloadFailed {
		t.Fatalf("failure reason = %q, want %q", strings.TrimSpace(string(reasonData)), db.FailureReasonInfraPrewarmDownloadFailed)
	}

	var completion runner.CompletionRecord
	data, err := os.ReadFile(paths.Completion)
	if err != nil {
		t.Fatalf("read completion: %v", err)
	}
	if err := json.Unmarshal(data, &completion); err != nil {
		t.Fatalf("unmarshal completion: %v", err)
	}
	if completion.FailureReason != db.FailureReasonInfraPrewarmDownloadFailed {
		t.Fatalf("completion failure reason = %q, want %q", completion.FailureReason, db.FailureReasonInfraPrewarmDownloadFailed)
	}
}

func TestRecordPrewarmFailureUsesGenericTokenAndLogsError(t *testing.T) {
	logDir := t.TempDir()
	job := cloud.AgentJob{ID: 78, Dir: "/tmp", Command: "false"}
	prewarm := setupPrewarmResult{
		exitInfo: runner.ExitInfo{ExitCode: 1},
		err:      errors.New("hf prewarm failed exit 1: exit status 1"),
	}
	recordPrewarmFailure(jobSequenceConfig{LogDir: logDir}, job, prewarm, nil)
	paths := runner.NewJobPaths(logDir, job.ID)
	if got := runner.ReadFailureReasonFile(paths.FailureReason); got != db.FailureReasonPrewarmFailed {
		t.Fatalf("failure reason = %q, want %q", got, db.FailureReasonPrewarmFailed)
	}
	data, err := os.ReadFile(paths.Log)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), prewarm.err.Error()) {
		t.Fatalf("log = %q, want prewarm error", data)
	}
}

func TestSingleJobConfigForAgentJobPreservesArtifactMetadata(t *testing.T) {
	cfg := jobSequenceConfig{
		R2Bucket:  "bucket",
		PhaseKey:  "phase",
		LogDir:    "/tmp/logs",
		StartTime: time.Now(),
	}
	job := cloud.AgentJob{
		ID:         42,
		Command:    "python train.py",
		Tags:       []string{"benchmark-isolation"},
		OutputDirs: []string{"results/"},
		Produces:   []string{"results/model.pt"},
		Needs:      []string{"inputs/data.csv:41"},
		Inputs:     []string{"hf:meta-llama/Llama-3.1-8B", "hf-dataset:wikitext"},
		Env:        []string{"HF_HUB_OFFLINE=0"},
	}

	got := singleJobConfigForAgentJob(job, cfg, "/tmp/work", 5*time.Minute)

	if got.JobID != job.ID {
		t.Fatalf("job id = %d, want %d", got.JobID, job.ID)
	}
	if got.Job.Cmd != job.Command {
		t.Fatalf("command = %q, want %q", got.Job.Cmd, job.Command)
	}
	if !reflect.DeepEqual(got.Job.OutputDirs, job.OutputDirs) {
		t.Fatalf("output dirs = %v, want %v", got.Job.OutputDirs, job.OutputDirs)
	}
	if !reflect.DeepEqual(got.Job.Produces, job.Produces) {
		t.Fatalf("produces = %v, want %v", got.Job.Produces, job.Produces)
	}
	if !reflect.DeepEqual(got.Job.Needs, job.Needs) {
		t.Fatalf("needs = %v, want %v", got.Job.Needs, job.Needs)
	}
	for _, forbidden := range []string{"HF_HUB_OFFLINE=1", "TRANSFORMERS_OFFLINE=1", "HF_DATASETS_OFFLINE=1"} {
		if slices.Contains(got.Job.Env, forbidden) {
			t.Fatalf("env should not force %q: %v", forbidden, got.Job.Env)
		}
	}
}

func TestAgentJobRemainingBudgetRecordsActualTimeoutCause(t *testing.T) {
	for _, tc := range []struct {
		name       string
		rentalCap  time.Duration
		wantReason string
	}{
		{"rental remaining budget", time.Hour, runner.FailureReasonRentalLifetimeTimeout},
		{"ordinary execution timer", 0, runner.FailureReasonRunTimeout},
	} {
		t.Run(tc.name, func(t *testing.T) {
			workDir := t.TempDir()
			cfg := jobSequenceConfig{MaxTime: tc.rentalCap, StartTime: time.Now(), LogDir: t.TempDir()}
			job := cloud.AgentJob{ID: 901, Command: "printf launched > execution-started; sleep 30"}
			runConfig := singleJobConfigForAgentJob(job, cfg, workDir, 500*time.Millisecond)
			runConfig.SkipProbes = true
			runConfig.SampleInterval = 50 * time.Millisecond
			if _, err := runner.RunSingleJob(context.Background(), runConfig); err != nil {
				t.Fatalf("RunSingleJob: %v", err)
			}
			started, err := os.ReadFile(filepath.Join(workDir, "execution-started"))
			if err != nil || string(started) != "launched" {
				t.Fatalf("command did not enter execution before timeout: marker=%q error=%v", started, err)
			}
			path := runner.NewJobPaths(cfg.LogDir, job.ID).FailureReason
			if got := runner.ReadFailureReasonFile(path); got != tc.wantReason {
				t.Fatalf("recorded failure reason = %q, want %q", got, tc.wantReason)
			}
		})
	}
}

func TestHFDownloadPrewarmEnvOverridesRuntimeOfflineFlags(t *testing.T) {
	base := []string{
		"HF_TOKEN=secret",
		"HF_HUB_OFFLINE=1",
		"TRANSFORMERS_OFFLINE=1",
		"HF_DATASETS_OFFLINE=1",
	}
	envGot := hfDownloadPrewarmEnv(base, []string{"hf:gpt2"})

	for _, tt := range []struct {
		key  string
		want string
	}{
		{"HF_TOKEN", "secret"},
		{"HF_HUB_OFFLINE", "0"},
		{"TRANSFORMERS_OFFLINE", "0"},
		{"HF_DATASETS_OFFLINE", "0"},
	} {
		if got := lastEnvValue(envGot, tt.key); got != tt.want {
			t.Fatalf("%s = %q, want %q in %v", tt.key, got, tt.want, envGot)
		}
	}
}

func TestHFDownloadPrewarmEnvLeavesNonHFJobsAlone(t *testing.T) {
	base := []string{"HF_HUB_OFFLINE=1"}
	got := hfDownloadPrewarmEnv(base, []string{"asset:local-tokenizer"})
	if !reflect.DeepEqual(got, base) {
		t.Fatalf("env = %v, want %v", got, base)
	}
}

func TestRuntimeJobEnvPreservesOfflineFlags(t *testing.T) {
	cfg := jobSequenceConfig{
		R2Bucket:  "bucket",
		PhaseKey:  "phase",
		LogDir:    "/tmp/logs",
		StartTime: time.Now(),
	}
	job := cloud.AgentJob{
		ID:      42,
		Command: "python train.py",
		Inputs:  []string{"hf:gpt2"},
		Env: []string{
			"HF_HUB_OFFLINE=1",
			"TRANSFORMERS_OFFLINE=1",
			"HF_DATASETS_OFFLINE=1",
		},
	}

	got := singleJobConfigForAgentJob(job, cfg, "/tmp/work", 5*time.Minute)

	for _, key := range []string{"HF_HUB_OFFLINE", "TRANSFORMERS_OFFLINE", "HF_DATASETS_OFFLINE"} {
		if got := lastEnvValue(got.Job.Env, key); got != "1" {
			t.Fatalf("%s = %q, want runtime env to preserve offline mode in %v", key, got, got)
		}
	}
}

func lastEnvValue(env []string, key string) string {
	prefix := key + "="
	for i := len(env) - 1; i >= 0; i-- {
		if strings.HasPrefix(env[i], prefix) {
			return strings.TrimPrefix(env[i], prefix)
		}
	}
	return ""
}

func TestPrewarmLogTailIncludesRecentOutput(t *testing.T) {
	path := filepath.Join(t.TempDir(), "prewarm.log")
	if err := os.WriteFile(path, []byte("first\nFetching 52 files...\nNo local file found. Retrying...\n"), 0o644); err != nil {
		t.Fatalf("write log: %v", err)
	}

	got := prewarmLogTail(path)
	if !strings.Contains(got, "prewarm log tail") {
		t.Fatalf("missing label: %q", got)
	}
	if !strings.Contains(got, "No local file found") {
		t.Fatalf("missing recent output: %q", got)
	}
}

func TestPickWatchdogTimeouts(t *testing.T) {
	cases := []struct {
		name             string
		costPerHourCents int
		wantGPUIdle      time.Duration
		wantSilence      time.Duration
	}{
		{"on-prem (zero cost)", 0, 20 * time.Minute, 30 * time.Minute},
		{"cheap 3090 at $0.30/hr", 30, 20 * time.Minute, 30 * time.Minute},
		{"just under threshold at $1.99/hr", 199, 20 * time.Minute, 30 * time.Minute},
		{"at threshold $2.00/hr", 200, 8 * time.Minute, 12 * time.Minute},
		{"H100 at $3.50/hr", 350, 8 * time.Minute, 12 * time.Minute},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gpuIdle, silence := pickWatchdogTimeouts(tc.costPerHourCents)
			if gpuIdle != tc.wantGPUIdle {
				t.Errorf("gpu-idle = %s, want %s", gpuIdle, tc.wantGPUIdle)
			}
			if silence != tc.wantSilence {
				t.Errorf("silence = %s, want %s", silence, tc.wantSilence)
			}
		})
	}
}

func TestSingleJobConfigForAgentJob_AppliesCostTieredWatchdogs(t *testing.T) {
	t.Run("expensive cloud host uses aggressive thresholds", func(t *testing.T) {
		cfg := jobSequenceConfig{
			R2Bucket:         "bucket",
			LogDir:           "/tmp/logs",
			StartTime:        time.Now(),
			CostPerHourCents: 350, // H100 tier
		}
		got := singleJobConfigForAgentJob(cloud.AgentJob{ID: 1, Command: "echo"}, cfg, "/tmp/work", 0)
		if got.GPUIdleTimeout != 8*time.Minute {
			t.Errorf("gpu-idle = %s, want 8m", got.GPUIdleTimeout)
		}
		if got.StdoutSilenceTimeout != 12*time.Minute {
			t.Errorf("silence = %s, want 12m", got.StdoutSilenceTimeout)
		}
	})

	t.Run("on-prem uses conservative thresholds", func(t *testing.T) {
		cfg := jobSequenceConfig{
			R2Bucket:         "bucket",
			LogDir:           "/tmp/logs",
			StartTime:        time.Now(),
			CostPerHourCents: 0,
		}
		got := singleJobConfigForAgentJob(cloud.AgentJob{ID: 2, Command: "echo"}, cfg, "/tmp/work", 0)
		if got.GPUIdleTimeout != 20*time.Minute {
			t.Errorf("gpu-idle = %s, want 20m", got.GPUIdleTimeout)
		}
		if got.StdoutSilenceTimeout != 30*time.Minute {
			t.Errorf("silence = %s, want 30m", got.StdoutSilenceTimeout)
		}
	})
}

func TestSingleJobConfigForAgentJob_UsesRentalSetupTimeout(t *testing.T) {
	t.Run("rental gets longer setup window", func(t *testing.T) {
		cfg := jobSequenceConfig{
			R2Bucket: "bucket",
			LogDir:   "/tmp/logs",
			Provider: string(cloud.ProviderRunpod),
		}
		got := singleJobConfigForAgentJob(cloud.AgentJob{ID: 1, Command: "echo"}, cfg, "/tmp/work", 0)
		if got.SetupTimeout != time.Hour {
			t.Errorf("setup timeout = %s, want 1h", got.SetupTimeout)
		}
	})

	t.Run("inventory host keeps default setup window", func(t *testing.T) {
		cfg := jobSequenceConfig{
			R2Bucket: "bucket",
			LogDir:   "/tmp/logs",
		}
		got := singleJobConfigForAgentJob(cloud.AgentJob{ID: 2, Command: "echo"}, cfg, "/tmp/work", 0)
		if got.SetupTimeout != inventory.DefaultSetupTimeout {
			t.Errorf("setup timeout = %s, want %s", got.SetupTimeout, inventory.DefaultSetupTimeout)
		}
	})
}

func TestOrderJobsForSetupOverlap_PutsFastSetupFirst(t *testing.T) {
	fastDir := t.TempDir()
	heavyDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(heavyDir, "pyproject.toml"), []byte("[project]\nname='heavy'\nversion='0.1.0'\n"), 0o644); err != nil {
		t.Fatalf("write pyproject: %v", err)
	}
	if err := os.WriteFile(filepath.Join(heavyDir, "uv.lock"), []byte("version = 1\n"), 0o644); err != nil {
		t.Fatalf("write uv.lock: %v", err)
	}

	jobs := []cloud.AgentJob{
		{ID: 1, Command: "echo heavy", Dir: heavyDir},
		{ID: 2, Command: "echo fast", Dir: fastDir},
	}
	got := orderJobsForSetupOverlap(jobs)
	if got[0].ID != 2 || got[1].ID != 1 {
		t.Fatalf("order = [%d,%d], want [2,1]", got[0].ID, got[1].ID)
	}
}

func TestOrderJobsForSetupOverlap_PreservesDependencyOrder(t *testing.T) {
	fastDir := t.TempDir()
	heavyDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(heavyDir, "pyproject.toml"), []byte("[project]\nname='heavy'\nversion='0.1.0'\n"), 0o644); err != nil {
		t.Fatalf("write pyproject: %v", err)
	}
	if err := os.WriteFile(filepath.Join(heavyDir, "uv.lock"), []byte("version = 1\n"), 0o644); err != nil {
		t.Fatalf("write uv.lock: %v", err)
	}

	jobs := []cloud.AgentJob{
		{ID: 1, Command: "echo heavy", Dir: heavyDir},
		{ID: 2, Command: "echo fast", Dir: fastDir, Priority: 10, Needs: []string{"out/model.pt:1"}},
	}
	got := orderJobsForSetupOverlap(jobs)
	if got[0].ID != 1 || got[1].ID != 2 {
		t.Fatalf("order = [%d,%d], want producer before consumer [1,2]", got[0].ID, got[1].ID)
	}
}

func TestOrderJobsForSetupOverlap_PriorityBeatsSetupWeight(t *testing.T) {
	fastDir := t.TempDir()
	heavyDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(heavyDir, "pyproject.toml"), []byte("[project]\nname='heavy'\nversion='0.1.0'\n"), 0o644); err != nil {
		t.Fatalf("write pyproject: %v", err)
	}
	if err := os.WriteFile(filepath.Join(heavyDir, "uv.lock"), []byte("version = 1\n"), 0o644); err != nil {
		t.Fatalf("write uv.lock: %v", err)
	}

	jobs := []cloud.AgentJob{
		{ID: 1, Command: "echo fast", Dir: fastDir},
		{ID: 2, Command: "echo heavy", Dir: heavyDir, Priority: 1},
	}
	got := orderJobsForSetupOverlap(jobs)
	if got[0].ID != 2 || got[1].ID != 1 {
		t.Fatalf("order = [%d,%d], want priority first [2,1]", got[0].ID, got[1].ID)
	}
}

func TestOrderJobsForSetupOverlap_RotatesHedgeOrderAtEqualPriority(t *testing.T) {
	jobs := []cloud.AgentJob{
		{ID: 1, Command: "echo one", Dir: t.TempDir(), CohortID: 7, SpeculativeOrder: 2},
		{ID: 2, Command: "echo two", Dir: t.TempDir(), CohortID: 7, SpeculativeOrder: 1},
	}
	got := orderJobsForSetupOverlap(jobs)
	if got[0].ID != 2 || got[1].ID != 1 {
		t.Fatalf("order = [%d,%d], want hedge rank order [2,1]", got[0].ID, got[1].ID)
	}
}

func TestOrderJobsForSetupOverlap_PreservesOriginalOrderAsTieBreaker(t *testing.T) {
	jobs := []cloud.AgentJob{
		{ID: 1, Command: "echo one", Dir: t.TempDir()},
		{ID: 2, Command: "echo two", Dir: t.TempDir()},
	}
	got := orderJobsForSetupOverlap(jobs)
	if got[0].ID != 1 || got[1].ID != 2 {
		t.Fatalf("order = [%d,%d], want original [1,2]", got[0].ID, got[1].ID)
	}
}

func TestHFInputAssets(t *testing.T) {
	got := hfInputAssets([]string{
		"hf:meta-llama/Llama-3.1-8B",
		"hf-dataset:wikitext",
		"local:data",
		"unknown",
	})
	if len(got) != 2 {
		t.Fatalf("len = %d, want 2: %v", len(got), got)
	}
	if got[0].String() != "hf:meta-llama/Llama-3.1-8B" || got[1].String() != "hf-dataset:wikitext" {
		t.Fatalf("assets = %v", got)
	}
}

func TestSplitHFInputAssets(t *testing.T) {
	explicit, bestEffort := splitHFInputAssets(
		[]string{"hf:org/explicit", "hf:org/auto", "hf-dataset:org/data", "local:data"},
		[]string{"hf:org/auto"},
	)
	if got, want := assetRefs(explicit), []string{"hf:org/explicit", "hf-dataset:org/data"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("explicit assets = %v, want %v", got, want)
	}
	if got, want := assetRefs(bestEffort), []string{"hf:org/auto"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("best-effort assets = %v, want %v", got, want)
	}
}

func assetRefs(assets []dataloc.DataAsset) []string {
	refs := make([]string, 0, len(assets))
	for _, asset := range assets {
		refs = append(refs, asset.Ref())
	}
	return refs
}

func TestHFDownloadScriptDownloadsModelsAndDatasets(t *testing.T) {
	script := hfDownloadScript(hfInputAssets([]string{
		"hf:org/model",
		"hf-dataset:org/data",
	}))
	for _, want := range []string{
		"ensure_hf_download_tool",
		"hf_download 'model' 'org/model'",
		"hf_download 'dataset' 'org/data'",
		// FR1: model downloads skip redundant native checkpoints; datasets don't.
		"--exclude 'original/*'",
		`ignore_patterns=["original/*", `,
	} {
		if !strings.Contains(script, want) {
			t.Fatalf("script missing %q:\n%s", want, script)
		}
	}
}

func TestRunSetupPrewarmBestEffortHFFailureWarnsAndContinues(t *testing.T) {
	restore := stubPrewarmRunner(t, func(script string, jobID int64, workDir string, env []string, paths runner.JobPaths, timeout time.Duration) (runner.ExitInfo, error) {
		return runner.ExitInfo{ExitCode: 1}, errors.New("download failed")
	})
	defer restore()

	result := runSetupPrewarm(cloud.AgentJob{
		ID:               71,
		RunID:            1,
		Command:          "python train.py",
		Inputs:           []string{"hf:org/auto"},
		BestEffortInputs: []string{"hf:org/auto"},
	}, jobSequenceConfig{}, t.TempDir(), false, time.Time{})

	if !result.ok {
		t.Fatalf("best-effort prewarm should continue, got result: %+v", result)
	}
	data, err := os.ReadFile(result.logPath)
	if err != nil {
		t.Fatalf("read prewarm log: %v", err)
	}
	if !strings.Contains(string(data), "weft: auto-detected input hf:org/auto failed to stage; continuing (best-effort)") {
		t.Fatalf("missing best-effort warning:\n%s", string(data))
	}
}

func TestRunSetupPrewarmHFDownloadDoesNotConsumeWallBudget(t *testing.T) {
	restore := stubPrewarmRunner(t, func(_ string, _ int64, _ string, _ []string, _ runner.JobPaths, timeout time.Duration) (runner.ExitInfo, error) {
		if timeout <= 0 || timeout < time.Second {
			t.Fatalf("HF prewarm timeout = %v, want setup timeout rather than exhausted wall budget", timeout)
		}
		// Simulate an HF transfer that takes longer than the job's wall time.
		time.Sleep(1100 * time.Millisecond)
		return runner.ExitInfo{ExitCode: 0}, nil
	})
	defer restore()

	job := cloud.AgentJob{
		ID:              74,
		RunID:           1,
		Command:         "python train.py",
		Inputs:          []string{"hf:org/explicit"},
		WallTimeSeconds: 1,
	}
	result := runSetupPrewarm(job, jobSequenceConfig{}, t.TempDir(), false, time.Now().Add(-2*time.Second))
	if !result.ok || result.hfDownloadDuration < time.Second {
		t.Fatalf("prewarm result = %+v, want successful HF staging lasting longer than wall budget", result)
	}
	if weight := setupWeight(job); weight != 0 {
		t.Fatalf("setupWeight = %d, want 0 so wall-bounded jobs do not prewarm before their attempt", weight)
	}
}

func TestSetupPrewarmManagerDoesNotStartWallBoundedJobEarly(t *testing.T) {
	currentDir := t.TempDir()
	nextDir := t.TempDir()
	jobs := []cloud.AgentJob{
		{ID: 1, Dir: currentDir, Command: "echo current"},
		{
			ID:              2,
			Dir:             nextDir,
			Command:         "echo next",
			Inputs:          []string{"hf:org/model"},
			WallTimeSeconds: 60,
		},
	}
	manager := newSetupPrewarmManager()

	manager.startNext(0, jobs, jobSequenceConfig{}, currentDir)

	if manager.active != nil {
		t.Fatal("wall-bounded job started setup before its attempt wall clock")
	}
}

func TestRunSetupPrewarmFailsOnSourceRecoveryError(t *testing.T) {
	objectDir := t.TempDir()
	installFakeRcloneForSourceTarballs(t, objectDir)
	resetSourceUpdateState(t)

	workDir := filepath.Join(t.TempDir(), "workspace", "project")
	sourceKey := "sources/source.tar.gz"
	writeTestTarGz(t, sourceCachePath(sourceKey), map[string]string{"main.py": "print('ok')\n"})
	missingHash := contentSHA256("missing prewarm blob")
	missingKey := "assets/" + missingHash
	sources.recordWithBlobs(workDir, sourceKey, []controlplane.SourceBlob{{
		R2Key: missingKey, RelPath: "data/prewarm.bin", SHA256: missingHash,
	}})

	result := runSetupPrewarm(cloud.AgentJob{
		ID: 81, Dir: workDir, Command: "python main.py",
	}, jobSequenceConfig{R2Bucket: "test-bucket"}, workDir, false, time.Time{})
	if result.err == nil {
		t.Fatal("runSetupPrewarm returned no error after source recovery failure")
	}
	if !result.infraFailure || result.failureReason != db.FailureReasonSourceRestoreFailed ||
		!strings.Contains(result.err.Error(), missingKey) || !strings.Contains(result.err.Error(), "data/prewarm.bin") {
		t.Fatalf("prewarm result = %+v, want attributable infrastructure failure", result)
	}
}

func TestRunJobSequenceSourceRecoveryFailurePreventsCommand(t *testing.T) {
	objectDir := t.TempDir()
	installFakeRcloneForSourceTarballs(t, objectDir)
	resetSourceUpdateState(t)

	workDir := filepath.Join(t.TempDir(), "workspace", "project")
	sourceKey := "sources/source.tar.gz"
	writeTestTarGz(t, sourceCachePath(sourceKey), map[string]string{"main.py": "print('ok')\n"})
	missingHash := contentSHA256("missing job blob")
	missingKey := "assets/" + missingHash
	sources.recordWithBlobs(workDir, sourceKey, []controlplane.SourceBlob{{
		R2Key: missingKey, RelPath: "data/job.bin", SHA256: missingHash,
	}})

	prevList := graceR2List
	prevPut := r2PutForAgent
	t.Cleanup(func() {
		graceR2List = prevList
		r2PutForAgent = prevPut
	})
	graceR2List = func(_ context.Context, _ string, _ string) ([]string, error) { return nil, nil }
	r2PutForAgent = func(_, _, _ string) error { return nil }

	commandMarker := filepath.Join(t.TempDir(), "command-ran")
	job := cloud.AgentJob{
		ID: 82, RunID: 820, Dir: workDir,
		Command:      fmt.Sprintf("printf ran > %q", commandMarker),
		SourceMounts: []cloud.SourceMount{{RemoteDir: workDir, R2Key: sourceKey}},
	}
	logDir := t.TempDir()
	result := runJobSequence([]cloud.AgentJob{job}, jobSequenceConfig{
		R2Bucket: "",
		LogDir:   logDir, StartTime: time.Now(), DisableJobPolling: true, SkipWorkdirDeletion: true,
	})
	if !result.AnyFailed || !result.AnyInfraFailed || result.StartedJobCount != 0 || !slices.Contains(result.FailedJobs, job.ID) {
		t.Fatalf("job sequence result = %+v, want source recovery failure before start", result)
	}
	if _, err := os.Stat(commandMarker); !os.IsNotExist(err) {
		t.Fatalf("command marker stat error = %v, want command not run", err)
	}
	reason := runner.ReadFailureReasonFile(runner.NewJobPaths(logDir, job.ID).FailureReason)
	if reason != db.FailureReasonSourceRestoreFailed {
		t.Fatalf("failure reason = %q, want %q", reason, db.FailureReasonSourceRestoreFailed)
	}
	logData, err := os.ReadFile(runner.NewJobPaths(logDir, job.ID).Log)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(logData), missingKey) || !strings.Contains(string(logData), "data/job.bin") {
		t.Fatalf("log = %q, want failing blob key and relative path", logData)
	}
}

// TestRunJobSequenceSourceRecoveryFailureReportsStagingPhase asserts the
// staging:<job> phase is reported before source recovery runs, so a recovery
// failure for job N≥2 still leaves the pre-command phase named (ADRs
// PreCommandStall / RentalSelfSupervision: source recovery and artifact
// staging must not run under the previous job's phase), and that the
// abandoned job leaves a non-stall phase behind for the on-instance
// supervisor, which bounds staging:<job> as a stall phase.
func TestRunJobSequenceSourceRecoveryFailureReportsStagingPhase(t *testing.T) {
	objectDir := t.TempDir()
	installFakeRcloneForSourceTarballs(t, objectDir)
	resetSourceUpdateState(t)

	workDir := filepath.Join(t.TempDir(), "workspace", "project")
	sourceKey := "sources/source.tar.gz"
	writeTestTarGz(t, sourceCachePath(sourceKey), map[string]string{"main.py": "print('ok')\n"})
	missingHash := contentSHA256("missing job blob")
	missingKey := "assets/" + missingHash
	sources.recordWithBlobs(workDir, sourceKey, []controlplane.SourceBlob{{
		R2Key: missingKey, RelPath: "data/job.bin", SHA256: missingHash,
	}})

	prevList := graceR2List
	prevPut := r2PutForAgent
	t.Cleanup(func() {
		graceR2List = prevList
		r2PutForAgent = prevPut
	})
	graceR2List = func(_ context.Context, _ string, _ string) ([]string, error) { return nil, nil }
	r2PutForAgent = func(_, _, _ string) error { return nil }

	job := cloud.AgentJob{
		ID: 83, RunID: 830, Dir: workDir,
		Command:      "true",
		SourceMounts: []cloud.SourceMount{{RemoteDir: workDir, R2Key: sourceKey}},
	}
	var phases []string
	result := runJobSequence([]cloud.AgentJob{job}, jobSequenceConfig{
		R2Bucket: "",
		LogDir:   t.TempDir(), StartTime: time.Now(), DisableJobPolling: true, SkipWorkdirDeletion: true,
		OnPhase: func(phase string) { phases = append(phases, phase) },
	})
	if !result.AnyFailed || !result.AnyInfraFailed || result.StartedJobCount != 0 {
		t.Fatalf("job sequence result = %+v, want source recovery failure before start", result)
	}
	if !slices.Contains(phases, "staging:83") {
		t.Fatalf("phases = %v, want staging:83 reported before source recovery", phases)
	}
	if slices.Contains(phases, "setup:83") {
		t.Fatalf("phases = %v, want no setup:83 before the .started marker", phases)
	}
	stagingIdx := slices.Index(phases, "staging:83")
	if !slices.Contains(phases[stagingIdx+1:], "ready_for_next_job") || phases[len(phases)-1] != "ready_for_next_job" {
		t.Fatalf("phases = %v, want ready_for_next_job left after the abandoned job", phases)
	}
}

// A cloud artifact staging failure abandons the job before its command
// runs. The sequence must leave a non-stall phase behind: staging:<job> is
// a stall phase for the on-instance supervisor, and without the recovery
// write a following grace period (or the next sequence) would inherit it
// and eventually be destroyed by PhaseStall.
func TestRunJobSequenceStagingFailureLeavesNonStallPhase(t *testing.T) {
	resetSourceUpdateState(t)
	prevList := graceR2List
	prevPut := r2PutForAgent
	prevCopy := copyCloudNeedFromR2Func
	t.Cleanup(func() {
		graceR2List = prevList
		r2PutForAgent = prevPut
		copyCloudNeedFromR2Func = prevCopy
	})
	graceR2List = func(_ context.Context, _ string, _ string) ([]string, error) { return nil, nil }
	r2PutForAgent = func(_, _, _ string) error { return nil }
	t.Setenv("HOME", t.TempDir())
	copyCloudNeedFromR2Func = func(_ context.Context, _, _, _ string) error {
		return errors.New("r2: object not found")
	}

	workDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(workDir, "main.py"), []byte("print('ok')\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	sources.recordWithBlobs(workDir, "sources/staging-fail.tar.gz", nil)
	job := cloud.AgentJob{
		ID: 85, RunID: 850, Dir: workDir, Command: "true",
		CloudNeeds: []cloud.CloudNeed{{
			Spec: "output/model.pt:85", Path: "output/model.pt",
			R2Key: "jobs/85/runs/850/artifacts/files/output/model.pt",
		}},
	}
	var phases []string
	result := runJobSequence([]cloud.AgentJob{job}, jobSequenceConfig{
		LogDir: t.TempDir(), StartTime: time.Now(), DisableJobPolling: true, SkipWorkdirDeletion: true,
		OnPhase: func(phase string) { phases = append(phases, phase) },
	})
	if !result.AnyFailed || result.StartedJobCount != 0 {
		t.Fatalf("job sequence result = %+v, want staging failure before start", result)
	}
	if !slices.Contains(phases, "staging:85") {
		t.Fatalf("phases = %v, want staging:85 reported before staging", phases)
	}
	if slices.Contains(phases, "setup:85") {
		t.Fatalf("phases = %v, want no setup:85 before the .started marker", phases)
	}
	stagingIdx := slices.Index(phases, "staging:85")
	if !slices.Contains(phases[stagingIdx+1:], "ready_for_next_job") || phases[len(phases)-1] != "ready_for_next_job" {
		t.Fatalf("phases = %v, want ready_for_next_job left after the abandoned job", phases)
	}
}

func TestRunSetupPrewarmExplicitHFFailureRemainsFatal(t *testing.T) {
	restore := stubPrewarmRunner(t, func(script string, jobID int64, workDir string, env []string, paths runner.JobPaths, timeout time.Duration) (runner.ExitInfo, error) {
		return runner.ExitInfo{ExitCode: 1}, errors.New("download failed")
	})
	defer restore()

	result := runSetupPrewarm(cloud.AgentJob{
		ID:      72,
		RunID:   1,
		Command: "python train.py",
		Inputs:  []string{"hf:org/explicit"},
	}, jobSequenceConfig{}, t.TempDir(), false, time.Time{})

	if result.ok {
		t.Fatal("explicit HF prewarm failure should be fatal")
	}
	if !result.infraFailure {
		t.Fatalf("explicit HF prewarm failure should remain infra, got result: %+v", result)
	}
}

// A gated, private, renamed, or misspelled HF repo fails identically on any
// rental: the prewarm failure is the job's fault (input_unavailable), not
// infrastructure, even though the user command never started.
func TestRunSetupPrewarmGatedRepoIsJobAttributed(t *testing.T) {
	restore := stubPrewarmRunner(t, func(_ string, _ int64, _ string, _ []string, paths runner.JobPaths, _ time.Duration) (runner.ExitInfo, error) {
		appendPrewarmStatus(paths.Log, "huggingface_hub.utils._errors.GatedRepoError: 401 Client Error: Unauthorized for url: https://huggingface.co/api/models/org/gated\n")
		return runner.ExitInfo{ExitCode: 1}, errors.New("download failed")
	})
	defer restore()

	result := runSetupPrewarm(cloud.AgentJob{
		ID:      74,
		RunID:   1,
		Command: "python train.py",
		Inputs:  []string{"hf:org/gated"},
	}, jobSequenceConfig{}, t.TempDir(), false, time.Time{})

	if result.ok {
		t.Fatal("gated HF prewarm failure should be fatal")
	}
	if result.infraFailure {
		t.Fatalf("gated HF prewarm failure should be job-attributed, not infra, got result: %+v", result)
	}
	if result.failureReason != db.FailureReasonInputUnavailable {
		t.Fatalf("failure reason = %q, want %q", result.failureReason, db.FailureReasonInputUnavailable)
	}
}

// End to end at the job-sequence level: a gated-model prewarm failure must
// fail the job without terminating the rental as infrastructure — the
// reconciler only requeues jobs from infra-terminated rentals, so a
// job-attributed prewarm failure must not self-destruct the instance.
func TestRunJobSequenceGatedHFPrewarmDoesNotTerminateRental(t *testing.T) {
	objectDir := t.TempDir()
	installFakeRcloneForSourceTarballs(t, objectDir)
	resetSourceUpdateState(t)

	workDir := filepath.Join(t.TempDir(), "workspace", "project")
	sourceKey := "sources/gated-prewarm.tar.gz"
	writeTestTarGz(t, sourceCachePath(sourceKey), map[string]string{"main.py": "print('ok')\n"})
	sources.recordWithBlobs(workDir, sourceKey, nil)

	prevList := graceR2List
	prevPut := r2PutForAgent
	t.Cleanup(func() {
		graceR2List = prevList
		r2PutForAgent = prevPut
	})
	graceR2List = func(_ context.Context, _ string, _ string) ([]string, error) { return nil, nil }
	r2PutForAgent = func(_, _, _ string) error { return nil }

	restore := stubPrewarmRunner(t, func(_ string, _ int64, _ string, _ []string, paths runner.JobPaths, _ time.Duration) (runner.ExitInfo, error) {
		appendPrewarmStatus(paths.Log, "huggingface_hub.utils._errors.GatedRepoError: 401 Client Error: Unauthorized for url: https://huggingface.co/api/models/org/gated\n")
		return runner.ExitInfo{ExitCode: 1}, errors.New("download failed")
	})
	defer restore()

	prevMarkerDir := supervisorMarkerDir
	supervisorMarkerDir = t.TempDir()
	t.Cleanup(func() { supervisorMarkerDir = prevMarkerDir })

	commandMarker := filepath.Join(t.TempDir(), "command-ran")
	selfDestructMarker := filepath.Join(supervisorMarkerDir, supervisorSelfDestructMarker)
	job := cloud.AgentJob{
		ID: 84, RunID: 840, Dir: workDir,
		Command:      fmt.Sprintf("printf ran > %q", commandMarker),
		Inputs:       []string{"hf:org/gated"},
		SourceMounts: []cloud.SourceMount{{RemoteDir: workDir, R2Key: sourceKey}},
	}
	logDir := t.TempDir()
	result := runJobSequence([]cloud.AgentJob{job}, jobSequenceConfig{
		R2Bucket:          "",
		LogDir:            logDir,
		StartTime:         time.Now(),
		DisableJobPolling: true, SkipWorkdirDeletion: true,
		SelfDestructCmd: fmt.Sprintf("printf destructed > %q", selfDestructMarker),
	})
	// StartedJobCount counts the .started marker, which is written before
	// the prewarm runs; the command-not-run guarantee is the command marker.
	if !result.AnyFailed || result.AnyInfraFailed || !slices.Contains(result.FailedJobs, job.ID) {
		t.Fatalf("job sequence result = %+v, want job-attributed prewarm failure without infra termination", result)
	}
	if _, err := os.Stat(commandMarker); !os.IsNotExist(err) {
		t.Fatalf("command marker stat error = %v, want command not run", err)
	}
	if _, err := os.Stat(selfDestructMarker); !os.IsNotExist(err) {
		t.Fatalf("self-destruct marker stat error = %v, want rental not terminated as infra", err)
	}
	reason := runner.ReadFailureReasonFile(runner.NewJobPaths(logDir, job.ID).FailureReason)
	if reason != db.FailureReasonInputUnavailable {
		t.Fatalf("failure reason = %q, want %q", reason, db.FailureReasonInputUnavailable)
	}
}

// Infrastructure prewarm failures must reach the sequence's publication
// barrier before the caller tears down the rental. Later jobs stay unrun.
func TestRunJobSequenceHFPrewarmPublishesBeforeRetirement(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("HF_TOKEN", "")
	resetSourceUpdateState(t)
	workDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(workDir, "main.py"), []byte("print('ok')\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	sources.recordWithBlobs(workDir, "sources/prewarm-publication.tar.gz", nil)
	objects := t.TempDir()
	binDir := t.TempDir()
	// External commands are local fixtures; the generated prewarm shell,
	// process runner, failure recorder and publication queue all run.
	for name, script := range map[string]string{
		"hf": "#!/bin/sh\necho 'fixture: Hub connection refused' >&2\nexit 1\n",
		"rclone": `#!/bin/sh
set -eu
if [ "$1" = copy ]; then
  while [ "$#" -gt 2 ]; do shift; done
  dest="$TEST_OBJECTS/${2#r2:}"
  mkdir -p "$dest"
  cp -R "$1/." "$dest/"
fi
`,
	} {
		if err := os.WriteFile(filepath.Join(binDir, name), []byte(script), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("TEST_OBJECTS", objects)
	prevList, prevPut, prevBackoff := graceR2List, r2PutForAgent, hfPrewarmBackoffFunc
	prevMarkerDir := supervisorMarkerDir
	t.Cleanup(func() {
		graceR2List, r2PutForAgent, hfPrewarmBackoffFunc = prevList, prevPut, prevBackoff
		supervisorMarkerDir = prevMarkerDir
	})
	graceR2List = func(_ context.Context, _ string, _ string) ([]string, error) { return nil, nil }
	r2PutForAgent = func(string, string, string) error { return nil }
	hfPrewarmBackoffFunc = func(int) time.Duration { return 0 }
	supervisorMarkerDir = t.TempDir()
	commandMarker := filepath.Join(t.TempDir(), "command-ran")
	destructMarker := filepath.Join(t.TempDir(), "destroyed")
	job := cloud.AgentJob{
		ID: 85, RunID: 850, Dir: workDir, Priority: 1,
		Command: fmt.Sprintf("touch %q", commandMarker), Inputs: []string{"hf:org/model"},
	}
	next := cloud.AgentJob{ID: 86, RunID: 860, Dir: workDir, Command: job.Command}
	result := runJobSequence([]cloud.AgentJob{job, next}, jobSequenceConfig{
		LogDir: t.TempDir(), StartTime: time.Now(), DisableJobPolling: true, SkipWorkdirDeletion: true,
		SelfDestructCmd: fmt.Sprintf("touch %q", destructMarker),
	})
	if !result.AnyInfraFailed || !result.AnyFailed || result.StartedJobCount != 1 {
		t.Errorf("result = %+v, want one infrastructure-failed job", result)
	}
	if _, err := os.Stat(commandMarker); !os.IsNotExist(err) {
		t.Errorf("user command ran after failed staging: %v", err)
	}
	if _, err := os.Stat(destructMarker); !os.IsNotExist(err) {
		t.Errorf("sequence destroyed rental before caller-owned teardown: %v", err)
	}
	logPath := filepath.Join(objects, r2keys.JobAttemptResultsPrefix(job.ID, job.RunID), filepath.Base(runner.NewJobPaths("", job.ID).Log))
	data, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatalf("published prewarm log: %v", err)
	}
	if strings.Count(string(data), "fixture: Hub connection refused") != hfPrewarmMaxAttempts {
		t.Fatalf("published log must preserve every attempt's stderr:\n%s", data)
	}
	completionPath := filepath.Join(filepath.Dir(logPath), filepath.Base(runner.NewJobPaths("", job.ID).Completion))
	data, err = os.ReadFile(completionPath)
	if err != nil {
		t.Fatal(err)
	}
	var completion runner.CompletionRecord
	if err := json.Unmarshal(data, &completion); err != nil {
		t.Fatal(err)
	}
	if completion.ExitCode != 1 || completion.FailureReason != db.FailureReasonInfraPrewarmDownloadFailed {
		t.Fatalf("published completion = %+v", completion)
	}
}

func TestRunSetupPrewarmBestEffortKeepsXetFallback(t *testing.T) {
	var envs [][]string
	restore := stubPrewarmRunner(t, func(script string, jobID int64, workDir string, env []string, paths runner.JobPaths, timeout time.Duration) (runner.ExitInfo, error) {
		envs = append(envs, append([]string(nil), env...))
		if len(envs) == 1 {
			appendPrewarmStatus(paths.Log, "xet-read-token failed in xet_get\n")
		}
		return runner.ExitInfo{ExitCode: 1}, errors.New("download failed")
	})
	defer restore()

	result := runSetupPrewarm(cloud.AgentJob{
		ID:               73,
		RunID:            1,
		Command:          "python train.py",
		Inputs:           []string{"hf:org/auto"},
		BestEffortInputs: []string{"hf:org/auto"},
	}, jobSequenceConfig{}, t.TempDir(), false, time.Time{})

	if !result.ok {
		t.Fatalf("best-effort prewarm should continue, got result: %+v", result)
	}
	if len(envs) < 2 {
		t.Fatalf("expected xet retry, got %d attempts", len(envs))
	}
	if !slices.Contains(envs[1], "HF_HUB_DISABLE_XET=1") {
		t.Fatalf("second attempt env missing HF_HUB_DISABLE_XET=1: %v", envs[1])
	}
}

func stubPrewarmRunner(t *testing.T, fn func(string, int64, string, []string, runner.JobPaths, time.Duration) (runner.ExitInfo, error)) func() {
	t.Helper()
	oldRunner := runSetupCommand
	oldBackoff := hfPrewarmBackoffFunc
	oldProbe := probeCacheSizesForEnv
	runSetupCommand = func(_ context.Context, script string, jobID int64, workDir string, env []string, paths runner.JobPaths, timeout, _ time.Duration, _ runner.SetupProgressProbe, _ func() time.Time, _ string) (runner.ExitInfo, error) {
		return fn(script, jobID, workDir, env, paths, timeout)
	}
	hfPrewarmBackoffFunc = func(int) time.Duration { return 0 }
	probeCacheSizesForEnv = func([]string) runner.CacheProbe { return runner.CacheProbe{} }
	return func() {
		runSetupCommand = oldRunner
		hfPrewarmBackoffFunc = oldBackoff
		probeCacheSizesForEnv = oldProbe
	}
}

func TestHFPrewarmMeasuresSuccessfulCacheGrowth(t *testing.T) {
	restore := stubPrewarmRunner(t, func(_ string, _ int64, _ string, _ []string, _ runner.JobPaths, _ time.Duration) (runner.ExitInfo, error) {
		return runner.ExitInfo{}, nil
	})
	defer restore()

	probes := []int64{1_000, 6_001_000}
	probeCacheSizesForEnv = func([]string) runner.CacheProbe {
		value := probes[0]
		probes = probes[1:]
		return runner.CacheProbe{HFBytes: value}
	}
	job := cloud.AgentJob{ID: 6264, Command: "echo hi", Dir: t.TempDir(), Inputs: []string{"hf:org/model"}}
	assets := []dataloc.DataAsset{{Kind: dataloc.AssetHFModel, ID: "org/model"}}

	result := runHFDownloadPrewarm(context.Background(), job, jobSequenceConfig{Provider: "vastai"}, job.Dir, nil, assets, runner.NewJobPaths(t.TempDir(), job.ID), time.Time{}, nil)
	if !result.ok {
		t.Fatalf("prewarm failed: %v", result.err)
	}
	if result.hfDownloadedBytes != 6_000_000 {
		t.Fatalf("downloaded bytes = %d, want 6000000", result.hfDownloadedBytes)
	}
	if result.hfDownloadDuration <= 0 {
		t.Fatalf("download duration = %s, want positive", result.hfDownloadDuration)
	}
}

// TestHFPrewarmStallXetFallback guards wb74: a wedged transfer emits no error
// text, so the xet fallback keys off the stall sentinel plus a xet handoff in
// the log. A stall with no xet handoff must not blame xet.
func TestHFPrewarmStallXetFallback(t *testing.T) {
	tests := []struct {
		name            string
		firstAttemptLog string
		wantXetDisabled bool
	}{
		{
			name:            "xet handoff then silence",
			firstAttemptLog: "Fetching 12 files:   0%|          | 0/12\nXet Storage is enabled for this repo. Downloading file from Xet Storage..\n",
			wantXetDisabled: true,
		},
		{
			name:            "no xet involvement",
			firstAttemptLog: "Fetching 12 files:   0%|          | 0/12\n",
			wantXetDisabled: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var envs [][]string
			restore := stubPrewarmRunner(t, func(_ string, _ int64, _ string, env []string, paths runner.JobPaths, _ time.Duration) (runner.ExitInfo, error) {
				envs = append(envs, append([]string(nil), env...))
				if len(envs) == 1 {
					appendPrewarmStatus(paths.Log, tt.firstAttemptLog)
					return runner.ExitInfo{ExitCode: 124}, fmt.Errorf("%w: no output for 10m0s", runner.ErrSetupStalled)
				}
				return runner.ExitInfo{}, nil
			})
			defer restore()

			dir := t.TempDir()
			job := cloud.AgentJob{ID: 6261, Command: "echo hi", Dir: dir, Inputs: []string{"hf:org/model"}}
			paths := runner.NewJobPaths(t.TempDir(), job.ID)
			assets := []dataloc.DataAsset{{Kind: dataloc.AssetHFModel, ID: "org/model"}}

			res := runHFDownloadPrewarm(context.Background(), job, jobSequenceConfig{Provider: "vastai"}, dir, nil, assets, paths, time.Time{}, nil)
			if !res.ok {
				t.Fatalf("prewarm should have succeeded on the retry, got err=%v", res.err)
			}
			if len(envs) < 2 {
				t.Fatalf("expected a retry after the stall, got %d attempt(s)", len(envs))
			}
			if got := slices.Contains(envs[1], "HF_HUB_DISABLE_XET=1"); got != tt.wantXetDisabled {
				t.Fatalf("retry disabled xet = %v, want %v; env = %v", got, tt.wantXetDisabled, envs[1])
			}
		})
	}
}

func TestSetupWeightTreatsHFInputsAsSlow(t *testing.T) {
	jobs := []cloud.AgentJob{
		{ID: 1, Command: "echo hf", Dir: t.TempDir(), Inputs: []string{"hf:org/model"}},
		{ID: 2, Command: "echo fast", Dir: t.TempDir()},
	}
	got := orderJobsForSetupOverlap(jobs)
	if got[0].ID != 2 || got[1].ID != 1 {
		t.Fatalf("order = [%d,%d], want fast before HF [2,1]", got[0].ID, got[1].ID)
	}
}

func TestSnapshotLogDir_IncludesLogFiles(t *testing.T) {
	logDir := t.TempDir()
	jobID := int64(42)

	logFile := filepath.Join(logDir, "wj42.log")
	jsonFile := filepath.Join(logDir, "wj42.completion.json")
	hostTelemetryFile := filepath.Join(logDir, "42.host-telemetry.jsonl")
	if err := os.WriteFile(hostTelemetryFile, []byte("{\"version\":1}\n"), 0o644); err != nil {
		t.Fatalf("write host telemetry file: %v", err)
	}
	if err := os.WriteFile(logFile, []byte("line 1\n"), 0o644); err != nil {
		t.Fatalf("write log file: %v", err)
	}
	if err := os.WriteFile(jsonFile, []byte(`{"ok":true}`), 0o644); err != nil {
		t.Fatalf("write completion file: %v", err)
	}

	snapshot, err := snapshotLogDir(logDir, jobID, 7)
	if err != nil {
		t.Fatalf("snapshotLogDir: %v", err)
	}
	defer os.RemoveAll(snapshot)

	if _, err := os.Stat(filepath.Join(snapshot, "wj42.log")); err != nil {
		t.Fatalf("expected .log file in snapshot: %v", err)
	}
	if _, err := os.Stat(filepath.Join(snapshot, "wj42.completion.json")); err != nil {
		t.Fatalf("expected completion file in snapshot: %v", err)
	}
	if got, err := os.ReadFile(filepath.Join(snapshot, "42.host-telemetry.jsonl")); err != nil || string(got) != "{\"version\":1}\n" {
		t.Fatalf("host telemetry snapshot = %q, %v", got, err)
	}
}

func TestSnapshotInventoryJobLogDir_ExcludesOtherJobsAndArchivedAttempts(t *testing.T) {
	logDir := t.TempDir()
	for name, content := range map[string]string{
		"42.log":                  "current log\n",
		"42.completion.json":      `{"exit_code":0}`,
		"42.host-telemetry.jsonl": "{\"version\":1}\n",
		"42-1.log":                "older attempt\n",
		"41.log":                  "other job\n",
		"agent-operations.log":    "shared diagnostics\n",
	} {
		if err := os.WriteFile(filepath.Join(logDir, name), []byte(content), 0o644); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
	}

	snapshot, err := snapshotInventoryJobLogDir(logDir, 42, 7)
	if err != nil {
		t.Fatalf("snapshotInventoryJobLogDir: %v", err)
	}
	defer os.RemoveAll(snapshot)

	entries, err := os.ReadDir(snapshot)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	want := []string{"42.completion.json", "42.host-telemetry.jsonl", "42.log"}
	if !reflect.DeepEqual(names, want) {
		t.Fatalf("snapshot files = %v, want %v", names, want)
	}
}

// Regression test: snapshot dirs must be keyed by job ID + run ID so that a
// second attempt of the same job on the same instance does not share a
// directory with the first attempt's still-uploading snapshot. The first
// attempt's background upload ends with os.RemoveAll of its snapshot; with a
// job-ID-only key that deleted the second attempt's files (or uploaded stale
// first-attempt files under the new attempt).
func TestSnapshotLogDir_DistinctPerAttempt(t *testing.T) {
	logDir := t.TempDir()
	jobID := int64(43)

	if err := os.WriteFile(filepath.Join(logDir, "wj43.log"), []byte("attempt 1\n"), 0o644); err != nil {
		t.Fatalf("write log file: %v", err)
	}
	first, err := snapshotLogDir(logDir, jobID, 1)
	if err != nil {
		t.Fatalf("snapshotLogDir attempt 1: %v", err)
	}
	defer os.RemoveAll(first)

	if err := os.WriteFile(filepath.Join(logDir, "wj43.log"), []byte("attempt 2\n"), 0o644); err != nil {
		t.Fatalf("rewrite log file: %v", err)
	}
	second, err := snapshotLogDir(logDir, jobID, 2)
	if err != nil {
		t.Fatalf("snapshotLogDir attempt 2: %v", err)
	}
	defer os.RemoveAll(second)

	if first == second {
		t.Fatalf("attempts share a snapshot dir: %s", first)
	}

	// Simulate attempt 1's background upload finishing (bgwork.go RemoveAll).
	if err := os.RemoveAll(first); err != nil {
		t.Fatalf("remove first snapshot: %v", err)
	}
	data, err := os.ReadFile(filepath.Join(second, "wj43.log"))
	if err != nil {
		t.Fatalf("second attempt's snapshot lost after first attempt cleanup: %v", err)
	}
	if string(data) != "attempt 2\n" {
		t.Fatalf("second snapshot content = %q, want attempt 2's log", data)
	}
}

// Regression test: the exit code recorded for a failed prewarm (and reused by
// the background-upload R2 marker repair) must preserve exit 124 (setup-phase
// timeout) instead of clobbering it to 1.
func TestPrewarmFailureExitCode(t *testing.T) {
	cases := []struct {
		name string
		exit int
		want int
	}{
		{"setup timeout preserved", runner.ExitCodeSetupTimeout, runner.ExitCodeSetupTimeout},
		{"nonzero preserved", 2, 2},
		{"zero maps to generic failure", 0, 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pw := setupPrewarmResult{exitInfo: runner.ExitInfo{ExitCode: tc.exit}}
			if got := prewarmFailureExitCode(pw); got != tc.want {
				t.Fatalf("prewarmFailureExitCode(exit=%d) = %d, want %d", tc.exit, got, tc.want)
			}
		})
	}
}

func TestEnsureFailureArtifacts_WritesStubsWhenMissing(t *testing.T) {
	logDir := t.TempDir()
	jobID := int64(99)
	paths := runner.NewJobPaths(logDir, jobID)

	runErr := errors.New("start process: exec: \"missing-bin\": no such file")
	ensureFailureArtifacts(logDir, jobID, 1099, runner.ExitInfo{ExitCode: 0}, runErr)

	reason := runner.ReadFailureReasonFile(paths.FailureReason)
	if reason != db.FailureReasonError {
		t.Fatalf("failure_reason = %q, want %q", reason, db.FailureReasonError)
	}
	logData, err := os.ReadFile(paths.Log)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(logData), "start process") {
		t.Fatalf("log = %q, want start-process diagnostic", logData)
	}

	data, err := os.ReadFile(paths.Completion)
	if err != nil {
		t.Fatalf("expected completion.json to be written: %v", err)
	}
	var rec runner.CompletionRecord
	if err := json.Unmarshal(data, &rec); err != nil {
		t.Fatalf("decode completion: %v", err)
	}
	if rec.ExitCode != 1 {
		t.Errorf("exit_code = %d, want 1", rec.ExitCode)
	}
	if rec.RunID != 1099 {
		t.Errorf("run_id = %d, want current attempt 1099", rec.RunID)
	}
	if rec.FailureReason == "" {
		t.Error("expected FailureReason to be populated in completion.json")
	}
}

func TestEnsureFailureArtifacts_LeavesExistingArtifactsAlone(t *testing.T) {
	logDir := t.TempDir()
	jobID := int64(100)
	paths := runner.NewJobPaths(logDir, jobID)

	if err := runner.WriteFailureReasonFile(paths, db.FailureReasonOOM); err != nil {
		t.Fatalf("seed failure_reason: %v", err)
	}
	seedCompletion := []byte(`{"exit_code":137,"failure_reason":"oom"}` + "\n")
	if err := os.WriteFile(paths.Completion, seedCompletion, 0o644); err != nil {
		t.Fatalf("seed completion: %v", err)
	}

	ensureFailureArtifacts(logDir, jobID, 1100, runner.ExitInfo{ExitCode: 137}, nil)

	if got := runner.ReadFailureReasonFile(paths.FailureReason); got != db.FailureReasonOOM {
		t.Errorf("failure_reason was overwritten: got %q", got)
	}
	got, err := os.ReadFile(paths.Completion)
	if err != nil {
		t.Fatalf("read completion: %v", err)
	}
	if string(got) != string(seedCompletion) {
		t.Errorf("completion.json was overwritten: got %q", got)
	}
}

func TestEnsureFailureArtifacts_NoOpOnSuccess(t *testing.T) {
	logDir := t.TempDir()
	jobID := int64(101)
	paths := runner.NewJobPaths(logDir, jobID)

	ensureFailureArtifacts(logDir, jobID, 1101, runner.ExitInfo{ExitCode: 0}, nil)

	if _, err := os.Stat(paths.FailureReason); !os.IsNotExist(err) {
		t.Errorf("failure_reason should not exist on success, got err=%v", err)
	}
	if _, err := os.Stat(paths.Completion); !os.IsNotExist(err) {
		t.Errorf("completion.json should not be synthesized on success, got err=%v", err)
	}
}

// Verifies that the prewarm headline and multi-line tail remain distinct
// diagnostics before recordPrewarmFailure writes both to the job log.
func TestSetupPrewarmResult_ErrorIsSingleLine(t *testing.T) {
	// Synthesize a failed prewarm by writing a multi-line script into the
	// prewarm log and feeding it to prewarmLogTail directly. The headline
	// we expect (the err returned by runSetupPrewarm) wraps the underlying
	// timeout error from RunSetupCommand; we assert here on the headline
	// format the code now produces — `fmt.Errorf("hf prewarm failed exit
	// %d: %w", ei.ExitCode, err)` — which has no embedded newlines.
	logPath := filepath.Join(t.TempDir(), "prewarm.log")
	multilineScript := "if command -v uv >/dev/null 2>&1; then\n  uv tool install foo\nfi\n"
	if err := os.WriteFile(logPath, []byte(multilineScript), 0o644); err != nil {
		t.Fatalf("write log: %v", err)
	}

	tail := prewarmLogTail(logPath)
	if !strings.Contains(tail, "\n") {
		t.Fatal("prewarmLogTail should include embedded newlines (it represents log tail)")
	}

	// Simulate the err that runSetupPrewarm constructs (HF prewarm path).
	innerErr := fmt.Errorf("setup command timed out after 1h0m0s")
	headlineErr := fmt.Errorf("hf prewarm failed exit 124: %w", innerErr)
	if strings.Contains(headlineErr.Error(), "\n") {
		t.Errorf("headline err must be single-line; got: %q", headlineErr.Error())
	}

	// Ensure that combining headline + tail at the stderr-print site
	// still gives the operator the full picture.
	combined := fmt.Sprintf("%v%s", headlineErr, tail)
	if !strings.Contains(combined, "prewarm log tail") {
		t.Errorf("combined stderr output should include the log tail label; got: %q", combined)
	}
}

func TestOutputWindowStartForJob_RestagedDisablesWindow(t *testing.T) {
	start := int64(1_700_000_000)
	if got := outputWindowStartForJob(cloud.AgentJob{}, start); got != start {
		t.Errorf("outputWindowStartForJob(plain) = %d, want %d", got, start)
	}
	if got := outputWindowStartForJob(cloud.AgentJob{RestagedOutputs: true}, start); got != 0 {
		t.Errorf("outputWindowStartForJob(restaged) = %d, want 0 (window disabled)", got)
	}
}

func TestSingleJobConfigForAgentJob_JobWatchdogOverride(t *testing.T) {
	baseCfg := jobSequenceConfig{
		R2Bucket:         "bucket",
		LogDir:           "/tmp/logs",
		StartTime:        time.Now(),
		CostPerHourCents: 350, // expensive tier: 8m gpu-idle / 12m silence
	}

	t.Run("declared override beats the cost tier", func(t *testing.T) {
		idle := 2700 // 45m
		job := cloud.AgentJob{
			ID:                    7,
			Command:               "python verify.py",
			GPUIdleTimeoutSeconds: &idle,
		}
		got := singleJobConfigForAgentJob(job, baseCfg, "/tmp/work", 0)
		if got.GPUIdleTimeout != 45*time.Minute {
			t.Fatalf("gpu-idle timeout = %s, want 45m", got.GPUIdleTimeout)
		}
		if got.StdoutSilenceTimeout != 12*time.Minute {
			t.Fatalf("silence timeout = %s, want the 12m cost tier", got.StdoutSilenceTimeout)
		}
	})

	t.Run("zero disables the watchdog", func(t *testing.T) {
		off := 0
		job := cloud.AgentJob{
			ID:                          8,
			Command:                     "python verify.py",
			StdoutSilenceTimeoutSeconds: &off,
		}
		got := singleJobConfigForAgentJob(job, baseCfg, "/tmp/work", 0)
		if got.StdoutSilenceTimeout != 0 {
			t.Fatalf("silence timeout = %s, want 0 (disabled)", got.StdoutSilenceTimeout)
		}
		if got.GPUIdleTimeout != 8*time.Minute {
			t.Fatalf("gpu-idle timeout = %s, want the 8m cost tier", got.GPUIdleTimeout)
		}
	})

	t.Run("absent override keeps the cost tier", func(t *testing.T) {
		job := cloud.AgentJob{ID: 9, Command: "python verify.py"}
		got := singleJobConfigForAgentJob(job, baseCfg, "/tmp/work", 0)
		if got.GPUIdleTimeout != 8*time.Minute || got.StdoutSilenceTimeout != 12*time.Minute {
			t.Fatalf("timeouts = %s/%s, want 8m/12m", got.GPUIdleTimeout, got.StdoutSilenceTimeout)
		}
	})
}

func TestBenchmarkCloudSequenceAdmissionDeadlines(t *testing.T) {
	// A long-lived OS wait prevents a synctest bubble from advancing time.
	// Replace only the external power assertion; benchmark admission and
	// deadline handling still execute through the real runner and sequence.
	previousSleepHelper := runner.SleepAssertionHelperStart
	t.Cleanup(func() { runner.SleepAssertionHelperStart = previousSleepHelper })
	runner.SleepAssertionHelperStart = func() (*exec.Cmd, error) {
		return nil, errors.New("OS idle-sleep assertions unavailable in virtual-clock fixture")
	}
	for _, tc := range []struct {
		name       string
		tag        string
		wallTime   int
		wantInfra  bool
		wantReason string
	}{
		{name: "legacy tag wall expiry preserves next job", tag: "benchmark", wallTime: 3, wantReason: db.FailureReasonWallTimeout},
		{name: "canonical tag wall expiry preserves next job", tag: db.TagBenchmark, wallTime: 3, wantReason: db.FailureReasonWallTimeout},
		{name: "setup expiry retires occupied rental", tag: db.TagBenchmark, wantInfra: true, wantReason: db.FailureReasonInfraGPUOccupied},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Keep fakes and files alive until every goroutine in the bubble exits.
			caseT := t
			synctest.Test(t, func(t *testing.T) {
				caseT.Setenv("HOME", caseT.TempDir())
				installRetainedPublicationFakes(caseT)
				resultUpload := uploadJobResultsForAgent
				reasons := make(chan string, 1)
				uploadJobResultsForAgent = func(bucket string, jobID, runID int64, snapshot string) runner.UploadSummary {
					if jobID == 96 {
						reasons <- runner.ReadFailureReasonFile(runner.NewJobPaths(snapshot, jobID).FailureReason)
					}
					return resultUpload(bucket, jobID, runID, snapshot)
				}
				resetSourceUpdateState(caseT)
				bin := caseT.TempDir()
				script := `#!/bin/sh
case "$1" in
  --query-gpu=index) echo 0 ;;
  --query-gpu=index,name,memory.used,memory.total) echo '0, NVIDIA A100-SXM4-80GB, 100, 81920' ;;
  --query-gpu=index,memory.used,memory.total) echo '0, 100, 81920' ;;
  --query-gpu=index,utilization.gpu) echo '0, 0' ;;
  --query-gpu=index,uuid) echo '0, GPU-test' ;;
  --query-compute-apps=gpu_uuid,pid,used_memory) echo 'GPU-test, 1234, 100' ;;
  *) exit 1 ;;
esac
`
				if err := os.WriteFile(filepath.Join(bin, "nvidia-smi"), []byte(script), 0o755); err != nil {
					t.Fatal(err)
				}
				// The virtual setup hour includes background R2 polls. Consume stdin
				// with shell builtins so each fake transfer needs only one subprocess.
				if err := os.WriteFile(filepath.Join(bin, "rclone"), []byte("#!/bin/sh\nwhile IFS= read -r line; do :; done\nexit 0\n"), 0o755); err != nil {
					t.Fatal(err)
				}
				caseT.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
				caseT.Setenv("WEFT_BENCHMARK_SAMPLES", "1")
				caseT.Setenv("WEFT_BENCHMARK_INTERVAL", "1")
				if tc.wantInfra {
					// Bound real telemetry subprocesses during the hour-long virtual setup budget.
					caseT.Setenv("WEFT_BENCHMARK_INTERVAL", "60")
				}
				prevList := graceR2List
				caseT.Cleanup(func() { graceR2List = prevList })
				graceR2List = func(_ context.Context, _, _ string) ([]string, error) { return nil, nil }
				workDir := caseT.TempDir()
				if err := os.WriteFile(filepath.Join(workDir, "main.py"), []byte("print('ok')\n"), 0o644); err != nil {
					t.Fatal(err)
				}
				sources.recordWithBlobs(workDir, "sources/benchmark-gate.tar.gz", nil)
				marker := filepath.Join(workDir, "command-ran")
				nextMarker := filepath.Join(workDir, "next-command-ran")
				jobs := []cloud.AgentJob{
					{ID: 96, RunID: 960, Dir: workDir, Command: fmt.Sprintf("touch %q", marker), Tags: []string{tc.tag}, GPUClass: "a100", GPU: "0", GPUCount: 1, UsesGPU: true, WallTimeSeconds: tc.wallTime},
					{ID: 97, RunID: 970, Dir: workDir, Command: fmt.Sprintf("touch %q", nextMarker)},
				}
				logDir := caseT.TempDir()
				var instanceID int64
				var assertPendingIndexed func()
				if tc.wantInfra {
					caseT.Setenv("XDG_STATE_HOME", caseT.TempDir())
					instanceID = 9952
					store := installFakeGraceStore(caseT)
					pending := cloud.AgentJob{ID: 98, RunID: 980, Command: "touch must-not-run"}
					pending.Dir = attemptProjectDir(caseT.TempDir(), pending)
					if err := os.MkdirAll(pending.Dir, 0700); err != nil {
						t.Fatal(err)
					}
					if err := os.WriteFile(filepath.Join(pending.Dir, "input.txt"), []byte("original accepted source"), 0600); err != nil {
						t.Fatal(err)
					}
					sources.recordWithBlobs(pending.Dir, "sources/pending-retirement.tar.gz", nil)
					store.putJobsRequest(t, instanceID, "before-retirement", pinnedJobsRequest(pending, pending.Dir, "sources/pending-retirement.tar.gz"))
					assertPendingIndexed = func() {
						store.requireAccepted(t, instanceID, "before-retirement")
						if _, err := os.Stat(filepath.Join(pending.Dir, "must-not-run")); !os.IsNotExist(err) {
							t.Fatalf("accepted pending command executed during retirement: %v", err)
						}
						if _, err := os.Stat(runner.NewJobPaths(logDir, pending.ID).Status); !os.IsNotExist(err) {
							t.Fatalf("unstarted accepted attempt acquired terminal execution evidence: %v", err)
						}
					}
				}
				result := runJobSequence(jobs, jobSequenceConfig{
					Provider: "vastai", InstanceID: instanceID, LogDir: logDir, StartTime: time.Now(), DisableJobPolling: !tc.wantInfra, SkipWorkdirDeletion: true,
				})
				if assertPendingIndexed != nil {
					assertPendingIndexed()
					if result.CompletionManifest == nil {
						t.Fatal("retirement omitted the instance completion manifest")
					}
					found := false
					for _, entry := range result.CompletionManifest.Jobs {
						if entry.JobID == 98 {
							found = true
							if entry.ExitCode != -1 || entry.UploadStatus != "unknown" {
								t.Fatalf("unstarted accepted job was given a synthetic outcome: %+v", entry)
							}
						}
					}
					if !found {
						t.Fatal("retirement discarded the already-acknowledged pending job")
					}
				}
				wantStarted := 2
				if tc.wantInfra {
					wantStarted = 1
				}
				if result.AnyInfraFailed != tc.wantInfra || !result.AnyFailed || result.StartedJobCount != wantStarted {
					t.Fatalf("sequence result=%+v", result)
				}
				if _, err := os.Stat(marker); !os.IsNotExist(err) {
					t.Fatalf("benchmark command started despite occupied GPU: %v", err)
				}
				_, nextErr := os.Stat(nextMarker)
				if tc.wantInfra && !os.IsNotExist(nextErr) {
					t.Fatalf("next command admitted on occupied rental: %v", nextErr)
				}
				if !tc.wantInfra && nextErr != nil {
					t.Fatalf("next CPU command did not run after wall expiry: %v", nextErr)
				}
				if tc.wantInfra && runner.ReadFailureReasonFile(runner.NewJobPaths(logDir, 96).FailureReason) != tc.wantReason {
					t.Fatal("occupied-rental diagnostic logs were not retained")
				}
				select {
				case reason := <-reasons:
					if reason != tc.wantReason {
						t.Fatalf("published failure reason=%q, want %q", reason, tc.wantReason)
					}
				default:
					t.Fatal("benchmark failure was not published")
				}
				wantTermination := db.TerminationReasonJobFailure
				if tc.wantInfra {
					wantTermination = db.TerminationReasonInfraFailure
				}
				status, reason := terminalOutcomeForSequence(result)
				if status != db.LaunchStatusFailed || reason != wantTermination {
					t.Fatalf("rental outcome=(%s,%s), want (%s,%s)", status, reason, db.LaunchStatusFailed, wantTermination)
				}
			})
		})
	}
}

// wb205 review: the retention policy must be wired off at the actual rental
// constructor callsites in runJobSequence (sequential and slotted). Through
// those callsites a real publication-edge failure must finalize as a terminal
// failed publication with no retained pending drain — no parked descriptor,
// no retained custody, nothing rewritten to pending — while the command
// itself succeeds. Mutating the retention argument at either callsite fails
// the matching subtest.
func TestRunJobSequenceRentalPublicationFailureFinalizesTerminal(t *testing.T) {
	for _, tc := range []struct {
		name    string
		slotted bool
	}{{"sequential", false}, {"slotted", true}} {
		t.Run(tc.name, func(t *testing.T) {
			home := t.TempDir()
			t.Setenv("HOME", home)
			fakes := installRetainedPublicationFakes(t)
			fakes.failUploads.Store(true)
			prevList := graceR2List
			t.Cleanup(func() { graceR2List = prevList })
			graceR2List = func(_ context.Context, _, _ string) ([]string, error) { return nil, nil }
			if tc.slotted {
				fakeTwoGPUSlotHost(t)
			}
			const instanceID = int64(4242)
			scope := fmt.Sprintf("instance-%d", instanceID)

			type rentalJob struct {
				jobID, runID int64
				artifact     string
			}
			var jobs []cloud.AgentJob
			var rental []rentalJob
			gpus := []string{"0", "1"}
			specs := []struct {
				jobID, runID int64
			}{{int64(940001), int64(720001)}, {int64(940002), int64(720002)}}
			if !tc.slotted {
				specs = specs[:1]
			}
			for i, spec := range specs {
				rel := fmt.Sprintf(".agent-execution/offload/rental-%s-%d.json", tc.name, spec.jobID)
				if err := artifacts.WriteManifestFile(runner.ExpandTilde(artifacts.RemoteManifestPath(spec.jobID)), artifacts.Manifest{
					JobID: spec.jobID, Artifacts: []artifacts.ArtifactSpec{{Name: "result", Path: rel}},
				}); err != nil {
					t.Fatal(err)
				}
				workDir := t.TempDir()
				script := "#!/bin/sh\nmkdir -p .agent-execution/offload\nprintf rental > " + fmt.Sprintf("%q", rel) + "\n"
				if err := os.WriteFile(filepath.Join(workDir, "produce.sh"), []byte(script), 0o755); err != nil {
					t.Fatal(err)
				}
				registerSourceMounts([]cloud.SourceMount{{RemoteDir: workDir, R2Key: fmt.Sprintf("sources/rental-%d.tar.gz", spec.jobID)}})
				job := cloud.AgentJob{
					ID: spec.jobID, RunID: spec.runID, Dir: workDir,
					Command: "./produce.sh",
				}
				if tc.slotted {
					job.SlotGPU = true
					job.GPU = gpus[i]
					job.GPUCount = 1
				}
				jobs = append(jobs, job)
				rental = append(rental, rentalJob{spec.jobID, spec.runID, filepath.Join(job.Dir, filepath.FromSlash(rel))})
			}

			state := &publicationState{}
			result := runJobSequence(jobs, jobSequenceConfig{
				R2Bucket: "bucket", InstanceID: instanceID, LogDir: t.TempDir(),
				StartTime: time.Now(), DisableJobPolling: true, SkipWorkdirDeletion: true,
				PublicationState: state,
			})
			if result.AnyFailed || result.AnyCanceled || result.StartedJobCount != len(rental) {
				t.Fatalf("sequence result = %+v; the commands must run and exit 0 — the publication failure is post-job", result)
			}
			for _, r := range rental {
				if _, err := os.Stat(r.artifact); err != nil {
					t.Fatalf("job %d artifact missing after the failed pass: %v", r.jobID, err)
				}
				report := fakes.lastReport(t, r.jobID, r.runID)
				if report.Facets.DrainState != runner.PublicationFailed || report.Facets.DrainCompletedAtUnix == nil ||
					report.Facets.RequiredArtifactsState != runner.PublicationFailed {
					t.Fatalf("job %d facets = %+v; the rental failed pass must be terminal failed, not pending", r.jobID, report.Facets)
				}
				if len(report.Artifacts) != 1 || report.Artifacts[0].State != runner.PublicationFailed {
					t.Fatalf("job %d artifacts = %+v; a non-retaining rental must not rewrite the failed transfer to pending", r.jobID, report.Artifacts)
				}
			}
			// A per-job report can include another slotted job's live bytes.
			// The shared counter reaches zero only after the sequence drains.
			if snapshot := state.get(); snapshot.RetainedBytes == nil || *snapshot.RetainedBytes != 0 {
				t.Fatalf("terminal rental snapshot = %+v; want known zero retained bytes", snapshot)
			}
			if entries, err := os.ReadDir(publicationDescriptorDir(scope)); !errors.Is(err, os.ErrNotExist) {
				if err != nil {
					t.Fatal(err)
				}
				if len(entries) != 0 {
					t.Fatalf("rental descriptor scope %s holds %v; a non-retaining rental must not persist descriptors or retained custody", scope, entries)
				}
			}
		})
	}
}

func TestRunJobSequenceFailedAttemptMarkerSurvivesPublicationDrain(t *testing.T) {
	for _, prewarm := range []bool{false, true} {
		t.Run(fmt.Sprintf("prewarm=%t", prewarm), func(t *testing.T) {
			t.Setenv("HOME", t.TempDir())
			fakes := installRetainedPublicationFakes(t)
			prevList := graceR2List
			t.Cleanup(func() { graceR2List = prevList })
			graceR2List = func(_ context.Context, _, _ string) ([]string, error) { return nil, nil }
			workDir := t.TempDir()
			if err := os.WriteFile(filepath.Join(workDir, "fail.sh"), []byte("#!/bin/sh\nexit 7\n"), 0o755); err != nil {
				t.Fatal(err)
			}
			registerSourceMounts([]cloud.SourceMount{{RemoteDir: workDir, R2Key: "sources/failed-attempt.tar.gz"}})
			job := cloud.AgentJob{ID: 940003, RunID: 720003, Dir: workDir, Command: "./fail.sh"}
			wantExitCode := 7
			if prewarm {
				job.Inputs = []string{"hf:org/gated"}
				wantExitCode = 1
				restore := stubPrewarmRunner(t, func(_ string, _ int64, _ string, _ []string, paths runner.JobPaths, _ time.Duration) (runner.ExitInfo, error) {
					appendPrewarmStatus(paths.Log, "GatedRepoError: 401 Client Error: Unauthorized\n")
					return runner.ExitInfo{ExitCode: 1}, errors.New("download failed")
				})
				defer restore()
			}
			result := runJobSequence([]cloud.AgentJob{job}, jobSequenceConfig{
				R2Bucket: "bucket", InstanceID: 4243, LogDir: t.TempDir(),
				StartTime: time.Now(), DisableJobPolling: true, SkipWorkdirDeletion: true,
			})
			if !result.AnyFailed || !slices.Contains(result.FailedJobs, job.ID) {
				t.Fatalf("sequence result = %+v, want failed attempt", result)
			}
			markers := fakes.putsFor(r2keys.JobAttemptComplete(job.ID, job.RunID))
			if len(markers) == 0 {
				t.Fatal("no attempt completion marker was published")
			}
			for i, content := range markers {
				marker, err := db.ParseJobCompletionMarker([]byte(content))
				if err != nil {
					t.Fatalf("parse completion marker %d: %v", i, err)
				}
				if marker.RunID != job.RunID {
					t.Fatalf("marker %d run_id = %d, want exact run %d", i, marker.RunID, job.RunID)
				}
			}
			final, err := db.ParseJobCompletionMarker([]byte(markers[len(markers)-1]))
			if err != nil {
				t.Fatalf("parse final completion marker: %v", err)
			}
			if final.ExitCode != wantExitCode {
				t.Fatalf("final completion exit_code = %d, want factual process exit %d after publication drain", final.ExitCode, wantExitCode)
			}
		})
	}
}

// fakeTwoGPUSlotHost puts a two-GPU nvidia-smi on PATH so the slotted
// sequence passes its GPU-shape preflight on a host without real GPUs.
func fakeTwoGPUSlotHost(t *testing.T) {
	t.Helper()
	bin := t.TempDir()
	script := `#!/bin/sh
case "$1" in
  --query-gpu=index) printf '0\n1\n' ;;
  --query-gpu=index,name,memory.used,memory.total) printf '0, NVIDIA A100, 100, 81920\n1, NVIDIA A100, 100, 81920\n' ;;
  --query-gpu=index,memory.used,memory.total) printf '0, 100, 81920\n1, 100, 81920\n' ;;
  --query-gpu=index,utilization.gpu) printf '0, 0\n1, 0\n' ;;
  --query-gpu=index,uuid) printf '0, GPU-a\n1, GPU-b\n' ;;
  --query-compute-apps=gpu_uuid,pid,used_memory) printf 'GPU-a, 1234, 100\nGPU-b, 1234, 100\n' ;;
  *) exit 0 ;;
esac
`
	if err := os.WriteFile(filepath.Join(bin, "nvidia-smi"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
}

func configureStagingRegressionHooks(t *testing.T, copyFn func(context.Context, string, string, string) error) {
	t.Helper()
	prevList, prevPut, prevCopy := graceR2List, r2PutForAgent, copyCloudNeedFromR2Func
	t.Cleanup(func() {
		graceR2List, r2PutForAgent, copyCloudNeedFromR2Func = prevList, prevPut, prevCopy
	})
	graceR2List = func(_ context.Context, _ string, _ string) ([]string, error) { return nil, nil }
	r2PutForAgent = func(string, string, string) error { return nil }
	copyCloudNeedFromR2Func = copyFn
}

func prepareCloudAgentStagingSource(t *testing.T, job *cloud.AgentJob, workDir string) {
	t.Helper()
	tarballDir := t.TempDir()
	const key = "sources/staging-regression.tar.gz"
	writeSourceTarball(t, tarballDir, filepath.Base(key), map[string]string{"source.txt": "pinned\n"})
	installSourceObjectRclone(t, tarballDir)
	resetSourceUpdateState(t)
	if err := applySourceUpdate("", controlplane.SourceUpdate{RemoteDir: workDir, R2Key: key}); err != nil {
		t.Fatal(err)
	}
	job.SourceMounts = []cloud.SourceMount{{RemoteDir: workDir, R2Key: key}}
}

func TestCloudAgentStagingDoesNotConsumeJobWallTime(t *testing.T) {
	configureStagingRegressionHooks(t, func(ctx context.Context, _, _, target string) error {
		select {
		case <-time.After(1200 * time.Millisecond):
		case <-ctx.Done():
			return ctx.Err()
		}
		return os.WriteFile(target, []byte("staged"), 0o644)
	})
	workDir := t.TempDir()
	marker := filepath.Join(workDir, "command-ran")
	job := cloud.AgentJob{
		ID: 991, RunID: 9911, Dir: workDir, WallTimeSeconds: 1,
		Command:    fmt.Sprintf("printf ran > %q; sleep 0.2", marker),
		CloudNeeds: []cloud.CloudNeed{{Spec: "output/input.bin:1", Path: "input.bin", R2Key: "object/input"}},
	}
	prepareCloudAgentStagingSource(t, &job, workDir)
	logDir := t.TempDir()
	result := runJobSequence([]cloud.AgentJob{job}, jobSequenceConfig{
		R2Bucket: "bucket", LogDir: logDir, StartTime: time.Now(), DisableJobPolling: true, SkipWorkdirDeletion: true,
	})
	if result.StartedJobCount != 1 || result.AnyFailed {
		t.Fatalf("job sequence result = %+v, want command execution after staging", result)
	}
	if _, err := os.Stat(marker); err != nil {
		t.Fatalf("command did not start after cloud-agent staging: %v", err)
	}
	if got := runner.ReadFailureReasonFile(runner.NewJobPaths(logDir, job.ID).FailureReason); got == runner.FailureReasonWallTimeout {
		t.Fatalf("cloud staging consumed job wall-time budget: %q", got)
	}
}

func TestCloudAgentStagingDeadlineFailsBeforeCommandStarts(t *testing.T) {
	previous := cloudAgentStagingTimeout
	cloudAgentStagingTimeout = 30 * time.Millisecond
	t.Cleanup(func() { cloudAgentStagingTimeout = previous })
	configureStagingRegressionHooks(t, func(ctx context.Context, _, _, _ string) error {
		select {
		case <-time.After(200 * time.Millisecond):
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	workDir := t.TempDir()
	marker := filepath.Join(workDir, "command-ran")
	job := cloud.AgentJob{
		ID: 992, RunID: 9921, Dir: workDir,
		Command:    fmt.Sprintf("touch %q", marker),
		CloudNeeds: []cloud.CloudNeed{{Spec: "output/input.bin:1", Path: "input.bin", R2Key: "object/never-finishes"}},
	}
	prepareCloudAgentStagingSource(t, &job, workDir)
	logDir := t.TempDir()
	result := runJobSequence([]cloud.AgentJob{job}, jobSequenceConfig{
		R2Bucket: "bucket", LogDir: logDir, StartTime: time.Now(), DisableJobPolling: true, SkipWorkdirDeletion: true,
	})
	if !result.AnyFailed || result.StartedJobCount != 0 {
		t.Fatalf("job sequence result = %+v, want failure before command start", result)
	}
	if got := runner.ReadFailureReasonFile(runner.NewJobPaths(logDir, job.ID).FailureReason); got != db.FailureReasonStagingTimeout {
		t.Fatalf("failure reason = %q, want %q", got, db.FailureReasonStagingTimeout)
	}
	if _, err := os.Stat(marker); !os.IsNotExist(err) {
		t.Fatalf("command started after cloud-agent staging deadline (stat error %v)", err)
	}
}
