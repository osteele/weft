package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/osteele/weft/internal/opsqueue"
	"github.com/osteele/weft/internal/runner"
)

func TestRunJobSubprocessHonorsQueuedWallTime(t *testing.T) {
	if os.Getenv("WEFT_RUN_JOB_SUBPROCESS") == "1" {
		runJob([]string{
			"--job-id=" + os.Getenv("WEFT_RUN_JOB_ID"),
			"--log-dir=" + os.Getenv("WEFT_RUN_JOB_LOG_DIR"),
			"--working-dir=" + os.Getenv("WEFT_RUN_JOB_WORKING_DIR"),
		})
		return
	}

	logDir := t.TempDir()
	workingDir := t.TempDir()
	startedMarker := filepath.Join(t.TempDir(), "command-started")
	cacheRoot := t.TempDir()
	env := []string{
		"HOME=" + filepath.Join(cacheRoot, "home"),
		"XDG_CACHE_HOME=" + filepath.Join(cacheRoot, "xdg-cache"),
		"HF_HOME=" + filepath.Join(cacheRoot, "hf"),
		"HF_HUB_CACHE=" + filepath.Join(cacheRoot, "hf-hub"),
		"HUGGINGFACE_HUB_CACHE=" + filepath.Join(cacheRoot, "huggingface-hub"),
		"UV_CACHE_DIR=" + filepath.Join(cacheRoot, "uv"),
		"TORCH_HOME=" + filepath.Join(cacheRoot, "torch"),
	}
	job := opsqueue.CommandJob{
		ID:              981,
		Dir:             workingDir,
		Cmd:             fmt.Sprintf("touch %q; exec sleep 6", startedMarker),
		WallTimeSeconds: 2,
		Env:             env,
	}
	stdin, err := json.Marshal(job)
	if err != nil {
		t.Fatalf("marshal job: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestRunJobSubprocessHonorsQueuedWallTime$")
	cmd.Env = append(os.Environ(),
		"WEFT_RUN_JOB_SUBPROCESS=1",
		"WEFT_RUN_JOB_ID=981",
		"WEFT_RUN_JOB_LOG_DIR="+logDir,
		"WEFT_RUN_JOB_WORKING_DIR="+workingDir,
	)
	cmd.Env = append(cmd.Env, env...)
	cmd.Stdin = bytes.NewReader(stdin)
	err = cmd.Run()
	if ctx.Err() != nil {
		t.Fatalf("run-job subprocess exceeded bounded context: %v", ctx.Err())
	}
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) || exitErr.ExitCode() != 124 {
		t.Fatalf("run-job exit = %v, want exit code 124", err)
	}
	if _, err := os.Stat(startedMarker); err != nil {
		t.Fatalf("run-job command did not start: %v", err)
	}
	paths := runner.NewJobPaths(logDir, job.ID)
	if reason := runner.ReadFailureReasonFile(paths.FailureReason); reason != runner.FailureReasonWallTimeout {
		t.Fatalf("failure reason = %q, want %q", reason, runner.FailureReasonWallTimeout)
	}
}
