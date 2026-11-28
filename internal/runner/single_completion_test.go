package runner

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/osteele/weft/internal/opsqueue"
)

// A child process bounds a regression that otherwise leaves RunSingleJob
// waiting for the next telemetry sample after its command has already exited.
func TestSingleJobCompletionIndependentOfSampleInterval(t *testing.T) {
	const childRootEnv = "WEFT_TEST_SINGLE_COMPLETION_ROOT"
	if root := os.Getenv(childRootEnv); root != "" {
		work, logs := filepath.Join(root, "work"), filepath.Join(root, "logs")
		if err := os.MkdirAll(work, 0700); err != nil {
			t.Fatal(err)
		}
		const jobID, runID = int64(881), int64(981)
		ei, err := RunSingleJob(context.Background(), SingleJobConfig{
			JobID: jobID, WorkingDir: work, LogDir: logs, SkipProbes: true,
			SampleInterval: time.Hour, WallTime: 5 * time.Second,
			Job: opsqueue.CommandJob{ID: jobID, RunID: runID, SetupPolicy: "none", Env: []string{"CUDA_VISIBLE_DEVICES="}, Cmd: "sleep 0.05; printf consumed > result; exit 7"},
		})
		if ei.ExitCode != 7 {
			t.Fatalf("command exit=%+v err=%v", ei, err)
		}
		paths := NewJobPaths(logs, jobID)
		if code, ok := ReadStatusFile(paths.Status); !ok || code != 7 {
			t.Fatalf("terminal status=%d present=%t", code, ok)
		}
		record, err := ReadCompletionRecord(paths)
		if err != nil {
			t.Fatal(err)
		}
		if record.RunID != runID || record.RuntimeWorkingDir != work {
			t.Fatalf("completion lost attempt/runtime: %+v", record)
		}
		body, err := os.ReadFile(filepath.Join(work, "result"))
		if err != nil || string(body) != "consumed" {
			t.Fatalf("command result=%q err=%v", body, err)
		}
		return
	}
	root := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestSingleJobCompletionIndependentOfSampleInterval$", "-test.timeout=12s")
	cmd.Env = append(os.Environ(), childRootEnv+"="+root, "HOME="+root, "XDG_STATE_HOME="+filepath.Join(root, "state"))
	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("native completion waited for telemetry or lost terminal evidence: %v\n%s", err, output)
	}
}
