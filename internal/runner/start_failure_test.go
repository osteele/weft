package runner

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/opsqueue"
)

// TestStartProcessNamesMissingWorkingDir: exec reports a missing Dir as the
// shell binary being missing, so the error must name the directory instead.
func TestStartProcessNamesMissingWorkingDir(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "gone")
	logPath := filepath.Join(t.TempDir(), "job.log")
	_, err := StartProcess("true", missing, nil, logPath)
	if err == nil {
		t.Fatal("expected start failure for a missing working directory")
	}
	if !strings.Contains(err.Error(), "working directory "+missing) {
		t.Fatalf("error = %v, want it to name the working directory %s", err, missing)
	}
	if strings.Contains(err.Error(), "bash") {
		t.Fatalf("error = %v, should not blame the shell binary", err)
	}
}

// TestStartJob_StartFailureFinishesAttempt is the wb184 regression: a job
// whose working directory is missing at start must be closed out like a
// setup failure — completion record, failure reason, finished state, queue
// payload removed — rather than left as a queued job whose attempt never
// started.
func TestStartJob_StartFailureFinishesAttempt(t *testing.T) {
	r, _ := initTestRunner(t)

	jobID := int64(812)
	job := &opsqueue.CommandJob{
		ID:  jobID,
		Dir: filepath.Join(t.TempDir(), "dangling"),
		Cmd: "echo should-not-run",
	}
	if err := writeJobFile(r.queueDir, job); err != nil {
		t.Fatalf("write job file: %v", err)
	}

	err := r.startJob(jobID, job, nil)
	if err == nil {
		t.Fatal("expected start failure error")
	}
	if !strings.Contains(err.Error(), "working directory") {
		t.Fatalf("error = %v, want it to name the working directory", err)
	}

	paths := NewJobPaths(r.logDir, jobID)
	if exitCode, ok := ReadStatusFile(paths.Status); !ok || exitCode != 1 {
		t.Fatalf("status = (%d, %v), want (1, true)", exitCode, ok)
	}
	if _, statErr := os.Stat(paths.Completion); statErr != nil {
		t.Fatalf("completion record missing after start failure: %v", statErr)
	}
	if reason := ReadFailureReasonFile(paths.FailureReason); reason != FailureReasonError {
		t.Fatalf("failure reason = %q, want %q", reason, FailureReasonError)
	}
	logBytes, readErr := os.ReadFile(paths.Log)
	if readErr != nil {
		t.Fatalf("read job log: %v", readErr)
	}
	if !strings.Contains(string(logBytes), "weft: start_process: working directory") {
		t.Fatalf("job log does not explain the start failure:\n%s", logBytes)
	}
	if _, readErr := ReadJobFile(r.queueDir, jobID); readErr == nil {
		t.Fatal("queue job file still present after start failure")
	}
	jobIDStr := fmt.Sprintf("%d", jobID)
	if _, running := r.state.GetRunning(jobIDStr); running {
		t.Fatal("job still recorded as running after start failure")
	}
	if f, found := r.state.Finished[jobIDStr]; !found {
		t.Fatal("finished state not recorded after start failure")
	} else if f.ExitCode != 1 {
		t.Fatalf("finished exit code = %d, want 1", f.ExitCode)
	}
}
