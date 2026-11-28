package runner

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

// TestWatchSetupStallFiresOnQuietLog guards wb74: a setup command whose log
// stops growing is bounded by the stall window, not by the wall-clock budget.
func TestWatchSetupStallFiresOnQuietLog(t *testing.T) {
	logPath := filepath.Join(t.TempDir(), "job.log")
	writeFile(t, logPath, "Downloading file from Xet Storage..\n")
	fired := make(chan struct{})
	stop := watchSetupStall(logPath, 20*time.Millisecond, nil, func() { close(fired) })
	defer stop()

	select {
	case <-fired:
	case <-time.After(5 * time.Second):
		t.Fatal("stall watch did not fire on a log that stopped growing")
	}
}

// A log that keeps growing is a live transfer, however slow, and must not be
// killed.
func TestWatchSetupStallToleratesSlowProgress(t *testing.T) {
	logPath := filepath.Join(t.TempDir(), "job.log")
	writeFile(t, logPath, "start\n")
	fired := make(chan struct{})
	stop := watchSetupStall(logPath, 300*time.Millisecond, nil, func() { close(fired) })
	defer stop()

	deadline := time.After(900 * time.Millisecond)
	for {
		select {
		case <-fired:
			t.Fatal("stall watch fired while the log was still growing")
		case <-deadline:
			return
		case <-time.After(50 * time.Millisecond):
			f, err := os.OpenFile(logPath, os.O_APPEND|os.O_WRONLY, 0o644)
			if err != nil {
				t.Fatal(err)
			}
			_, _ = f.WriteString("progress\n")
			_ = f.Close()
		}
	}
}

// An unreadable log is unknown evidence, not a stall: killing a live process
// on a failed stat would be worse than waiting out the wall-clock timeout.
func TestWatchSetupStallIgnoresUnstattableLog(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "never-created.log")
	fired := make(chan struct{})
	stop := watchSetupStall(missing, 20*time.Millisecond, nil, func() { close(fired) })
	defer stop()

	select {
	case <-fired:
		t.Fatal("stall watch fired on a log it could not stat")
	case <-time.After(300 * time.Millisecond):
	}
}

// A quiet command is killed at the stall window and reports ErrSetupStalled,
// so callers can retry it differently from a wall-clock expiry. Both surface
// exit code 124.
func TestRunSetupCommandWithStallTimeout_QuietCommandStalls(t *testing.T) {
	dir := t.TempDir()
	paths := NewJobPaths(t.TempDir(), 777)

	start := time.Now()
	ei, err := RunSetupCommandWithStallTimeout("sleep 300", 777, dir, nil, paths, 5*time.Minute, 200*time.Millisecond, "sleep 300")
	elapsed := time.Since(start)

	if !errors.Is(err, ErrSetupStalled) {
		t.Fatalf("error = %v, want ErrSetupStalled", err)
	}
	if ei.ExitCode != 124 {
		t.Fatalf("exit code = %d, want 124 (timeout convention)", ei.ExitCode)
	}
	if elapsed > 30*time.Second {
		t.Fatalf("stalled setup should be killed at the stall window, took %s", elapsed)
	}
}

// Exercise the complete setup-command wrapper: an advancing progress probe must
// keep a quiet HF download alive through the outer stall monitor.
func TestRunSetupCommandWithProgress_ToleratesQuietLogWithProgress(t *testing.T) {
	dir := t.TempDir()
	paths := NewJobPaths(t.TempDir(), 779)
	var probes atomic.Int64

	ei, err := RunSetupCommandWithProgress(
		context.Background(), "sleep 1", 779, dir, nil, paths, 5*time.Second, 200*time.Millisecond,
		func() int64 { return probes.Add(1) }, nil, "sleep 1",
	)
	if err != nil {
		t.Fatalf("quiet setup with increasing transfer progress failed: %v", err)
	}
	if ei.ExitCode != 0 {
		t.Fatalf("exit code = %d, want 0", ei.ExitCode)
	}
	if got := probes.Load(); got < 2 {
		t.Fatalf("progress probe calls = %d, want initial and outer-monitor samples", got)
	}
}

// A wall-clock expiry must not be reported as a stall, even with the stall
// watch armed: the command was producing output right up to the deadline.
func TestRunSetupCommandWithStallTimeout_DeadlineExpiryIsNotAStall(t *testing.T) {
	dir := t.TempDir()
	paths := NewJobPaths(t.TempDir(), 778)

	ei, err := RunSetupCommandWithStallTimeout("while true; do echo working; sleep 0.05; done", 778, dir, nil, paths, time.Second, 10*time.Second, "while true; do echo working; sleep 0.05; done")

	if err == nil {
		t.Fatal("expected an error from the timed-out setup command")
	}
	if errors.Is(err, ErrSetupStalled) {
		t.Fatalf("a chatty command that hit its deadline must not report a stall: %v", err)
	}
	if ei.ExitCode != 124 {
		t.Fatalf("exit code = %d, want 124 (timeout convention)", ei.ExitCode)
	}
}

// wb188: hf download logs a line only when a whole file finishes, so a large
// file downloading slowly leaves the log quiet past the stall bound while
// bytes arrive. Growth reported by the progress probe is activity.
func TestWatchSetupStallToleratesQuietLogWithProgress(t *testing.T) {
	logPath := filepath.Join(t.TempDir(), "job.log")
	writeFile(t, logPath, "Fetching 14 files:  64%| 9/14\n")
	var bytes atomic.Int64
	probe := func() int64 { return bytes.Add(1 << 20) }
	fired := make(chan struct{})
	stop := watchSetupStall(logPath, 300*time.Millisecond, probe, func() { close(fired) })
	defer stop()

	select {
	case <-fired:
		t.Fatal("stall watch fired while the progress probe kept growing")
	case <-time.After(900 * time.Millisecond):
	}
}

// A probe that cannot read (-1) is unknown, not progress: a quiet log still
// stalls.
func TestWatchSetupStallFailedProbeIsNotProgress(t *testing.T) {
	logPath := filepath.Join(t.TempDir(), "job.log")
	writeFile(t, logPath, "quiet\n")
	fired := make(chan struct{})
	stop := watchSetupStall(logPath, 20*time.Millisecond, func() int64 { return -1 }, func() { close(fired) })
	defer stop()

	select {
	case <-fired:
	case <-time.After(5 * time.Second):
		t.Fatal("stall watch did not fire with a quiet log and an unreadable probe")
	}
}

// A probe whose value stops changing gives no activity either.
func TestWatchSetupStallFiresWhenProgressStops(t *testing.T) {
	logPath := filepath.Join(t.TempDir(), "job.log")
	writeFile(t, logPath, "quiet\n")
	fired := make(chan struct{})
	stop := watchSetupStall(logPath, 20*time.Millisecond, func() int64 { return 42 }, func() { close(fired) })
	defer stop()

	select {
	case <-fired:
	case <-time.After(5 * time.Second):
		t.Fatal("stall watch did not fire once the probe stopped changing")
	}
}

// Rentals export HF_HOME in the agent's environment (bootstrap.sh), not in
// the job's. The probe must watch where the download process writes, which
// is the job overlay merged over this process's environment.
func TestHFDownloadProgressBytesReadsProcessHFHome(t *testing.T) {
	hfHome := t.TempDir()
	writeFile(t, filepath.Join(hfHome, "blob.incomplete"), "1234567")
	t.Setenv("HF_HOME", hfHome)
	t.Setenv("HF_HUB_CACHE", "")
	t.Setenv("HF_XET_CACHE", "")
	if got := HFDownloadProgressBytes([]string{"SOME_JOB_VAR=1"}); got != 7 {
		t.Fatalf("probe = %d bytes, want the 7 bytes under the process HF_HOME", got)
	}
}

// A job's own HF_HOME overrides the process one, as it does for the child.
func TestHFDownloadProgressBytesJobOverridesProcess(t *testing.T) {
	processHome := t.TempDir()
	writeFile(t, filepath.Join(processHome, "x"), "123")
	jobHome := t.TempDir()
	writeFile(t, filepath.Join(jobHome, "y"), "12345")
	t.Setenv("HF_HOME", processHome)
	t.Setenv("HF_HUB_CACHE", "")
	t.Setenv("HF_XET_CACHE", "")
	if got := HFDownloadProgressBytes([]string{"HF_HOME=" + jobHome}); got != 5 {
		t.Fatalf("probe = %d bytes, want the job HF_HOME's 5 bytes", got)
	}
}

func TestEnvValueLastWriterWins(t *testing.T) {
	if got := envValue([]string{"K=first", "K=second"}, "K"); got != "second" {
		t.Fatalf("envValue = %q, want the later entry", got)
	}
}
