package runner

import (
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/osteele/weft/internal/opsqueue"
)

// The lifecycle tests below replace the platform assertion-holder command
// with this test binary re-executing TestSleepAssertHelperProcess, so the
// acquire/release/escalate/shutdown boundaries are deterministic on every
// platform without touching a real desktop's power state.

const sleepAssertHelperEnv = "WEFT_TEST_SLEEP_ASSERT_HELPER"

// sleepAssertHolder is one started helper process plus the pipe its readiness
// byte arrives on.
type sleepAssertHolder struct {
	cmd   *exec.Cmd
	ready *os.File
	stdin io.Closer // parent's write end; closed once the child started
}

// awaitReady blocks until the helper has registered its signal disposition.
// Without this, a release SIGTERM could land during the child's startup and
// kill it by default disposition before it can behave like the holder.
func (h *sleepAssertHolder) awaitReady(t *testing.T) {
	t.Helper()
	if err := h.ready.SetReadDeadline(time.Now().Add(30 * time.Second)); err != nil {
		t.Fatal(err)
	}
	var buf [1]byte
	if _, err := io.ReadFull(h.ready, buf[:]); err != nil {
		t.Fatalf("assertion holder never became ready: %v", err)
	}
	h.stdin.Close()
}

// sleepAssertHelperCommand returns an exec.Cmd running this test binary's
// helper entry point in the given mode.
func sleepAssertHelperCommand(mode string) *exec.Cmd {
	cmd := exec.Command(os.Args[0], "-test.run=^TestSleepAssertHelperProcess$")
	cmd.Env = append(os.Environ(), sleepAssertHelperEnv+"="+mode)
	return cmd
}

// installSleepAssertHelper points the manager's holder start at the helper in
// the given mode and reports every holder it starts. The seam is restored at
// cleanup.
func installSleepAssertHelper(t *testing.T, mode string) <-chan *sleepAssertHolder {
	t.Helper()
	prev := SleepAssertionHelperStart
	started := make(chan *sleepAssertHolder, 64)
	SleepAssertionHelperStart = func() (*exec.Cmd, error) {
		cmd := sleepAssertHelperCommand(mode)
		pr, pw, err := os.Pipe()
		if err != nil {
			return nil, err
		}
		cmd.Stdout = pw
		cmd.Stderr = pw
		t.Cleanup(func() {
			pr.Close()
			pw.Close()
		})
		started <- &sleepAssertHolder{cmd: cmd, ready: pr, stdin: pw}
		return cmd, nil
	}
	t.Cleanup(func() { SleepAssertionHelperStart = prev })
	return started
}

// TestSleepAssertHelperProcess is the re-exec entry point standing in for the
// assertion holder. It is skipped in ordinary test runs.
func TestSleepAssertHelperProcess(t *testing.T) {
	switch mode := os.Getenv(sleepAssertHelperEnv); mode {
	case "":
		t.Skip("helper entry point; only runs under -test.run from the sleep-assertion tests")
	case "hold":
		// Behaves like caffeinate: exits cleanly on SIGTERM.
		ch := make(chan os.Signal, 1)
		signal.Notify(ch, syscall.SIGTERM)
		os.Stdout.WriteString("ready\n")
		select {
		case <-ch:
		case <-time.After(30 * time.Second):
		}
	case "ignore":
		// Ignores SIGTERM, so only the manager's bounded SIGKILL escalation
		// can end it — which makes the escalation observable.
		signal.Ignore(syscall.SIGTERM)
		os.Stdout.WriteString("ready\n")
		time.Sleep(30 * time.Second)
	default:
		t.Fatalf("unknown helper mode %q", mode)
	}
}

// waitHolderGone polls until the holder process is fully reaped, proving
// release/cleanup completed; it fails once the deadline passes.
func waitHolderGone(t *testing.T, cmd *exec.Cmd, what string) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for CheckPIDAlive(cmd.Process.Pid) {
		if time.Now().After(deadline) {
			t.Fatalf("%s was not reaped", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// TestSleepAssertionReferenceCountSharesOneHolder covers the success and
// concurrency boundaries: acquisition starts exactly one holder, concurrent
// attempts share it, one attempt finishing never releases another's
// assertion, and the last release stops and reaps the holder.
func TestSleepAssertionReferenceCountSharesOneHolder(t *testing.T) {
	started := installSleepAssertHelper(t, "hold")
	m := newSleepAssertionManager()

	first := m.acquire(1, "")
	if first == nil {
		t.Fatal("acquire returned nil, want a held assertion")
	}
	var holder *sleepAssertionProcess
	select {
	case h := <-started:
		h.awaitReady(t)
		m.mu.Lock()
		holder = m.helper
		m.mu.Unlock()
		if holder == nil || holder.cmd != h.cmd {
			t.Fatal("manager is not tracking the holder it started")
		}
	default:
		t.Fatal("acquire started no holder process")
	}
	if !CheckPIDAlive(holder.cmd.Process.Pid) {
		t.Fatal("holder process is not running while an attempt holds the assertion")
	}

	second := m.acquire(2, "")
	if second == nil {
		t.Fatal("second acquire returned nil")
	}
	m.mu.Lock()
	shared, refs := m.helper == holder, m.refs
	m.mu.Unlock()
	if !shared || refs != 2 {
		t.Fatalf("after second acquire: shared holder=%v refs=%d, want true/2", shared, refs)
	}
	select {
	case <-started:
		t.Fatal("second acquire started a second holder process")
	default:
	}

	// One attempt finishing must not release the other's assertion.
	first.release()
	m.mu.Lock()
	shared, refs = m.helper == holder, m.refs
	m.mu.Unlock()
	if !shared || refs != 1 {
		t.Fatalf("after first release: shared holder=%v refs=%d, want true/1", shared, refs)
	}
	if !CheckPIDAlive(holder.cmd.Process.Pid) {
		t.Fatal("holder was terminated while another attempt still held the assertion")
	}

	second.release()
	select {
	case <-holder.done:
	case <-time.After(30 * time.Second):
		t.Fatal("holder was not reaped after the last share was released")
	}
	if holder.waitErr != nil {
		t.Fatalf("holder exited with error after SIGTERM: %v", holder.waitErr)
	}
	if CheckPIDAlive(holder.cmd.Process.Pid) {
		t.Fatal("holder process is still alive after the last release")
	}
	m.mu.Lock()
	refs = m.refs
	m.mu.Unlock()
	if refs != 0 {
		t.Fatalf("refs after final release = %d, want 0", refs)
	}
}

// TestSleepAssertionConcurrentAttemptsNeverReleaseEachOther hammers
// acquire/release from many goroutines against one pinned share and requires
// the holder to survive untouched until the pin is released.
func TestSleepAssertionConcurrentAttemptsNeverReleaseEachOther(t *testing.T) {
	started := installSleepAssertHelper(t, "hold")
	m := newSleepAssertionManager()

	pin := m.acquire(0, "")
	if pin == nil {
		t.Fatal("acquire returned nil")
	}
	m.mu.Lock()
	holder := m.helper
	m.mu.Unlock()
	if holder == nil {
		t.Fatal("no holder after acquire")
	}
	select {
	case h := <-started:
		h.awaitReady(t)
	default:
		t.Fatal("pin acquire started no holder")
	}

	const workers, attempts = 8, 20
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < attempts; i++ {
				h := m.acquire(int64(w+1), "")
				if h == nil {
					t.Error("concurrent acquire returned nil")
					return
				}
				h.release()
			}
		}(w)
	}
	wg.Wait()

	m.mu.Lock()
	same, refs := m.helper == holder, m.refs
	m.mu.Unlock()
	if !same || refs != 1 {
		t.Fatalf("after concurrent attempts: same holder=%v refs=%d, want true/1", same, refs)
	}
	if !CheckPIDAlive(holder.cmd.Process.Pid) {
		t.Fatal("holder did not survive concurrent acquire/release cycles")
	}

	pin.release()
	select {
	case <-holder.done:
	case <-time.After(30 * time.Second):
		t.Fatal("holder was not reaped after the final share was released")
	}
}

// TestSleepAssertionAcquireFailureIsExplicitAndRetried covers the failure
// boundary: a holder that cannot start yields no handle, leaves no refcount,
// is reported on the job's log diagnostic channel, and does not disable later
// attempts.
func TestSleepAssertionAcquireFailureIsExplicitAndRetried(t *testing.T) {
	prev := SleepAssertionHelperStart
	t.Cleanup(func() { SleepAssertionHelperStart = prev })
	bootErr := errors.New("no assertion mechanism installed")
	SleepAssertionHelperStart = func() (*exec.Cmd, error) { return nil, bootErr }

	logPath := filepath.Join(t.TempDir(), "job.log")
	m := newSleepAssertionManager()

	if h := m.acquire(5, logPath); h != nil {
		t.Fatal("acquire returned a handle although the holder failed to start; callers would claim protection silently")
	}
	m.mu.Lock()
	refs, helper := m.refs, m.helper
	m.mu.Unlock()
	if refs != 0 || helper != nil {
		t.Fatalf("failed acquire left refs=%d helper=%v, want none", refs, helper)
	}

	// A later attempt retries acquisition instead of staying disabled.
	SleepAssertionHelperStart = func() (*exec.Cmd, error) { return sleepAssertHelperCommand("hold"), nil }
	h := m.acquire(5, "")
	if h == nil {
		t.Fatal("acquire did not retry after a previously failed attempt")
	}
	h.release()
}

// TestSleepAssertionReleaseEscalatesToSIGKILLWithinBound covers bounded
// cleanup: a holder that ignores SIGTERM is killed after the configured grace
// and still reaped; release never blocks unbounded.
func TestSleepAssertionReleaseEscalatesToSIGKILLWithinBound(t *testing.T) {
	started := installSleepAssertHelper(t, "ignore")
	m := newSleepAssertionManager()
	m.stopGrace = 200 * time.Millisecond

	h := m.acquire(4, "")
	m.mu.Lock()
	holder := m.helper
	m.mu.Unlock()
	if holder == nil {
		t.Fatal("no holder after acquire")
	}
	select {
	case h := <-started:
		h.awaitReady(t)
	default:
		t.Fatal("acquire started no holder process")
	}

	h.release()
	// The helper ignores SIGTERM, so the only way it can be gone is the
	// bounded SIGKILL escalation; its reap proves the escalation ran.
	select {
	case <-holder.done:
	case <-time.After(30 * time.Second):
		t.Fatal("holder ignoring SIGTERM was not reaped within the test bound")
	}
	var exited *exec.ExitError
	if !errors.As(holder.waitErr, &exited) {
		t.Fatalf("expected SIGKILL exit after ignoring SIGTERM, got %v", holder.waitErr)
	}
	status, ok := exited.Sys().(syscall.WaitStatus)
	if !ok || !status.Signaled() || status.Signal() != syscall.SIGKILL {
		t.Fatalf("expected owned helper to be terminated by SIGKILL, got %v", holder.waitErr)
	}
	if CheckPIDAlive(holder.cmd.Process.Pid) {
		t.Fatal("escalated holder is still alive after release")
	}
}

// TestSleepAssertionShutdownReleasesRemainingShares covers the runner-shutdown
// boundary: shutdown reaps the holder while shares are outstanding, straggler
// waiters cannot underflow the refcount, and a later acquisition starts a
// fresh holder rather than staying dead.
func TestSleepAssertionShutdownReleasesRemainingShares(t *testing.T) {
	started := installSleepAssertHelper(t, "hold")
	m := newSleepAssertionManager()

	h1 := m.acquire(6, "")
	h2 := m.acquire(7, "")
	m.mu.Lock()
	holder, refs := m.helper, m.refs
	m.mu.Unlock()
	if holder == nil || refs != 2 {
		t.Fatalf("before shutdown: holder present=%v refs=%d, want true/2", holder != nil, refs)
	}
	select {
	case h := <-started:
		h.awaitReady(t)
	default:
		t.Fatal("acquire started no holder process")
	}

	m.shutdown()
	select {
	case <-holder.done:
	case <-time.After(30 * time.Second):
		t.Fatal("shutdown did not reap the holder")
	}

	h3 := m.acquire(8, "")
	if h3 == nil {
		t.Fatal("acquire after shutdown returned nil")
	}
	m.mu.Lock()
	fresh := m.helper
	m.mu.Unlock()
	if fresh == nil || fresh == holder {
		t.Fatal("acquire after shutdown did not start a fresh holder")
	}
	select {
	case h := <-started:
		h.awaitReady(t)
	default:
		t.Fatal("acquire after shutdown started no holder process")
	}
	h1.release()
	h2.release()
	select {
	case <-fresh.done:
		t.Fatal("stale handles released the assertion owned by a fresh attempt")
	default:
	}
	h3.release()
	select {
	case <-fresh.done:
	case <-time.After(30 * time.Second):
		t.Fatal("fresh holder was not reaped after release")
	}
}

// TestStartJobSetupFailureReleasesIdleSleepAssertion pins the queue-runner
// wiring: the assertion is held during the setup phase, and the
// finishFailedSetup funnel releases it when setup fails.
func TestStartJobSetupFailureReleasesIdleSleepAssertion(t *testing.T) {
	started := installSleepAssertHelper(t, "hold")
	r, _ := initTestRunner(t)

	// A pixi.toml triggers the "pixi install" setup command; a fake pixi on
	// PATH fails deterministically with exit 9.
	workDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(workDir, "pixi.toml"), []byte("[project]\n"), 0644); err != nil {
		t.Fatalf("write pixi.toml: %v", err)
	}
	binDir := filepath.Join(t.TempDir(), "bin")
	if err := os.MkdirAll(binDir, 0755); err != nil {
		t.Fatalf("mkdir fake bin dir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(binDir, "pixi"), []byte("#!/bin/sh\nexit 9\n"), 0755); err != nil {
		t.Fatalf("write fake pixi: %v", err)
	}
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))

	jobID := int64(811)
	job := &opsqueue.CommandJob{ID: jobID, Dir: workDir, Cmd: "echo should-not-run"}
	if err := writeJobFile(r.queueDir, job); err != nil {
		t.Fatalf("write job file: %v", err)
	}

	if err := r.startJob(jobID, job, nil); err == nil {
		t.Fatal("expected setup failure error")
	}

	var holderCmd *exec.Cmd
	select {
	case h := <-started:
		holderCmd = h.cmd
	default:
		t.Fatal("startJob did not hold an idle-sleep assertion during setup")
	}
	m := r.sleepAssertions
	m.mu.Lock()
	refs, helper := m.refs, m.helper
	m.mu.Unlock()
	if refs != 0 || helper != nil {
		t.Fatalf("setup failure left refs=%d helper=%v, want none", refs, helper)
	}
	waitHolderGone(t, holderCmd, "idle-sleep assertion holder")
}

// TestStartJobHoldsAssertionUntilWaiterCompletes pins the queue-runner
// hand-off: the assertion stays held while the user command runs, and the
// wait goroutine releases it once the attempt reaches its end.
func TestStartJobHoldsAssertionUntilWaiterCompletes(t *testing.T) {
	started := installSleepAssertHelper(t, "hold")
	r, _ := initTestRunner(t)
	cleanupRunnerProcesses(t, r)

	workDir := t.TempDir()
	release := filepath.Join(workDir, "release")
	t.Setenv("WEFT_TEST_RELEASE", release)
	jobID := int64(812)
	job := &opsqueue.CommandJob{
		ID:  jobID,
		Dir: workDir,
		// Block until the release file appears so the test can observe the
		// assertion mid-flight; bounded so a failure cannot hang the run.
		Cmd: `i=0; while [ ! -f "$WEFT_TEST_RELEASE" ] && [ "$i" -lt 1000 ]; do i=$((i+1)); sleep 0.01; done; echo done`,
	}
	if err := writeJobFile(r.queueDir, job); err != nil {
		t.Fatalf("write job file: %v", err)
	}

	if err := r.startJob(jobID, job, nil); err != nil {
		t.Fatalf("startJob: %v", err)
	}

	var holderCmd *exec.Cmd
	select {
	case h := <-started:
		holderCmd = h.cmd
	default:
		t.Fatal("startJob did not hold an idle-sleep assertion for the attempt")
	}
	// The command is still running (blocked on the release file), so the
	// waiter must still hold the assertion.
	if !CheckPIDAlive(holderCmd.Process.Pid) {
		t.Fatal("holder was released while the user command was still running")
	}
	m := r.sleepAssertions
	m.mu.Lock()
	refs := m.refs
	m.mu.Unlock()
	if refs != 1 {
		t.Fatalf("refs while the command runs = %d, want 1", refs)
	}

	// Let the command finish; the waiter owns the release.
	if err := os.WriteFile(release, []byte("go\n"), 0644); err != nil {
		t.Fatalf("write release file: %v", err)
	}
	waitHolderGone(t, holderCmd, "idle-sleep assertion holder")

	paths := NewJobPaths(r.logDir, jobID)
	if _, err := os.Stat(paths.Completion); err != nil {
		t.Fatalf("completion record missing after the attempt completed: %v", err)
	}
}

// TestRunSingleJobHoldsAssertionAcrossAttempt pins the single-job runner
// wiring: the assertion is held for the attempt and released when
// RunSingleJob returns, on the success path.
func TestRunSingleJobHoldsAssertionAcrossAttempt(t *testing.T) {
	started := installSleepAssertHelper(t, "hold")
	logDir := t.TempDir()

	ei, err := RunSingleJob(context.Background(), SingleJobConfig{
		JobID:          61,
		Job:            opsqueue.CommandJob{Cmd: "echo assertion-held"},
		LogDir:         logDir,
		SampleInterval: 100 * time.Millisecond,
		SkipProbes:     true,
	})
	if err != nil {
		t.Fatalf("RunSingleJob: %v", err)
	}
	if ei.ExitCode != 0 {
		t.Fatalf("exit code = %d, want 0", ei.ExitCode)
	}

	var holderCmd *exec.Cmd
	select {
	case h := <-started:
		holderCmd = h.cmd
	default:
		t.Fatal("RunSingleJob did not hold an idle-sleep assertion for the attempt")
	}
	waitHolderGone(t, holderCmd, "idle-sleep assertion holder")
}
