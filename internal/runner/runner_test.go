package runner

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/osteele/weft/internal/artifacts"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/oplog"
	"github.com/osteele/weft/internal/opsqueue"
	srcsync "github.com/osteele/weft/internal/sync"
)

func TestWithLimitsDisabledAndMissingNote(t *testing.T) {
	disabled := New(Config{WithLimitsEnabled: new(bool)})
	if got := disabled.withLimitsExecutable(); got != "" {
		t.Fatalf("disabled wrapper path = %q, want empty", got)
	}

	var log strings.Builder
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&log, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })
	missing := New(Config{WithLimitsPath: filepath.Join(t.TempDir(), "not-installed")})
	for range 2 {
		if got := missing.withLimitsExecutable(); got != "" {
			t.Fatalf("missing wrapper path = %q, want empty", got)
		}
	}
	if got := strings.Count(log.String(), "with-limits unavailable"); got != 1 {
		t.Fatalf("missing-wrapper warning count = %d, want one; log: %s", got, log.String())
	}

	for name, runner := range map[string]*Runner{"disabled": disabled, "missing": missing} {
		logPath := filepath.Join(t.TempDir(), "job.log")
		proc, err := startProcessWithLimits("printf unwrapped", "", nil, logPath, runner.withLimitsExecutable())
		if err != nil {
			t.Fatalf("%s startProcessWithLimits: %v", name, err)
		}
		if err := proc.Wait(); err != nil {
			t.Fatalf("%s unwrapped process: %v", name, err)
		}
		output, err := os.ReadFile(logPath)
		if err != nil || string(output) != "unwrapped" {
			t.Fatalf("%s process output = %q, err=%v", name, output, err)
		}
	}
}

func gpuMemPtr(n int) *int { return &n }

func initTestRunner(t *testing.T) (*Runner, string) {
	t.Helper()

	baseDir := t.TempDir()
	// Source preparation replaces ~/.cache/weft/jobs/<jobID>; a runner test
	// must never reach a real host's per-job runtime namespace.
	t.Setenv("HOME", filepath.Join(baseDir, "home"))
	queueDir := filepath.Join(baseDir, "queue")
	logDir := filepath.Join(baseDir, "logs")
	if err := os.MkdirAll(queueDir, 0755); err != nil {
		t.Fatalf("mkdir queue dir: %v", err)
	}
	if err := os.MkdirAll(logDir, 0755); err != nil {
		t.Fatalf("mkdir log dir: %v", err)
	}

	r := New(Config{
		QueueDir:          queueDir,
		LogDir:            logDir,
		WithLimitsEnabled: new(bool),
	})
	r.state = NewState()
	r.cpuConfig = DefaultCPUConfig()
	r.cpuCount = 8
	fixedNow := time.Unix(1_700_000_000, 0).UTC()
	r.nowFunc = func() time.Time { return fixedNow }

	oplogPath := filepath.Join(baseDir, "operations.log")
	if err := oplog.Init(oplogPath, 0); err != nil {
		t.Fatalf("init oplog: %v", err)
	}
	t.Cleanup(func() {
		if err := oplog.Close(); err != nil {
			t.Fatalf("close oplog: %v", err)
		}
	})

	return r, oplogPath
}

// startJob exercises the shared start stages synchronously for stage-specific
// tests. Main-loop tests exercise preparation and launch ownership through
// startTestLoop.
func (r *Runner) startJob(jobID int64, job *opsqueue.CommandJob, preResolvedGPUDevices []string, reservedAllotment ...int) error {
	jobIDStr := strconv.FormatInt(jobID, 10)
	switch r.screenStart(jobID, job) {
	case screenWait:
		fmt.Printf("Job %s: waiting for dependencies\n", ids.FormatJobID(jobID))
		return errRequeue
	case screenClosed:
		return nil
	}

	// Resolve GPU devices (use pre-resolved if available, otherwise resolve now)
	rj := &RunnerJob{Data: job, ID: jobID}
	var gpuDevices []string
	jobHasGPU := job.GPUClass != "" || len(GetJobGPUDevices(job)) > 0

	if len(preResolvedGPUDevices) > 0 {
		gpuDevices = preResolvedGPUDevices
	} else if jobHasGPU {
		canStart, resolvedGPUDevices := r.gpuInv.CanStartGPUJob(r.state, rj)
		if !canStart {
			return errRequeue
		}
		gpuDevices = resolvedGPUDevices
	}

	paths := NewJobPaths(r.logDir, jobID)
	if requested := requestedGPUCount(job); requested > 1 && len(gpuDevices) < requested {
		detail := fmt.Sprintf("gpu_count_preflight_failed: requested=%d visible=%d", requested, len(gpuDevices))
		return r.rejectPreflight(job, paths, db.FailureReasonGPUCountPreflightFailed, detail)
	}

	// Archive previous attempt's artifacts before either preflight or full
	// startup runs, so a fresh attempt starts with a clean slate. A rename
	// failure here would leave the prior .status in place and cause
	// JobCompleted() to skip the job on the next tick — log loudly.
	if err := ArchiveExistingFiles(r.logDir, jobID); err != nil {
		slog.Warn("archive prior attempt artifacts", "component", "runner", "job_id", jobID, "error", err)
	}

	stagingStarted := time.Now()
	inputs, failure := r.prepareAttemptInputs(context.Background(), jobID, job)
	if failure == nil {
		failure = r.commitPreparedInputs(job, inputs)
	}
	if failure != nil {
		return r.applyStageFailure(job, paths, failure)
	}
	allotment := 0
	if len(reservedAllotment) > 0 {
		allotment = reservedAllotment[0]
	}
	launch := r.reserveAttempt(jobID, job, inputs, gpuDevices, allotment, time.Since(stagingStarted), func(rs RunningJobState) bool {
		r.state.AddRunning(jobIDStr, rs)
		return true
	})
	return r.runLaunch(launch)
}

func writeFakeNvidiaSmi(t *testing.T, dir, output string) string {
	t.Helper()

	binDir := filepath.Join(dir, "bin")
	if err := os.MkdirAll(binDir, 0755); err != nil {
		t.Fatalf("mkdir fake bin dir: %v", err)
	}

	path := filepath.Join(binDir, "nvidia-smi")
	script := "#!/bin/sh\ncat <<'EOF'\n" + output + "EOF\n"
	if err := os.WriteFile(path, []byte(script), 0755); err != nil {
		t.Fatalf("write fake nvidia-smi: %v", err)
	}
	return binDir
}

func assertJobNotStarted(t *testing.T, logDir string, jobID int64) {
	t.Helper()

	paths := NewJobPaths(logDir, jobID)
	for _, path := range []string{paths.Log, paths.Meta, paths.Status, paths.PID, paths.PGID} {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Fatalf("expected %s to be absent, got err=%v", path, err)
		}
	}
}

func cleanupRunnerProcesses(t *testing.T, r *Runner) {
	t.Helper()
	t.Cleanup(func() {
		// Join preparation workers that may be writing and every launch
		// goroutine first, so each started process is registered below.
		r.stopAsyncStarts()
		r.processesMu.Lock()
		processes := make([]*Process, 0, len(r.processes))
		for _, proc := range r.processes {
			processes = append(processes, proc)
		}
		r.processesMu.Unlock()
		for _, proc := range processes {
			KillProcessGroup(proc.PGID)
		}
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			r.processesMu.Lock()
			remaining := len(r.processes) + len(r.finalizingWorkdirs)
			r.processesMu.Unlock()
			if remaining == 0 {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Error("runner processes or terminal finalization did not finish")
	})
}

func forceBenchmarkIdleGate(r *Runner) {
	r.benchCfg = BenchmarkConfig{
		CPUThreshold:  -1,
		RAMThreshold:  101,
		GPUThreshold:  101,
		VRAMThreshold: 101,
		IdleSamples:   1,
	}
	r.cpuConfig.HostLoadCeiling = 0
	r.gpuInv = &GPUInventory{}
}

func TestTryStartNextJob_GPUClassBlockedByExternalVRAM_RequeuesWithoutStarting(t *testing.T) {
	r, oplogPath := initTestRunner(t)
	// The subject is the GPU gate; the real host's load must not decide first.
	r.cpuConfig.HostLoadCeiling = 0

	fakeBinDir := writeFakeNvidiaSmi(t, filepath.Dir(oplogPath), "0, 28672, 81920\n1, 50176, 81920\n")
	t.Setenv("PATH", fakeBinDir+string(os.PathListSeparator)+os.Getenv("PATH"))

	r.gpuInv = &GPUInventory{
		Devices: []GPUInfo{
			{Index: "0", Name: "NVIDIA A100-PCIE-80GB", TotalMemGB: 80},
			{Index: "1", Name: "NVIDIA A100-PCIE-80GB", TotalMemGB: 80},
		},
		hasNvidiaSmi: true,
	}

	jobID := int64(101)
	job := &opsqueue.CommandJob{
		ID:       jobID,
		Dir:      t.TempDir(),
		Cmd:      "echo should-not-run",
		GPUClass: "a100",
		GPUMem:   gpuMemPtr(60),
	}
	if err := writeJobFile(r.queueDir, job); err != nil {
		t.Fatalf("write job file: %v", err)
	}
	r.state.AddPending(jobID)

	r.tryStartNextJob()

	if len(r.state.Pending) != 1 || r.state.Pending[0] != jobID {
		t.Fatalf("pending = %v, want [%d]", r.state.Pending, jobID)
	}
	if got := r.state.RunningCount(); got != 0 {
		t.Fatalf("running count = %d, want 0", got)
	}

	assertJobNotStarted(t, r.logDir, jobID)

	entries, err := oplog.ReadEntries(oplogPath)
	if err != nil {
		t.Fatalf("read oplog: %v", err)
	}
	// The blocked job records only why it was held; nothing about a start or
	// failure.
	if len(entries) != 1 || entries[0].Operation != "queue.held" || entries[0].JobID != jobID ||
		!strings.HasPrefix(entries[0].Detail, "gpu gate:") {
		t.Fatalf("oplog = %v, want one queue.held entry with the gpu gate reason", entries)
	}
}

type recordingPostJobManager struct {
	waitErrFor func(workdir string) error
	captures   []PostJobCapture
}

func (m *recordingPostJobManager) WaitForWorkdir(workdir string) error {
	if m.waitErrFor == nil {
		return nil
	}
	return m.waitErrFor(workdir)
}

func (*recordingPostJobManager) WaitForAll() {}

func (m *recordingPostJobManager) StartPostJob(_ context.Context, capture PostJobCapture) {
	m.captures = append(m.captures, capture)
}

var errPostJobCustodyRefusal = errors.New("retained publication custody is unresolved")

// A custody refusal must not start the job, must not drop the queued entry,
// and must surface the operator-actionable refusal as the pending reason.
func TestTryStartNextJob_PostJobCustodyRefusalKeepsJobPendingWithoutStarting(t *testing.T) {
	r, _ := initTestRunner(t)
	r.cpuConfig.HostLoadCeiling = 0
	r.gpuInv = &GPUInventory{}

	refusedDir := t.TempDir()
	manager := &recordingPostJobManager{
		waitErrFor: func(workdir string) error {
			if workdir == refusedDir {
				return errPostJobCustodyRefusal
			}
			return nil
		},
	}
	r.PostJobManager = manager

	jobID := int64(104)
	job := &opsqueue.CommandJob{
		ID:  jobID,
		Dir: refusedDir,
		Cmd: "echo should-not-run",
	}
	if err := writeJobFile(r.queueDir, job); err != nil {
		t.Fatalf("write job file: %v", err)
	}
	r.state.AddPending(jobID)

	// The custody wait runs on a preparation worker: one pass starts it,
	// the next integrates the refusal.
	runAdmissionPasses(t, r, 2)

	if got := r.state.Pending; len(got) != 1 || got[0] != jobID {
		t.Fatalf("pending = %v, want [%d]; a custody refusal must preserve the queued entry", got, jobID)
	}
	reason := r.state.PendingReasons[fmt.Sprintf("%d", jobID)]
	if !strings.Contains(reason, errPostJobCustodyRefusal.Error()) {
		t.Fatalf("pending reason = %q, want the propagated custody refusal", reason)
	}
	assertJobNotStarted(t, r.logDir, jobID)
}

// A refusal fences only its own workdir: the refused job stays queued with
// its blocker while an unrelated healthy job still starts.
func TestTryStartNextJob_CustodyRefusalAdvancesUnrelatedWorkdir(t *testing.T) {
	r, _ := initTestRunner(t)
	r.cpuConfig.HostLoadCeiling = 0
	r.gpuInv = &GPUInventory{}
	cleanupRunnerProcesses(t, r)

	refusedDir, healthyDir := t.TempDir(), t.TempDir()
	manager := &recordingPostJobManager{
		waitErrFor: func(workdir string) error {
			if workdir == refusedDir {
				return errPostJobCustodyRefusal
			}
			return nil
		},
	}
	r.PostJobManager = manager

	refusedID, healthyID := int64(105), int64(106)
	for _, job := range []*opsqueue.CommandJob{
		{ID: refusedID, Dir: refusedDir, Cmd: "echo refused"},
		{ID: healthyID, Dir: healthyDir, Cmd: "sleep 5"},
	} {
		if err := writeJobFile(r.queueDir, job); err != nil {
			t.Fatalf("write job file %d: %v", job.ID, err)
		}
		r.state.AddPending(job.ID)
	}

	// Two admission passes: the first starts both custody waits, the
	// second refuses the head and admits the unrelated healthy job.
	runAdmissionPasses(t, r, 2)

	if got := r.state.Pending; len(got) != 1 || got[0] != refusedID {
		t.Fatalf("pending = %v, want [%d]", got, refusedID)
	}
	reason := r.state.PendingReason(refusedID)
	if !strings.Contains(reason, errPostJobCustodyRefusal.Error()) {
		t.Fatalf("refused pending reason = %q, want the propagated custody refusal", reason)
	}
	if _, ok := r.state.GetRunning(fmt.Sprintf("%d", healthyID)); !ok {
		t.Fatalf("healthy job %d was not started; running=%v", healthyID, r.state.RunningIDs())
	}
	assertJobNotStarted(t, r.logDir, refusedID)
}

// A benchmark head's WaitForAll barrier drains workers, not parked custody:
// the workdir admission check still gates the start.
func TestTryStartNextJob_BenchmarkDrainsAllButStillChecksWorkdirCustody(t *testing.T) {
	r, _ := initTestRunner(t)
	forceBenchmarkIdleGate(r)

	workDir := t.TempDir()
	manager := &recordingPostJobManager{
		waitErrFor: func(workdir string) error {
			if workdir == workDir {
				return errPostJobCustodyRefusal
			}
			return nil
		},
	}
	r.PostJobManager = manager

	benchmarkID := int64(107)
	benchmark := &opsqueue.CommandJob{
		ID:   benchmarkID,
		Dir:  workDir,
		Cmd:  "echo benchmark",
		Tags: []string{"benchmark-isolation"},
	}
	if err := writeJobFile(r.queueDir, benchmark); err != nil {
		t.Fatalf("write benchmark job file: %v", err)
	}
	r.state.AddPending(benchmarkID)

	runAdmissionPasses(t, r, 2)

	if got := r.state.Pending; len(got) != 1 || got[0] != benchmarkID {
		t.Fatalf("pending = %v, want [%d]", got, benchmarkID)
	}
	reason := r.state.PendingReason(benchmarkID)
	if !strings.Contains(reason, errPostJobCustodyRefusal.Error()) {
		t.Fatalf("pending reason = %q, want the propagated custody refusal", reason)
	}
	if got := r.state.RunningCount(); got != 0 {
		t.Fatalf("running count = %d, want 0", got)
	}
	assertJobNotStarted(t, r.logDir, benchmarkID)
}

// The gated-benchmark bypass skips the benchmark barrier, not custody: a
// candidate whose workdir custody is refused stays pending while an
// unrelated healthy candidate still starts.
func TestTryStartNextJob_GatedBenchmarkCandidateCannotSkipCustodyCheck(t *testing.T) {
	r, _ := initTestRunner(t)
	cleanupRunnerProcesses(t, r)
	forceBenchmarkIdleGate(r)

	benchmarkDir, refusedDir, healthyDir := t.TempDir(), t.TempDir(), t.TempDir()
	release := filepath.Join(healthyDir, "release")
	t.Setenv("WEFT_TEST_CUSTODY_RELEASE", release)
	manager := &recordingPostJobManager{
		waitErrFor: func(workdir string) error {
			if workdir == refusedDir {
				return errPostJobCustodyRefusal
			}
			return nil
		},
	}
	r.PostJobManager = manager

	benchmarkID, refusedID, healthyID := int64(108), int64(109), int64(110)
	for _, job := range []*opsqueue.CommandJob{
		{ID: benchmarkID, Dir: benchmarkDir, Cmd: "echo benchmark", Tags: []string{"benchmark-isolation"}},
		{ID: refusedID, Dir: refusedDir, Cmd: "echo refused"},
		{ID: healthyID, Dir: healthyDir, Cmd: `i=0; while [ ! -f "$WEFT_TEST_CUSTODY_RELEASE" ] && [ "$i" -lt 1000 ]; do i=$((i+1)); sleep 0.01; done; test -f "$WEFT_TEST_CUSTODY_RELEASE"`},
	} {
		if err := writeJobFile(r.queueDir, job); err != nil {
			t.Fatalf("write job file %d: %v", job.ID, err)
		}
		r.state.AddPending(job.ID)
	}

	// Custody waits run on preparation workers within the custody bound:
	// the benchmark and refused candidates wait first, the healthy one
	// after a slot frees, and it starts past the idle-gated benchmark once
	// its own custody is established.
	runAdmissionPasses(t, r, 3)

	reason := r.state.PendingReason(refusedID)
	if !strings.Contains(reason, errPostJobCustodyRefusal.Error()) {
		t.Fatalf("refused candidate reason = %q, want the propagated custody refusal", reason)
	}
	if got := r.state.Pending; len(got) != 2 || got[0] != benchmarkID || got[1] != refusedID {
		t.Fatalf("pending = %v, want [%d %d]", got, benchmarkID, refusedID)
	}
	if _, ok := r.state.GetRunning(fmt.Sprintf("%d", healthyID)); !ok {
		t.Fatalf("healthy candidate %d was not started; running=%v", healthyID, r.state.RunningIDs())
	}
	assertJobNotStarted(t, r.logDir, refusedID)
	assertJobNotStarted(t, r.logDir, benchmarkID)
	if err := os.WriteFile(release, nil, 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestTryStartNextJob_BenchmarkWarmupRecordsPendingReason(t *testing.T) {
	r, _ := initTestRunner(t)

	r.state.AddRunning("900", RunningJobState{
		StartedAt:   r.now().Unix(),
		WarmupUntil: r.now().Unix() + 60,
	})

	jobID := int64(123)
	job := &opsqueue.CommandJob{
		ID:   jobID,
		Dir:  t.TempDir(),
		Cmd:  "echo benchmark",
		Tags: []string{"benchmark-isolation"},
	}
	if err := writeJobFile(r.queueDir, job); err != nil {
		t.Fatalf("write job file: %v", err)
	}
	r.state.AddPending(jobID)

	r.tryStartNextJob()

	if len(r.state.Pending) != 1 || r.state.Pending[0] != jobID {
		t.Fatalf("pending = %v, want [%d]", r.state.Pending, jobID)
	}
	got := r.state.PendingReasons[fmt.Sprintf("%d", jobID)]
	want := "benchmark gate: waiting for propitious conditions (runner warmup)"
	if got != want {
		t.Fatalf("pending reason = %q, want %q", got, want)
	}
	assertJobNotStarted(t, r.logDir, jobID)
}

func TestTryStartNextJob_SkipsBenchmarkIdleGateForLaterJob(t *testing.T) {
	r, _ := initTestRunner(t)
	cleanupRunnerProcesses(t, r)
	forceBenchmarkIdleGate(r)

	benchmarkID := int64(121)
	benchmark := &opsqueue.CommandJob{
		ID:   benchmarkID,
		Dir:  t.TempDir(),
		Cmd:  "echo benchmark",
		Tags: []string{"benchmark-isolation"},
	}
	if err := writeJobFile(r.queueDir, benchmark); err != nil {
		t.Fatalf("write benchmark job file: %v", err)
	}

	laterID := int64(122)
	later := &opsqueue.CommandJob{
		ID:  laterID,
		Dir: t.TempDir(),
		Cmd: "sleep 5",
	}
	if err := writeJobFile(r.queueDir, later); err != nil {
		t.Fatalf("write later job file: %v", err)
	}

	r.state.AddPending(benchmarkID)
	r.state.AddPending(laterID)

	r.tryStartNextJob()

	if got := r.state.Pending; len(got) != 1 || got[0] != benchmarkID {
		t.Fatalf("pending = %v, want [%d]", got, benchmarkID)
	}
	if _, ok := r.state.GetRunning(fmt.Sprintf("%d", laterID)); !ok {
		t.Fatalf("later job %d was not started; running=%v", laterID, r.state.RunningIDs())
	}
	assertJobNotStarted(t, r.logDir, benchmarkID)
}

func TestTryStartNextJob_DoesNotSkipBenchmarkForLaterBenchmark(t *testing.T) {
	r, _ := initTestRunner(t)
	forceBenchmarkIdleGate(r)

	firstID := int64(131)
	first := &opsqueue.CommandJob{
		ID:   firstID,
		Dir:  t.TempDir(),
		Cmd:  "echo first",
		Tags: []string{"benchmark-isolation"},
	}
	secondID := int64(132)
	second := &opsqueue.CommandJob{
		ID:   secondID,
		Dir:  t.TempDir(),
		Cmd:  "echo second",
		Tags: []string{"benchmark-isolation"},
	}
	for _, job := range []*opsqueue.CommandJob{first, second} {
		if err := writeJobFile(r.queueDir, job); err != nil {
			t.Fatalf("write job file %d: %v", job.ID, err)
		}
		r.state.AddPending(job.ID)
	}

	r.tryStartNextJob()

	if got := r.state.Pending; len(got) != 2 || got[0] != firstID || got[1] != secondID {
		t.Fatalf("pending = %v, want [%d %d]", got, firstID, secondID)
	}
	if got := r.state.RunningCount(); got != 0 {
		t.Fatalf("running count = %d, want 0", got)
	}
}

func TestTryStartNextJob_SkipsDependencyBlockedCandidateAfterBenchmark(t *testing.T) {
	r, _ := initTestRunner(t)
	cleanupRunnerProcesses(t, r)
	forceBenchmarkIdleGate(r)

	benchmarkID := int64(141)
	waitingID := int64(142)
	eligibleID := int64(143)
	jobs := []*opsqueue.CommandJob{
		{
			ID:   benchmarkID,
			Dir:  t.TempDir(),
			Cmd:  "echo benchmark",
			Tags: []string{"benchmark-isolation"},
		},
		{
			ID:   waitingID,
			Dir:  t.TempDir(),
			Cmd:  "echo waiting",
			Deps: "999999",
		},
		{
			ID:  eligibleID,
			Dir: t.TempDir(),
			Cmd: "sleep 5",
		},
	}
	for _, job := range jobs {
		if err := writeJobFile(r.queueDir, job); err != nil {
			t.Fatalf("write job file %d: %v", job.ID, err)
		}
		r.state.AddPending(job.ID)
	}

	r.tryStartNextJob()

	if got := r.state.Pending; len(got) != 2 || got[0] != benchmarkID || got[1] != waitingID {
		t.Fatalf("pending = %v, want [%d %d]", got, benchmarkID, waitingID)
	}
	if _, ok := r.state.GetRunning(fmt.Sprintf("%d", eligibleID)); !ok {
		t.Fatalf("eligible job %d was not started; running=%v", eligibleID, r.state.RunningIDs())
	}
	if _, ok := r.state.GetRunning(fmt.Sprintf("%d", waitingID)); ok {
		t.Fatalf("dependency-blocked job %d should not start", waitingID)
	}
}

func TestQueuedTagUpdateChangesAdmissionWithoutWeakeningBenchmarkGuard(t *testing.T) {
	r, _ := initTestRunner(t)
	r.cpuConfig.HostLoadCeiling = 0
	r.gpuInv = &GPUInventory{}
	if err := writeJobFile(r.queueDir, &opsqueue.CommandJob{ID: 900, RunID: 1, Cmd: "true"}); err != nil {
		t.Fatal(err)
	}
	r.state.AddRunning("900", RunningJobState{
		StartedAt: r.now().Unix(), LocalAllotment: 1,
	})
	cpu := 1
	queued := &opsqueue.CommandJob{
		ID: 42, RunID: 99, Dir: t.TempDir(), Cmd: "echo queued", CPU: &cpu,
		Tags: []string{db.TagBenchmark, db.TagCPUIntensive},
	}
	if err := writeJobFile(r.queueDir, queued); err != nil {
		t.Fatal(err)
	}
	r.state.AddPending(queued.ID)
	if decision := r.evaluateLoadedPendingJob(queued.ID, queued); decision.canStart {
		t.Fatal("benchmark was admitted beside a running job")
	}
	cp := NewCommandProcessor(filepath.Join(r.queueDir, "default.commands"), r.queueDir, r.logDir)
	appendCmd(t, cp.commandsFile, opsqueue.NewUpdateCommand(opsqueue.QueueEntry{
		JobID: queued.ID, RunID: queued.RunID, WorkingDir: queued.Dir,
		Command: queued.Cmd, CPUAllotment: &cpu, Tags: []string{db.TagCPUIntensive},
	}, 1))
	if _, err := cp.ProcessCommands(r.state); err != nil {
		t.Fatal(err)
	}
	current, err := ReadJobFile(r.queueDir, queued.ID)
	if err != nil {
		t.Fatal(err)
	}
	if decision := r.evaluateLoadedPendingJob(queued.ID, current); !decision.canStart {
		t.Fatalf("ordinary CPU work remained gated after the scheduling update: %s", decision.reason)
	}
	appendCmd(t, cp.commandsFile, opsqueue.NewUpdateCommand(opsqueue.QueueEntry{
		JobID: queued.ID, RunID: queued.RunID, WorkingDir: queued.Dir,
		Command: queued.Cmd, CPUAllotment: &cpu, Tags: []string{db.TagBenchmark, db.TagCPUIntensive},
	}, 2))
	if _, err := cp.ProcessCommands(r.state); err != nil {
		t.Fatal(err)
	}
	current, err = ReadJobFile(r.queueDir, queued.ID)
	if err != nil {
		t.Fatal(err)
	}
	if decision := r.evaluateLoadedPendingJob(queued.ID, current); decision.canStart {
		t.Fatal("restoring benchmark isolation did not restore exclusive admission")
	}
	assertJobNotStarted(t, r.logDir, queued.ID)
}

func TestUnknownRunningIsolationBlocksAdmissionUntilDescriptorObserved(t *testing.T) {
	r, _ := initTestRunner(t)
	r.cpuConfig.HostLoadCeiling = 0
	r.gpuInv = &GPUInventory{}
	r.state.AddRunning("900", RunningJobState{
		StartedAt: r.now().Unix(), LocalAllotment: 1,
	})
	cpu := 1
	queued := &opsqueue.CommandJob{ID: 42, RunID: 99, Cmd: "true", CPU: &cpu}
	if decision := r.evaluateLoadedPendingJob(queued.ID, queued); decision.canStart {
		t.Fatal("unreadable running isolation admitted concurrent work")
	}
	if err := writeJobFile(r.queueDir, &opsqueue.CommandJob{ID: 900, RunID: 1, Cmd: "true"}); err != nil {
		t.Fatal(err)
	}
	if decision := r.evaluateLoadedPendingJob(queued.ID, queued); !decision.canStart {
		t.Fatalf("positively observed ordinary work remained gated: %s", decision.reason)
	}
}

func TestWarmupActiveUsesInjectedClock(t *testing.T) {
	r, _ := initTestRunner(t)

	now := time.Unix(1_800_000_000, 0).UTC()
	r.nowFunc = func() time.Time { return now }
	r.state.AddRunning("900", RunningJobState{
		StartedAt:   now.Unix(),
		WarmupUntil: now.Add(time.Minute).Unix(),
	})

	if !r.warmupActive() {
		t.Fatal("expected warmup to be active before injected clock reaches warmup_until")
	}

	now = now.Add(61 * time.Second)
	if r.warmupActive() {
		t.Fatal("expected warmup to end after injected clock passes warmup_until")
	}
}

func TestAdjustRunningJobAllotmentsUsesInjectedObservation(t *testing.T) {
	r, _ := initTestRunner(t)
	r.cpuConfig.SampleInterval = 1
	r.cpuConfig.SampleWindow = 1
	r.cpuConfig.HysteresisThreshold = 1
	r.cpuConfig.HysteresisWindow = 1
	r.observeJobCPU = func(jobID int64, cpuCount int) (int, bool) {
		if jobID != 900 || cpuCount != r.cpuCount {
			t.Fatalf("observation request = job %d, cores %d", jobID, cpuCount)
		}
		return 5, true
	}
	r.state.AddRunning("900", RunningJobState{WarmupUntil: r.now().Add(-time.Second).Unix(), LocalAllotment: 50})

	r.adjustRunningJobAllotments()

	state, ok := r.state.GetRunning("900")
	if !ok || state.LocalAllotment != 40 {
		t.Fatalf("running state = %+v, want allotment 40", state)
	}
}

func TestEvaluateLoadedPendingJobAppliesCPUCapacityToEveryJob(t *testing.T) {
	r, _ := initTestRunner(t)
	r.cpuConfig.HostLoadCeiling = 0
	r.gpuInv = &GPUInventory{}
	runningID := int64(900)
	if err := writeJobFile(r.queueDir, &opsqueue.CommandJob{
		ID:  runningID,
		Dir: t.TempDir(),
		Cmd: "true",
	}); err != nil {
		t.Fatalf("write running job: %v", err)
	}
	r.state.AddRunning("900", RunningJobState{LocalAllotment: 50})

	for _, tt := range []struct {
		name         string
		cpu          int
		gpuClass     string
		wantCanStart bool
	}{
		{name: "ordinary job fits", cpu: 30, wantCanStart: true},
		{name: "ordinary job exceeds target", cpu: 31, wantCanStart: false},
		{name: "gpu job still fits CPU target", cpu: 30, gpuClass: "a100", wantCanStart: true},
		{name: "gpu job still obeys CPU target", cpu: 31, gpuClass: "a100", wantCanStart: false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			job := &opsqueue.CommandJob{
				ID:       901,
				Dir:      t.TempDir(),
				Cmd:      "true",
				CPU:      &tt.cpu,
				GPUClass: tt.gpuClass,
			}
			if tt.gpuClass != "" {
				r.gpuInv = &GPUInventory{
					Devices: []GPUInfo{{Index: "0", Name: "NVIDIA A100", TotalMemGB: 80}},
					DeviceMemSnapshot: map[string]DeviceMemInfo{
						"0": {TotalMiB: 80 * 1024},
					},
				}
			}
			decision := r.evaluateLoadedPendingJob(job.ID, job)
			if decision.canStart != tt.wantCanStart {
				t.Fatalf("canStart = %v, reason = %q, want %v", decision.canStart, decision.reason, tt.wantCanStart)
			}
			if !tt.wantCanStart && !strings.HasPrefix(decision.reason, "cpu gate:") {
				t.Fatalf("reason = %q, want CPU gate", decision.reason)
			}
		})
	}
}

func TestEvaluateLoadedPendingJobAppliesRAMAdmission(t *testing.T) {
	r, _ := initTestRunner(t)
	r.cpuConfig.HostLoadCeiling = 0
	r.hostMemoryStats = func() (int64, int64, int64) {
		return 64 * gibKB, 36 * gibKB, 28 * gibKB
	}
	r.processRSSKB = func(int) int64 { return 28 * gibKB }
	if err := writeJobFile(r.queueDir, &opsqueue.CommandJob{ID: 900, Dir: t.TempDir(), Cmd: "true"}); err != nil {
		t.Fatalf("write running job: %v", err)
	}
	r.state.AddRunning("900", RunningJobState{LocalAllotment: 20, RAMReservationKB: 32 * gibKB, FinalRSSKB: 28 * gibKB})

	cpu := 20
	job := &opsqueue.CommandJob{ID: 901, Dir: t.TempDir(), Cmd: "true", CPU: &cpu, RAMReservationKB: 24 * gibKB}
	decision := r.evaluateLoadedPendingJob(job.ID, job)
	if decision.canStart || !strings.HasPrefix(decision.reason, "ram gate:") {
		t.Fatalf("decision = %+v, want RAM gate rejection", decision)
	}

	job.RAMReservationKB = 16 * gibKB
	decision = r.evaluateLoadedPendingJob(job.ID, job)
	if !decision.canStart {
		t.Fatalf("16 GiB job should fit: %s", decision.reason)
	}
}

func TestStartJob_GPUResolutionFailure_DoesNotLogStartOrCreateArtifacts(t *testing.T) {
	r, oplogPath := initTestRunner(t)
	r.gpuInv = &GPUInventory{
		Devices: []GPUInfo{
			{Index: "0", Name: "NVIDIA A100-PCIE-80GB", TotalMemGB: 80},
			{Index: "1", Name: "NVIDIA A100-PCIE-80GB", TotalMemGB: 80},
		},
		DeviceMemSnapshot: map[string]DeviceMemInfo{
			"0": {UsedMiB: 28672, TotalMiB: 81920},
			"1": {UsedMiB: 50176, TotalMiB: 81920},
		},
	}

	jobID := int64(202)
	err := r.startJob(jobID, &opsqueue.CommandJob{
		ID:       jobID,
		Dir:      t.TempDir(),
		Cmd:      "echo should-not-run",
		GPUClass: "a100",
		GPUMem:   gpuMemPtr(60),
	}, nil)
	if err != errRequeue {
		t.Fatalf("startJob err = %v, want %v", err, errRequeue)
	}

	assertJobNotStarted(t, r.logDir, jobID)

	entries, err := oplog.ReadEntries(oplogPath)
	if err != nil {
		t.Fatalf("read oplog: %v", err)
	}
	if len(entries) != 0 {
		t.Fatalf("expected no oplog entries, got %v", entries)
	}
}

func TestNewRunner_DefaultTelemetryDoesNotReuseCPUInterval(t *testing.T) {
	r, _ := initTestRunner(t)
	if r.telemetryConfig.Interval != time.Second {
		t.Fatalf("telemetry interval = %v, want %v", r.telemetryConfig.Interval, time.Second)
	}
	if r.cpuConfig.SampleInterval != 15 {
		t.Fatalf("cpu sample interval = %d, want 15", r.cpuConfig.SampleInterval)
	}
}

func TestTryStartNextJob_RequeuesUnreadableJobFile(t *testing.T) {
	r, _ := initTestRunner(t)

	jobID := int64(303)
	jobFile := filepath.Join(r.queueDir, "job-303.json")
	if err := os.WriteFile(jobFile, []byte("{not-json"), 0644); err != nil {
		t.Fatalf("write malformed job file: %v", err)
	}
	r.state.AddPending(jobID)

	r.tryStartNextJob()

	if got := r.state.Pending; len(got) != 1 || got[0] != jobID {
		t.Fatalf("pending = %v, want [%d]", got, jobID)
	}
	if got := r.state.RunningCount(); got != 0 {
		t.Fatalf("running count = %d, want 0", got)
	}
}

func TestStartJob_SourceProvenanceMismatchFails(t *testing.T) {
	r, _ := initTestRunner(t)

	workDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(workDir, srcsync.SourceMarkerFile), []byte("different\n"), 0644); err != nil {
		t.Fatalf("write source marker: %v", err)
	}

	jobID := int64(707)
	err := r.startJob(jobID, &opsqueue.CommandJob{
		ID:        jobID,
		Dir:       workDir,
		Cmd:       "echo should-not-run",
		SourceSHA: "expected-hash",
	}, nil)
	if err == nil {
		t.Fatal("expected provenance mismatch error")
	}
	if !strings.Contains(err.Error(), "source_provenance_mismatch") {
		t.Fatalf("error = %v, want source_provenance_mismatch", err)
	}

	paths := NewJobPaths(r.logDir, jobID)
	// Preflight rejection must NOT write a status file. A status file would
	// surface to sync as exit_code=1 / duration=0s, masking the
	// fact that the attempt never started.
	if _, statErr := os.Stat(paths.Status); statErr == nil {
		t.Fatal("preflight rejection wrote a status file; expected none")
	}
	// Preflight rejection MUST NOT write a meta file. The presence of
	// start_time in meta would make the attempt look like it ran.
	if _, statErr := os.Stat(paths.Meta); statErr == nil {
		t.Fatal("preflight rejection wrote a meta file; expected none")
	}
	// Preflight rejection MUST write the sentinel that batch-status reads.
	if _, statErr := os.Stat(paths.PreflightRejected); statErr != nil {
		t.Fatalf("preflight sentinel missing: %v", statErr)
	}
	// Preflight rejection MUST write the failure_reason file with the
	// structured token so explain.ForJob and the diagnose surface can
	// quote it back to the user.
	reason := ReadFailureReasonFile(paths.FailureReason)
	if reason != db.FailureReasonSourceProvenanceMismatch {
		t.Fatalf("failure_reason = %q, want %q", reason, db.FailureReasonSourceProvenanceMismatch)
	}
	logData, err := os.ReadFile(paths.Log)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(logData), "expected=expected-hash") || !strings.Contains(string(logData), "marker=different") {
		t.Fatalf("log = %q, want provenance details", logData)
	}
}

func TestStartJob_SourceProvenanceMatchPassesViaPerJobMarker(t *testing.T) {
	r, _ := initTestRunner(t)

	workDir := t.TempDir()
	cleanupRunnerProcesses(t, r)
	finished := make(chan int, 1)
	r.OnJobFinish = func(_ int64, _ int64, _ string, exitCode int) {
		finished <- exitCode
	}
	// Write the per-job marker; the rolling marker is intentionally absent
	// so we know the runner used the per-job file (Layer C).
	jobID := int64(708)
	if err := os.WriteFile(
		filepath.Join(workDir, srcsync.PerJobSourceMarkerFile(jobID)),
		[]byte("matching-hash\n"), 0644,
	); err != nil {
		t.Fatalf("write per-job marker: %v", err)
	}

	err := r.startJob(jobID, &opsqueue.CommandJob{
		ID:        jobID,
		Dir:       workDir,
		Cmd:       "true",
		SourceSHA: "matching-hash",
	}, nil)
	if err != nil {
		t.Fatalf("startJob returned %v; expected nil (provenance match via per-job marker)", err)
	}
	select {
	case exitCode := <-finished:
		if exitCode != 0 {
			t.Fatalf("matching source command exited %d", exitCode)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("matching source command did not finish")
	}
}

func TestStartJob_LegacyR2SourceTakesPrecedenceOverMarker(t *testing.T) {
	r, _ := initTestRunner(t)
	workDir := t.TempDir()
	cleanupRunnerProcesses(t, r)
	jobID := int64(709)
	r.EnsureSourceFromR2 = func(_ context.Context, _ int64, _ string, dir string) error {
		return os.MkdirAll(dir, 0o755)
	}

	if err := r.startJob(jobID, &opsqueue.CommandJob{
		ID:          jobID,
		Dir:         workDir,
		Cmd:         "true",
		SourceR2Key: "sources/fixture.tar.gz",
		SourceSHA:   "no-matching-marker",
	}, nil); err != nil {
		t.Fatal(err)
	}
	waitJobExit(t, r.logDir, jobID, 0)
}

func TestStartJob_R2IsolatedSourceFetchFailureRejectsPreflight(t *testing.T) {
	r, _ := initTestRunner(t)

	workDir := t.TempDir()
	jobID := int64(710)

	r.EnsureSourceFromR2 = func(_ context.Context, _ int64, _, _ string) error {
		return errors.New("simulated download failure")
	}

	err := r.startJob(jobID, &opsqueue.CommandJob{
		ID:          jobID,
		Dir:         workDir,
		Cmd:         "echo should-not-run",
		SourceR2Key: "sources/missing.tar.gz",
	}, nil)
	if err == nil {
		t.Fatal("expected preflight rejection error")
	}
	if !strings.Contains(err.Error(), "r2_isolated_source_fetch_failed") {
		t.Fatalf("error = %v, want r2_isolated_source_fetch_failed", err)
	}

	paths := NewJobPaths(r.logDir, jobID)
	if _, statErr := os.Stat(paths.Status); statErr == nil {
		t.Fatal("R2 fetch failure wrote a status file; expected none")
	}
	if _, statErr := os.Stat(paths.PreflightRejected); statErr != nil {
		t.Fatalf("preflight sentinel missing: %v", statErr)
	}
	reason := ReadFailureReasonFile(paths.FailureReason)
	if reason != db.FailureReasonR2IsolatedSourceFetchFailed {
		t.Fatalf("failure_reason = %q, want %q", reason, db.FailureReasonR2IsolatedSourceFetchFailed)
	}
}

func TestPreflightRejectionSurvivesRestartAndDuplicateDispatch(t *testing.T) {
	r, _ := initTestRunner(t)
	job := &opsqueue.CommandJob{
		ID: 7500, RunID: 42559, Dir: t.TempDir(), Cmd: "echo must-not-run",
		SourceR2Key: "sources/unavailable.tar.gz",
	}
	r.EnsureSourceFromR2 = func(context.Context, int64, string, string) error {
		return errors.New("download tarball: signal: killed")
	}
	if err := r.startJob(job.ID, job, nil); err == nil {
		t.Fatal("expected source admission failure")
	}
	reloaded, err := LoadState(r.stateFile)
	if err != nil {
		t.Fatal(err)
	}
	rejected, ok := reloaded.Rejected["7500"]
	wantDetail := "r2_isolated_source_fetch_failed: download tarball: signal: killed"
	if !ok || rejected.RunID != job.RunID || rejected.RejectedAt <= 0 ||
		rejected.FailureReason != db.FailureReasonR2IsolatedSourceFetchFailed || rejected.Detail != wantDetail {
		t.Fatalf("lost rejection after restart: %+v", rejected)
	}
	if err := reloaded.saveAt(r.stateFile, r.now().Add(48*time.Hour)); err != nil {
		t.Fatal(err)
	}
	reloaded, err = LoadState(r.stateFile)
	if err != nil {
		t.Fatal(err)
	}
	cmdFile := filepath.Join(r.queueDir, "rejection.commands")
	cp := NewCommandProcessor(cmdFile, r.queueDir, r.logDir)
	appendCmd(t, cmdFile, opsqueue.QueueCommand{Op: opsqueue.OpAdd, Job: job})
	if _, err := cp.ProcessCommands(reloaded); err != nil {
		t.Fatal(err)
	}
	if !reloaded.PendingEmpty() {
		t.Fatal("duplicate dispatch requeued a rejected attempt")
	}
	if _, err := os.Stat(NewJobPaths(r.logDir, job.ID).PreflightRejected); err != nil {
		t.Fatalf("duplicate dispatch archived rejection evidence: %v", err)
	}
	job.RunID++
	appendCmd(t, cmdFile, opsqueue.QueueCommand{Op: opsqueue.OpAdd, Job: job})
	if _, err := cp.ProcessCommands(reloaded); err != nil {
		t.Fatal(err)
	}
	if id, ok := reloaded.PeekPending(); !ok || id != job.ID {
		t.Fatal("new attempt could not enter the queue")
	}
	if _, ok := reloaded.Rejected["7500"]; ok {
		t.Fatal("new attempt inherited old rejection")
	}
	r.state = reloaded
	if err := r.startJob(job.ID, job, nil); err == nil {
		t.Fatal("expected the retried source admission to fail")
	}
	appendCmd(t, cmdFile, opsqueue.QueueCommand{Op: opsqueue.OpCancel, JobID: job.ID})
	if _, err := cp.ProcessCommands(reloaded); err != nil {
		t.Fatal(err)
	}
	if _, ok := reloaded.Rejected["7500"]; ok {
		t.Fatal("cancelled job remains in published rejection state")
	}
}

func TestRetainedPublicationRecoverySharesDeadline(t *testing.T) {
	r, _ := initTestRunner(t)
	for id := int64(1); id <= 3; id++ {
		rs := RunningJobState{RunID: id, StartedAt: r.now().Unix() - 1}
		if err := WriteCompletionRecord(NewJobPaths(r.logDir, id), ExitInfo{}, rs, "", "", rs.StartedAt, r.now().Unix(), nil); err != nil {
			t.Fatal(err)
		}
		r.state.Finished[strconv.FormatInt(id, 10)] = FinishedJobState{RunID: id, FinishedAt: r.now().Unix()}
	}
	calls := 0
	r.RecoverJobPublication = func(ctx context.Context, _ PostJobCapture) {
		calls++
		select {
		case <-ctx.Done():
		case <-time.After(time.Second):
			t.Fatal("publication recovery lost its aggregate deadline")
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	r.recoverRetainedPublications(ctx)
	if calls != 1 {
		t.Fatalf("recovery continued after its deadline: %d calls", calls)
	}
	if len(r.state.Finished) != 3 {
		t.Fatal("deadline discarded retained completion evidence")
	}
}

func TestRetainedPublicationRecoverySkipsMismatchedCompletion(t *testing.T) {
	r, _ := initTestRunner(t)
	const jobID int64 = 3890
	rs := RunningJobState{RunID: 84, StartedAt: r.now().Unix() - 1}
	if err := WriteCompletionRecord(NewJobPaths(r.logDir, jobID), ExitInfo{}, rs, "", "", rs.StartedAt, r.now().Unix(), nil); err != nil {
		t.Fatal(err)
	}
	r.state.Finished[strconv.FormatInt(jobID, 10)] = FinishedJobState{RunID: 85, FinishedAt: r.now().Unix()}
	called := false
	r.RecoverJobPublication = func(context.Context, PostJobCapture) { called = true }

	r.recoverRetainedPublications(context.Background())
	if called {
		t.Fatal("publication recovery accepted a completion from a different attempt")
	}
}

func TestRetainedPublicationRecoveryDiscoversCustomOutputs(t *testing.T) {
	r, _ := initTestRunner(t)
	cleanupRunnerProcesses(t, r)
	job := &opsqueue.CommandJob{
		ID: 7167, RunID: 42224, Dir: t.TempDir(),
		Cmd:        "mkdir -p metrics && printf recovered > metrics/result.txt",
		OutputDirs: []string{"metrics"},
	}
	finished := make(chan struct{})
	r.OnJobFinish = func(int64, int64, string, int) { close(finished) }
	if err := r.startJob(job.ID, job, nil); err != nil {
		t.Fatal(err)
	}
	select {
	case <-finished:
	case <-time.After(5 * time.Second):
		t.Fatal("job did not finish")
	}
	restored := New(Config{QueueDir: r.queueDir, LogDir: r.logDir, WithLimitsEnabled: new(bool)})
	var err error
	restored.state, err = LoadState(r.stateFile)
	if err != nil {
		t.Fatal(err)
	}
	var recovered PostJobCapture
	restored.RecoverJobPublication = func(_ context.Context, capture PostJobCapture) {
		recovered = capture
	}
	restored.recoverRetainedPublications(context.Background())
	if recovered.RunID != job.RunID || recovered.EndTime == 0 ||
		!slices.ContainsFunc(recovered.OutputFiles, func(f OutputFile) bool { return f.RelPath == "metrics/result.txt" }) {
		t.Fatalf("late publication recovery lost attempt output evidence: %+v", recovered)
	}
}

func TestFailedJobRetainsDeclaredArtifactsAcrossRunnerPaths(t *testing.T) {
	for _, mode := range []string{"waiter", "status-recovery", "completion-recovery"} {
		t.Run(mode, func(t *testing.T) {
			t.Setenv("HOME", t.TempDir())
			r, _ := initTestRunner(t)
			cleanupRunnerProcesses(t, r)
			job := &opsqueue.CommandJob{
				ID: 7168, RunID: 42225, Dir: t.TempDir(),
				Cmd: "printf 'byproduct.txt\\n' > \"$WEFT_ARTIFACT_MANIFEST\"; " +
					"printf diagnostic > byproduct.txt; printf result > result.json; exit 1",
				Produces: []string{"result.json"},
			}
			finished := make(chan int, 1)
			r.OnJobFinish = func(_ int64, _ int64, _ string, code int) { finished <- code }
			if mode == "waiter" {
				if err := r.startJob(job.ID, job, nil); err != nil {
					t.Fatal(err)
				}
			} else {
				if err := writeJobFile(r.queueDir, job); err != nil {
					t.Fatal(err)
				}
				manifestPath := ExpandTilde(artifacts.RemoteManifestPath(job.ID))
				if err := os.MkdirAll(filepath.Dir(manifestPath), 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(manifestPath, []byte("byproduct.txt\n"), 0o644); err != nil {
					t.Fatal(err)
				}
				rs := RunningJobState{RunID: job.RunID, StartedAt: r.now().Unix() - 1, DiskPath: job.Dir}
				r.state.AddRunning(strconv.FormatInt(job.ID, 10), rs)
				paths := NewJobPaths(r.logDir, job.ID)
				if mode == "status-recovery" {
					if err := os.WriteFile(paths.Status, []byte("1\n"), 0o644); err != nil {
						t.Fatal(err)
					}
				} else if err := WriteCompletionRecord(paths, ExitInfo{ExitCode: 1}, rs, "", "", rs.StartedAt, r.now().Unix(), nil); err != nil {
					t.Fatal(err)
				}
				r.refreshRunningJobs()
			}
			select {
			case code := <-finished:
				if code != 1 {
					t.Fatalf("exit code = %d, want 1", code)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("failed job did not finish")
			}
			manifest, err := artifacts.ReadManifestFile(ExpandTilde(artifacts.RemoteManifestPath(job.ID)), job.ID)
			if err != nil {
				t.Fatal(err)
			}
			for _, path := range []string{"result.json", "byproduct.txt"} {
				if !slices.ContainsFunc(manifest.Artifacts, func(a artifacts.ArtifactSpec) bool { return a.Path == path }) {
					t.Fatalf("manifest lost %s: %+v", path, manifest)
				}
			}
		})
	}
}

func TestStartJobPinnedManifestControlsCommandInput(t *testing.T) {
	t.Setenv("BASH_ENV", "")
	r, _ := initTestRunner(t)
	r.AgentVersion = "agent-test"
	const jobID, runID = int64(711), int64(7110)
	resultPath := filepath.Join(t.TempDir(), "observed")
	r.EnsureSourceManifestFromR2 = func(_ context.Context, _ int64, _ opsqueue.SourceManifest, root string) (string, error) {
		projectDir := filepath.Join(root, "project")
		if err := os.MkdirAll(projectDir, 0o700); err != nil {
			return "", err
		}
		if err := os.WriteFile(filepath.Join(projectDir, "input.txt"), []byte("manifest-owned\n"), 0o600); err != nil {
			return "", err
		}
		return projectDir, nil
	}
	r.EnsureSourceFromR2 = func(_ context.Context, _ int64, _ string, dir string) error {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return err
		}
		return os.WriteFile(filepath.Join(dir, "input.txt"), []byte("legacy-source\n"), 0o600)
	}
	finished := make(chan struct{})
	r.OnJobFinish = func(int64, int64, string, int) { close(finished) }
	// Join the owned child and terminal finalizer before restoring HOME or
	// deleting either source/input fixture.
	cleanupRunnerProcesses(t, r)
	if err := r.startJob(jobID, &opsqueue.CommandJob{
		ID:          jobID,
		RunID:       runID,
		Dir:         "/live/tree/that/must/not/be-used",
		Cmd:         fmt.Sprintf("cat input.txt > %q", resultPath),
		SourceSHA:   strings.Repeat("a", 64),
		SourceR2Key: "source-closures/v2/sha256/guard.json",
		SourceManifest: &opsqueue.SourceManifest{
			SHA256: strings.Repeat("a", 64),
			Roots:  []opsqueue.SourceRoot{{MountBasename: "project", Hash: strings.Repeat("b", 64), R2Key: "sources/project.tar.gz"}},
		},
	}, nil); err != nil {
		t.Fatalf("startJob: %v", err)
	}
	select {
	case <-finished:
	case <-time.After(5 * time.Second):
		t.Fatal("manifest-backed command did not finish")
	}
	observed, err := os.ReadFile(resultPath)
	if err != nil || string(observed) != "manifest-owned\n" {
		t.Fatalf("command consumed the wrong source: %q, %v", observed, err)
	}
	completion, err := ReadCompletionRecord(NewJobPaths(r.logDir, jobID))
	if err != nil || completion.RunID != runID || completion.ExitCode != 0 {
		t.Fatalf("manifest-backed physical outcome: %+v, %v", completion, err)
	}
}

func TestStartJob_RetryablePinnedManifestFetchRequeues(t *testing.T) {
	r, _ := initTestRunner(t)
	jobID := int64(713)
	r.EnsureSourceManifestFromR2 = func(_ context.Context, _ int64, _ opsqueue.SourceManifest, _ string) (string, error) {
		return "", MarkRetryablePreflight(errors.New("source transfer timed out"))
	}

	err := r.startJob(jobID, &opsqueue.CommandJob{
		ID:  jobID,
		Dir: t.TempDir(),
		Cmd: "echo should-not-run",
		SourceManifest: &opsqueue.SourceManifest{
			SHA256: strings.Repeat("a", 64),
			Roots:  []opsqueue.SourceRoot{{MountBasename: "project", Hash: strings.Repeat("b", 64), R2Key: "sources/project.tar.gz"}},
		},
	}, nil)
	if err != errRequeue {
		t.Fatalf("startJob err = %v, want %v", err, errRequeue)
	}

	assertJobNotStarted(t, r.logDir, jobID)
	paths := NewJobPaths(r.logDir, jobID)
	if _, err := os.Stat(paths.PreflightRejected); !os.IsNotExist(err) {
		t.Fatalf("preflight rejection marker exists after retryable failure: %v", err)
	}
	if _, err := os.Stat(paths.FailureReason); !os.IsNotExist(err) {
		t.Fatalf("failure reason exists after retryable failure: %v", err)
	}
}

func TestStartJob_RetryableLegacySourceFetchRequeues(t *testing.T) {
	r, _ := initTestRunner(t)
	jobID := int64(714)
	r.EnsureSourceFromR2 = func(_ context.Context, _ int64, _, _ string) error {
		return MarkRetryablePreflight(errors.New("source transfer timed out"))
	}

	err := r.startJob(jobID, &opsqueue.CommandJob{
		ID:          jobID,
		Dir:         t.TempDir(),
		Cmd:         "echo should-not-run",
		SourceR2Key: "sources/project.tar.gz",
	}, nil)
	if err != errRequeue {
		t.Fatalf("startJob err = %v, want %v", err, errRequeue)
	}

	assertJobNotStarted(t, r.logDir, jobID)
	paths := NewJobPaths(r.logDir, jobID)
	if _, err := os.Stat(paths.PreflightRejected); !os.IsNotExist(err) {
		t.Fatalf("preflight rejection marker exists after retryable failure: %v", err)
	}
	if _, err := os.Stat(paths.FailureReason); !os.IsNotExist(err) {
		t.Fatalf("failure reason exists after retryable failure: %v", err)
	}
}

func TestStartJob_PinnedManifestStagesNamedAssetInRuntimeDirectory(t *testing.T) {
	r, _ := initTestRunner(t)
	cleanupRunnerProcesses(t, r)
	jobID := int64(712)
	var runtimeDir string

	r.EnsureSourceManifestFromR2 = func(_ context.Context, _ int64, _ opsqueue.SourceManifest, perJobRoot string) (string, error) {
		runtimeDir = filepath.Join(perJobRoot, "project")
		if err := os.RemoveAll(perJobRoot); err != nil {
			return "", err
		}
		if err := os.MkdirAll(runtimeDir, 0o755); err != nil {
			return "", err
		}
		return runtimeDir, nil
	}
	r.EnsureArtifactNeedsFromR2 = func(_ context.Context, _ int64, workDir string, needs []opsqueue.ArtifactNeed) error {
		if workDir != runtimeDir {
			return fmt.Errorf("artifact workdir = %q, want %q", workDir, runtimeDir)
		}
		target := filepath.Join(workDir, needs[0].Path)
		if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
			return err
		}
		return os.WriteFile(target, []byte("banked"), 0o644)
	}

	err := r.startJob(jobID, &opsqueue.CommandJob{
		ID:  jobID,
		Dir: "/shared/tree/that-must-not-be-used",
		Cmd: `test -f output/exp_142/gpt2/slot_decomposition.json && test "${WEFT_ARTIFACT_NEEDS_STAGED:-}" = 1`,
		SourceManifest: &opsqueue.SourceManifest{
			SHA256: strings.Repeat("a", 64),
			Roots:  []opsqueue.SourceRoot{{MountBasename: "project", Hash: strings.Repeat("b", 64), R2Key: "sources/project.tar.gz"}},
		},
		Needs: []string{"asset:exp142-gpt2"},
		ArtifactNeeds: []opsqueue.ArtifactNeed{{
			Spec:  "asset:exp142-gpt2",
			Path:  "output/exp_142/gpt2/slot_decomposition.json",
			R2Key: "assets/sha256/content",
		}},
	}, nil)
	if err != nil {
		t.Fatalf("startJob: %v", err)
	}

	paths := NewJobPaths(r.logDir, jobID)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if exitCode, ok := ReadStatusFile(paths.Status); ok {
			if exitCode != 0 {
				t.Fatalf("exit code = %d, want 0", exitCode)
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("job did not write a status file")
}

// waitJobExit polls the job's status file and fails when the exit code is not
// the expected one or the attempt never records a status.
func waitJobExit(t *testing.T, logDir string, jobID int64, wantExit int) {
	t.Helper()
	paths := NewJobPaths(logDir, jobID)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if exitCode, ok := ReadStatusFile(paths.Status); ok {
			if exitCode != wantExit {
				t.Fatalf("exit code = %d, want %d", exitCode, wantExit)
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("job did not write a status file")
}

// A controller-resolved producer need must land in the actual pinned runtime
// root before setup: the command reads the exact published bytes from the
// materialized closure — the wj16867 read that previously hit an absent
// relative input despite a canonical-directory satisfied marker.
func TestStartJob_PinnedManifestStagesProducerNeedInRuntimeDirectory(t *testing.T) {
	r, _ := initTestRunner(t)
	cleanupRunnerProcesses(t, r)
	jobID := int64(716)
	var runtimeDir string

	r.EnsureSourceManifestFromR2 = func(_ context.Context, _ int64, _ opsqueue.SourceManifest, perJobRoot string) (string, error) {
		runtimeDir = filepath.Join(perJobRoot, "project")
		if err := os.RemoveAll(perJobRoot); err != nil {
			return "", err
		}
		if err := os.MkdirAll(runtimeDir, 0o755); err != nil {
			return "", err
		}
		return runtimeDir, nil
	}
	r.EnsureArtifactNeedsFromR2 = func(_ context.Context, _ int64, workDir string, needs []opsqueue.ArtifactNeed) error {
		if workDir != runtimeDir {
			return fmt.Errorf("artifact workdir = %q, want the materialized pinned root %q", workDir, runtimeDir)
		}
		if len(needs) != 1 || needs[0].Spec != "outputs/result.bin:8144" {
			return fmt.Errorf("producer needs = %+v", needs)
		}
		target := filepath.Join(workDir, needs[0].Path)
		if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
			return err
		}
		return os.WriteFile(target, []byte("published producer bytes"), 0o644)
	}

	err := r.startJob(jobID, &opsqueue.CommandJob{
		ID:  jobID,
		Dir: "/shared/tree/that-must-not-be-used",
		Cmd: `test "$(cat outputs/result.bin)" = "published producer bytes" && test "${WEFT_ARTIFACT_NEEDS_STAGED:-}" = 1`,
		SourceManifest: &opsqueue.SourceManifest{
			SHA256: strings.Repeat("a", 64),
			Roots:  []opsqueue.SourceRoot{{MountBasename: "project", Hash: strings.Repeat("b", 64), R2Key: "sources/project.tar.gz"}},
		},
		Needs:         []string{"outputs/result.bin:8144"},
		ArtifactNeeds: []opsqueue.ArtifactNeed{{Spec: "outputs/result.bin:8144", Path: "outputs/result.bin", R2Key: "jobs/8144/runs/7000/outputs/outputs/result.bin"}},
	}, nil)
	if err != nil {
		t.Fatalf("startJob: %v", err)
	}
	waitJobExit(t, r.logDir, jobID, 0)
}

// Legacy R2-isolated execution replaces the working dir with the extracted
// per-job tarball the same way, so its structured producer needs must
// materialize into that per-job dir too — not into the shared tree.
func TestStartJob_LegacyR2IsolatedStagesProducerNeedInRuntimeDirectory(t *testing.T) {
	r, _ := initTestRunner(t)
	cleanupRunnerProcesses(t, r)
	jobID := int64(717)
	var perJobDir string

	r.EnsureSourceFromR2 = func(_ context.Context, _ int64, _ string, dir string) error {
		perJobDir = dir
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
		return nil
	}
	r.EnsureArtifactNeedsFromR2 = func(_ context.Context, _ int64, workDir string, needs []opsqueue.ArtifactNeed) error {
		if workDir != perJobDir {
			return fmt.Errorf("artifact workdir = %q, want the per-job extracted dir %q", workDir, perJobDir)
		}
		target := filepath.Join(workDir, needs[0].Path)
		if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
			return err
		}
		return os.WriteFile(target, []byte("published producer bytes"), 0o644)
	}

	err := r.startJob(jobID, &opsqueue.CommandJob{
		ID:          jobID,
		Dir:         "/shared/tree/that-must-not-be-used",
		Cmd:         `test "$(cat outputs/result.bin)" = "published producer bytes" && test "${WEFT_ARTIFACT_NEEDS_STAGED:-}" = 1`,
		SourceR2Key: "sources/project.tar.gz",
		Needs:       []string{"outputs/result.bin:8144"},
		ArtifactNeeds: []opsqueue.ArtifactNeed{{
			Spec: "outputs/result.bin:8144", Path: "outputs/result.bin",
			R2Key: "jobs/8144/runs/7000/outputs/outputs/result.bin",
		}},
	}, nil)
	if err != nil {
		t.Fatalf("startJob: %v", err)
	}
	waitJobExit(t, r.logDir, jobID, 0)
}

// An agent that cannot stage a resolved producer need must reject the
// attempt before setup and before the user command — never execute it
// without its input bytes.
func TestStartJob_UnstageableProducerNeedPreventsCommandExecution(t *testing.T) {
	r, _ := initTestRunner(t)
	jobID := int64(718)
	r.EnsureSourceManifestFromR2 = func(_ context.Context, _ int64, _ opsqueue.SourceManifest, perJobRoot string) (string, error) {
		runtimeDir := filepath.Join(perJobRoot, "project")
		if err := os.MkdirAll(runtimeDir, 0o755); err != nil {
			return "", err
		}
		return runtimeDir, nil
	}
	r.EnsureArtifactNeedsFromR2 = func(_ context.Context, _ int64, _ string, _ []opsqueue.ArtifactNeed) error {
		return errors.New("exact-attempt object unavailable")
	}

	err := r.startJob(jobID, &opsqueue.CommandJob{
		ID:  jobID,
		Dir: "/shared/tree/that-must-not-be-used",
		Cmd: "echo should-not-run",
		SourceManifest: &opsqueue.SourceManifest{
			SHA256: strings.Repeat("a", 64),
			Roots:  []opsqueue.SourceRoot{{MountBasename: "project", Hash: strings.Repeat("b", 64), R2Key: "sources/project.tar.gz"}},
		},
		Needs:         []string{"outputs/result.bin:8144"},
		ArtifactNeeds: []opsqueue.ArtifactNeed{{Spec: "outputs/result.bin:8144", Path: "outputs/result.bin", R2Key: "jobs/8144/runs/7000/outputs/outputs/result.bin"}},
	}, nil)
	if err == nil || !strings.Contains(err.Error(), "artifact staging failed") {
		t.Fatalf("unstageable producer need did not reject the attempt: %v", err)
	}
	paths := NewJobPaths(r.logDir, jobID)
	if _, statErr := os.Stat(paths.PreflightRejected); statErr != nil {
		t.Fatalf("preflight rejection sentinel missing: %v", statErr)
	}
	if reason := ReadFailureReasonFile(paths.FailureReason); reason != db.FailureReasonArtifactStageFailed {
		t.Fatalf("failure reason = %q, want %q", reason, db.FailureReasonArtifactStageFailed)
	}
	if _, ok := ReadStatusFile(paths.Status); ok {
		t.Fatal("rejected attempt wrote a status file as if it had started")
	}
}

// TestRefreshRunningJobs_SkipsOrphanWhenWaiterExists verifies that
// refreshRunningJobs does not mark a job as orphaned when the waitForJob
// goroutine is still tracking the process (i.e., the process has exited
// but the status file hasn't been written yet).
func TestRefreshRunningJobs_SkipsOrphanWhenWaiterExists(t *testing.T) {
	r, _ := initTestRunner(t)

	jobID := int64(381)
	jobIDStr := "381"
	paths := NewJobPaths(r.logDir, jobID)

	// Create log dir for the job
	if err := os.MkdirAll(filepath.Dir(paths.Log), 0755); err != nil {
		t.Fatalf("mkdir log dir: %v", err)
	}

	// Write PID/PGID files pointing to a PID that doesn't exist (simulates
	// bash having exited). Use PID 1999999999 which won't exist.
	deadPID := 1999999999
	os.WriteFile(paths.PID, []byte("1999999999\n"), 0644)
	os.WriteFile(paths.PGID, []byte("1999999999\n"), 0644)
	_ = deadPID

	// Add the job to running state
	r.state.AddRunning(jobIDStr, RunningJobState{
		StartedAt: r.now().Unix() - 10,
	})

	// Simulate waitForJob goroutine still tracking the process
	r.processesMu.Lock()
	r.processes[jobIDStr] = &Process{PID: deadPID, PGID: deadPID}
	r.processesMu.Unlock()

	// Run refreshRunningJobs — should skip because waiter exists
	r.refreshRunningJobs()

	// Job should still be in running state (not removed as orphan)
	if r.state.Running[jobIDStr].StartedAt == 0 {
		t.Fatal("job was removed from running state; should have been skipped because waiter exists")
	}

	// No status file should have been written
	if _, err := os.Stat(paths.Status); err == nil {
		t.Fatal("status file was written; refreshRunningJobs should not have treated this as an orphan")
	}

	// No completion record should exist
	if _, err := os.Stat(paths.Completion); err == nil {
		t.Fatal("completion record was written; refreshRunningJobs should not have treated this as an orphan")
	}
}

func TestRefreshRunningJobs_MatchingCompletionReleasesSlotDespiteWaiter(t *testing.T) {
	r, _ := initTestRunner(t)
	jobID := int64(385)
	jobIDStr := strconv.FormatInt(jobID, 10)
	paths := NewJobPaths(r.logDir, jobID)
	if err := os.MkdirAll(filepath.Dir(paths.Log), 0755); err != nil {
		t.Fatalf("mkdir log dir: %v", err)
	}

	rs := RunningJobState{RunID: 73, StartedAt: r.now().Unix() - 10}
	r.state.AddRunning(jobIDStr, rs)
	if err := WriteCompletionRecord(paths, ExitInfo{ExitCode: 0}, rs, "", "", rs.StartedAt, r.now().Unix(), nil); err != nil {
		t.Fatalf("write completion: %v", err)
	}
	r.processesMu.Lock()
	r.processes[jobIDStr] = &Process{PID: 1999999999, PGID: 1999999999}
	r.processesMu.Unlock()

	r.refreshRunningJobs()

	if _, ok := r.state.GetRunning(jobIDStr); ok {
		t.Fatal("matching completion record retained scheduler occupancy")
	}
	if finished, ok := r.state.Finished[jobIDStr]; !ok || finished.ExitCode != 0 {
		t.Fatalf("finished state = %+v, present=%v", finished, ok)
	}
}

func TestRefreshRunningJobs_StaleCompletionCannotReleaseNewAttempt(t *testing.T) {
	r, _ := initTestRunner(t)
	jobID := int64(386)
	jobIDStr := strconv.FormatInt(jobID, 10)
	paths := NewJobPaths(r.logDir, jobID)
	if err := os.MkdirAll(filepath.Dir(paths.Log), 0755); err != nil {
		t.Fatalf("mkdir log dir: %v", err)
	}

	current := RunningJobState{RunID: 82, StartedAt: r.now().Unix() - 5}
	stale := RunningJobState{RunID: 81, StartedAt: current.StartedAt - 10}
	r.state.AddRunning(jobIDStr, current)
	if err := WriteCompletionRecord(paths, ExitInfo{ExitCode: 0}, stale, "", "", stale.StartedAt, current.StartedAt-1, nil); err != nil {
		t.Fatalf("write completion: %v", err)
	}
	r.processesMu.Lock()
	r.processes[jobIDStr] = &Process{PID: 1999999999, PGID: 1999999999}
	r.processesMu.Unlock()

	r.refreshRunningJobs()

	got, ok := r.state.GetRunning(jobIDStr)
	if !ok || got.RunID != current.RunID {
		t.Fatalf("current attempt was released by stale completion: %+v, present=%v", got, ok)
	}
}

func TestRefreshRunningJobs_RequiresValidFreshStatusAndDeadProcesses(t *testing.T) {
	for _, tc := range []struct {
		name      string
		status    string
		startedAt time.Time
		writePID  bool
		writePGID bool
	}{
		{name: "malformed", status: "not-an-exit-code\n", startedAt: time.Now().Add(-time.Minute)},
		{name: "stale", status: "0\n", startedAt: time.Now().Add(time.Minute)},
		{name: "live pid", status: "0\n", startedAt: time.Now().Add(-time.Minute), writePID: true},
		{name: "live process group", status: "0\n", startedAt: time.Now().Add(-time.Minute), writePGID: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, _ := initTestRunner(t)
			const jobID int64 = 3869
			jobIDStr := strconv.FormatInt(jobID, 10)
			paths := NewJobPaths(r.logDir, jobID)
			startedAt := tc.startedAt.Unix()
			if err := os.WriteFile(paths.Status, []byte(tc.status), 0o644); err != nil {
				t.Fatal(err)
			}
			if tc.writePID {
				if err := os.WriteFile(paths.PID, []byte(fmt.Sprintf("%d\n", os.Getpid())), 0o644); err != nil {
					t.Fatal(err)
				}
			}
			if tc.writePGID {
				pgid, err := syscall.Getpgid(os.Getpid())
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(paths.PGID, []byte(fmt.Sprintf("%d\n", pgid)), 0o644); err != nil {
					t.Fatal(err)
				}
			}
			r.state.AddRunning(jobIDStr, RunningJobState{RunID: 80, StartedAt: startedAt})

			r.refreshRunningJobs()

			if _, ok := r.state.GetRunning(jobIDStr); !ok {
				t.Fatal("uncertain terminal evidence released the running attempt")
			}
			if _, err := os.Stat(paths.Completion); !os.IsNotExist(err) {
				t.Fatalf("uncertain status produced completion record: stat error=%v", err)
			}
		})
	}
}

type blockingDrainPostJobManager struct {
	waitStarted chan struct{}
	waitRelease chan struct{}
}

func (*blockingDrainPostJobManager) WaitForWorkdir(string) error { return nil }
func (m *blockingDrainPostJobManager) WaitForAll() {
	close(m.waitStarted)
	<-m.waitRelease
}
func (*blockingDrainPostJobManager) StartPostJob(context.Context, PostJobCapture) {}

func TestTick_RecoveredCompletionReleasesSlotAndStartsNextBeforeBlockedFinishHook(t *testing.T) {
	r, _ := initTestRunner(t)
	cleanupRunnerProcesses(t, r)
	r.cpuConfig.HostLoadCeiling = 0
	r.cmdProc = NewCommandProcessor(r.commandsFile, r.queueDir, r.logDir)
	const recoveredID, queuedID = int64(3870), int64(3871)
	workDir := t.TempDir()
	rs := RunningJobState{RunID: 91, StartedAt: r.now().Unix() - 5, DiskPath: workDir}
	r.state.AddRunning(strconv.FormatInt(recoveredID, 10), rs)
	paths := NewJobPaths(r.logDir, recoveredID)
	if err := WriteCompletionRecord(paths, ExitInfo{ExitCode: 0}, rs, "", "", rs.StartedAt, r.now().Unix(), nil); err != nil {
		t.Fatal(err)
	}
	queued := &opsqueue.CommandJob{ID: queuedID, RunID: 92, Dir: t.TempDir(), Cmd: "sleep 10"}
	if err := writeJobFile(r.queueDir, queued); err != nil {
		t.Fatal(err)
	}
	r.state.AddPending(queuedID)
	r.PostJobManager = &recordingPostJobManager{}
	entered, release := make(chan struct{}), make(chan struct{})
	defer close(release)
	r.OnJobFinish = func(jobID int64, _ int64, _ string, _ int) {
		if jobID == recoveredID {
			close(entered)
			<-release
		}
	}

	tickDone := make(chan error, 1)
	go func() { tickDone <- r.tick() }()
	select {
	case err := <-tickDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("queue admission waited for the recovered finish hook")
	}
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("recovered finish hook was not reached")
	}
	if _, ok := r.state.GetRunning(strconv.FormatInt(recoveredID, 10)); ok {
		t.Fatal("recovered attempt retained its scheduler slot")
	}
	// The queued job's workdir custody wait ran on a preparation worker;
	// the next tick admits it while the recovered finish hook still blocks.
	joinPreparationWorkers(t, r)
	go func() { tickDone <- r.tick() }()
	select {
	case err := <-tickDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("queue admission waited for the recovered finish hook")
	}
	if _, ok := r.state.GetRunning(strconv.FormatInt(queuedID, 10)); !ok {
		t.Fatal("unrelated queued job was not admitted while recovered finalization was blocked")
	}
}

func TestTick_StopWaitsForFinalizationAndPublicationDrain(t *testing.T) {
	r, _ := initTestRunner(t)
	r.cmdProc = NewCommandProcessor(r.commandsFile, r.queueDir, r.logDir)
	manager := &blockingDrainPostJobManager{
		waitStarted: make(chan struct{}), waitRelease: make(chan struct{}),
	}
	r.PostJobManager = manager
	r.state.SetStopRequested(true)
	workdir := t.TempDir()
	r.beginPostJobFinalization(workdir)
	if err := r.tick(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-r.stopCh:
		t.Fatal("runner stopped while terminal finalization was pending")
	default:
	}
	r.endPostJobFinalization(workdir)
	tickDone := make(chan error, 1)
	go func() { tickDone <- r.tick() }()
	select {
	case <-manager.waitStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("graceful stop did not wait for post-job manager drain")
	}
	select {
	case err := <-tickDone:
		t.Fatalf("tick returned before publication drain: %v", err)
	case <-time.After(25 * time.Millisecond):
	}
	close(manager.waitRelease)
	if err := <-tickDone; err != nil {
		t.Fatal(err)
	}
	select {
	case <-r.stopCh:
	default:
		t.Fatal("runner did not stop after publication drain")
	}
}
func TestWaitForJob_LosingAttemptDoesNotCleanNewAttemptFiles(t *testing.T) {
	r, _ := initTestRunner(t)
	cleanupRunnerProcesses(t, r)
	const jobID int64 = 3880
	jobIDStr := strconv.FormatInt(jobID, 10)
	workDir := t.TempDir()
	release := filepath.Join(workDir, "release")
	t.Setenv("WEFT_TEST_WAITER_RELEASE", release)
	oldJob := &opsqueue.CommandJob{
		ID: jobID, RunID: 81, Dir: workDir,
		Cmd: `i=0; while [ ! -f "$WEFT_TEST_WAITER_RELEASE" ] && [ "$i" -lt 1000 ]; do i=$((i+1)); sleep 0.01; done; test -f "$WEFT_TEST_WAITER_RELEASE"`,
	}
	if err := r.startJob(jobID, oldJob, nil); err != nil {
		t.Fatal(err)
	}
	r.processesMu.Lock()
	oldProcess := r.processes[jobIDStr]
	r.processesMu.Unlock()
	if oldProcess == nil {
		t.Fatal("started attempt has no tracked process")
	}

	paths := NewJobPaths(r.logDir, jobID)
	newJob := *oldJob
	newJob.RunID = 82
	if err := writeJobFile(r.queueDir, &newJob); err != nil {
		t.Fatal(err)
	}
	r.state.AddRunning(jobIDStr, RunningJobState{RunID: newJob.RunID, StartedAt: r.now().Unix(), DiskPath: workDir})
	if err := os.WriteFile(paths.PID, []byte("999999\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(paths.PGID, []byte("999999\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	marker := filepath.Join(workDir, srcsync.PerJobSourceMarkerFile(jobID))
	if err := os.WriteFile(marker, []byte("new-attempt"), 0o644); err != nil {
		t.Fatal(err)
	}
	// A process may finish before startJob returns from its immediate sample.
	// Release it only after the newer attempt owns the shared files.
	if err := os.WriteFile(release, []byte("go\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		r.processesMu.Lock()
		stillTracked := r.processes[jobIDStr] == oldProcess
		r.processesMu.Unlock()
		if !stillTracked {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	r.processesMu.Lock()
	stillTracked := r.processes[jobIDStr] == oldProcess
	r.processesMu.Unlock()
	if stillTracked {
		t.Fatal("old process waiter did not finish")
	}

	if got, ok := r.state.GetRunning(jobIDStr); !ok || got.RunID != newJob.RunID {
		t.Fatalf("newer attempt lost scheduler ownership: %+v, present=%v", got, ok)
	}
	for _, path := range []string{paths.PID, paths.PGID, marker} {
		if _, err := os.Stat(path); err != nil {
			t.Errorf("delayed waiter removed new attempt file %s: %v", path, err)
		}
	}
	if _, err := os.Stat(paths.Completion); !os.IsNotExist(err) {
		t.Errorf("delayed waiter published an old completion record: stat error=%v", err)
	}
	if got, err := ReadJobFile(r.queueDir, jobID); err != nil || got.RunID != newJob.RunID {
		t.Errorf("delayed waiter removed new queue payload: job=%+v error=%v", got, err)
	}
	r.processesMu.Lock()
	_, stillTracked = r.processes[jobIDStr]
	r.processesMu.Unlock()
	if stillTracked {
		t.Error("old process remained tracked after its waiter finished")
	}
}

func TestWaitForJob_ReleasesSlotBeforeFinishHook(t *testing.T) {
	r, _ := initTestRunner(t)
	jobID := int64(387)
	job := &opsqueue.CommandJob{ID: jobID, RunID: 91, Dir: t.TempDir(), Cmd: "true"}
	started := make(chan int64, 1)
	r.OnJobStart = func(_ int64, runID int64, _ string) func() {
		started <- runID
		return nil
	}
	entered := make(chan struct{})
	release := make(chan struct{})
	done := make(chan struct{})
	finished := make(chan int64, 1)
	r.OnJobFinish = func(_ int64, runID int64, _ string, _ int) {
		finished <- runID
		close(entered)
		<-release
		close(done)
	}

	if err := r.startJob(jobID, job, nil); err != nil {
		t.Fatalf("startJob: %v", err)
	}
	select {
	case runID := <-started:
		if runID != job.RunID {
			t.Fatalf("start hook run ID = %d, want %d", runID, job.RunID)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("start hook was not reached")
	}
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("finish hook was not reached")
	}
	select {
	case runID := <-finished:
		if runID != job.RunID {
			t.Fatalf("finish hook run ID = %d, want %d", runID, job.RunID)
		}
	default:
		t.Fatal("finish hook did not report a run ID")
	}
	if _, ok := r.state.GetRunning(strconv.FormatInt(jobID, 10)); ok {
		t.Fatal("terminal job retained its slot while finish hook was blocked")
	}
	close(release)
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("finish hook did not return")
	}
}

func TestAdoptedJobChildIsReapedAndRecovered(t *testing.T) {
	r, _ := initTestRunner(t)
	jobID := int64(387)
	jobIDStr := strconv.FormatInt(jobID, 10)
	paths := NewJobPaths(r.logDir, jobID)
	if err := os.MkdirAll(filepath.Dir(paths.Log), 0755); err != nil {
		t.Fatal(err)
	}
	workDir := t.TempDir()
	cmd := exec.Command("sh", "-c", "sleep 0.2; echo 0 > \"$1\"", "sh", paths.Status)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		t.Fatalf("start inherited child: %v", err)
	}
	pid := cmd.Process.Pid
	if err := os.WriteFile(paths.PID, []byte(fmt.Sprintf("%d\n", pid)), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(paths.PGID, []byte(fmt.Sprintf("%d\n", pid)), 0644); err != nil {
		t.Fatal(err)
	}
	r.state.AddRunning(jobIDStr, RunningJobState{
		RunID: 93, StartedAt: time.Now().Unix() - 1, DiskPath: workDir,
	})

	// This runner incarnation has the parent's PID but no exec.Cmd waiter,
	// exactly the state after syscall.Exec discarded the prior goroutine.
	r.inheritedChildren = SnapshotDirectChildren()
	r.adoptRunningChildren()
	deadline := time.Now().Add(5 * time.Second)
	for {
		r.processesMu.Lock()
		_, tracked := r.processes[jobIDStr]
		r.processesMu.Unlock()
		if !tracked {
			break
		}
		if time.Now().After(deadline) {
			_ = cmd.Process.Kill()
			t.Fatal("adopted Wait4 waiter did not finish")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if CheckPIDAlive(pid) {
		t.Fatalf("inherited child pid %d still exists after Wait4", pid)
	}
	r.refreshRunningJobs()
	if _, exists := r.state.GetRunning(jobIDStr); exists {
		t.Fatal("completed inherited job was not recovered through the normal completion path")
	}
	if _, err := os.Stat(paths.Completion); err != nil {
		t.Fatalf("completion record missing after inherited child recovery: %v", err)
	}
}

func TestAdoptedNonWrapperChildIsReaped(t *testing.T) {
	r, _ := initTestRunner(t)
	cmd := exec.Command("sleep", "0.25")
	if err := cmd.Start(); err != nil {
		t.Fatalf("start inherited helper: %v", err)
	}
	pid := cmd.Process.Pid
	if !CheckPIDAlive(pid) {
		t.Fatalf("helper pid %d exited before simulated restart", pid)
	}
	// No Running state or PID file associates this child with a job wrapper.
	// The new in-place-exec incarnation must still adopt and reap it.
	r.inheritedChildren = []InheritedChild{{PID: pid, Comm: "sleep"}}
	r.adoptRunningChildren()
	deadline := time.Now().Add(5 * time.Second)
	for CheckPIDAlive(pid) {
		if time.Now().After(deadline) {
			_ = cmd.Process.Kill()
			t.Fatalf("inherited helper pid %d remained unreaped", pid)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestRunUsesRunQueueSnapshotAndDoesNotAdoptLaterChild(t *testing.T) {
	base := t.TempDir()
	t.Setenv("HOME", filepath.Join(base, "home"))
	queueDir := filepath.Join(base, "queue")
	logDir := filepath.Join(base, "logs")
	if err := os.MkdirAll(queueDir, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(logDir, 0755); err != nil {
		t.Fatal(err)
	}
	children := SnapshotDirectChildren()
	cmd := exec.Command("sleep", "30")
	if err := cmd.Start(); err != nil {
		t.Fatalf("start post-snapshot child: %v", err)
	}
	waitDone := make(chan error, 1)
	go func() { waitDone <- cmd.Wait() }()
	r := New(Config{QueueDir: queueDir, LogDir: logDir, InheritedChildren: children})
	reaped := make(chan int, 8)
	r.reapInheritedChild = func(child InheritedChild) { reaped <- child.PID }
	appendCmd(t, r.commandsFile, opsqueue.QueueCommand{Op: opsqueue.OpStop})
	done := make(chan error, 1)
	go func() { done <- r.Run() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
	case <-time.After(20 * time.Second):
		_ = cmd.Process.Kill()
		<-waitDone
		t.Fatal("runner did not stop")
	}
	select {
	case pid := <-reaped:
		t.Fatalf("post-snapshot child pid %d was handed to inherited reaper", pid)
	default:
	}
	_ = cmd.Process.Kill()
	if err := <-waitDone; err != nil {
		if _, ok := err.(*exec.ExitError); !ok {
			t.Fatalf("wait post-snapshot child: %v", err)
		}
	}
}

func TestRestartWaitsForTerminalPublication(t *testing.T) {
	r, _ := initTestRunner(t)
	r.cmdProc = NewCommandProcessor(r.commandsFile, r.queueDir, r.logDir)
	originalExec := execRunner
	t.Cleanup(func() { execRunner = originalExec })
	executed := false
	execRunner = func(string, []string, []string) error {
		executed = true
		return syscall.ENOEXEC
	}
	job := &opsqueue.CommandJob{ID: 388, RunID: 92, Dir: t.TempDir(), Cmd: "true"}
	entered, release := make(chan struct{}), make(chan struct{})
	released := false
	defer func() {
		if !released {
			close(release)
		}
	}()
	r.OnJobFinish = func(int64, int64, string, int) {
		close(entered)
		<-release
	}
	if err := r.startJob(job.ID, job, nil); err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("job never reached terminal publication")
	}
	appendCmd(t, r.commandsFile, opsqueue.QueueCommand{Op: opsqueue.OpRestart})
	if err := r.tick(); err != nil {
		t.Fatal(err)
	}
	if executed {
		t.Fatal("restart interrupted terminal publication")
	}
	if r.state.RunningCount() != 0 {
		t.Fatal("publication retained a scheduler slot")
	}
	close(release)
	released = true
	// Wait only for the finisher, not a scheduler tick or remote upload.
	deadline := time.Now().Add(5 * time.Second)
	for {
		r.processesMu.Lock()
		done := len(r.finalizingWorkdirs) == 0
		r.processesMu.Unlock()
		if done {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("terminal finalization did not finish")
		}
		time.Sleep(time.Millisecond)
	}
	if err := r.tick(); err != nil {
		t.Fatal(err)
	}
	if !executed {
		t.Fatal("consumed restart request was lost after finalization")
	}
	if r.restartRequested {
		t.Fatal("failed re-exec retained a restart request that prevents supervision")
	}
}

// TestRefreshRunningJobs_DetectsOrphanWhenNoWaiter verifies that orphan
// detection still works when there is genuinely no waitForJob goroutine
// (e.g., after a runner restart recovering state from disk).
func TestRefreshRunningJobs_DetectsOrphanWhenNoWaiter(t *testing.T) {
	r, _ := initTestRunner(t)

	jobID := int64(382)
	jobIDStr := "382"
	paths := NewJobPaths(r.logDir, jobID)

	if err := os.MkdirAll(filepath.Dir(paths.Log), 0755); err != nil {
		t.Fatalf("mkdir log dir: %v", err)
	}

	// Write PID/PGID files pointing to a dead PID
	os.WriteFile(paths.PID, []byte("1999999999\n"), 0644)
	os.WriteFile(paths.PGID, []byte("1999999999\n"), 0644)

	// Add the job to running state but do NOT add to r.processes
	// (simulates a runner restart where wait goroutines are gone)
	r.state.AddRunning(jobIDStr, RunningJobState{
		StartedAt: r.now().Unix() - 10,
	})

	r.refreshRunningJobs()

	// Job should have been removed from running state
	if _, exists := r.state.Running[jobIDStr]; exists {
		t.Fatal("job should have been removed from running state as orphan")
	}

	// Status file should have been written
	if _, err := os.Stat(paths.Status); err != nil {
		t.Fatalf("status file should exist after orphan detection: %v", err)
	}
}

// TestRefreshRunningJobs_RecoveredCompletionDiscoversOutputs verifies that a
// successful job recovered outside waitForJob (runner restart: the wrapper
// wrote the status file, but no wait goroutine exists) still gets
// convention-based output discovery in its completion record, bounded to
// [start − 1s, status mtime + 2m] so stale files and later sibling jobs'
// files are not attributed.
func TestRefreshRunningJobs_RecoveredCompletionDiscoversOutputs(t *testing.T) {
	r, _ := initTestRunner(t)

	jobID := int64(383)
	jobIDStr := "383"
	paths := NewJobPaths(r.logDir, jobID)
	if err := os.MkdirAll(filepath.Dir(paths.Log), 0755); err != nil {
		t.Fatalf("mkdir log dir: %v", err)
	}

	workDir := t.TempDir()
	outDir := filepath.Join(workDir, "output")
	if err := os.MkdirAll(outDir, 0755); err != nil {
		t.Fatalf("mkdir output dir: %v", err)
	}
	now := time.Now()
	inWindow := filepath.Join(outDir, "result.json")
	if err := os.WriteFile(inWindow, []byte(`{}`), 0644); err != nil {
		t.Fatalf("write output: %v", err)
	}
	stale := filepath.Join(outDir, "stale.json")
	if err := os.WriteFile(stale, []byte(`{}`), 0644); err != nil {
		t.Fatalf("write stale output: %v", err)
	}
	if err := os.Chtimes(stale, now.Add(-time.Hour), now.Add(-time.Hour)); err != nil {
		t.Fatalf("chtimes stale: %v", err)
	}
	late := filepath.Join(outDir, "late.json")
	if err := os.WriteFile(late, []byte(`{}`), 0644); err != nil {
		t.Fatalf("write late output: %v", err)
	}
	if err := os.Chtimes(late, now.Add(10*time.Minute), now.Add(10*time.Minute)); err != nil {
		t.Fatalf("chtimes late: %v", err)
	}

	// Wrapper captured a successful exit before the runner restarted.
	if err := os.WriteFile(paths.Status, []byte("0\n"), 0644); err != nil {
		t.Fatalf("write status: %v", err)
	}

	r.state.AddRunning(jobIDStr, RunningJobState{
		StartedAt: now.Add(-time.Minute).Unix(),
		DiskPath:  workDir,
	})

	r.refreshRunningJobs()

	data, err := os.ReadFile(paths.Completion)
	if err != nil {
		t.Fatalf("read completion record: %v", err)
	}
	var rec CompletionRecord
	if err := json.Unmarshal(data, &rec); err != nil {
		t.Fatalf("parse completion record: %v", err)
	}
	if len(rec.OutputFiles) != 1 {
		t.Fatalf("output_files = %+v, want exactly the in-window file", rec.OutputFiles)
	}
	if rec.OutputFiles[0].RelPath != "output/result.json" {
		t.Fatalf("output file = %q, want output/result.json", rec.OutputFiles[0].RelPath)
	}
}

func TestRefreshRunningJobs_PublishesDeclaredWorkerResultAfterWaiterLoss(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	r, _ := initTestRunner(t)
	manager := &recordingPostJobManager{}
	r.PostJobManager = manager
	finished := make(chan struct{})
	r.OnJobFinish = func(int64, int64, string, int) { close(finished) }

	const jobID, runID = int64(384), int64(9001)
	jobIDText := strconv.FormatInt(jobID, 10)
	workDir := t.TempDir()
	resultRel := ".agent-execution/results/model-call-7.json"
	resultPath := filepath.Join(workDir, filepath.FromSlash(resultRel))
	if err := os.MkdirAll(filepath.Dir(resultPath), 0o755); err != nil {
		t.Fatal(err)
	}
	startedAt := r.nowFunc().Add(-time.Minute).Unix()
	command := "agent-execution-worker execute --evidence-out " + resultRel + " -- codex exec; printf reran > should-not-exist"
	if err := os.WriteFile(resultPath, []byte(fmt.Sprintf(`{"schema_version":"agent-execution.worker-result/v1","status":"completed","worker_protocol_version":1,"model_call_id":"model-call-7","provider":"test","worker_version":"test","worker_cwd":"/runtime","ctx_version":"","session_id":"","model_call_started":true,"failure":"","harness":{"exit_status":0,"stdout":"completed","stderr":""},"started_at":%d,"completed_at":%d}`, startedAt, startedAt+10)), 0o644); err != nil {
		t.Fatal(err)
	}
	resultTime := time.Unix(startedAt+10, 0)
	if err := os.Chtimes(resultPath, resultTime, resultTime); err != nil {
		t.Fatal(err)
	}
	if err := WriteMetaFile(NewJobPaths(r.logDir, jobID), jobID, runID, workDir, command, "", startedAt, "", nil); err != nil {
		t.Fatal(err)
	}
	job := &opsqueue.CommandJob{
		ID: jobID, RunID: runID, Dir: workDir,
		Cmd:      command,
		Outputs:  []string{resultRel},
		Produces: []string{resultRel},
	}
	if err := writeJobFile(r.queueDir, job); err != nil {
		t.Fatal(err)
	}
	paths := NewJobPaths(r.logDir, jobID)
	if err := os.MkdirAll(filepath.Dir(paths.Status), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(paths.Status, []byte("0\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(paths.Status, r.nowFunc(), r.nowFunc()); err != nil {
		t.Fatal(err)
	}
	r.state.AddRunning(jobIDText, RunningJobState{
		RunID: runID, StartedAt: startedAt, DiskPath: workDir,
	})

	r.refreshRunningJobs()
	r.refreshRunningJobs()
	select {
	case <-finished:
	case <-time.After(5 * time.Second):
		t.Fatal("recovered publication did not finish")
	}

	if len(manager.captures) != 1 {
		t.Fatalf("post-job captures = %+v, want one attempt-fenced publication", manager.captures)
	}
	capture := manager.captures[0]
	rec, err := ReadCompletionRecord(NewJobPaths(r.logDir, jobID))
	if err != nil {
		t.Fatal(err)
	}
	statusInfo, err := os.Stat(paths.Status)
	if err != nil {
		t.Fatal(err)
	}
	wantOutputWindowEnd := statusInfo.ModTime().Add(artifacts.AttemptOutputEndSlack)
	if capture.RunID != runID || capture.StartTime != startedAt ||
		capture.EndTime <= startedAt || capture.EndTime != rec.EndTime ||
		rec.StartTime != startedAt || rec.WorkerResult == nil ||
		rec.WorkerResult.Status != db.WorkerResultStatusCompleted ||
		!capture.OutputWindowEnd.Equal(wantOutputWindowEnd) ||
		len(capture.OutputFiles) != 1 || capture.OutputFiles[0].RelPath != resultRel {
		t.Fatalf("capture = %+v, completion = %+v; want matching recovered bounds and completed worker result for run %d", capture, rec, runID)
	}
	manifest, err := artifacts.ReadManifestFile(ExpandTilde(artifacts.RemoteManifestPath(jobID)), jobID)
	if err != nil {
		t.Fatal(err)
	}
	if len(manifest.Artifacts) != 1 || manifest.Artifacts[0].Path != resultRel {
		t.Fatalf("manifest = %+v, want declared worker result", manifest)
	}
	if _, err := os.Stat(filepath.Join(workDir, "should-not-exist")); !os.IsNotExist(err) {
		t.Fatalf("recovery executed the command again: %v", err)
	}
}

func TestRefreshRunningJobs_RecoveredProducesOutsideOutputDirs(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	r, _ := initTestRunner(t)
	workDir := t.TempDir()
	const rel = ".agent-execution/results/recovered.json"
	fullPath := filepath.Join(workDir, rel)
	if err := os.MkdirAll(filepath.Dir(fullPath), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(fullPath, []byte(`{"status":"completed"}`), 0644); err != nil {
		t.Fatal(err)
	}
	job := opsqueue.CommandJob{ID: 385, RunID: 42, Dir: workDir, Produces: []string{rel + ":385"}}
	data, err := json.Marshal(job)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(r.queueDir, "job-385.json"), data, 0644); err != nil {
		t.Fatal(err)
	}
	paths := NewJobPaths(r.logDir, job.ID)
	if err := os.WriteFile(paths.Status, []byte("0\n"), 0644); err != nil {
		t.Fatal(err)
	}
	r.state.AddRunning("385", RunningJobState{
		RunID: 42, StartedAt: time.Now().Add(-time.Minute).Unix(), DiskPath: workDir,
	})
	r.refreshRunningJobs()
	rec, err := ReadCompletionRecord(paths)
	if err != nil {
		t.Fatal(err)
	}
	if len(rec.OutputFiles) != 1 || rec.OutputFiles[0].RelPath != rel {
		t.Errorf("recovered outputs = %+v, want %s", rec.OutputFiles, rel)
	}
	manifest, err := artifacts.ReadManifestFile(ExpandTilde(artifacts.RemoteManifestPath(job.ID)), job.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(manifest.Artifacts) != 1 || manifest.Artifacts[0].Path != rel {
		t.Errorf("publication manifest = %+v, want %s", manifest.Artifacts, rel)
	}
	if files := r.discoverRecoveredOutputs(job.ID, 0, RunningJobState{
		RunID: 43, StartedAt: time.Now().Add(-time.Minute).Unix(), DiskPath: workDir,
	}, paths); len(files) != 0 {
		t.Fatalf("reused another attempt's declarations: %+v", files)
	}
}

// TestRefreshRunningJobs_StatusWithoutStartRemainsUnknown verifies that a
// status file cannot establish terminality when the running attempt has no
// attributable start time. In particular, recovery must not discover outputs
// from a shared tree or write a completion record from unknown status.
func TestRefreshRunningJobs_StatusWithoutStartRemainsUnknown(t *testing.T) {
	r, _ := initTestRunner(t)

	jobID := int64(384)
	jobIDStr := "384"
	paths := NewJobPaths(r.logDir, jobID)
	if err := os.MkdirAll(filepath.Dir(paths.Log), 0755); err != nil {
		t.Fatalf("mkdir log dir: %v", err)
	}

	workDir := t.TempDir()
	outDir := filepath.Join(workDir, "output")
	if err := os.MkdirAll(outDir, 0755); err != nil {
		t.Fatalf("mkdir output dir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(outDir, "someone-elses.json"), []byte(`{}`), 0644); err != nil {
		t.Fatalf("write output: %v", err)
	}
	if err := os.WriteFile(paths.Status, []byte("0\n"), 0644); err != nil {
		t.Fatalf("write status: %v", err)
	}

	r.state.AddRunning(jobIDStr, RunningJobState{
		StartedAt: 0,
		DiskPath:  workDir,
	})

	r.refreshRunningJobs()

	if _, err := os.Stat(paths.Completion); !os.IsNotExist(err) {
		t.Fatalf("completion record exists despite unknown attempt terminality: %v", err)
	}
	if _, ok := r.state.GetRunning(jobIDStr); !ok {
		t.Fatal("unknown status released the running attempt")
	}
}

// TestRefreshRunningJobs_RecoversZombieWrapper exercises the path where the
// wrapper bash got SIGKILL'd (so no .status file was ever written) AND the
// agent re-execed (losing its Wait() goroutine), leaving the wrapper as a
// state-Z zombie. Before the fix, CheckPIDAlive returned true for zombies and
// refreshRunningJobs `continue`d, so the slot stayed occupied forever.
func TestRefreshRunningJobs_RecoversZombieWrapper(t *testing.T) {
	r, _ := initTestRunner(t)

	jobID := int64(383)
	jobIDStr := "383"
	paths := NewJobPaths(r.logDir, jobID)

	if err := os.MkdirAll(filepath.Dir(paths.Log), 0755); err != nil {
		t.Fatalf("mkdir log dir: %v", err)
	}

	// Fork a child that exits immediately but never wait for it -> zombie.
	cmd := exec.Command("sh", "-c", "exit 0")
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		t.Fatalf("start zombie child: %v", err)
	}
	pid := cmd.Process.Pid
	// Give the kernel a moment to mark the child as Z.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if CheckProcessZombie(pid) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !CheckProcessZombie(pid) {
		t.Skip("could not produce a zombie process on this platform; skipping")
	}
	if !CheckPIDAlive(pid) {
		// Sanity: the original bug only manifests because kill -0 still
		// succeeds on zombies. If that's not true here, the test premise
		// doesn't hold.
		t.Skip("kill -0 does not see zombies on this platform; test premise invalid")
	}

	os.WriteFile(paths.PID, []byte(fmt.Sprintf("%d\n", pid)), 0644)
	os.WriteFile(paths.PGID, []byte(fmt.Sprintf("%d\n", pid)), 0644)

	r.state.AddRunning(jobIDStr, RunningJobState{
		StartedAt: r.now().Unix() - 10,
	})

	r.refreshRunningJobs()

	if _, exists := r.state.Running[jobIDStr]; exists {
		t.Fatal("zombie wrapper should have been recovered out of running state")
	}
	if _, err := os.Stat(paths.Status); err != nil {
		t.Fatalf("status file should exist after zombie recovery: %v", err)
	}
}

func TestTelemetryPolicyForBenchmarkJobs(t *testing.T) {
	policy := TelemetryPolicyForJob(&opsqueue.CommandJob{Tags: []string{"benchmark-isolation"}})
	if policy.Interval != 5*time.Second {
		t.Fatalf("benchmark telemetry interval = %v, want %v", policy.Interval, 5*time.Second)
	}
	if !policy.CollectAdvancedGPU {
		t.Fatal("benchmark jobs should enable advanced GPU telemetry")
	}

	normal := TelemetryPolicyForJob(&opsqueue.CommandJob{})
	if normal.Interval != time.Second {
		t.Fatalf("normal telemetry interval = %v, want %v", normal.Interval, time.Second)
	}
	if !normal.CollectAdvancedGPU {
		t.Fatal("normal jobs should keep advanced GPU telemetry")
	}
}

// TestStartJob_SetupFailureWritesCompletionAndCleansDebris: when the setup
// phase fails, the queue runner must close out the attempt the same way
// RunSingleJob does — completion record and failure reason written, finished
// state recorded — and must not leave .pid/.pgid files or the job-*.json
// queue payload behind.
func TestStartJob_SetupFailureWritesCompletionAndCleansDebris(t *testing.T) {
	r, _ := initTestRunner(t)

	// A pixi.toml triggers the "pixi install" setup command; a fake pixi on
	// PATH makes it fail deterministically with exit 9.
	workDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(workDir, "pixi.toml"), []byte("[project]\n"), 0644); err != nil {
		t.Fatalf("write pixi.toml: %v", err)
	}
	binDir := filepath.Join(t.TempDir(), "bin")
	if err := os.MkdirAll(binDir, 0755); err != nil {
		t.Fatalf("mkdir fake bin dir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(binDir, "pixi"), []byte("#!/bin/sh\necho 'setup boom' >&2\nexit 9\n"), 0755); err != nil {
		t.Fatalf("write fake pixi: %v", err)
	}
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))

	jobID := int64(811)
	job := &opsqueue.CommandJob{
		ID:  jobID,
		Dir: workDir,
		Cmd: "echo should-not-run",
	}
	if err := writeJobFile(r.queueDir, job); err != nil {
		t.Fatalf("write job file: %v", err)
	}

	err := r.startJob(jobID, job, nil)
	if err == nil {
		t.Fatal("expected setup failure error")
	}
	if !strings.Contains(err.Error(), "setup command failed") {
		t.Fatalf("error = %v, want setup command failure", err)
	}

	paths := NewJobPaths(r.logDir, jobID)

	// Status file written by RunSetupCommand with the setup exit code.
	exitCode, ok := ReadStatusFile(paths.Status)
	if !ok || exitCode != 9 {
		t.Fatalf("status = (%d, %v), want (9, true)", exitCode, ok)
	}

	// Completion record and failure reason must exist (mirrors RunSingleJob).
	if _, statErr := os.Stat(paths.Completion); statErr != nil {
		t.Fatalf("completion record missing after setup failure: %v", statErr)
	}
	if reason := ReadFailureReasonFile(paths.FailureReason); reason == "" {
		t.Fatal("failure_reason file missing or empty after setup failure")
	}

	// PID/PGID files written for the setup process must be cleaned up.
	for _, path := range []string{paths.PID, paths.PGID} {
		if _, statErr := os.Stat(path); !os.IsNotExist(statErr) {
			t.Fatalf("expected %s to be removed after setup failure, got err=%v", path, statErr)
		}
	}

	// Queue payload must be removed so the job is not re-attempted.
	if _, readErr := ReadJobFile(r.queueDir, jobID); readErr == nil {
		t.Fatal("queue job file still present after setup failure")
	}

	// Terminal state recorded.
	if f, found := r.state.Finished[fmt.Sprintf("%d", jobID)]; !found {
		t.Fatal("finished state not recorded after setup failure")
	} else if f.ExitCode != 9 {
		t.Fatalf("finished exit code = %d, want 9", f.ExitCode)
	}
}

func TestStartJobPublishesRunningStateDuringSetup(t *testing.T) {
	r, _ := initTestRunner(t)
	cleanupRunnerProcesses(t, r)

	workDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(workDir, "pixi.toml"), []byte("[project]\n"), 0644); err != nil {
		t.Fatalf("write pixi.toml: %v", err)
	}
	ready := filepath.Join(workDir, "setup-ready")
	release := filepath.Join(workDir, "setup-release")
	binDir := filepath.Join(t.TempDir(), "bin")
	if err := os.MkdirAll(binDir, 0755); err != nil {
		t.Fatalf("mkdir fake bin dir: %v", err)
	}
	fakePixi := "#!/bin/sh\n" +
		"touch \"$WEFT_TEST_SETUP_READY\"\n" +
		"i=0\n" +
		"while [ ! -f \"$WEFT_TEST_SETUP_RELEASE\" ] && [ \"$i\" -lt 2000 ]; do\n" +
		"  sleep 0.01\n" +
		"  i=$((i + 1))\n" +
		"done\n" +
		"test -f \"$WEFT_TEST_SETUP_RELEASE\"\n"
	if err := os.WriteFile(filepath.Join(binDir, "pixi"), []byte(fakePixi), 0755); err != nil {
		t.Fatalf("write fake pixi: %v", err)
	}
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("WEFT_TEST_SETUP_READY", ready)
	t.Setenv("WEFT_TEST_SETUP_RELEASE", release)

	jobID := int64(812)
	job := &opsqueue.CommandJob{ID: jobID, RunID: 91, Dir: workDir, Cmd: "true"}
	errCh := make(chan error, 1)
	go func() { errCh <- r.startJob(jobID, job, nil) }()

	deadline := time.Now().Add(10 * time.Second)
	for {
		select {
		case err := <-errCh:
			t.Fatalf("setup returned before readiness: %v", err)
		default:
		}
		if _, err := os.Stat(ready); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("setup command did not start")
		}
		time.Sleep(10 * time.Millisecond)
	}

	state, err := LoadState(r.stateFile)
	if err != nil {
		t.Fatalf("load published runner state: %v", err)
	}
	running, ok := state.GetRunning(fmt.Sprintf("%d", jobID))
	if !ok {
		t.Fatal("job remained absent from published running state during setup")
	}
	if running.RunID != 91 || running.StartedAt == 0 {
		t.Fatalf("published running state = %+v", running)
	}
	if slices.Contains(state.PendingSnapshot(), jobID) {
		t.Fatal("job remained pending after setup began")
	}

	if err := os.WriteFile(release, []byte("ready\n"), 0644); err != nil {
		t.Fatalf("release setup: %v", err)
	}
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("start job: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("startJob did not return after setup release")
	}
}

// Recovery persists the attempt's completion and releases occupancy before
// notifying its publisher asynchronously.
func TestRefreshRunningJobs_RecoveryPersistsCompletionAndNotifiesPublisher(t *testing.T) {
	r, _ := initTestRunner(t)

	jobID := int64(6994)
	runID := int64(42051)
	jobIDStr := "6994"
	paths := NewJobPaths(r.logDir, jobID)

	if err := os.MkdirAll(filepath.Dir(paths.Log), 0755); err != nil {
		t.Fatalf("mkdir log dir: %v", err)
	}

	// The worker exited with exit code 0, captured by the wrapper in the status file
	if err := os.WriteFile(paths.Status, []byte("0\n"), 0644); err != nil {
		t.Fatalf("write status: %v", err)
	}

	// Add the job to running state, but do NOT add to r.processes, simulating
	// a runner restart where the in-memory wait goroutines are lost.
	r.state.AddRunning(jobIDStr, RunningJobState{
		StartedAt: time.Now().Add(-10 * time.Minute).Unix(),
		RunID:     runID,
	})

	finishHookChan := make(chan struct{}, 1)
	r.OnJobFinish = func(int64, int64, string, int) {
		finishHookChan <- struct{}{}
	}

	r.refreshRunningJobs()

	select {
	case <-finishHookChan:
	case <-time.After(3 * time.Second):
		t.Fatal("recovered completion did not notify its publisher")
	}

	completion, err := ReadCompletionRecord(paths)
	if err != nil || completion.RunID != runID || completion.ExitCode != 0 {
		t.Fatalf("recovered completion lost its physical outcome: %+v, %v", completion, err)
	}

	if _, exists := r.state.GetRunning(jobIDStr); exists {
		t.Fatal("job should have been removed from running state after recovery")
	}
}

func TestStartJob_WallTimeStopsInventoryRun(t *testing.T) {
	r, _ := initTestRunner(t)
	jobID := int64(813)
	job := &opsqueue.CommandJob{
		ID:              jobID,
		RunID:           92,
		Dir:             t.TempDir(),
		Cmd:             "sleep 3",
		WallTimeSeconds: 1,
	}
	if err := writeJobFile(r.queueDir, job); err != nil {
		t.Fatalf("write job file: %v", err)
	}
	if err := r.startJob(jobID, job, nil); err != nil {
		t.Fatalf("startJob: %v", err)
	}

	paths := NewJobPaths(r.logDir, jobID)
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := os.Stat(paths.Completion); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("wall-timed job did not complete")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if code, ok := ReadStatusFile(paths.Status); !ok || code != 124 {
		t.Fatalf("status = (%d, %t), want (124, true)", code, ok)
	}
	if reason := ReadFailureReasonFile(paths.FailureReason); reason != FailureReasonWallTimeout {
		t.Fatalf("failure reason = %q, want %q", reason, FailureReasonWallTimeout)
	}
	logData, err := os.ReadFile(paths.Log)
	if err != nil {
		t.Fatalf("read log: %v", err)
	}
	if !strings.Contains(string(logData), "weft: command starting\n") {
		t.Fatalf("log lacks command-start marker:\n%s", logData)
	}
}

func TestNeedStagingStateDurationExcludesSourcePreparation(t *testing.T) {
	r, _ := initTestRunner(t)
	const jobID = int64(99123)
	const sourceDelay = 300 * time.Millisecond
	const needDelay = 30 * time.Millisecond
	r.EnsureSourceFromR2 = func(ctx context.Context, _ int64, _, dir string) error {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
		select {
		case <-time.After(sourceDelay):
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	r.EnsureArtifactNeedsFromR2 = func(ctx context.Context, _ int64, dir string, needs []opsqueue.ArtifactNeed) error {
		select {
		case <-time.After(needDelay):
		case <-ctx.Done():
			return ctx.Err()
		}
		return os.WriteFile(filepath.Join(dir, needs[0].Path), []byte("need-data"), 0o600)
	}
	job := &opsqueue.CommandJob{SourceR2Key: "source", ArtifactNeeds: []opsqueue.ArtifactNeed{{Path: "model.bin"}}}
	started := time.Now()
	inputs, failure := r.prepareAttemptInputsBounded(context.Background(), jobID, job)
	total := time.Since(started)
	if failure != nil {
		t.Fatalf("prepare inputs: %v", failure)
	}
	if got, want := inputs.stagedBytes, int64(len("need-data")); got != want {
		t.Fatalf("staged bytes = %d, want %d", got, want)
	}
	if inputs.needStagingFor <= 0 || inputs.needStagingFor*2 >= total {
		t.Fatalf("need staging duration %s does not isolate artifact staging from total preparation %s", inputs.needStagingFor, total)
	}
	var recorded RunningJobState
	launch := r.reserveAttempt(jobID, job, inputs, nil, 1, total, func(state RunningJobState) bool { recorded = state; return true })
	if launch == nil {
		t.Fatal("reserveAttempt refused test state")
	}
	if recorded.StagingBytes != inputs.stagedBytes {
		t.Fatalf("recorded staging bytes = %d, want %d", recorded.StagingBytes, inputs.stagedBytes)
	}
	if recorded.StagingDuration <= 0 || time.Duration(recorded.StagingDuration)*time.Millisecond*2 >= total {
		t.Fatalf("recorded staging duration %dms includes non-need preparation (total %s)", recorded.StagingDuration, total)
	}
}

func TestHandoverStopExitsPromptlyWithPendingJobs(t *testing.T) {
	r, _ := initTestRunner(t)
	r.tickInterval = 5 * time.Millisecond
	r.cmdProc = NewCommandProcessor(r.commandsFile, r.queueDir, r.logDir)
	r.state.AddPending(42)
	appendCmd(t, r.commandsFile, opsqueue.NewHandoverStopCommandForRunnerPID(os.Getpid()))
	done := make(chan error, 1)
	go func() { done <- r.mainLoop() }()
	completed := false
	defer func() {
		if !completed {
			r.closeStop()
			<-done
		}
	}()
	select {
	case err := <-done:
		completed = true
		if err != nil {
			t.Fatalf("mainLoop: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("handover stop did not exit promptly with pending work")
	}
	if got := r.state.PendingSnapshot(); len(got) != 1 || got[0] != 42 {
		t.Fatalf("handover consumed pending jobs: %v", got)
	}
}

// A finished attempt's handoff to publication lives only in this process; a
// later add for the same job can archive its completion record. Handover must
// not exit until that handoff is admitted.
func TestHandoverWaitsForPublicationHandoff(t *testing.T) {
	r, _ := initTestRunner(t)
	r.cmdProc = NewCommandProcessor(r.commandsFile, r.queueDir, r.logDir)
	workDir := t.TempDir()
	r.beginPostJobFinalization(workDir)
	appendCmd(t, r.commandsFile, opsqueue.NewHandoverStopCommandForRunnerPID(os.Getpid()))
	stopped := func() bool {
		select {
		case <-r.stopCh:
			return true
		default:
			return false
		}
	}
	if err := r.tick(); err != nil {
		t.Fatal(err)
	}
	if stopped() {
		t.Fatal("handover exited while a publication handoff was in flight")
	}
	r.endPostJobFinalization(workDir)
	if err := r.tick(); err != nil {
		t.Fatal(err)
	}
	if !stopped() {
		t.Fatal("handover did not exit once the publication handoff was admitted")
	}
}

func TestHandoverStopsPromptlyWithRunningJob(t *testing.T) {
	r, _ := initTestRunner(t)
	r.tickInterval = 5 * time.Millisecond
	r.cmdProc = NewCommandProcessor(r.commandsFile, r.queueDir, r.logDir)
	r.state.AddPending(42)
	r.state.AddRunning("99", RunningJobState{RunID: 7, StartedAt: r.now().Unix(), DiskPath: t.TempDir()})
	r.processes["99"] = &Process{PID: 199, PGID: 199} // A tracked wrapper remains outside runner shutdown.
	appendCmd(t, r.commandsFile, opsqueue.NewHandoverStopCommandForRunnerPID(os.Getpid()))
	done := make(chan error, 1)
	go func() { done <- r.mainLoop() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("mainLoop: %v", err)
		}
	case <-time.After(time.Second):
		r.closeStop()
		<-done
		t.Fatal("handover waited for running job")
	}
	if _, exists := r.state.GetRunning("99"); !exists {
		t.Fatal("handover removed the running entry")
	}
	if got := r.state.PendingSnapshot(); len(got) != 1 || got[0] != 42 {
		t.Fatalf("pending jobs = %v, want [42]", got)
	}
}

func TestHandoverRunnerRestartRecoversRunningWrapperAndPublishesOnce(t *testing.T) {
	runnerA, _ := initTestRunner(t)
	const jobID = int64(9711)
	jobIDText := strconv.FormatInt(jobID, 10)
	workDir, releaseDir := t.TempDir(), t.TempDir()
	release := filepath.Join(releaseDir, "finish")
	paths := NewJobPaths(runnerA.logDir, jobID)
	if err := os.MkdirAll(filepath.Dir(paths.Log), 0o755); err != nil {
		t.Fatal(err)
	}
	job := &opsqueue.CommandJob{ID: jobID, RunID: 91, Dir: workDir, Cmd: fmt.Sprintf("while [ ! -f %q ]; do sleep 0.01; done", release)}
	if err := writeJobFile(runnerA.queueDir, job); err != nil {
		t.Fatal(err)
	}
	proc, err := startProcess(WrapCommandWithExitCapture(job.Cmd, paths.Status), workDir, nil, paths.Log, "")
	if err != nil {
		t.Fatal(err)
	}
	joined := false
	t.Cleanup(func() {
		if !joined {
			KillProcessGroup(proc.PGID)
			_ = proc.Wait()
		}
	})
	if proc.PID != proc.PGID {
		t.Fatalf("wrapper PID=%d PGID=%d, want an independent process-group leader", proc.PID, proc.PGID)
	}
	if err := proc.WritePIDFiles(paths); err != nil {
		t.Fatal(err)
	}
	running := RunningJobState{RunID: job.RunID, StartedAt: runnerA.now().Unix() - 1, DiskPath: workDir}
	runnerA.state.AddRunning(jobIDText, running)
	runnerA.saveState()

	runnerA.cmdProc = NewCommandProcessor(runnerA.commandsFile, runnerA.queueDir, runnerA.logDir)
	runnerA.tickInterval = 5 * time.Millisecond
	appendCmd(t, runnerA.commandsFile, opsqueue.NewHandoverStopCommandForRunnerPID(os.Getpid()))
	doneA := make(chan error, 1)
	go func() { doneA <- runnerA.mainLoop() }()
	select {
	case err := <-doneA:
		if err != nil {
			t.Fatalf("runner A mainLoop: %v", err)
		}
	case <-time.After(time.Second):
		runnerA.closeStop()
		<-doneA
		t.Fatal("runner A handover did not exit with a running wrapper")
	}
	if !CheckProcessGroupAlive(proc.PGID) {
		t.Fatal("runner A handover stopped the job wrapper process group")
	}
	if _, exists := runnerA.state.GetRunning(jobIDText); !exists {
		t.Fatal("runner A handover did not preserve the Running entry")
	}

	runnerB := New(Config{QueueDir: runnerA.queueDir, LogDir: runnerA.logDir, WithLimitsEnabled: new(bool)})
	cleanupRunnerProcesses(t, runnerB)
	runnerB.state, err = LoadState(runnerA.stateFile)
	if err != nil {
		t.Fatalf("runner B load state: %v", err)
	}
	runnerB.state.SetAgentIdentity("test-agent", opsqueue.QueueProtocolVersion)
	runnerB.cmdProc = NewCommandProcessor(runnerB.commandsFile, runnerB.queueDir, runnerB.logDir)
	manager := &recoveredCaptureManager{captures: make(chan PostJobCapture, 2)}
	runnerB.PostJobManager = manager
	var starts atomic.Int32
	started := make(chan struct{}, 1)
	runnerB.OnJobStart = func(int64, int64, string) func() { starts.Add(1); started <- struct{}{}; return nil }
	runnerB.refreshRunningJobs()
	runnerB.tryStartNextJob()
	select {
	case <-started:
		t.Fatal("runner B started the already-running attempt again")
	case <-time.After(200 * time.Millisecond):
	}
	if starts.Load() != 0 {
		t.Fatalf("runner B started the already-running attempt %d times", starts.Load())
	}
	if _, exists := runnerB.state.GetRunning(jobIDText); !exists {
		t.Fatal("runner B dropped the active Running entry before status evidence")
	}

	if err := os.WriteFile(release, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := proc.Wait(); err != nil {
		t.Fatalf("job wrapper: %v", err)
	}
	joined = true
	if _, err := os.Stat(paths.Status); err != nil {
		t.Fatalf("wrapper status file: %v", err)
	}
	runnerB.refreshRunningJobs()
	if _, exists := runnerB.state.GetRunning(jobIDText); exists {
		t.Fatal("runner B did not release the completed Running entry")
	}
	completion, err := ReadCompletionRecord(paths)
	if err != nil {
		t.Fatalf("completion record: %v", err)
	}
	if completion.RunID != job.RunID || completion.ExitCode != 0 {
		t.Fatalf("completion = %+v, want run %d exit 0", completion, job.RunID)
	}
	if got := runnerB.state.Finished[jobIDText].RunID; got != job.RunID {
		t.Fatalf("finished run ID = %d, want %d", got, job.RunID)
	}
	runnerB.refreshRunningJobs()
	// Recovered publication is handed off from a goroutine; wait for it, then
	// confirm the second refresh admitted no duplicate.
	var capture PostJobCapture
	select {
	case capture = <-manager.captures:
	case <-time.After(5 * time.Second):
		t.Fatal("recovered attempt was never handed to publication")
	}
	if capture.JobID != jobID || capture.RunID != job.RunID || capture.ExitCode != 0 {
		t.Fatalf("publication capture = %+v", capture)
	}
	select {
	case extra := <-manager.captures:
		t.Fatalf("duplicate publication capture %+v", extra)
	case <-time.After(200 * time.Millisecond):
	}
	if starts.Load() != 0 {
		t.Fatalf("runner B restarted the attempt %d times", starts.Load())
	}
}

// A restart deferred behind in-flight finalization must keep supervising
// running attempts: a wrapper that completes meanwhile is still released.
func TestDeferredRestartKeepsRefreshingRunningJobs(t *testing.T) {
	r, _ := initTestRunner(t)
	r.cmdProc = NewCommandProcessor(r.commandsFile, r.queueDir, r.logDir)
	originalExec := execRunner
	t.Cleanup(func() { execRunner = originalExec })
	executed := false
	execRunner = func(string, []string, []string) error {
		executed = true
		return syscall.ENOEXEC
	}
	const jobID = int64(9712)
	jobIDText := strconv.FormatInt(jobID, 10)
	workDir := t.TempDir()
	paths := NewJobPaths(r.logDir, jobID)
	if err := os.MkdirAll(filepath.Dir(paths.Log), 0o755); err != nil {
		t.Fatal(err)
	}
	job := &opsqueue.CommandJob{ID: jobID, RunID: 93, Dir: workDir, Cmd: "true"}
	if err := writeJobFile(r.queueDir, job); err != nil {
		t.Fatal(err)
	}
	proc, err := startProcess(WrapCommandWithExitCapture(job.Cmd, paths.Status), workDir, nil, paths.Log, "")
	if err != nil {
		t.Fatal(err)
	}
	if err := proc.WritePIDFiles(paths); err != nil {
		t.Fatal(err)
	}
	if err := proc.Wait(); err != nil {
		t.Fatalf("job wrapper: %v", err)
	}
	r.state.AddRunning(jobIDText, RunningJobState{RunID: job.RunID, StartedAt: r.now().Unix() - 1, DiskPath: workDir})

	// Another attempt's publication holds the restart back.
	busyDir := t.TempDir()
	r.beginPostJobFinalization(busyDir)
	defer r.endPostJobFinalization(busyDir)
	appendCmd(t, r.commandsFile, opsqueue.QueueCommand{Op: opsqueue.OpRestart})
	if err := r.tick(); err != nil {
		t.Fatal(err)
	}
	if executed {
		t.Fatal("restart ran while finalization was in flight")
	}
	if _, exists := r.state.GetRunning(jobIDText); exists {
		t.Fatal("deferred restart stopped supervision: the completed attempt kept its Running entry")
	}
}
