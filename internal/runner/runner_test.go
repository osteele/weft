package runner

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/osteele/weft/internal/artifacts"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/oplog"
	"github.com/osteele/weft/internal/opsqueue"
	srcsync "github.com/osteele/weft/internal/sync"
)

func gpuMemPtr(n int) *int { return &n }

func initTestRunner(t *testing.T) (*Runner, string) {
	t.Helper()

	baseDir := t.TempDir()
	queueDir := filepath.Join(baseDir, "queue")
	logDir := filepath.Join(baseDir, "logs")
	if err := os.MkdirAll(queueDir, 0755); err != nil {
		t.Fatalf("mkdir queue dir: %v", err)
	}
	if err := os.MkdirAll(logDir, 0755); err != nil {
		t.Fatalf("mkdir log dir: %v", err)
	}

	r := New(Config{
		QueueDir: queueDir,
		LogDir:   logDir,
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
			remaining := len(r.processes)
			r.processesMu.Unlock()
			if remaining == 0 {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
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
	if len(entries) != 0 {
		t.Fatalf("expected no oplog entries, got %v", entries)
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

func (m *recordingPostJobManager) StartPostJob(capture PostJobCapture) {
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

	r.tryStartNextJob()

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

	// Two runner ticks: the first refuses the head, the second admits the
	// unrelated healthy job behind it.
	r.tryStartNextJob()
	r.tryStartNextJob()

	if got := r.state.Pending; len(got) != 1 || got[0] != refusedID {
		t.Fatalf("pending = %v, want [%d]", got, refusedID)
	}
	reason := r.state.PendingReasons[fmt.Sprintf("%d", refusedID)]
	if !strings.Contains(reason, errPostJobCustodyRefusal.Error()) {
		t.Fatalf("refused pending reason = %q, want the propagated custody refusal", reason)
	}
	if _, ok := r.state.Running[fmt.Sprintf("%d", healthyID)]; !ok {
		t.Fatalf("healthy job %d was not started; running=%v", healthyID, r.state.Running)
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

	r.tryStartNextJob()

	if got := r.state.Pending; len(got) != 1 || got[0] != benchmarkID {
		t.Fatalf("pending = %v, want [%d]", got, benchmarkID)
	}
	reason := r.state.PendingReasons[fmt.Sprintf("%d", benchmarkID)]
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
		{ID: healthyID, Dir: healthyDir, Cmd: "sleep 5"},
	} {
		if err := writeJobFile(r.queueDir, job); err != nil {
			t.Fatalf("write job file %d: %v", job.ID, err)
		}
		r.state.AddPending(job.ID)
	}

	r.tryStartNextJob()

	reason := r.state.PendingReasons[fmt.Sprintf("%d", refusedID)]
	if !strings.Contains(reason, errPostJobCustodyRefusal.Error()) {
		t.Fatalf("refused candidate reason = %q, want the propagated custody refusal", reason)
	}
	if got := r.state.Pending; len(got) != 2 || got[0] != benchmarkID || got[1] != refusedID {
		t.Fatalf("pending = %v, want [%d %d]", got, benchmarkID, refusedID)
	}
	if _, ok := r.state.Running[fmt.Sprintf("%d", healthyID)]; !ok {
		t.Fatalf("healthy candidate %d was not started; running=%v", healthyID, r.state.Running)
	}
	assertJobNotStarted(t, r.logDir, refusedID)
	assertJobNotStarted(t, r.logDir, benchmarkID)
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
	if _, ok := r.state.Running[fmt.Sprintf("%d", laterID)]; !ok {
		t.Fatalf("later job %d was not started; running=%v", laterID, r.state.Running)
	}
	gotReason := r.state.PendingReasons[fmt.Sprintf("%d", benchmarkID)]
	if !strings.HasPrefix(gotReason, "benchmark gate: cpu=") {
		t.Fatalf("benchmark pending reason = %q, want cpu benchmark gate", gotReason)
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
	gotReason := r.state.PendingReasons[fmt.Sprintf("%d", firstID)]
	if !strings.HasPrefix(gotReason, "benchmark gate: cpu=") {
		t.Fatalf("benchmark pending reason = %q, want cpu benchmark gate", gotReason)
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
	if _, ok := r.state.Running[fmt.Sprintf("%d", eligibleID)]; !ok {
		t.Fatalf("eligible job %d was not started; running=%v", eligibleID, r.state.Running)
	}
	if _, ok := r.state.Running[fmt.Sprintf("%d", waitingID)]; ok {
		t.Fatalf("dependency-blocked job %d should not start", waitingID)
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
			decision := r.evaluateLoadedPendingJob(job.ID, job, false)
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
	decision := r.evaluateLoadedPendingJob(job.ID, job, false)
	if decision.canStart || !strings.HasPrefix(decision.reason, "ram gate:") {
		t.Fatalf("decision = %+v, want RAM gate rejection", decision)
	}

	job.RAMReservationKB = 16 * gibKB
	decision = r.evaluateLoadedPendingJob(job.ID, job, false)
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
}

func TestStartJob_R2IsolatedSourceFetchInvokesHook(t *testing.T) {
	r, _ := initTestRunner(t)

	workDir := t.TempDir()
	jobID := int64(709)

	var hookCalls int
	var seenR2Key string
	var seenPerJobDir string
	r.EnsureSourceFromR2 = func(id int64, r2Key, perJobDir string) error {
		hookCalls++
		seenR2Key = r2Key
		seenPerJobDir = perJobDir
		// Materialize a minimal per-job dir so the rest of startJob has
		// something to chdir into without errors.
		if err := os.MkdirAll(perJobDir, 0o755); err != nil {
			return err
		}
		return nil
	}

	err := r.startJob(jobID, &opsqueue.CommandJob{
		ID:          jobID,
		Dir:         workDir,
		Cmd:         "true",
		SourceR2Key: "sources/test-tarball.tar.gz",
		// SourceSHA is intentionally set to confirm that R2 mode wins —
		// the per-job marker check should be skipped when R2Key is set.
		SourceSHA: "would-fail-marker-check",
	}, nil)
	if err != nil {
		t.Fatalf("startJob returned %v; expected nil when EnsureSourceFromR2 succeeds", err)
	}
	if hookCalls != 1 {
		t.Fatalf("EnsureSourceFromR2 invoked %d times, want 1", hookCalls)
	}
	if seenR2Key != "sources/test-tarball.tar.gz" {
		t.Fatalf("hook saw r2Key=%q, want sources/test-tarball.tar.gz", seenR2Key)
	}
	if !strings.Contains(seenPerJobDir, "weft/jobs/") || !strings.HasSuffix(seenPerJobDir, "/source") {
		t.Fatalf("hook saw perJobDir=%q, want a path like .../weft/jobs/<id>/source", seenPerJobDir)
	}
}

func TestStartJob_R2IsolatedSourceFetchFailureRejectsPreflight(t *testing.T) {
	r, _ := initTestRunner(t)

	workDir := t.TempDir()
	jobID := int64(710)

	r.EnsureSourceFromR2 = func(_ int64, _, _ string) error {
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
	r.EnsureSourceFromR2 = func(int64, string, string) error {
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
		r.state.Finished[strconv.FormatInt(id, 10)] = FinishedJobState{FinishedAt: r.now().Unix()}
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
	restored := New(Config{QueueDir: r.queueDir, LogDir: r.logDir})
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

func TestStartJob_PinnedManifestTakesPrecedenceOverLegacyR2Key(t *testing.T) {
	r, _ := initTestRunner(t)
	r.AgentVersion = "agent-test"
	jobID := int64(711)
	projectDir := t.TempDir()
	manifestCalls := 0
	legacyCalls := 0
	r.EnsureSourceManifestFromR2 = func(gotJobID int64, manifest opsqueue.SourceManifest, perJobRoot string) (string, error) {
		manifestCalls++
		if gotJobID != jobID || manifest.SHA256 != strings.Repeat("a", 64) {
			t.Fatalf("manifest hook args = (%d, %#v)", gotJobID, manifest)
		}
		return projectDir, nil
	}
	r.EnsureSourceFromR2 = func(_ int64, _, _ string) error {
		legacyCalls++
		return nil
	}

	err := r.startJob(jobID, &opsqueue.CommandJob{
		ID:          jobID,
		Dir:         "/live/tree/that/must/not/be-used",
		Cmd:         "true",
		SourceSHA:   strings.Repeat("a", 64),
		SourceR2Key: "source-closures/v2/sha256/guard.json",
		SourceManifest: &opsqueue.SourceManifest{
			SHA256: strings.Repeat("a", 64),
			Roots:  []opsqueue.SourceRoot{{MountBasename: "project", Hash: strings.Repeat("b", 64), R2Key: "sources/project.tar.gz"}},
		},
	}, nil)
	if err != nil {
		t.Fatalf("startJob: %v", err)
	}
	if manifestCalls != 1 || legacyCalls != 0 {
		t.Fatalf("manifest calls = %d, legacy calls = %d; want 1, 0", manifestCalls, legacyCalls)
	}
	meta, err := os.ReadFile(NewJobPaths(r.logDir, jobID).Meta)
	if err != nil {
		t.Fatalf("read metadata: %v", err)
	}
	for _, want := range []string{
		"source_dispatch_mode=pinned_inventory_manifest",
		"source_identity_kind=source_manifest_v2",
		"source_verified_sha256=" + strings.Repeat("a", 64),
		"source_verification=verified",
		"agent_version=agent-test",
	} {
		if !strings.Contains(string(meta), want) {
			t.Fatalf("metadata missing %q:\n%s", want, meta)
		}
	}
}

func TestStartJob_RetryablePinnedManifestFetchRequeues(t *testing.T) {
	r, _ := initTestRunner(t)
	jobID := int64(713)
	r.EnsureSourceManifestFromR2 = func(_ int64, _ opsqueue.SourceManifest, _ string) (string, error) {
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
	r.EnsureSourceFromR2 = func(_ int64, _, _ string) error {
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

	r.EnsureSourceManifestFromR2 = func(_ int64, _ opsqueue.SourceManifest, perJobRoot string) (string, error) {
		runtimeDir = filepath.Join(perJobRoot, "project")
		if err := os.RemoveAll(perJobRoot); err != nil {
			return "", err
		}
		if err := os.MkdirAll(runtimeDir, 0o755); err != nil {
			return "", err
		}
		return runtimeDir, nil
	}
	r.EnsureArtifactNeedsFromR2 = func(_ int64, workDir string, needs []opsqueue.ArtifactNeed) error {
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

	const jobID, runID = int64(384), int64(9001)
	jobIDText := strconv.FormatInt(jobID, 10)
	workDir := t.TempDir()
	resultRel := ".agent-execution/results/model-call-7.json"
	resultPath := filepath.Join(workDir, filepath.FromSlash(resultRel))
	if err := os.MkdirAll(filepath.Dir(resultPath), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(resultPath, []byte(`{"status":"completed"}`), 0o644); err != nil {
		t.Fatal(err)
	}
	job := &opsqueue.CommandJob{
		ID: jobID, RunID: runID, Dir: workDir,
		Cmd:      "printf reran > should-not-exist",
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
	startedAt := r.nowFunc().Add(-time.Minute).Unix()
	r.state.AddRunning(jobIDText, RunningJobState{
		RunID: runID, StartedAt: startedAt, DiskPath: workDir,
	})

	r.refreshRunningJobs()
	r.refreshRunningJobs()

	if len(manager.captures) != 1 {
		t.Fatalf("post-job captures = %+v, want one attempt-fenced publication", manager.captures)
	}
	capture := manager.captures[0]
	if capture.RunID != runID || capture.EndTime <= startedAt ||
		len(capture.OutputFiles) != 1 || capture.OutputFiles[0].RelPath != resultRel {
		t.Fatalf("capture = %+v, want completed worker result for run %d", capture, runID)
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

// TestRefreshRunningJobs_RecoveredCompletionWithoutStartSkipsDiscovery
// verifies that recovery without a recorded start time records no
// output_files: with no attribution window, discovery would claim every file
// in a shared output tree.
func TestRefreshRunningJobs_RecoveredCompletionWithoutStartSkipsDiscovery(t *testing.T) {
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

	data, err := os.ReadFile(paths.Completion)
	if err != nil {
		t.Fatalf("read completion record: %v", err)
	}
	var rec CompletionRecord
	if err := json.Unmarshal(data, &rec); err != nil {
		t.Fatalf("parse completion record: %v", err)
	}
	if len(rec.OutputFiles) != 0 {
		t.Fatalf("output_files = %+v, want none without a start time", rec.OutputFiles)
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
		"while [ ! -f \"$WEFT_TEST_SETUP_RELEASE\" ] && [ \"$i\" -lt 200 ]; do\n" +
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

	deadline := time.Now().Add(2 * time.Second)
	for {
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

// TestRefreshRunningJobs_Regression_MarkerNotWrittenOnRecovery anchors a regression
// test to the real recorded failure of job 6994, run 42051. The worker exited with
// code 0 (so the bash wrapper wrote exit=0 to the status file), but because the
// runner was restarted (simulated by having no in-memory waiter tracking the job),
// it was finalized through a recovery path in refreshRunningJobs that failed to call
// OnJobFinish. Consequently, the completion marker was never written to R2.
func TestRefreshRunningJobs_Regression_MarkerNotWrittenOnRecovery(t *testing.T) {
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

	// Setup a hook to capture OnJobFinish being triggered on recovery
	var calledJobID, calledRunID int64
	var calledExitCode int
	var calledLogDir string
	finishHookChan := make(chan struct{}, 1)

	r.OnJobFinish = func(jID, rID int64, logDir string, exitCode int) {
		calledJobID = jID
		calledRunID = rID
		calledLogDir = logDir
		calledExitCode = exitCode
		finishHookChan <- struct{}{}
	}

	// Run recovery/reconciliation loop
	r.refreshRunningJobs()

	// Assert that OnJobFinish was called to write the completion marker
	select {
	case <-finishHookChan:
		// success
	default:
		t.Fatal("OnJobFinish hook was not called during recovered status file finalization")
	}

	if calledJobID != jobID {
		t.Errorf("OnJobFinish jobID = %d, want %d", calledJobID, jobID)
	}
	if calledRunID != runID {
		t.Errorf("OnJobFinish runID = %d, want %d", calledRunID, runID)
	}
	if calledExitCode != 0 {
		t.Errorf("OnJobFinish exitCode = %d, want 0", calledExitCode)
	}
	expectedLogDir := filepath.Dir(paths.Log)
	if calledLogDir != expectedLogDir {
		t.Errorf("OnJobFinish logDir = %q, want %q", calledLogDir, expectedLogDir)
	}

	// Job should have been successfully removed from running state
	if _, exists := r.state.Running[jobIDStr]; exists {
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
