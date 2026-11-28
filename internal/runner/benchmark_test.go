package runner

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/opsqueue"
)

func installBenchmarkGPUFixture(t *testing.T, mode string) string {
	t.Helper()
	bin := t.TempDir()
	script := `#!/bin/sh
used=0
total=${WEFT_TEST_GPU_TOTAL_MIB:-81920}
name="${WEFT_TEST_GPU_NAME:-NVIDIA A100-SXM4-80GB}"
[ "$WEFT_TEST_GPU_MODE" = memory ] && used=23000
[ -n "$WEFT_TEST_GPU_BUSY_MARKER" ] && [ -f "$WEFT_TEST_GPU_BUSY_MARKER" ] && used=23000
case "$1" in
  --query-gpu=index,name,memory.used,memory.total)
    if [ -n "$WEFT_TEST_GPU_DISCOVERY_FAILURE_MARKER" ] && [ ! -f "$WEFT_TEST_GPU_DISCOVERY_FAILURE_MARKER" ]; then
      : > "$WEFT_TEST_GPU_DISCOVERY_FAILURE_MARKER"
      [ "$WEFT_TEST_GPU_DISCOVERY_REMOVE_SELF" = 1 ] && /bin/rm "$0"
      exit 1
    fi
    echo "0, $name, $used, $total" ;;
  --query-gpu=index,memory.used,memory.total)
    [ "$WEFT_TEST_GPU_MODE" = unknown ] && exit 1
    [ "$WEFT_TEST_GPU_MODE" = malformed ] && { echo '0, N/A, N/A'; exit 0; }
    [ -n "$WEFT_TEST_GPU_BUSY_OBSERVED_MARKER" ] && [ "$used" -gt 0 ] && touch "$WEFT_TEST_GPU_BUSY_OBSERVED_MARKER"
    echo "0, $used, $total" ;;
  --query-gpu=index,utilization.gpu) echo '0, 0' ;;
  --query-gpu=index,uuid) echo '0, GPU-test' ;;
  --query-compute-apps=gpu_uuid,pid,used_memory)
    [ "$WEFT_TEST_GPU_MODE" = unknown-process ] && exit 1
    [ "$WEFT_TEST_GPU_MODE" = malformed-process ] && { echo 'GPU-test, invalid, 100'; exit 0; }
    exit 0 ;;
  *)
    exit 1 ;;
esac
`
	if err := os.WriteFile(filepath.Join(bin, "nvidia-smi"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("WEFT_TEST_GPU_MODE", mode)
	// Inventory-only host thresholds must not gate rental GPU admission.
	t.Setenv("WEFT_BENCHMARK_CPU", "-1")
	t.Setenv("WEFT_BENCHMARK_RAM", "-1")
	// One idle sample admits, matching the fixture's static telemetry; tests
	// that exercise the wait itself set their own sample counts.
	t.Setenv("WEFT_BENCHMARK_SAMPLES", "1")
	t.Setenv("WEFT_BENCHMARK_INTERVAL", "1")
	return bin
}

func TestRunSingleJobBenchmarkAdmission(t *testing.T) {
	for _, tag := range []string{"benchmark", db.TagBenchmark} {
		for _, shape := range []string{"class", "explicit", "automatic"} {
			t.Run(tag+"/"+shape, func(t *testing.T) {
				installBenchmarkGPUFixture(t, "idle")
				workDir := t.TempDir()
				marker := filepath.Join(workDir, "ran")
				job := opsqueue.CommandJob{Cmd: fmt.Sprintf("touch %q", marker), Tags: []string{tag}}
				switch shape {
				case "class":
					job.GPUClass = "a100"
				case "explicit":
					job.GPU = "0"
				}
				ei, err := RunSingleJob(context.Background(), SingleJobConfig{JobID: 96, Job: job, WorkingDir: workDir, LogDir: t.TempDir(), SkipProbes: true})
				if _, markerErr := os.Stat(marker); err != nil || ei.ExitCode != 0 || markerErr != nil {
					t.Fatalf("idle admission: exit=%+v err=%v marker=%v", ei, err, markerErr)
				}
			})
		}
	}
}

func TestBenchmarkAdmissionRecoversInitialGPUDiscoveryFailure(t *testing.T) {
	installBenchmarkGPUFixture(t, "idle")
	workDir := t.TempDir()
	failedDiscovery := filepath.Join(workDir, "discovery-failed")
	t.Setenv("WEFT_TEST_GPU_DISCOVERY_FAILURE_MARKER", failedDiscovery)
	resultPath := filepath.Join(workDir, "result")
	ei, err := RunSingleJob(context.Background(), SingleJobConfig{
		JobID: 96, WorkingDir: workDir, LogDir: t.TempDir(), SkipProbes: true,
		Job: opsqueue.CommandJob{
			Cmd: fmt.Sprintf("printf 'recovered\\n' > %q", resultPath),
			GPU: "0", Tags: []string{db.TagBenchmark},
		},
		SetupTimeout: 3 * time.Second,
	})
	if _, markerErr := os.Stat(failedDiscovery); markerErr != nil {
		t.Fatalf("initial discovery failure was not exercised: %v", markerErr)
	}
	if err != nil || ei.ExitCode != 0 {
		t.Fatalf("recovered telemetry did not admit benchmark: exit=%+v err=%v", ei, err)
	}
	result, err := os.ReadFile(resultPath)
	if err != nil || string(result) != "recovered\n" {
		t.Fatalf("admitted command result = %q, err=%v", result, err)
	}
}

func TestBenchmarkAdmissionDoesNotDowngradeMissingNvidiaSmiToCPU(t *testing.T) {
	bin := installBenchmarkGPUFixture(t, "idle")
	if err := os.Symlink("/bin/sh", filepath.Join(bin, "bash")); err != nil {
		t.Fatal(err)
	}
	// Keep the command shell available without exposing a host nvidia-smi.
	t.Setenv("PATH", bin)
	t.Setenv("WEFT_TEST_GPU_DISCOVERY_REMOVE_SELF", "1")
	workDir, logDir := t.TempDir(), t.TempDir()
	failedDiscovery := filepath.Join(workDir, "discovery-failed")
	t.Setenv("WEFT_TEST_GPU_DISCOVERY_FAILURE_MARKER", failedDiscovery)
	resultPath := filepath.Join(workDir, "result")
	ei, err := RunSingleJob(context.Background(), SingleJobConfig{
		JobID: 96, WorkingDir: workDir, LogDir: logDir, SkipProbes: true,
		Job: opsqueue.CommandJob{
			Cmd:  fmt.Sprintf("printf 'unsafe\\n' > %q", resultPath),
			Tags: []string{db.TagBenchmark},
		},
		SetupTimeout: 500 * time.Millisecond,
	})
	if _, markerErr := os.Stat(failedDiscovery); markerErr != nil {
		t.Fatalf("initial discovery failure was not exercised: %v", markerErr)
	}
	if _, probeErr := os.Stat(filepath.Join(bin, "nvidia-smi")); !os.IsNotExist(probeErr) {
		t.Fatalf("NVIDIA probe did not disappear: %v", probeErr)
	}
	if err == nil || ei.ExitCode != 1 {
		t.Fatalf("missing NVIDIA telemetry admitted command: exit=%+v err=%v", ei, err)
	}
	if reason := ReadFailureReasonFile(NewJobPaths(logDir, 96).FailureReason); reason != db.FailureReasonBenchmarkNotIdle {
		t.Fatalf("missing telemetry classified as %q", reason)
	}
	if _, resultErr := os.Stat(resultPath); !os.IsNotExist(resultErr) {
		t.Fatalf("user command ran without NVIDIA telemetry: %v", resultErr)
	}
}

func TestBenchmarkOccupationExpiresAtJobWallDeadline(t *testing.T) {
	installBenchmarkGPUFixture(t, "memory")
	workDir, logDir := t.TempDir(), t.TempDir()
	marker := filepath.Join(workDir, "ran")
	ei, err := RunSingleJob(context.Background(), SingleJobConfig{
		JobID: 96, WorkingDir: workDir, LogDir: logDir, SkipProbes: true,
		Job:      opsqueue.CommandJob{Cmd: fmt.Sprintf("touch %q", marker), GPU: "0", Tags: []string{db.TagBenchmark}},
		WallTime: 2 * time.Second,
	})
	if err == nil || ei.ExitCode != 124 {
		t.Fatalf("occupied benchmark did not exhaust its wall budget: exit=%+v error=%v", ei, err)
	}
	if _, err := os.Stat(marker); !os.IsNotExist(err) {
		t.Fatalf("user command ran before benchmark admission: %v", err)
	}
	paths := NewJobPaths(logDir, 96)
	if got := ReadFailureReasonFile(paths.FailureReason); got != FailureReasonWallTimeout {
		t.Fatalf("wall budget exhaustion classified as %q", got)
	}
	if _, err := os.Stat(paths.Completion); err != nil {
		t.Fatalf("missing terminal completion evidence: %v", err)
	}
}

func TestBenchmarkOccupationExpiresAtSetupDeadline(t *testing.T) {
	installBenchmarkGPUFixture(t, "memory")
	workDir, logDir := t.TempDir(), t.TempDir()
	marker := filepath.Join(workDir, "ran")
	ei, err := RunSingleJob(context.Background(), SingleJobConfig{
		JobID: 96, WorkingDir: workDir, LogDir: logDir, SkipProbes: true,
		Job:          opsqueue.CommandJob{Cmd: fmt.Sprintf("touch %q", marker), GPU: "0", Tags: []string{db.TagBenchmark}},
		SetupTimeout: 500 * time.Millisecond,
	})
	if err == nil || ei.ExitCode != 1 {
		t.Fatalf("persistent occupancy did not exhaust setup admission: exit=%+v error=%v", ei, err)
	}
	if _, err := os.Stat(marker); !os.IsNotExist(err) {
		t.Fatalf("user command ran without benchmark admission: %v", err)
	}
	paths := NewJobPaths(logDir, 96)
	if got := ReadFailureReasonFile(paths.FailureReason); got != db.FailureReasonInfraGPUOccupied {
		t.Fatalf("positive occupancy at setup deadline classified as %q", got)
	}
	if _, err := os.Stat(paths.Completion); err != nil {
		t.Fatalf("missing terminal completion evidence: %v", err)
	}
}

func TestBenchmarkUnavailableTelemetryDoesNotAdmitCommand(t *testing.T) {
	for _, mode := range []string{"unknown", "malformed", "unknown-process", "malformed-process"} {
		t.Run(mode, func(t *testing.T) {
			installBenchmarkGPUFixture(t, mode)
			workDir, logDir := t.TempDir(), t.TempDir()
			marker := filepath.Join(workDir, "ran")
			ei, err := RunSingleJob(context.Background(), SingleJobConfig{
				JobID: 96, WorkingDir: workDir, LogDir: logDir, SkipProbes: true,
				Job:          opsqueue.CommandJob{Cmd: fmt.Sprintf("touch %q", marker), GPU: "0", Tags: []string{db.TagBenchmark}},
				SetupTimeout: 500 * time.Millisecond,
			})
			if err == nil || ei.ExitCode != 1 {
				t.Fatalf("unavailable telemetry did not refuse admission: exit=%+v error=%v", ei, err)
			}
			if _, err := os.Stat(marker); !os.IsNotExist(err) {
				t.Fatalf("command ran without verified idle telemetry: %v", err)
			}
			paths := NewJobPaths(logDir, 96)
			if reason := ReadFailureReasonFile(paths.FailureReason); reason != db.FailureReasonBenchmarkNotIdle {
				t.Fatalf("unavailable telemetry classified as %q", reason)
			}
			if _, err := os.Stat(paths.Completion); err != nil {
				t.Fatalf("missing terminal completion evidence: %v", err)
			}
		})
	}
}

func TestSingleGPUConstraintCannotFallThrough(t *testing.T) {
	installBenchmarkGPUFixture(t, "idle")
	for _, job := range []opsqueue.CommandJob{
		{GPUClass: "h100"},
		{GPUClass: "a100", GPUMem: new(100)},
		{GPU: "1"},
		{GPU: "0", GPUClass: "h100"},
	} {
		workDir := t.TempDir()
		marker := filepath.Join(workDir, "ran")
		job.Cmd = fmt.Sprintf("touch %q", marker)
		ei, err := RunSingleJob(context.Background(), SingleJobConfig{JobID: 97, Job: job, WorkingDir: workDir, LogDir: t.TempDir(), SkipProbes: true})
		if err == nil || ei.ExitCode == 0 {
			t.Fatalf("constraint bypassed for %+v: exit=%+v error=%v", job, ei, err)
		}
		if _, err := os.Stat(marker); !os.IsNotExist(err) {
			t.Fatalf("rejected GPU job ran: %v", err)
		}
	}
}

func TestCPUCounters(t *testing.T) {
	total, idle, ok := cpuCounters("cpu  10 20 30 40 50 60 70 80 900 1000\ncpu0 1 2 3")
	if !ok || total != 360 || idle != 90 {
		t.Fatalf("counters=(%d,%d,%t), want (360,90,true)", total, idle, ok)
	}
	if _, _, ok := cpuCounters("cpu 1 N/A 3 4 5 6 7 8"); ok {
		t.Fatal("malformed CPU counters treated as observed idle")
	}
}

func TestBenchmarkRechecksGPUAfterSetup(t *testing.T) {
	installBenchmarkGPUFixture(t, "idle")
	workDir, bin, logDir := t.TempDir(), t.TempDir(), t.TempDir()
	busy := filepath.Join(workDir, "became-busy")
	t.Setenv("WEFT_TEST_GPU_BUSY_MARKER", busy)
	observed := filepath.Join(workDir, "busy-observed")
	t.Setenv("WEFT_TEST_GPU_BUSY_OBSERVED_MARKER", observed)
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	if err := os.WriteFile(filepath.Join(bin, "pixi"), []byte("#!/bin/sh\ntouch \"$WEFT_TEST_GPU_BUSY_MARKER\"\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(workDir, "pixi.toml"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	marker := filepath.Join(workDir, "command-ran")
	ei, err := RunSingleJob(context.Background(), SingleJobConfig{
		JobID: 98, WorkingDir: workDir, LogDir: logDir, SkipProbes: true,
		Job: opsqueue.CommandJob{Cmd: fmt.Sprintf("touch %q", marker), GPU: "0", Tags: []string{"benchmark"}},
		// Leave setup time before exhausting the post-setup busy gate.
		// Short wall deadlines are exercised independently above.
		WallTime: 20 * time.Second,
	})
	if _, err := os.Stat(busy); err != nil {
		t.Fatalf("setup did not run after initial idle admission: %v", err)
	}
	if _, err := os.Stat(observed); err != nil {
		t.Fatalf("benchmark telemetry did not observe the post-setup occupation: %v", err)
	}
	if err == nil || ei.ExitCode == 0 {
		t.Fatalf("post-setup occupied GPU admitted: exit=%+v error=%v", ei, err)
	}
	if _, err := os.Stat(marker); !os.IsNotExist(err) {
		t.Fatalf("user command ran after GPU became occupied: %v", err)
	}
	if got := ReadFailureReasonFile(NewJobPaths(logDir, 98).FailureReason); got != FailureReasonWallTimeout {
		t.Fatalf("post-setup reason=%q", got)
	}
}

func TestRunSingleJobRentalMemoryAdmission(t *testing.T) {
	for _, tc := range []struct {
		name, gpuName, class string
		totalMiB, memoryGB   int
		wantRun              bool
	}{
		{"a100-ceiling", "NVIDIA A100-SXM4-80GB", "a100", 81559, 80, true},
		{"a100-historical-headroom", "NVIDIA A100-SXM4-80GB", "a100", 81559, 82, true},
		{"h100-ceiling", "NVIDIA H100 PCIe", "h100", 81559, 80, true},
		{"4090-ceiling", "NVIDIA GeForce RTX 4090", "rtx4090", 24564, 24, true},
		{"small-assigned-card", "Tesla T4", "t4", 16384, 0, true},
		{"smaller-a100", "NVIDIA A100-SXM4-40GB", "a100", 40960, 80, false},
	} {
		for _, pinned := range []bool{false, true} {
			for _, benchmark := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/pinned=%v/benchmark=%v", tc.name, pinned, benchmark), func(t *testing.T) {
					installBenchmarkGPUFixture(t, "idle")
					t.Setenv("WEFT_TEST_GPU_TOTAL_MIB", fmt.Sprint(tc.totalMiB))
					t.Setenv("WEFT_TEST_GPU_NAME", tc.gpuName)
					workDir := t.TempDir()
					marker := filepath.Join(workDir, "ran")
					job := opsqueue.CommandJob{Cmd: fmt.Sprintf("touch %q", marker), GPUClass: tc.class}
					if tc.memoryGB > 0 {
						job.GPUMem = &tc.memoryGB
					}
					if pinned {
						job.GPU = "0"
					}
					if benchmark {
						job.Tags = []string{"benchmark"}
					}
					ei, err := RunSingleJob(context.Background(), SingleJobConfig{JobID: 99, Job: job, WorkingDir: workDir, LogDir: t.TempDir(), SkipProbes: true})
					_, markerErr := os.Stat(marker)
					if tc.wantRun {
						if err != nil || ei.ExitCode != 0 || markerErr != nil {
							t.Fatalf("valid rental rejected: exit=%+v err=%v marker=%v", ei, err, markerErr)
						}
					} else if err == nil || ei.ExitCode == 0 || !os.IsNotExist(markerErr) {
						t.Fatalf("undersized rental admitted: exit=%+v err=%v marker=%v", ei, err, markerErr)
					}
				})
			}
		}
	}
}

// fakeBenchmarkClock advances only when the gate sleeps, so admission-wait
// regressions are deterministic and never sleep for real.
type fakeBenchmarkClock struct {
	now   time.Time
	slept time.Duration
}

func (c *fakeBenchmarkClock) nowFn() time.Time        { return c.now }
func (c *fakeBenchmarkClock) sleepFn(d time.Duration) { c.now = c.now.Add(d); c.slept += d }

func scriptedBenchmarkSampler(t *testing.T, script []benchmarkGPUSample) (func() benchmarkGPUSample, *int) {
	t.Helper()
	calls := 0
	return func() benchmarkGPUSample {
		if calls >= len(script) {
			t.Fatalf("sampler called %d times, beyond the %d-sample script", calls+1, len(script))
		}
		s := script[calls]
		calls++
		return s
	}, &calls
}

func newScriptedGate(t *testing.T, cfg BenchmarkConfig, script []benchmarkGPUSample) (*benchmarkIdleGate, *int, *fakeBenchmarkClock) {
	t.Helper()
	sample, calls := scriptedBenchmarkSampler(t, script)
	clock := &fakeBenchmarkClock{now: time.Unix(0, 0)}
	gate := newBenchmarkIdleGate(cfg, sample, nil, nil, nil)
	gate.now, gate.sleep = clock.nowFn, clock.sleepFn
	return gate, calls, clock
}

func TestBenchmarkIdleGateDefersBusyThenAdmitsIdle(t *testing.T) {
	gate, calls, clock := newScriptedGate(t, BenchmarkConfig{IdleSamples: 3, CheckInterval: 10}, []benchmarkGPUSample{
		{reason: "GPU 0 utilization=9%>5%", occupied: true, nvidiaTelemetry: true},
		{reason: "", nvidiaTelemetry: true},
		{reason: "", nvidiaTelemetry: true},
		{reason: "", nvidiaTelemetry: true},
	})
	outcome := gate.admit(clock.now.Add(time.Hour))
	if !outcome.admitted {
		t.Fatalf("busy-then-idle admission = %+v, want admitted", outcome)
	}
	if *calls != 4 {
		t.Fatalf("samples=%d, want 4 (one busy observation plus three consecutive idle)", *calls)
	}
	if clock.slept != 30*time.Second {
		t.Fatalf("waited %s, want 30s (one interval per deferred sample)", clock.slept)
	}
}

func TestBenchmarkIdleGateStreakResetOnBusy(t *testing.T) {
	gate, calls, clock := newScriptedGate(t, BenchmarkConfig{IdleSamples: 3, CheckInterval: 10}, []benchmarkGPUSample{
		{reason: "", nvidiaTelemetry: true},
		{reason: "", nvidiaTelemetry: true},
		{reason: "GPU 0 has an active compute process", occupied: true, nvidiaTelemetry: true},
		{reason: "", nvidiaTelemetry: true},
		{reason: "", nvidiaTelemetry: true},
		{reason: "", nvidiaTelemetry: true},
	})
	outcome := gate.admit(clock.now.Add(time.Hour))
	if !outcome.admitted {
		t.Fatalf("streak-reset admission = %+v, want admitted", outcome)
	}
	// Without the reset, three idle samples would admit at sample three; the
	// busy observation must force three fresh consecutive idles after it.
	if *calls != 6 {
		t.Fatalf("samples=%d, want 6 (interrupted streak restarts from zero)", *calls)
	}
	if clock.slept != 50*time.Second {
		t.Fatalf("waited %s, want 50s (five intervals across the reset)", clock.slept)
	}
}

func TestBenchmarkIdleGateUnknownTelemetryIsNotIdle(t *testing.T) {
	gate, calls, clock := newScriptedGate(t, BenchmarkConfig{IdleSamples: 2, CheckInterval: 10}, []benchmarkGPUSample{
		{reason: "", nvidiaTelemetry: true},
		{reason: "GPU idle status unknown (incomplete telemetry)", occupied: false, nvidiaTelemetry: true},
		{reason: "", nvidiaTelemetry: true},
		{reason: "", nvidiaTelemetry: true},
	})
	outcome := gate.admit(clock.now.Add(time.Hour))
	if !outcome.admitted {
		t.Fatalf("admission after unknown telemetry = %+v, want admitted", outcome)
	}
	// Unknown telemetry resets the streak exactly like occupancy: two more
	// fresh idle samples are required after it.
	if *calls != 4 {
		t.Fatalf("samples=%d, want 4 (unknown observation interrupts the streak)", *calls)
	}
	if clock.slept != 30*time.Second {
		t.Fatalf("waited %s, want 30s", clock.slept)
	}
}

func TestBenchmarkIdleGateBusyUntilDeadline(t *testing.T) {
	calls := 0
	infiniteBusy := func() benchmarkGPUSample {
		calls++
		return benchmarkGPUSample{reason: "GPU 0 utilization=42%>5%", occupied: true, nvidiaTelemetry: true}
	}
	clock := &fakeBenchmarkClock{now: time.Unix(0, 0)}
	gate := newBenchmarkIdleGate(BenchmarkConfig{IdleSamples: 3, CheckInterval: 10}, infiniteBusy, nil, nil, nil)
	gate.now, gate.sleep = clock.nowFn, clock.sleepFn
	outcome := gate.admit(clock.now.Add(25 * time.Second))
	if !outcome.deadline || outcome.admitted || outcome.canceled {
		t.Fatalf("persistent busy outcome = %+v, want deadline", outcome)
	}
	if !outcome.occupied || outcome.reason != "GPU 0 utilization=42%>5%" {
		t.Fatalf("deadline reason=%q occupied=%t, want positive occupancy evidence", outcome.reason, outcome.occupied)
	}
	if calls != 3 {
		t.Fatalf("samples=%d, want 3 (one per elapsed interval)", calls)
	}
	if clock.slept != 25*time.Second {
		t.Fatalf("waited %s, want exactly the bounded budget", clock.slept)
	}
}

func TestBenchmarkIdleGateUnknownUntilDeadlineDoesNotCondemnHardware(t *testing.T) {
	unknownTelemetry := func() benchmarkGPUSample {
		return benchmarkGPUSample{reason: "GPU idle status unknown (incomplete telemetry)", occupied: false, nvidiaTelemetry: true}
	}
	clock := &fakeBenchmarkClock{now: time.Unix(0, 0)}
	gate := newBenchmarkIdleGate(BenchmarkConfig{IdleSamples: 3, CheckInterval: 10}, unknownTelemetry, nil, nil, nil)
	gate.now, gate.sleep = clock.nowFn, clock.sleepFn
	outcome := gate.admit(clock.now.Add(15 * time.Second))
	if !outcome.deadline {
		t.Fatalf("persistent unknown outcome = %+v, want deadline", outcome)
	}
	if outcome.occupied {
		t.Fatalf("unknown telemetry must not be classified as occupancy: %+v", outcome)
	}
	if outcome.reason != "GPU idle status unknown (incomplete telemetry)" {
		t.Fatalf("deadline reason=%q, want the unknown-telemetry observation", outcome.reason)
	}
}

func TestBenchmarkIdleGateDeadlineBetweenIdleSamplesStaysUnconfirmed(t *testing.T) {
	gate, calls, clock := newScriptedGate(t, BenchmarkConfig{IdleSamples: 3, CheckInterval: 10}, []benchmarkGPUSample{
		{reason: "", nvidiaTelemetry: true},
		{reason: "", nvidiaTelemetry: true},
	})
	outcome := gate.admit(clock.now.Add(15 * time.Second))
	if !outcome.deadline {
		t.Fatalf("unconfirmed streak outcome = %+v, want deadline", outcome)
	}
	if outcome.occupied {
		t.Fatalf("unconfirmed idleness must not be classified as occupancy: %+v", outcome)
	}
	if *calls != 2 || clock.slept != 15*time.Second {
		t.Fatalf("samples=%d waited=%s, want 2 samples within the 15s budget", *calls, clock.slept)
	}
}

func TestBenchmarkIdleGateCancellationBeforeAndDuringWait(t *testing.T) {
	t.Run("before first sample", func(t *testing.T) {
		gate, calls, clock := newScriptedGate(t, BenchmarkConfig{IdleSamples: 3, CheckInterval: 10}, nil)
		gate.canceled = func() bool { return true }
		outcome := gate.admit(clock.now.Add(time.Hour))
		if !outcome.canceled || outcome.admitted || outcome.deadline {
			t.Fatalf("pre-sample cancel outcome = %+v, want canceled", outcome)
		}
		if *calls != 0 || clock.slept != 0 {
			t.Fatalf("samples=%d waited=%s, want none after cancellation", *calls, clock.slept)
		}
	})
	t.Run("during wait", func(t *testing.T) {
		gate, calls, clock := newScriptedGate(t, BenchmarkConfig{IdleSamples: 3, CheckInterval: 10}, []benchmarkGPUSample{
			{reason: "GPU 0 utilization=42%>5%", occupied: true, nvidiaTelemetry: true},
		})
		gate.canceled = func() bool { return clock.slept > 0 }
		outcome := gate.admit(clock.now.Add(time.Hour))
		if !outcome.canceled || outcome.admitted {
			t.Fatalf("mid-wait cancel outcome = %+v, want canceled", outcome)
		}
		if *calls != 1 {
			t.Fatalf("samples=%d, want 1 (no further sampling after cancellation)", *calls)
		}
	})
}

func TestBenchmarkIdleGateCPUOnlyMPSHostIsImmediate(t *testing.T) {
	// CPU-only and Apple/MPS hosts never produce NVIDIA telemetry; the gate
	// must pass them explicitly without inventing samples or waiting.
	gate, calls, clock := newScriptedGate(t, BenchmarkConfig{IdleSamples: 3, CheckInterval: 10}, []benchmarkGPUSample{
		{nvidiaTelemetry: false},
	})
	outcome := gate.admit(clock.now) // already-expired budget must not matter
	if !outcome.admitted {
		t.Fatalf("CPU-only/MPS outcome = %+v, want immediate admission", outcome)
	}
	if *calls != 1 || clock.slept != 0 {
		t.Fatalf("samples=%d waited=%s, want one sample and no waiting", *calls, clock.slept)
	}
}

func TestBenchmarkIdleGateReconfirmsAfterSetup(t *testing.T) {
	gate, _, clock := newScriptedGate(t, BenchmarkConfig{IdleSamples: 3, CheckInterval: 10}, []benchmarkGPUSample{
		{nvidiaTelemetry: true},
		{nvidiaTelemetry: true},
		{nvidiaTelemetry: true},
	})
	if outcome := gate.admit(clock.now.Add(time.Minute)); !outcome.admitted {
		t.Fatalf("initial admission: %+v", outcome)
	}
	clock.now = clock.now.Add(30 * time.Minute)
	before := clock.slept
	gate.sample = func() benchmarkGPUSample { return benchmarkGPUSample{nvidiaTelemetry: true} }
	if outcome := gate.admit(clock.now.Add(time.Minute)); !outcome.admitted {
		t.Fatalf("post-setup admission: %+v", outcome)
	}
	if waited := clock.slept - before; waited != 20*time.Second {
		t.Fatalf("post-setup confirmation took %s, want two fresh ten-second intervals", waited)
	}
}

func TestBenchmarkIdleGateDoesNotAdmitAfterSamplingInterruption(t *testing.T) {
	for _, cancelDuringSample := range []bool{false, true} {
		t.Run(fmt.Sprintf("cancel=%v", cancelDuringSample), func(t *testing.T) {
			clock := &fakeBenchmarkClock{now: time.Unix(0, 0)}
			cancelled := false
			gate := newBenchmarkIdleGate(BenchmarkConfig{IdleSamples: 1, CheckInterval: 10},
				func() benchmarkGPUSample {
					clock.now = clock.now.Add(2 * time.Second)
					cancelled = cancelDuringSample
					return benchmarkGPUSample{nvidiaTelemetry: true}
				},
				func() bool { return cancelled }, nil, nil)
			gate.now, gate.sleep = clock.nowFn, clock.sleepFn
			outcome := gate.admit(clock.now.Add(time.Second))
			if outcome.admitted {
				t.Fatalf("admitted after the sampler outlived its budget or cancellation: %+v", outcome)
			}
			if cancelDuringSample && !outcome.canceled {
				t.Fatalf("cancellation during sampling was lost: %+v", outcome)
			}
			if !cancelDuringSample && (!outcome.deadline || outcome.occupied) {
				t.Fatalf("late sample must leave admission unconfirmed, not condemn hardware: %+v", outcome)
			}
		})
	}
}

func TestBenchmarkIdleGateOccupancyAfterProofRebuildsStreak(t *testing.T) {
	gate, _, clock := newScriptedGate(t, BenchmarkConfig{IdleSamples: 3, CheckInterval: 10}, []benchmarkGPUSample{
		{reason: "", nvidiaTelemetry: true},
		{reason: "", nvidiaTelemetry: true},
		{reason: "", nvidiaTelemetry: true},
	})
	if outcome := gate.admit(clock.now.Add(time.Hour)); !outcome.admitted {
		t.Fatalf("pre-assignment proof = %+v, want admitted", outcome)
	}
	// Occupancy observed at the second boundary invalidates the proof; the
	// full consecutive streak must be rebuilt from fresh telemetry.
	rebuilt := 0
	gate.sample = func() benchmarkGPUSample {
		s := []benchmarkGPUSample{
			{reason: "GPU 0 utilization=42%>5%", occupied: true, nvidiaTelemetry: true},
			{reason: "", nvidiaTelemetry: true},
			{reason: "", nvidiaTelemetry: true},
			{reason: "", nvidiaTelemetry: true},
		}[rebuilt]
		rebuilt++
		return s
	}
	outcome := gate.admit(clock.now.Add(time.Hour))
	if !outcome.admitted {
		t.Fatalf("post-preflight settle = %+v, want admitted after rebuilt streak", outcome)
	}
	if rebuilt != 4 {
		t.Fatalf("post-preflight samples=%d, want 4 (busy observation plus three consecutive idle)", rebuilt)
	}
	if clock.slept != 50*time.Second {
		t.Fatalf("total wait %s, want 50s (20s proof + 30s rebuilt streak)", clock.slept)
	}
}

// installCountingBenchmarkGPUFake installs an nvidia-smi fake whose
// utilization report is driven by an invocation counter: it reports busyUtil%
// while the utilization-query count is at or below busyUntil and 0% after.
// Each utilization query increments the counter, so tests assert exact sample
// counts instead of timing.
func installCountingBenchmarkGPUFake(t *testing.T, busyUntil, busyUtil int) string {
	t.Helper()
	bin := t.TempDir()
	counter := filepath.Join(t.TempDir(), "util-count")
	script := "#!/bin/sh\n" +
		"count_file=\"" + counter + "\"\n" +
		"n=$(cat \"$count_file\" 2>/dev/null || echo 0)\n" +
		"case \"$1\" in\n" +
		"  --query-gpu=index,utilization.gpu)\n" +
		"    n=$((n+1))\n" +
		"    printf '%s\\n' \"$n\" > \"$count_file\"\n" +
		"    if [ \"$n\" -le \"" + strconv.Itoa(busyUntil) + "\" ]; then echo \"0, " + strconv.Itoa(busyUtil) + "\"; else echo \"0, 0\"; fi ;;\n" +
		"  --query-gpu=index,name,memory.used,memory.total) echo '0, NVIDIA A100-SXM4-80GB, 0, 81920' ;;\n" +
		"  --query-gpu=index,memory.used,memory.total) echo '0, 0, 81920' ;;\n" +
		"  --query-gpu=index,uuid) echo '0, GPU-test' ;;\n" +
		"  --query-compute-apps=gpu_uuid,pid,used_memory) exit 0 ;;\n" +
		"  *) exit 1 ;;\n" +
		"esac\n"
	if err := os.WriteFile(filepath.Join(bin, "nvidia-smi"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	// Host CPU/RAM thresholds are out of scope for the rental GPU gate.
	t.Setenv("WEFT_BENCHMARK_CPU", "-1")
	t.Setenv("WEFT_BENCHMARK_RAM", "-1")
	return counter
}

func TestRunSingleJobBenchmarkDefersCommandUntilGPUIdle(t *testing.T) {
	counter := installCountingBenchmarkGPUFake(t, 2, 42)
	t.Setenv("WEFT_BENCHMARK_SAMPLES", "2")
	t.Setenv("WEFT_BENCHMARK_INTERVAL", "1")
	workDir, logDir := t.TempDir(), t.TempDir()
	snapshot := filepath.Join(workDir, "util-count-at-command-start")
	marker := filepath.Join(workDir, "ran")
	job := opsqueue.CommandJob{
		Cmd:  fmt.Sprintf("cat %q > %q; touch %q", counter, snapshot, marker),
		GPU:  "0",
		Tags: []string{"benchmark"},
	}
	ei, err := RunSingleJob(context.Background(), SingleJobConfig{JobID: 151, Job: job, WorkingDir: workDir, LogDir: logDir, SkipProbes: true})
	if err != nil || ei.ExitCode != 0 {
		t.Fatalf("deferred admission failed: exit=%+v err=%v", ei, err)
	}
	if _, err := os.Stat(marker); err != nil {
		t.Fatalf("command did not run: %v", err)
	}
	data, err := os.ReadFile(snapshot)
	if err != nil {
		t.Fatalf("command start evidence missing: %v", err)
	}
	n, _ := strconv.Atoi(strings.TrimSpace(string(data)))
	// Utilization reads busy for the first two fresh samples; admission then
	// requires two consecutive idle samples plus one final fresh sample before
	// command entry, so the command cannot start before the fifth observation.
	if n < 5 {
		t.Fatalf("command started after %d utilization samples, want >=5; admission did not wait for idle telemetry", n)
	}
}

func TestRunSingleJobBenchmarkWaitsForPostPreflightTransient(t *testing.T) {
	bin, stamp := t.TempDir(), t.TempDir()
	busy := filepath.Join(stamp, "busy")
	count := filepath.Join(stamp, "util-count")
	script := "#!/bin/sh\n" +
		"count_file=\"" + count + "\"\n" +
		"busy_marker=\"" + busy + "\"\n" +
		"case \"$1\" in\n" +
		"  --query-gpu=index,utilization.gpu)\n" +
		"    if [ -f \"$busy_marker\" ]; then\n" +
		"      n=$(cat \"$count_file\" 2>/dev/null || echo 0)\n" +
		"      n=$((n+1))\n" +
		"      printf '%s\\n' \"$n\" > \"$count_file\"\n" +
		"      [ \"$n\" -ge 2 ] && rm -f \"$busy_marker\"\n" +
		"      echo \"0, 42\"\n" +
		"    else\n" +
		"      echo \"0, 0\"\n" +
		"    fi ;;\n" +
		"  --query-gpu=index,name,memory.used,memory.total) echo '0, NVIDIA A100-SXM4-80GB, 0, 81920' ;;\n" +
		"  --query-gpu=index,memory.used,memory.total) echo '0, 0, 81920' ;;\n" +
		"  --query-gpu=index,uuid) echo '0, GPU-test' ;;\n" +
		"  --query-compute-apps=gpu_uuid,pid,used_memory) exit 0 ;;\n" +
		"  *) exit 1 ;;\n" +
		"esac\n"
	if err := os.WriteFile(filepath.Join(bin, "nvidia-smi"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	// Stand-in for torch preflight/warmup residue: the GPU goes busy when
	// setup runs and settles after two busy utilizations.
	if err := os.WriteFile(filepath.Join(bin, "pixi"), []byte("#!/bin/sh\ntouch \""+busy+"\"\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("WEFT_BENCHMARK_CPU", "-1")
	t.Setenv("WEFT_BENCHMARK_RAM", "-1")
	t.Setenv("WEFT_BENCHMARK_SAMPLES", "2")
	t.Setenv("WEFT_BENCHMARK_INTERVAL", "1")
	workDir, logDir := t.TempDir(), t.TempDir()
	if err := os.WriteFile(filepath.Join(workDir, "pixi.toml"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	marker := filepath.Join(workDir, "command-ran")
	ei, err := RunSingleJob(context.Background(), SingleJobConfig{
		JobID: 152, WorkingDir: workDir, LogDir: logDir, SkipProbes: true,
		Job: opsqueue.CommandJob{Cmd: fmt.Sprintf("touch %q", marker), GPU: "0", Tags: []string{"benchmark"}},
	})
	if err != nil || ei.ExitCode != 0 {
		t.Fatalf("transient post-preflight utilization must defer, not fail: exit=%+v err=%v", ei, err)
	}
	// The fake settles after two busy utilization observations; reaching that
	// count proves the gate actually sampled through the busy window.
	countData, err := os.ReadFile(count)
	if err != nil {
		t.Fatalf("no utilization samples were taken during the busy window: %v", err)
	}
	if n, _ := strconv.Atoi(strings.TrimSpace(string(countData))); n < 2 {
		t.Fatalf("busy-window utilization samples=%d, want >=2", n)
	}
	if _, err := os.Stat(marker); err != nil {
		t.Fatalf("command did not run after the GPU settled: %v", err)
	}
}

func TestRunSingleJobBenchmarkCancelDuringIdleWait(t *testing.T) {
	installCountingBenchmarkGPUFake(t, 1<<30, 42) // busy for the whole test
	t.Setenv("WEFT_BENCHMARK_SAMPLES", "2")
	t.Setenv("WEFT_BENCHMARK_INTERVAL", "1")
	workDir, logDir := t.TempDir(), t.TempDir()
	marker := filepath.Join(workDir, "ran")
	job := opsqueue.CommandJob{Cmd: fmt.Sprintf("touch %q", marker), GPU: "0", Tags: []string{"benchmark"}}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ei, err := RunSingleJob(ctx, SingleJobConfig{
		JobID: 153, Job: job, WorkingDir: workDir, LogDir: logDir, SkipProbes: true,
		OnBenchmarkGate: func(status BenchmarkGateStatus) {
			if status.Waiting {
				cancel()
			}
		},
	})
	if err == nil || ei.ExitCode != 125 {
		t.Fatalf("canceled wait = (%+v, %v), want exit 125 without starting the command", ei, err)
	}
	if _, err := os.Stat(marker); !os.IsNotExist(err) {
		t.Fatalf("user command started despite cancellation: %v", err)
	}
	paths := NewJobPaths(logDir, 153)
	if reason := ReadFailureReasonFile(paths.FailureReason); reason != db.FailureReasonError {
		t.Fatalf("cancel reason=%q, want %q", reason, db.FailureReasonError)
	}
	if _, err := os.Stat(paths.Completion); err != nil {
		t.Fatalf("missing completion evidence: %v", err)
	}
}

// runWithAdmissionWatchdog runs RunSingleJob on a goroutine and fails the
// test when the attempt outlives its admission budget instead of reaching a
// terminal cause — the wb310 billing symptom (a paid rental idling at 100%
// utilization for the full setup allowance).
func runWithAdmissionWatchdog(t *testing.T, limit time.Duration, cfg SingleJobConfig) (ExitInfo, error) {
	t.Helper()
	type result struct {
		ei  ExitInfo
		err error
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan result, 1)
	go func() {
		ei, err := RunSingleJob(ctx, cfg)
		done <- result{ei, err}
	}()
	finished := false
	defer func() {
		cancel()
		if !finished {
			select {
			case <-done:
			case <-time.After(3 * time.Second):
				t.Error("admission worker did not stop after cancellation")
			}
		}
	}()
	select {
	case r := <-done:
		finished = true
		return r.ei, r.err
	case <-time.After(limit):
		t.Fatalf("attempt did not reach a terminal cause within %s; the benchmark admission wait followed the long setup allowance instead of its own budget", limit)
		return ExitInfo{}, nil
	}
}

// TestRunSingleJobBenchmarkAdmissionBudgetBoundsBusyWait pins wb310: a
// persistently occupied rental GPU fails within the admission budget even
// when the package-setup allowance is the full rental default. The command
// never starts and the terminal cause stays the positive-occupancy one.
func TestRunSingleJobBenchmarkAdmissionBudgetBoundsBusyWait(t *testing.T) {
	installBenchmarkGPUFixture(t, "memory") // positive VRAM occupancy evidence
	t.Setenv("WEFT_BENCHMARK_SAMPLES", "1")
	t.Setenv("WEFT_BENCHMARK_INTERVAL", "1")
	workDir, logDir := t.TempDir(), t.TempDir()
	marker := filepath.Join(workDir, "ran")
	ei, err := runWithAdmissionWatchdog(t, 30*time.Second, SingleJobConfig{
		JobID: 154, WorkingDir: workDir, LogDir: logDir, SkipProbes: true,
		Job: opsqueue.CommandJob{Cmd: fmt.Sprintf("touch %q", marker), GPU: "0", Tags: []string{db.TagBenchmark}},
		// The full rental package-setup allowance must not become the
		// admission bound; the configured budget below wins.
		SetupTimeout:         60 * time.Minute,
		BenchmarkAdmitBudget: 3 * time.Second,
	})
	if err == nil || ei.ExitCode != 1 {
		t.Fatalf("persistent occupancy at the admission budget = (%+v, %v), want failure", ei, err)
	}
	if _, statErr := os.Stat(marker); !os.IsNotExist(statErr) {
		t.Fatalf("user command ran without benchmark admission: %v", statErr)
	}
	paths := NewJobPaths(logDir, 154)
	if got := ReadFailureReasonFile(paths.FailureReason); got != db.FailureReasonInfraGPUOccupied {
		t.Fatalf("admission-budget expiry with positive occupancy classified as %q, want infra_gpu_occupied", got)
	}
	if _, statErr := os.Stat(paths.Completion); statErr != nil {
		t.Fatalf("missing terminal completion evidence: %v", statErr)
	}
}

// TestRunSingleJobBenchmarkAdmissionBudgetKeepsTransientRecovery pins the
// wb276 property under the wb310 budget: busy telemetry inside a configured
// admission budget still recovers through consecutive fresh idle samples and
// admits the command instead of failing on the first busy sample.
func TestRunSingleJobBenchmarkAdmissionBudgetKeepsTransientRecovery(t *testing.T) {
	counter := installCountingBenchmarkGPUFake(t, 2, 42)
	t.Setenv("WEFT_BENCHMARK_SAMPLES", "2")
	t.Setenv("WEFT_BENCHMARK_INTERVAL", "1")
	workDir, logDir := t.TempDir(), t.TempDir()
	snapshot := filepath.Join(workDir, "util-count-at-command-start")
	marker := filepath.Join(workDir, "ran")
	job := opsqueue.CommandJob{
		Cmd:  fmt.Sprintf("cat %q > %q; touch %q", counter, snapshot, marker),
		GPU:  "0",
		Tags: []string{"benchmark"},
	}
	ei, err := RunSingleJob(context.Background(), SingleJobConfig{
		JobID: 155, Job: job, WorkingDir: workDir, LogDir: logDir, SkipProbes: true,
		SetupTimeout: 60 * time.Minute,
		// Far above the few-second recovery window, far below setup.
		BenchmarkAdmitBudget: 8 * time.Second,
	})
	if err != nil || ei.ExitCode != 0 {
		t.Fatalf("transient busy telemetry within the budget must recover, not fail: exit=%+v err=%v", ei, err)
	}
	if _, statErr := os.Stat(marker); statErr != nil {
		t.Fatalf("command did not run after the GPU settled: %v", statErr)
	}
	data, readErr := os.ReadFile(snapshot)
	if readErr != nil {
		t.Fatalf("command start evidence missing: %v", readErr)
	}
	n, _ := strconv.Atoi(strings.TrimSpace(string(data)))
	// Two busy observations plus the consecutive fresh idle samples prove the
	// gate sampled through the busy window instead of failing immediately.
	if n < 4 {
		t.Fatalf("utilization samples at command start=%d, want >=4 (two busy plus consecutive fresh idle)", n)
	}
}

// TestRunSingleJobBenchmarkAdmissionBudgetUnknownTelemetryNotCondemned pins
// the terminal split at admission-budget expiry: unconfirmed telemetry is
// benchmark_not_idle without occupancy attribution, and the command never
// starts on unknown idle state.
func TestRunSingleJobBenchmarkAdmissionBudgetUnknownTelemetryNotCondemned(t *testing.T) {
	installBenchmarkGPUFixture(t, "unknown")
	t.Setenv("WEFT_BENCHMARK_SAMPLES", "1")
	t.Setenv("WEFT_BENCHMARK_INTERVAL", "1")
	workDir, logDir := t.TempDir(), t.TempDir()
	marker := filepath.Join(workDir, "ran")
	ei, err := runWithAdmissionWatchdog(t, 30*time.Second, SingleJobConfig{
		JobID: 156, WorkingDir: workDir, LogDir: logDir, SkipProbes: true,
		Job:                  opsqueue.CommandJob{Cmd: fmt.Sprintf("touch %q", marker), GPU: "0", Tags: []string{db.TagBenchmark}},
		SetupTimeout:         60 * time.Minute,
		BenchmarkAdmitBudget: 3 * time.Second,
	})
	if err == nil || ei.ExitCode != 1 {
		t.Fatalf("unknown telemetry at the admission budget = (%+v, %v), want failure", ei, err)
	}
	if _, statErr := os.Stat(marker); !os.IsNotExist(statErr) {
		t.Fatalf("command ran on unknown idle telemetry: %v", statErr)
	}
	paths := NewJobPaths(logDir, 156)
	if got := ReadFailureReasonFile(paths.FailureReason); got != db.FailureReasonBenchmarkNotIdle {
		t.Fatalf("admission-budget expiry with unknown telemetry classified as %q, want benchmark_not_idle", got)
	}
	if _, statErr := os.Stat(paths.Completion); statErr != nil {
		t.Fatalf("missing terminal completion evidence: %v", statErr)
	}
}

// TestRunSingleJobBenchmarkWallDeadlineBeatsLongerAdmissionBudget pins the
// precedence the budget must not invert: a wall deadline earlier than the
// admission budget still ends the attempt as wall_timeout within the wall
// budget, with no occupancy attribution.
func TestRunSingleJobBenchmarkWallDeadlineBeatsLongerAdmissionBudget(t *testing.T) {
	installBenchmarkGPUFixture(t, "memory")
	t.Setenv("WEFT_BENCHMARK_SAMPLES", "1")
	t.Setenv("WEFT_BENCHMARK_INTERVAL", "1")
	workDir, logDir := t.TempDir(), t.TempDir()
	marker := filepath.Join(workDir, "ran")
	ei, err := runWithAdmissionWatchdog(t, 15*time.Second, SingleJobConfig{
		JobID: 157, WorkingDir: workDir, LogDir: logDir, SkipProbes: true,
		Job:                  opsqueue.CommandJob{Cmd: fmt.Sprintf("touch %q", marker), GPU: "0", Tags: []string{db.TagBenchmark}},
		WallTime:             2 * time.Second,
		BenchmarkAdmitBudget: 30 * time.Second,
	})
	if err == nil || ei.ExitCode != 124 {
		t.Fatalf("wall deadline under a longer admission budget = (%+v, %v), want wall timeout", ei, err)
	}
	if _, statErr := os.Stat(marker); !os.IsNotExist(statErr) {
		t.Fatalf("user command ran before benchmark admission: %v", statErr)
	}
	paths := NewJobPaths(logDir, 157)
	if got := ReadFailureReasonFile(paths.FailureReason); got != FailureReasonWallTimeout {
		t.Fatalf("wall budget exhaustion under a longer admission budget classified as %q", got)
	}
	if _, statErr := os.Stat(paths.Completion); statErr != nil {
		t.Fatalf("missing terminal completion evidence: %v", statErr)
	}
}

func TestRunSingleJobBenchmarkRentalDeadlineBeatsAdmissionBudget(t *testing.T) {
	installBenchmarkGPUFixture(t, "memory")
	t.Setenv("WEFT_BENCHMARK_SAMPLES", "1")
	t.Setenv("WEFT_BENCHMARK_INTERVAL", "1")
	workDir, logDir := t.TempDir(), t.TempDir()
	marker := filepath.Join(workDir, "ran")
	ei, err := runWithAdmissionWatchdog(t, 10*time.Second, SingleJobConfig{
		JobID: 158, WorkingDir: workDir, LogDir: logDir, SkipProbes: true,
		Job:                  opsqueue.CommandJob{Cmd: fmt.Sprintf("touch %q", marker), GPU: "0", Tags: []string{db.TagBenchmark}},
		SetupTimeout:         60 * time.Minute,
		BenchmarkAdmitBudget: 8 * time.Second,
		MaxTime:              200 * time.Millisecond,
		RentalLifetimeBudget: true,
	})
	if err == nil || ei.ExitCode != 124 {
		t.Fatalf("rental deadline did not prevent command entry: exit=%+v err=%v", ei, err)
	}
	if _, err := os.Stat(marker); !os.IsNotExist(err) {
		t.Fatalf("command entered after rental budget: %v", err)
	}
	paths := NewJobPaths(logDir, 158)
	if got := ReadFailureReasonFile(paths.FailureReason); got != FailureReasonRentalLifetimeTimeout {
		t.Fatalf("rental budget expiry was misattributed: %q", got)
	}
}
