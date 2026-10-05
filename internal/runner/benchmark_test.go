package runner

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/opsqueue"
)

func installBenchmarkGPUFixture(t *testing.T, mode string) {
	t.Helper()
	bin := t.TempDir()
	script := `#!/bin/sh
used=0
total=${WEFT_TEST_GPU_TOTAL_MIB:-81920}
name="${WEFT_TEST_GPU_NAME:-NVIDIA A100-SXM4-80GB}"
[ "$WEFT_TEST_GPU_MODE" = memory ] && used=23000
[ -n "$WEFT_TEST_GPU_BUSY_MARKER" ] && [ -f "$WEFT_TEST_GPU_BUSY_MARKER" ] && used=23000
case "$1" in
  --query-gpu=index,name,memory.used,memory.total) echo "0, $name, $used, $total" ;;
  --query-gpu=index,memory.used,memory.total)
    [ "$WEFT_TEST_GPU_MODE" = unknown ] && exit 1
    [ "$WEFT_TEST_GPU_MODE" = malformed ] && { echo '0, N/A, N/A'; exit 0; }
    echo "0, $used, $total" ;;
  --query-gpu=index,utilization.gpu) echo '0, 0' ;;
  --query-gpu=index,uuid) echo '0, GPU-test' ;;
  --query-compute-apps=gpu_uuid,pid,used_memory)
    [ "$WEFT_TEST_GPU_MODE" = unknown-process ] && exit 1
    [ "$WEFT_TEST_GPU_MODE" = malformed-process ] && { echo 'GPU-test, N/A, 10'; exit 0; }
    [ "$WEFT_TEST_GPU_MODE" = process ] && echo 'GPU-test, 1234, 10'
    exit 0 ;;
  *)
    [ "$WEFT_TEST_GPU_MODE" = unknown-process ] && { printf 'Processes:\nunrecognized process table\n'; exit 0; }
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
}

func TestRunSingleJobBenchmarkAdmission(t *testing.T) {
	for _, tag := range []string{"benchmark", db.TagBenchmark} {
		for _, shape := range []string{"class", "explicit", "automatic"} {
			for _, mode := range []string{"process", "memory", "unknown", "malformed", "unknown-process", "malformed-process", "idle"} {
				t.Run(tag+"/"+shape+"/"+mode, func(t *testing.T) {
					installBenchmarkGPUFixture(t, mode)
					workDir, logDir := t.TempDir(), t.TempDir()
					marker := filepath.Join(workDir, "ran")
					job := opsqueue.CommandJob{Cmd: fmt.Sprintf("touch %q", marker), Tags: []string{tag}}
					switch shape {
					case "class":
						job.GPUClass = "a100"
					case "explicit":
						job.GPU = "0"
					}
					ei, err := RunSingleJob(SingleJobConfig{JobID: 96, Job: job, WorkingDir: workDir, LogDir: logDir, SkipProbes: true})
					_, markerErr := os.Stat(marker)
					if mode == "idle" {
						if err != nil || ei.ExitCode != 0 || markerErr != nil {
							t.Fatalf("idle admission: exit=%+v err=%v marker=%v", ei, err, markerErr)
						}
						return
					}
					if err == nil || ei.ExitCode == 0 || !os.IsNotExist(markerErr) {
						t.Fatalf("blocked admission: exit=%+v err=%v marker=%v", ei, err, markerErr)
					}
					want := db.FailureReasonInfraGPUOccupied
					if mode == "unknown" || mode == "malformed" || mode == "unknown-process" || mode == "malformed-process" {
						want = db.FailureReasonBenchmarkNotIdle
					}
					paths := NewJobPaths(logDir, 96)
					if reason := ReadFailureReasonFile(paths.FailureReason); reason != want {
						t.Fatalf("reason=%q want=%q", reason, want)
					}
					if _, err := os.Stat(paths.Completion); err != nil {
						t.Fatalf("missing completion evidence: %v", err)
					}
				})
			}
		}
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
		ei, err := RunSingleJob(SingleJobConfig{JobID: 97, Job: job, WorkingDir: workDir, LogDir: t.TempDir(), SkipProbes: true})
		if err == nil || ei.ExitCode == 0 {
			t.Fatalf("constraint bypassed for %+v: exit=%+v error=%v", job, ei, err)
		}
		if _, err := os.Stat(marker); !os.IsNotExist(err) {
			t.Fatalf("rejected GPU job ran: %v", err)
		}
	}
}

func TestBenchmarkGPUObservationUnavailable(t *testing.T) {
	inv := &GPUInventory{hasNvidiaSmi: true}
	reason, occupied := DefaultBenchmarkConfig().GPUIdleCheck(inv)
	if !strings.Contains(reason, "unknown") || occupied {
		t.Fatalf("missing device observation = (%q, %t)", reason, occupied)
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
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	if err := os.WriteFile(filepath.Join(bin, "pixi"), []byte("#!/bin/sh\ntouch \"$WEFT_TEST_GPU_BUSY_MARKER\"\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(workDir, "pixi.toml"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	marker := filepath.Join(workDir, "command-ran")
	ei, err := RunSingleJob(SingleJobConfig{
		JobID: 98, WorkingDir: workDir, LogDir: logDir, SkipProbes: true,
		Job: opsqueue.CommandJob{Cmd: fmt.Sprintf("touch %q", marker), GPU: "0", Tags: []string{"benchmark"}},
	})
	if _, err := os.Stat(busy); err != nil {
		t.Fatalf("setup did not run after initial idle admission: %v", err)
	}
	if err == nil || ei.ExitCode == 0 {
		t.Fatalf("post-setup occupied GPU admitted: exit=%+v error=%v", ei, err)
	}
	if _, err := os.Stat(marker); !os.IsNotExist(err) {
		t.Fatalf("user command ran after GPU became occupied: %v", err)
	}
	if got := ReadFailureReasonFile(NewJobPaths(logDir, 98).FailureReason); got != db.FailureReasonInfraGPUOccupied {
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
					ei, err := RunSingleJob(SingleJobConfig{JobID: 99, Job: job, WorkingDir: workDir, LogDir: t.TempDir(), SkipProbes: true})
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
