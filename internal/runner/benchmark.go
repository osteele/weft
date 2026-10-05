package runner

import (
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"time"

	"github.com/osteele/weft/internal/db"
)

// BenchmarkConfig holds thresholds for system idle detection.
type BenchmarkConfig struct {
	CPUThreshold  int // Max CPU % for idle
	RAMThreshold  int // Max RAM % for idle
	GPUThreshold  int // Max GPU utilization % for idle
	VRAMThreshold int // Max VRAM usage % for idle
	IdleSamples   int // Consecutive idle checks required
	CheckInterval int // Seconds between checks
}

// DefaultBenchmarkConfig returns the default benchmark configuration.
func DefaultBenchmarkConfig() BenchmarkConfig {
	return BenchmarkConfig{
		CPUThreshold:  intFromEnv("WEFT_BENCHMARK_CPU", 5),
		RAMThreshold:  intFromEnv("WEFT_BENCHMARK_RAM", 20),
		GPUThreshold:  intFromEnv("WEFT_BENCHMARK_GPU", 5),
		VRAMThreshold: intFromEnv("WEFT_BENCHMARK_VRAM", 5),
		IdleSamples:   intFromEnv("WEFT_BENCHMARK_SAMPLES", 3),
		CheckInterval: intFromEnv("WEFT_BENCHMARK_INTERVAL", 10),
	}
}

func intFromEnv(key string, defaultVal int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return defaultVal
}

// SystemIdleCheck checks if the system is idle enough for benchmark jobs.
// Returns "" if idle, or a reason string if not.
func (cfg BenchmarkConfig) SystemIdleCheck() string {
	inv := DiscoverGPUs()
	inv.RefreshDeviceMemSnapshot()
	if reason, _ := cfg.GPUIdleCheck(inv); reason != "" {
		return reason
	}
	return cfg.hostIdleCheck()
}

// GPUIdleCheck distinguishes observed occupation from unavailable telemetry.
// Check every visible device: a benchmark requires an idle host, not just a slot.
func (cfg BenchmarkConfig) GPUIdleCheck(inv *GPUInventory) (string, bool) {
	unknown := !inv.ComputeSnapshotKnown
	for _, device := range inv.Devices {
		id := device.Index
		if inv.DeviceHasCompute[id] {
			return fmt.Sprintf("GPU %s has an active compute process", id), true
		}
		util, utilKnown := inv.DeviceUtilPct[id]
		mem, memKnown := inv.DeviceMemSnapshot[id]
		if utilKnown && util > cfg.GPUThreshold {
			return fmt.Sprintf("GPU %s utilization=%d%%>%d%%", id, util, cfg.GPUThreshold), true
		}
		if memKnown && mem.TotalMiB > 0 && mem.UsedMiB*100 > cfg.VRAMThreshold*mem.TotalMiB {
			return fmt.Sprintf("GPU %s VRAM=%d/%d MiB exceeds %d%%", id, mem.UsedMiB, mem.TotalMiB, cfg.VRAMThreshold), true
		}
		unknown = unknown || !utilKnown || !memKnown || mem.TotalMiB <= 0
	}
	if len(inv.Devices) == 0 && !inv.hasNvidiaSmi {
		return "", false
	}
	if unknown || len(inv.Devices) == 0 {
		return "GPU idle status unknown (incomplete telemetry)", false
	}
	return "", false
}

func (cfg BenchmarkConfig) hostIdleCheck() string {
	var reasons []string
	cpu := hostCPUInstantPct()
	if cpu < 0 {
		reasons = append(reasons, "CPU idle status unknown")
	} else if cpu > cfg.CPUThreshold {
		reasons = append(reasons, fmt.Sprintf("cpu=%d%%>%d%%", cpu, cfg.CPUThreshold))
	}
	ram := hostRAMUsagePct()
	if ram < 0 {
		reasons = append(reasons, "RAM idle status unknown")
	} else if ram > cfg.RAMThreshold {
		reasons = append(reasons, fmt.Sprintf("ram=%d%%>%d%%", ram, cfg.RAMThreshold))
	}
	return strings.Join(reasons, ", ")
}

// HasExclusiveOrBenchmarkTag checks if a job has either the exclusive or benchmark-isolation tag.
func HasExclusiveOrBenchmarkTag(job *RunnerJob) bool {
	return HasTag(job.Data, db.TagExclusive) || HasTag(job.Data, db.TagBenchmark)
}

// HasBenchmarkTag checks if a job has the benchmark-isolation tag.
func HasBenchmarkTag(job *RunnerJob) bool {
	return HasTag(job.Data, db.TagBenchmark)
}

// AnyRunningExclusive checks if any running job has exclusive or benchmark tags.
func AnyRunningExclusive(state *State, queueDir string) bool {
	for _, id := range state.RunningIDs() {
		job, err := ReadJobFile(queueDir, mustParseInt64(id))
		if err != nil {
			slog.Warn("failed to read job file, treating as non-exclusive", "component", "benchmark", "job_id", id, "error", err)
			continue
		}
		rj := &RunnerJob{Data: job, ID: mustParseInt64(id)}
		if HasExclusiveOrBenchmarkTag(rj) {
			return true
		}
	}
	return false
}

func mustParseInt64(s string) int64 {
	n, _ := strconv.ParseInt(s, 10, 64)
	return n
}

// hostCPUInstantPct returns instantaneous CPU usage as a percentage.
// On Linux, reads /proc/stat delta. On macOS, uses load average.
func hostCPUInstantPct() int {
	// Sample both counters in this process; separate awk invocations do not
	// share variables and would incorrectly report lifetime-average CPU use.
	if data, err := os.ReadFile("/proc/stat"); err == nil {
		total1, idle1, ok := cpuCounters(string(data))
		time.Sleep(100 * time.Millisecond)
		data, err = os.ReadFile("/proc/stat")
		total2, idle2, ok2 := cpuCounters(string(data))
		if err != nil || !ok || !ok2 || total2 <= total1 || idle2 < idle1 {
			return -1
		}
		return int(100 * ((total2 - total1) - (idle2 - idle1)) / (total2 - total1))
	}

	// macOS fallback: load average / CPU count
	out, err := exec.Command("sysctl", "-n", "vm.loadavg").Output()
	if err != nil {
		return -1
	}
	fields := strings.Fields(string(out))
	if len(fields) < 2 {
		return -1
	}
	load, err := strconv.ParseFloat(fields[1], 64)
	if err != nil {
		return -1
	}
	cpuCount := DetectCPUCount()
	pct := int(load * 100.0 / float64(cpuCount))
	if pct > 100 {
		pct = 100
	}
	return pct
}

func cpuCounters(data string) (total, idle uint64, ok bool) {
	line, _, _ := strings.Cut(data, "\n")
	fields := strings.Fields(line)
	if len(fields) < 9 || fields[0] != "cpu" {
		return 0, 0, false
	}
	for i, field := range fields[1:9] {
		n, err := strconv.ParseUint(field, 10, 64)
		if err != nil {
			return 0, 0, false
		}
		total += n
		if i == 3 || i == 4 {
			idle += n
		}
	}
	return total, idle, true
}

// hostRAMUsagePct returns RAM usage as a percentage.
func hostRAMUsagePct() int {
	totalKB, usedKB, _ := HostMemoryStatsKB()
	if totalKB <= 0 {
		return -1
	}
	return int(usedKB * 100 / totalKB)
}
