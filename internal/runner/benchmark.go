package runner

import (
	"fmt"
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

// benchmarkCancelPollInterval caps how long a single-job benchmark admission
// wait sleeps before it re-checks attempt cancellation and the remaining
// budget. It mirrors the 500ms cancellation cadence used while the user
// process runs.
const benchmarkCancelPollInterval = 500 * time.Millisecond

// RentalBenchmarkAdmitBudget caps each paid-rental GPU admission check.
// Package setup retains its separate allowance; an earlier execution bound
// or cancellation still wins.
const RentalBenchmarkAdmitBudget = 5 * time.Minute

// benchmarkAdmitBudgetFor preserves existing bounds unless the caller opts in.
func benchmarkAdmitBudgetFor(cfg SingleJobConfig) time.Duration {
	budget := cfg.BenchmarkAdmitBudget
	if budget > RentalBenchmarkAdmitBudget {
		return RentalBenchmarkAdmitBudget
	}
	return budget
}

// BenchmarkGateStatus is one live publication of the benchmark idle
// admission gate's sub-state. Production wires OnBenchmarkGate into the
// phase path so diagnose and instance views can name the actual blocker
// instead of a generic "job is starting" while the gate blocks.
type BenchmarkGateStatus struct {
	// Waiting reports an in-progress admission wait; false clears any
	// previously published wait detail.
	Waiting bool
	// Observation is the most recent non-idle observation in GPUIdleCheck
	// wording (positive occupancy or explicitly unknown telemetry). Empty
	// before the first fresh sample of the current admission check.
	Observation string
	// Deadline is the effective admission budget deadline. It is always
	// bounded by the remaining setup and wall allowances, so it can only
	// make the wait shorter, never longer.
	Deadline time.Time
}

// benchmarkGPUSample is one fresh GPU telemetry observation for the single-job
// benchmark admission gate.
type benchmarkGPUSample struct {
	// reason is "" when the observation is idle; otherwise it explains the
	// blocker in the GPUIdleCheck wording.
	reason string
	// occupied marks positive occupancy evidence (an active compute process
	// or utilization/VRAM above BenchmarkConfig thresholds). A reason with
	// occupied=false is unknown telemetry, which must not condemn hardware.
	occupied bool
	// nvidiaTelemetry reports whether an NVIDIA telemetry surface exists at
	// all. CPU-only and Apple/MPS hosts have none: the gate passes them
	// explicitly instead of waiting for NVIDIA samples that cannot exist.
	nvidiaTelemetry bool
}

// benchmarkGateOutcome classifies how an admission wait ended.
type benchmarkGateOutcome struct {
	// admitted reports consecutive idle confirmation (or an explicit
	// no-NVIDIA-telemetry host).
	admitted bool
	// deadline reports that the bounded budget expired before cfg.IdleSamples
	// consecutive fresh idle samples confirmed idleness.
	deadline bool
	// canceled reports attempt cancellation; the user command must not start.
	canceled bool
	// reason is the most recent non-idle observation, or a not-confirmed
	// message when the budget expired between idle samples.
	reason string
	// occupied carries the occupied flag of the most recent non-idle
	// observation so the caller keeps the existing terminal-reason split
	// (infra_gpu_occupied vs benchmark_not_idle).
	occupied bool
}

// benchmarkIdleGate applies the documented BenchmarkIsolationDispatch idle
// policy to one single-job execution: admission requires cfg.IdleSamples
// consecutive fresh idle samples cfg.CheckInterval apart, unknown telemetry is
// not idle, and any occupied or unknown observation resets the streak.
type benchmarkIdleGate struct {
	cfg      BenchmarkConfig
	sample   func() benchmarkGPUSample
	canceled func() bool
	onWait   func(reason string) // first sight of each distinct blocker
	onDone   func(samples int)   // streak first reached IdleSamples

	streak       int
	lastReason   string
	lastOccupied bool
	lastIdle     bool
	loggedReason string

	// now/sleep are seams for deterministic tests; production uses the clock.
	now        func() time.Time
	sleep      func(time.Duration)
	fundedPoll time.Duration
}

func newBenchmarkIdleGate(cfg BenchmarkConfig, sample func() benchmarkGPUSample, canceled func() bool, onWait func(reason string), onDone func(samples int)) *benchmarkIdleGate {
	return &benchmarkIdleGate{
		cfg:      cfg,
		sample:   sample,
		canceled: canceled,
		onWait:   onWait,
		onDone:   onDone,
		now:      time.Now,
		sleep:    time.Sleep,
	}
}

// admit blocks until consecutive fresh idle samples confirm idleness, the
// bounded budget expires, or the attempt is canceled. Every sample observes
// fresh telemetry; no observation is reused.
func (g *benchmarkIdleGate) admit(deadline time.Time) benchmarkGateOutcome {
	g.streak = 0
	g.lastReason = ""
	g.lastOccupied = false
	g.lastIdle = false
	g.loggedReason = ""
	samples := g.cfg.IdleSamples
	if samples < 1 {
		samples = 1
	}
	for {
		if g.cancelRequested() {
			return benchmarkGateOutcome{canceled: true}
		}
		s := g.sample()
		if g.cancelRequested() {
			return benchmarkGateOutcome{canceled: true}
		}
		if !s.nvidiaTelemetry {
			// CPU-only / Apple-MPS host: no NVIDIA telemetry exists, so
			// admission is explicit and immediate (no invented samples).
			return benchmarkGateOutcome{admitted: true}
		}
		if !g.now().Before(deadline) {
			return benchmarkGateOutcome{deadline: true, reason: g.terminalReason(), occupied: g.terminalOccupied()}
		}
		if s.reason == "" {
			g.streak++
			g.lastIdle = true
			if g.streak >= samples {
				if g.onDone != nil {
					g.onDone(g.streak)
				}
				return benchmarkGateOutcome{admitted: true}
			}
		} else {
			g.streak = 0
			g.lastIdle = false
			g.lastReason = s.reason
			g.lastOccupied = s.occupied
			if g.onWait != nil && s.reason != g.loggedReason {
				g.loggedReason = s.reason
				g.onWait(s.reason)
			}
		}
		switch g.waitOneInterval(deadline) {
		case benchmarkWaitCanceled:
			return benchmarkGateOutcome{canceled: true}
		case benchmarkWaitExpired:
			return benchmarkGateOutcome{deadline: true, reason: g.terminalReason(), occupied: g.terminalOccupied()}
		}
	}
}

// terminalReason explains an expired admission budget. The most recent
// non-idle observation keeps its own wording; when the budget expired between
// idle samples the streak was merely unconfirmed, which is unknown rather
// than occupancy evidence.
func (g *benchmarkIdleGate) terminalReason() string {
	if !g.lastIdle && g.lastReason != "" {
		return g.lastReason
	}
	return fmt.Sprintf("benchmark idle admission not confirmed before deadline (%d/%d samples)", g.streak, max(g.cfg.IdleSamples, 1))
}

func (g *benchmarkIdleGate) terminalOccupied() bool {
	return !g.lastIdle && g.lastReason != "" && g.lastOccupied
}

// benchmarkWaitResult reports how the inter-sample wait ended.
type benchmarkWaitResult int

const (
	benchmarkWaitNext     benchmarkWaitResult = iota // take the next fresh sample
	benchmarkWaitExpired                             // bounded budget exhausted
	benchmarkWaitCanceled                            // attempt cancellation observed
)

// waitOneInterval sleeps one cfg.CheckInterval step before the next fresh
// sample. The sleep is sliced so every slice ends with a cancellation poll,
// and no slice can outrun the remaining budget.
func (g *benchmarkIdleGate) waitOneInterval(deadline time.Time) benchmarkWaitResult {
	interval := time.Duration(g.cfg.CheckInterval) * time.Second
	if interval <= 0 {
		// A missing or nonsense interval must not busy-loop nvidia-smi.
		interval = time.Second
	}
	slept := time.Duration(0)
	for {
		if g.cancelRequested() {
			return benchmarkWaitCanceled
		}
		remaining := deadline.Sub(g.now())
		if remaining <= 0 {
			return benchmarkWaitExpired
		}
		step := interval - slept
		if step > remaining {
			step = remaining
		}
		if step > benchmarkCancelPollInterval {
			step = benchmarkCancelPollInterval
		}
		if g.fundedPoll > 0 && step > g.fundedPoll {
			step = g.fundedPoll
		}
		g.sleep(step)
		slept += step
		if slept >= interval {
			return benchmarkWaitNext
		}
	}
}

func (g *benchmarkIdleGate) cancelRequested() bool {
	return g.canceled != nil && g.canceled()
}

// HasExclusiveOrBenchmarkTag checks if a job has either the exclusive or benchmark-isolation tag.
func HasExclusiveOrBenchmarkTag(job *RunnerJob) bool {
	return HasTag(job.Data, db.TagExclusive) || HasTag(job.Data, db.TagBenchmark)
}

// HasBenchmarkTag checks if a job has the benchmark-isolation tag.
func HasBenchmarkTag(job *RunnerJob) bool {
	return HasTag(job.Data, db.TagBenchmark)
}

// AnyRunningExclusive checks running isolation. An unreadable descriptor leaves
// isolation unknown; callers must not admit concurrent work on that evidence.
func AnyRunningExclusive(state *State, queueDir string) (bool, error) {
	for _, id := range state.RunningIDs() {
		job, err := ReadJobFile(queueDir, mustParseInt64(id))
		if err != nil {
			return false, fmt.Errorf("read running job %s isolation: %w", id, err)
		}
		rj := &RunnerJob{Data: job, ID: mustParseInt64(id)}
		if HasExclusiveOrBenchmarkTag(rj) {
			return true, nil
		}
	}
	return false, nil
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
