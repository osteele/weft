package runner

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/osteele/weft/internal/artifacts"
	"github.com/osteele/weft/internal/compat"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/dataloc"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/inventory"
	"github.com/osteele/weft/internal/opsqueue"
	"github.com/osteele/weft/internal/placement"
	"github.com/osteele/weft/internal/remediation"
	"github.com/osteele/weft/internal/vastai"
)

// SingleJobConfig configures a single-shot job execution.
type SingleJobConfig struct {
	JobID    int64
	GPUProbe *compat.GPUProbe // nil for on-prem/older agents
	Job      opsqueue.CommandJob
	// EnvironmentOverrides confines execution state without declaring user
	// environment ownership; setup, probes and the workload still receive it.
	EnvironmentOverrides     []string
	LogDir                   string
	WorkingDir               string                   // Override job.Dir if non-empty
	SourceExecution          *SourceExecutionMetadata // Positively admitted source receipt; nil for legacy/no source
	SampleInterval           time.Duration            // Default 1s
	MaxTime                  time.Duration            // If >0, kill the job after this duration
	RentalLifetimeBudget     bool                     // MaxTime is the agent's verified remaining rental lifetime
	SpendDeadline            func() time.Time         // live funded deadline; zero means no monetary cap
	WallStartedAt            time.Time                // Wall-time anchor; zero starts when RunSingleJob starts
	WallTime                 time.Duration            // If >0, bound setup and command, excluding input staging
	SetupTimeout             time.Duration            // If >0, kill the setup command after this duration (default 20m)
	SetupPrewarmed           bool                     // If true, skip the detected setup command
	SetupPrewarmLog          string                   // Optional setup prewarm log to append to this job log
	HFPrewarmDownloadedBytes int64                    // Bytes added to the HF cache before runner setup
	HFPrewarmDuration        time.Duration            // Wall time spent successfully staging HF inputs
	SkipProbes               bool                     // Skip cache size probes (useful in tests)
	OnPhase                  func(phase string)       // Called at phase transitions: "setup", "running"
	// BenchmarkAdmitBudget bounds one benchmark idle-admission wait (the
	// check before device assignment and the re-check before command start).
	// Zero preserves the existing setup/wall bounds. Rental agents opt in
	// to RentalBenchmarkAdmitBudget; an explicit positive value is capped
	// at that ceiling and cannot extend an earlier execution bound.
	BenchmarkAdmitBudget time.Duration
	// OnBenchmarkGate, when non-nil, receives the live sub-state of the
	// benchmark idle-admission gate while it blocks: waiting with the most
	// recent observation and the effective deadline, and one final
	// Waiting=false publication when the gate stops waiting. Production
	// implementations publish it through the phase path; nil keeps the
	// gate log-only.
	OnBenchmarkGate func(BenchmarkGateStatus)
	// BeforeGPUCommandStart checks the final assigned devices after setup and
	// benchmark admission. An error prevents the user command from starting.
	BeforeGPUCommandStart func(devices []string) error
	// OnSetupFailure runs at a positively classified setup/preflight failure,
	// before terminal evidence is published. An error is joined to the failure.
	OnSetupFailure func(failureReason string) error
	// BeforeCommandStart runs after all setup/preflight work and immediately
	// before StartProcess. Returning an error prevents user code from running.
	BeforeCommandStart func() error
	// OnCommandStarted runs only after StartProcess succeeds.
	OnCommandStarted func()
	// OnCommandObservedLive reports periodic positive liveness while the
	// user process remains alive.
	OnCommandObservedLive func()
	CommandLiveInterval   time.Duration // Zero uses the 10s evidence interval.
	// Hang-detection watchdogs. Zero disables. See specs/job-lifecycle.allium
	// rules GPUIdleKillsJob and StdoutSilenceKillsJob.
	GPUIdleTimeout       time.Duration // Kill if all assigned GPUs report 0% for this long (after arming)
	StdoutSilenceTimeout time.Duration // Kill if log file doesn't grow for this long (after arming)
	WatchdogInitialGrace time.Duration // Grace window before watchdogs arm (default 5m)

	// Test hook: returns true when any assigned GPU has non-zero utilization.
	// If nil, watchdog polls nvidia-smi via HostGPUMetrics.
	GPUActiveProbe func() bool
}

// watchdogTickPeriod returns the check interval for a hang watchdog given its
// timeout. A fraction of the timeout, bounded to a sane range.
func watchdogTickPeriod(timeout time.Duration) time.Duration {
	p := timeout / 10
	if p < 50*time.Millisecond {
		return 50 * time.Millisecond
	}
	if p > 30*time.Second {
		return 30 * time.Second
	}
	return p
}

type watchdogActivityTracker struct {
	mu              sync.Mutex
	logPath         string
	workingDir      string
	outputDirs      []string
	lastLogSize     int64
	outputThreshold time.Time
	lastActivity    time.Time
}

func newWatchdogActivityTracker(logPath, workingDir string, outputDirs []string, since time.Time) *watchdogActivityTracker {
	lastLogSize := int64(0)
	if info, err := os.Stat(logPath); err == nil {
		lastLogSize = info.Size()
	}
	return &watchdogActivityTracker{
		logPath:         logPath,
		workingDir:      workingDir,
		outputDirs:      outputDirs,
		lastLogSize:     lastLogSize,
		outputThreshold: since,
		lastActivity:    since,
	}
}

func (t *watchdogActivityTracker) newProbe() func() bool {
	t.mu.Lock()
	lastSeen := t.lastActivity
	t.mu.Unlock()
	return func() bool {
		t.mu.Lock()
		defer t.mu.Unlock()
		now := time.Now()
		if info, err := os.Stat(t.logPath); err == nil && info.Size() > t.lastLogSize {
			t.lastLogSize = info.Size()
			t.lastActivity = now
		}
		if anyOutputMtimeAfter(t.workingDir, t.outputDirs, t.outputThreshold) {
			t.outputThreshold = now
			t.lastActivity = now
		}
		if t.lastActivity.After(lastSeen) {
			lastSeen = t.lastActivity
			return true
		}
		return false
	}
}

// ErrPhysicalStopUnknown forbids monetary finality while descendants may run.
var ErrPhysicalStopUnknown = errors.New("owned process group physical stop unverified")

// RunSingleJob executes a single job synchronously with full telemetry.
// It handles GPU discovery, process management, sampling, failure detection,
// completion records, and output discovery — the same as the queue runner
// but without queue/scheduling logic.
func RunSingleJob(ctx context.Context, cfg SingleJobConfig) (ExitInfo, error) {
	ctx, finishExecution := WithPhaseLimits(ctx, 0, cfg.SpendDeadline)
	defer finishExecution()
	wallStartedAt := cfg.WallStartedAt
	if wallStartedAt.IsZero() {
		wallStartedAt = time.Now()
	}
	wallFailureReason := FailureReasonWallTimeout
	spendExpired := func() bool {
		return errors.Is(context.Cause(ctx), ErrJobSpendAllowanceExpired) || fundedDeadlineExpired(cfg.SpendDeadline)
	}
	spendFailure := func() (ExitInfo, error) {
		return ExitInfo{ExitCode: 124}, fmt.Errorf("job attributed rental spend reached its funded deadline")
	}
	var rentalAdmissionDeadline time.Time
	if cfg.RentalLifetimeBudget && cfg.MaxTime > 0 && HasTag(&cfg.Job, db.TagBenchmark) {
		rentalAdmissionDeadline = time.Now().Add(cfg.MaxTime)
	}
	if cfg.SampleInterval == 0 {
		cfg.SampleInterval = time.Second
	}
	telemetryPolicy := TelemetryPolicyForJob(&cfg.Job)
	if HasTag(&cfg.Job, db.TagBenchmark) && telemetryPolicy.Interval > cfg.SampleInterval {
		cfg.SampleInterval = telemetryPolicy.Interval
	}

	job := &cfg.Job
	command := job.Cmd
	if command == "" {
		return ExitInfo{ExitCode: 1}, fmt.Errorf("empty command")
	}

	workingDir := cfg.WorkingDir
	if workingDir == "" {
		workingDir = job.Dir
	}
	expandedDir := ExpandTilde(workingDir)

	// Phase timing
	phases := PhaseTiming{
		HFPrewarmDownloadedBytes: cfg.HFPrewarmDownloadedBytes,
		HFPrewarmDurationMS:      cfg.HFPrewarmDuration.Milliseconds(),
	}
	phases.WrapperStart = time.Now().Unix()

	// Discover hardware
	gpuInv := DiscoverGPUs()
	cpuCount := DetectCPUCount()

	// Setup phase
	if cfg.OnPhase != nil {
		cfg.OnPhase("setup")
	}
	phases.SetupStart = time.Now().Unix()

	os.MkdirAll(cfg.LogDir, 0755)

	paths := NewJobPaths(cfg.LogDir, cfg.JobID)

	physicalStopUnknown := false
	finishSetupFailure := func(ei ExitInfo, failure error, reason string) (ExitInfo, error) {
		if errors.Is(failure, ErrPhysicalStopUnknown) {
			physicalStopUnknown = true
			return ei, failure
		}
		now := time.Now().Unix()
		phases.SetupEnd = now
		if reason == "" {
			reason = DetectFailureReasonFromExitInfoAndLog(ei, paths.Log)
		}
		if cfg.OnSetupFailure != nil {
			failure = errors.Join(failure, cfg.OnSetupFailure(reason))
		}
		WriteStatusFile(paths, ei)
		WriteFailureReasonFile(paths, reason)
		WriteCompletionRecord(paths, ei, RunningJobState{RunID: job.RunID, DiskPath: expandedDir}, "", reason, phases.SetupStart, now, nil, nil)
		WritePhasesFile(paths, phases)
		return ei, failure
	}
	if ctx.Err() != nil {
		ei, err := phaseExit(ctx)
		reason := FailureReasonError
		if spendExpired() {
			reason = db.FailureReasonJobSpendCap
		}
		return finishSetupFailure(ei, err, reason)
	}

	// Archive existing files
	if err := ArchiveExistingFiles(cfg.LogDir, cfg.JobID); err != nil {
		fmt.Fprintf(os.Stderr, "warning: archive prior artifacts for job %d: %v\n", cfg.JobID, err)
	}

	// Write metadata
	WriteMetaFile(paths, cfg.JobID, job.RunID, workingDir, command, job.Desc, phases.WrapperStart, "", cfg.SourceExecution)
	WriteLogHeader(paths, cfg.JobID, workingDir, command, "")
	if spendExpired() {
		ei, failure := spendFailure()
		return finishSetupFailure(ei, failure, db.FailureReasonJobSpendCap)
	}

	// Hold the native idle-sleep assertion through setup and command completion.
	// Initialize this attempt's log first so its protection diagnostic survives
	// archival and header creation.
	sleepAssertions := newSleepAssertionManager()
	sleepAssertion := sleepAssertions.acquire(cfg.JobID, paths.Log)
	if sleepAssertion != nil {
		defer sleepAssertion.release()
	}
	if cfg.SetupPrewarmLog != "" {
		appendPrewarmLog(paths.Log, cfg.SetupPrewarmLog)
	}

	// Build environment
	var envVars []string
	if expandedDir != "" {
		dotenvVars, _ := LoadDotenvFiles(expandedDir)
		envVars = append(envVars, dotenvVars...)
	}
	scriptMeta, _ := dataloc.ScanScriptMeta(expandedDir, command)

	setupCmd := ResolveSetupCommand(job.SetupPolicy, expandedDir)
	if setupCmd == "uv sync" {
		if reason := SetupSkipReason(setupCmd, expandedDir, command, scriptMeta); reason != "" {
			slog.Info("skipping project uv sync",
				"component", "runner", "job_id", cfg.JobID, "reason", reason)
			appendSetupLog(paths.Log, []byte("weft: skipping project uv sync: "+reason+"\n"))
			setupCmd = ""
		}
	}
	if setupCmd == direnvSetupCommand {
		if spendExpired() {
			ei, failure := spendFailure()
			return finishSetupFailure(ei, failure, db.FailureReasonJobSpendCap)
		}
		timeout, wallLimited, expired := boundedPhaseTimeout(cfg.SetupTimeout, inventory.DefaultSetupTimeout, wallStartedAt, cfg.WallTime)
		if expired {
			ei := ExitInfo{ExitCode: 124}
			return finishSetupFailure(ei, fmt.Errorf("job wall time exceeded before direnv setup"), wallFailureReason)
		}
		if spendExpired() {
			ei, failure := spendFailure()
			return finishSetupFailure(ei, failure, db.FailureReasonJobSpendCap)
		}
		resolvedEnv, ei, resolveErr := resolveDirenvEnv(ctx, expandedDir, envVars, paths.Log, timeout, nil)
		if resolveErr != nil {
			reason := ""
			if spendExpired() {
				ei.ExitCode = 124
				reason = db.FailureReasonJobSpendCap
			}
			if wallLimited && ei.ExitCode == 124 && reason == "" {
				reason = wallFailureReason
			}
			return finishSetupFailure(ei, resolveErr, reason)
		}
		envVars = resolvedEnv
		setupCmd = ""
	}
	if setupCmd == "" {
		WarnIfWorkdirMissingEnv(expandedDir, cfg.JobID, paths.Log)
	}
	// job.Env is appended before the scratch decision so an explicit TMPDIR
	// there is honored and no Weft-owned scratch is created behind it.
	envVars = append(envVars, job.Env...)
	// Classification sees declarations, not agent-generated attempt paths.
	// Subsequent execution additions append beyond this immutable prefix.
	environmentIntent := envVars
	envVars = append(envVars, cfg.EnvironmentOverrides...)
	envVars, releaseJobScratch, err := ensureWritableTMPDIR(envVars, cfg.JobID)
	if err != nil {
		return finishSetupFailure(ExitInfo{ExitCode: 1}, err, FailureReasonError)
	}
	// Wait for the leader alone cannot authorize release behind descendants.
	defer func() {
		if !physicalStopUnknown {
			releaseJobScratch()
		}
	}()
	envVars = artifacts.MergeEnvVars(envVars, cfg.JobID)

	// Pre-register filesystem artifact declarations in the manifest before
	// the job starts. The periodic output uploader (60s tick on cloud agents)
	// reads this manifest, so registering early lets large in-progress files
	// (e.g. checkpoints written every N steps) be uploaded throughout the
	// run rather than only after the script exits. This is idempotent with
	// the post-exit call below; the post-exit call covers paths the script
	// itself appended to $WEFT_ARTIFACT_MANIFEST during the run.
	if len(job.Produces) > 0 || len(job.Outputs) > 0 {
		if err := RecordDeclaredArtifacts(cfg.JobID, job.Produces, job.Outputs); err != nil {
			slog.Warn("failed to pre-register declared artifacts in artifact manifest",
				"component", "runner", "job_id", cfg.JobID, "error", err)
			WriteManifestErrorFile(paths, "pre-register: "+err.Error())
		}
	}

	// Cache probe (pre-job) should use the same HF env the job will run with.
	probeEnv := mergeEnvVars(os.Environ(), envVars)
	diskProbePath := resolveDiskProbePath(probeEnv, envValue(probeEnv, "HOME"), workingDir)
	if !cfg.SkipProbes {
		cachePre := ProbeCacheSizesForEnvAtPath(probeEnv, diskProbePath)
		phases.CachePre = &cachePre
	}

	// Take a real occupancy snapshot before selecting constrained devices.
	// A rejected one-GPU request must not fall through to auto-assignment.
	gpuInv.RefreshDeviceMemSnapshot()

	// Benchmark admission (specs/job-lifecycle.allium BenchmarkIsolationDispatch):
	// the user command may start only after configured consecutive fresh idle
	// samples confirm the host-idle policy. Transient utilization left by a
	// just-finished job, the CUDA warmup, or this job's own torch preflight
	// defers admission instead of failing the rental (wb276). The wait is
	// bounded by the setup/wall deadlines every other pre-command phase uses,
	// further capped by a distinct conservative admission budget (wb310), and
	// responds to attempt cancellation without starting user code. While it
	// blocks, the gate identity, the observed cause, and its effective
	// deadline are published through cfg.OnBenchmarkGate so diagnose names
	// the actual blocker instead of a generic starting state.
	var benchGate *benchmarkIdleGate
	var gateDeadline time.Time
	publishGate := func(status BenchmarkGateStatus) {
		if cfg.OnBenchmarkGate != nil {
			cfg.OnBenchmarkGate(status)
		}
	}
	if HasTag(job, db.TagBenchmark) {
		benchCfg := DefaultBenchmarkConfig()
		benchGate = newBenchmarkIdleGate(benchCfg,
			func() benchmarkGPUSample {
				// Memory refresh cannot populate a missing device list.
				if gpuInv.hasNvidiaSmi && len(gpuInv.Devices) == 0 {
					// A vanished probe must not turn a known NVIDIA host into CPU-only.
					if recovered := DiscoverGPUs(); len(recovered.Devices) > 0 {
						gpuInv = recovered
					}
				}
				gpuInv.RefreshDeviceMemSnapshot()
				reason, occupied := benchCfg.GPUIdleCheck(gpuInv)
				return benchmarkGPUSample{
					reason:   reason,
					occupied: occupied,
					// CPU-only and Apple/MPS hosts report no NVIDIA telemetry;
					// GPUIdleCheck passes them explicitly and they must not
					// wait for samples that cannot exist.
					nvidiaTelemetry: len(gpuInv.Devices) > 0 || gpuInv.hasNvidiaSmi,
				}
			},
			func() bool { return ctx.Err() != nil },
			func(reason string) {
				appendSetupLog(paths.Log, []byte("weft: benchmark gate: waiting: "+reason+"\n"))
				publishGate(BenchmarkGateStatus{Waiting: true, Observation: reason, Deadline: gateDeadline})
			},
			func(samples int) {
				appendSetupLog(paths.Log, []byte(fmt.Sprintf("weft: benchmark gate: idle confirmed (%d consecutive samples)\n", samples)))
			})
		if cfg.SpendDeadline != nil {
			benchGate.fundedPoll = 25 * time.Millisecond
		}
	}
	runBenchmarkGate := func(stage string) (ExitInfo, error) {
		if benchGate == nil {
			return ExitInfo{}, nil
		}
		if spendExpired() {
			ei, failure := spendFailure()
			return finishSetupFailure(ei, failure, db.FailureReasonJobSpendCap)
		}
		timeout, _, expired := boundedPhaseTimeout(cfg.SetupTimeout, inventory.DefaultSetupTimeout, wallStartedAt, cfg.WallTime)
		if expired {
			ei := ExitInfo{ExitCode: 124}
			return finishSetupFailure(ei, fmt.Errorf("job wall time exceeded before benchmark gate"), wallFailureReason)
		}
		if !rentalAdmissionDeadline.IsZero() {
			remaining := time.Until(rentalAdmissionDeadline)
			if remaining <= 0 {
				return finishSetupFailure(ExitInfo{ExitCode: 124}, fmt.Errorf("rental lifetime exceeded before benchmark admission"), FailureReasonRentalLifetimeTimeout)
			}
			if remaining < timeout {
				timeout = remaining
			}
		}
		// The admission budget is a ceiling, never an extension: the
		// remaining setup/wall allowance wins whenever it is shorter.
		if budget := benchmarkAdmitBudgetFor(cfg); budget > 0 && budget < timeout {
			timeout = budget
		}
		appendSetupLog(paths.Log, []byte("weft: benchmark gate: "+stage+"\n"))
		gateDeadline = time.Now().Add(timeout)
		publishGate(BenchmarkGateStatus{Waiting: true, Deadline: gateDeadline})
		outcome := benchGate.admit(gateDeadline)
		publishGate(BenchmarkGateStatus{})
		if spendExpired() {
			ei, failure := spendFailure()
			return finishSetupFailure(ei, failure, db.FailureReasonJobSpendCap)
		}
		if outcome.deadline {
			_, _, wallExpired := boundedPhaseTimeout(cfg.SetupTimeout, inventory.DefaultSetupTimeout, wallStartedAt, cfg.WallTime)
			if wallExpired {
				return finishSetupFailure(ExitInfo{ExitCode: 124}, fmt.Errorf("job wall time exceeded while waiting for benchmark admission"), wallFailureReason)
			}
			if !rentalAdmissionDeadline.IsZero() && !time.Now().Before(rentalAdmissionDeadline) {
				return finishSetupFailure(ExitInfo{ExitCode: 124}, fmt.Errorf("rental lifetime exceeded while waiting for benchmark admission"), FailureReasonRentalLifetimeTimeout)
			}
		}
		switch {
		case outcome.admitted:
			return ExitInfo{}, nil
		case outcome.canceled:
			// Same terminal shape as a BeforeCommandStart cancellation: the
			// attempt was withdrawn, so no user command may start.
			return finishSetupFailure(ExitInfo{ExitCode: 125},
				fmt.Errorf("benchmark gate: canceled while waiting for an idle GPU"), FailureReasonError)
		default:
			appendSetupLog(paths.Log, []byte("weft: benchmark gate: "+outcome.reason+"\n"))
			failureReason := db.FailureReasonBenchmarkNotIdle
			if outcome.occupied {
				failureReason = db.FailureReasonInfraGPUOccupied
			}
			return finishSetupFailure(ExitInfo{ExitCode: 1}, fmt.Errorf("benchmark gate: %s", outcome.reason), failureReason)
		}
	}
	if ei, err := runBenchmarkGate("waiting for consecutive idle GPU samples"); err != nil {
		return ei, err
	}
	// An explicit empty visibility setting selects CPU execution even on a
	// GPU rental. Inspect the job environment before scheduler GPU assignment,
	// honoring the same last-writer-wins precedence as the subprocess env.
	cudaHidden := false
	for i := len(envVars) - 1; i >= 0; i-- {
		if value, ok := strings.CutPrefix(envVars[i], "CUDA_VISIBLE_DEVICES="); ok {
			cudaHidden = value == ""
			break
		}
	}
	var gpuDevices []string
	if len(GetJobGPUDevices(job)) > 0 || job.GPUClass != "" {
		// Rental placement already chose the capacity floor. Preserve its
		// historical hardware-ceiling normalization; an assigned device without
		// a memory floor must not acquire the inventory queue's 20GB default.
		memPerDevice := vastai.StoredMemFloorGB(job.GPUClass, GetJobGPUMem(job, 0))
		gpuState := NewState()
		canStart, devices, reason := gpuInv.canStartGPUJobWithMemory(gpuState, &RunnerJob{Data: job, ID: cfg.JobID}, memPerDevice)
		if !canStart {
			appendSetupLog(paths.Log, []byte("weft: GPU preflight failed: "+reason+"\n"))
			// Positive foreign memory use on a rental is a machine-local
			// admission fault. Unknown observations, capacity shortfalls, and
			// ordinary inventory-host contention retain the generic reason.
			failureReason := gpuPreflightFailureReason(gpuInv, gpuState, job, memPerDevice)
			return finishSetupFailure(ExitInfo{ExitCode: 1}, fmt.Errorf("GPU preflight failed: %s", reason), failureReason)
		}
		gpuDevices = devices
	}
	if requested := requestedGPUCount(job); requested > 1 && len(gpuDevices) < requested {
		msg := fmt.Sprintf("requested=%d visible=%d", requested, len(gpuDevices))
		appendSetupLog(paths.Log, []byte("weft: GPU count preflight failed: "+msg+"\n"))
		return finishSetupFailure(ExitInfo{ExitCode: 1}, fmt.Errorf("GPU count preflight failed: %s", msg), db.FailureReasonGPUCountPreflightFailed)
	}
	// Opportunistic host assignment does not turn CPU work into a CUDA job.
	requiresCUDA := JobHasExplicitGPUIntent(job) || len(gpuDevices) > 0
	// Auto-assign GPU on GPU hosts when no explicit constraint was given.
	if !cudaHidden && len(gpuDevices) == 0 && len(gpuInv.Devices) > 0 {
		gpuInv.RefreshDeviceMemSnapshot()
		emptyState := NewState()
		if device := gpuInv.PickLeastLoadedGPU(emptyState); device != "" {
			gpuDevices = []string{device}
		}
	}
	if !cudaHidden && len(gpuDevices) > 0 {
		cudaEnv := FormatGPUDeviceEnv(gpuDevices)
		envVars = append(envVars, cudaEnv)
	}
	envVars = append(envVars, WeftGPUShapeEnv(job, gpuDevices)...)
	if job.GPUCapacityGB != nil && *job.GPUCapacityGB > 0 && len(gpuDevices) > 0 {
		envVars = append(envVars, "WEFT_GPU_CAPACITY_ADMITTED=1")
	}

	// Write gpu_devices to meta file
	if len(gpuDevices) > 0 {
		if f, err := os.OpenFile(paths.Meta, os.O_APPEND|os.O_WRONLY, 0644); err == nil {
			fmt.Fprintf(f, "gpu_devices=%s\n", strings.Join(gpuDevices, ","))
			f.Close()
		}
	}

	// Run setup command as a separate phase
	if setupCmd != "" {
		if cfg.SetupPrewarmed {
			slog.Info("skipping setup command: setup already prewarmed",
				"component", "runner", "job_id", cfg.JobID, "cmd", setupCmd)
		} else {
			if spendExpired() {
				ei, failure := spendFailure()
				return finishSetupFailure(ei, failure, db.FailureReasonJobSpendCap)
			}
			timeout, wallLimited, expired := boundedPhaseTimeout(cfg.SetupTimeout, inventory.DefaultSetupTimeout, wallStartedAt, cfg.WallTime)
			if expired {
				ei := ExitInfo{ExitCode: 124}
				return finishSetupFailure(ei, fmt.Errorf("job wall time exceeded before setup"), wallFailureReason)
			}
			if spendExpired() {
				ei, failure := spendFailure()
				return finishSetupFailure(ei, failure, db.FailureReasonJobSpendCap)
			}
			ei, setupErr := RunSetupCommandWithProgress(ctx, setupCmd, cfg.JobID, expandedDir, envVars, paths, timeout, 0, nil, nil, command)
			if errors.Is(setupErr, ErrPhysicalStopUnknown) {
				return finishSetupFailure(ei, setupErr, "")
			}
			if setupErr != nil {
				reason := ""
				if spendExpired() {
					ei.ExitCode = 124
					reason = db.FailureReasonJobSpendCap
				}
				if wallLimited && ei.ExitCode == 124 && reason == "" {
					reason = wallFailureReason
				}
				return finishSetupFailure(ei, setupErr, reason)
			}
			if setupCmd == "uv sync" {
				collectAndWriteUVManifest(cfg.JobID, expandedDir, cfg.LogDir, envVars)
			}
		}
	}

	phases.SetupEnd = time.Now().Unix()
	setupSecs := phases.SetupEnd - phases.SetupStart
	phases.SetupSeconds = &setupSecs

	// Keep CUDA preflight in the same prepared uv environment as the workload.
	timeout, wallLimited, expired := boundedPhaseTimeout(cfg.SetupTimeout, inventory.DefaultSetupTimeout, wallStartedAt, cfg.WallTime)
	if expired {
		return finishSetupFailure(ExitInfo{ExitCode: 124}, context.DeadlineExceeded, wallFailureReason)
	}
	envCtx, finishEnv := WithPhaseLimits(ctx, timeout, nil)
	preparedEnv, envErr := applyUVRunEnvAdditions(envCtx, expandedDir, setupCmd, envVars, cfg.JobID, paths.Log, command)
	var envExit ExitInfo
	if envCtx.Err() != nil {
		envExit, _ = phaseExit(envCtx)
	} else {
		envExit.ExitCode = 1
	}
	finishEnv()
	if envErr != nil {
		reason := FailureReasonError
		if spendExpired() {
			reason = db.FailureReasonJobSpendCap
		} else if wallLimited && envExit.ExitCode == 124 {
			reason = wallFailureReason
		}
		return finishSetupFailure(envExit, envErr, reason)
	}
	envVars = preparedEnv

	// Preflight CUDA only for job-declared GPU use. An opportunistically
	// assigned host device must not make CPU work depend on its CUDA stack.
	if requiresCUDA && !cudaHidden && len(gpuDevices) > 0 && ShouldRunTorchPreflight(expandedDir, command, scriptMeta, job.SetupPolicy, environmentIntent) {
		if spendExpired() {
			ei, failure := spendFailure()
			return finishSetupFailure(ei, failure, db.FailureReasonJobSpendCap)
		}
		timeout, wallLimited, expired := boundedPhaseTimeout(cfg.SetupTimeout, inventory.DefaultSetupTimeout, wallStartedAt, cfg.WallTime)
		if expired {
			ei := ExitInfo{ExitCode: 124}
			return finishSetupFailure(ei, fmt.Errorf("job wall time exceeded before torch preflight"), wallFailureReason)
		}
		if spendExpired() {
			ei, failure := spendFailure()
			return finishSetupFailure(ei, failure, db.FailureReasonJobSpendCap)
		}
		ei, failureStage, preflightErr := runTorchPreflightLive(ctx, cfg.JobID, expandedDir, command, envVars, paths, timeout, nil)
		if errors.Is(preflightErr, ErrPhysicalStopUnknown) {
			return finishSetupFailure(ei, preflightErr, "")
		}
		if preflightErr != nil {
			reason, _ := classifyTorchPreflightFailure(failureStage, ei.ExitCode, preflightErr)
			if spendExpired() {
				ei.ExitCode = 124
				reason = db.FailureReasonJobSpendCap
			}
			if failureStage == TorchPreflightFailureCUDA && reason != db.FailureReasonJobSpendCap {
				runtime, _ := placement.ResolveEffectiveRuntime(expandedDir, command, placement.EffectiveRuntimeOptions{FloorMode: placement.RuntimeFloorExact, JobSetupPolicy: job.SetupPolicy, EnvVars: environmentIntent})
				var detail string
				reason, detail = classifyTorchCUDAProbe(cfg.GPUProbe, runtime.Floor.Req.MinDriverVersion, expandedDir, command, job.SetupPolicy, environmentIntent, gpuDevices...)
				preflightErr = fmt.Errorf("%w; %s", preflightErr, detail)
				appendSetupLog(paths.Log, []byte("weft: "+detail+"\n"))
			}
			if wallLimited && ei.ExitCode == 124 && reason != db.FailureReasonJobSpendCap {
				reason = wallFailureReason
			}
			return finishSetupFailure(ei, preflightErr, reason)
		}
	}

	// Setup and CUDA preflight can change GPU activity. This boundary needs a
	// new consecutive-idle interval immediately before command entry. Unknown
	// samples block admission without condemning hardware; setup/wall budgets
	// bound the wait.
	if ei, err := runBenchmarkGate("re-checking GPU idle after preflight"); err != nil {
		return ei, err
	}

	if cfg.BeforeGPUCommandStart != nil {
		if err := cfg.BeforeGPUCommandStart(gpuDevices); err != nil {
			return finishSetupFailure(ExitInfo{ExitCode: 125}, err, FailureReasonError)
		}
	}
	// Start the process only after the agent's final cancellation/grant check.
	if cfg.BeforeCommandStart != nil {
		if err := cfg.BeforeCommandStart(); err != nil {
			return finishSetupFailure(ExitInfo{ExitCode: 125}, err, FailureReasonError)
		}
	}
	if cfg.OnPhase != nil {
		cfg.OnPhase("running")
	}
	phases.RunStart = time.Now().Unix()

	if cfg.WallTime > 0 && time.Since(wallStartedAt) >= cfg.WallTime {
		ei := ExitInfo{ExitCode: 124}
		return finishSetupFailure(ei, fmt.Errorf("job wall time exceeded before command start"), wallFailureReason)
	}
	if spendExpired() {
		ei, failure := spendFailure()
		return finishSetupFailure(ei, failure, db.FailureReasonJobSpendCap)
	}
	if ctx.Err() != nil {
		ei, err := phaseExit(ctx)
		return finishSetupFailure(ei, err, FailureReasonError)
	}
	appendSetupLog(paths.Log, []byte("weft: command starting\n"))

	slog.Debug("launching process", "component", "runner", "job_id", cfg.JobID)
	proc, err := StartProcess(command, workingDir, envVars, paths.Log)
	if err != nil {
		slog.Warn("job start failed", "component", "runner", "job_id", cfg.JobID, "error", err)
		ei := ExitInfo{ExitCode: 1}
		now := time.Now().Unix()
		phases.RunEnd = now
		os.WriteFile(paths.Status, []byte("1\n"), 0644)
		appendSetupLog(paths.Log, []byte(fmt.Sprintf("weft: start_process: %v\n", err)))
		failureReason := FailureReasonError
		WriteFailureReasonFile(paths, failureReason)
		WriteCompletionRecord(paths, ei, RunningJobState{RunID: job.RunID, DiskPath: expandedDir}, "", failureReason, phases.RunStart, now, nil, nil)
		WritePhasesFile(paths, phases)
		return ei, fmt.Errorf("start process: %w", err)
	}
	if cfg.OnCommandStarted != nil {
		cfg.OnCommandStarted()
	}

	proc.WritePIDFiles(paths)
	var stopHostTelemetry func()
	if telemetryPolicy.CollectHost {
		stopHostTelemetry = startHostSampler(paths, proc.PID, proc.PGID, time.Now(), cfg.JobID, cfg.Job.RunID)
		defer stopHostTelemetry()
	}

	// Time budget enforcement: kill the process group when the first run or
	// whole-job deadline is reached.
	var timedOut atomic.Bool
	var wallTimedOut atomic.Bool
	var spendTimedOut atomic.Bool
	var processExitMu sync.Mutex
	processExited := false
	runBudget := cfg.MaxTime
	timeoutLabel := "max-time"
	if cfg.WallTime > 0 {
		remaining := cfg.WallTime - time.Since(wallStartedAt)
		if runBudget <= 0 || remaining < runBudget {
			runBudget = remaining
			timeoutLabel = "wall-time"
		}
	}
	timeoutCommand := func() {
		processExitMu.Lock()
		if processExited || !proc.waitOwned.Load() {
			processExitMu.Unlock()
			return
		}
		timedOut.Store(true)
		wallTimedOut.Store(timeoutLabel == "wall-time")
		processExitMu.Unlock()
		slog.Warn(timeoutLabel+" reached, stopping owned tree", "component", "runner", "job_id", cfg.JobID, "timeout", runBudget, "pgid", proc.PGID)
		stopOwnedProcess(proc)
	}
	if runBudget > 0 {
		timer := time.AfterFunc(runBudget, timeoutCommand)
		defer timer.Stop()
	} else if cfg.WallTime > 0 {
		// StartProcess may consume the last wall-time budget after the
		// pre-launch check. An enabled wall deadline that expires here must
		// follow the same timeout path as an armed timer.
		timeoutCommand()
	}

	// Closed after Wait() so background goroutines can exit promptly.
	processDone := make(chan struct{})
	var cancellationDone chan struct{}
	var stopCancellation func() bool
	var canceled atomic.Bool
	if ctx.Done() != nil {
		cancellationDone = make(chan struct{})
		stopCancellation = context.AfterFunc(ctx, func() {
			defer close(cancellationDone)
			processExitMu.Lock()
			if processExited || !proc.waitOwned.Load() {
				processExitMu.Unlock()
				return
			}
			if errors.Is(context.Cause(ctx), ErrJobSpendAllowanceExpired) {
				spendTimedOut.Store(true)
			} else if errors.Is(context.Cause(ctx), context.DeadlineExceeded) {
				timedOut.Store(true)
			} else {
				canceled.Store(true)
			}
			processExitMu.Unlock()
			stopOwnedProcess(proc)
		})
	}

	if cfg.OnCommandObservedLive != nil {
		interval := cfg.CommandLiveInterval
		if interval <= 0 {
			interval = 10 * time.Second
		}
		go func() {
			ticker := time.NewTicker(interval)
			defer ticker.Stop()
			for {
				select {
				case <-processDone:
					return
				case <-ticker.C:
					if CheckPIDAlive(proc.PID) {
						cfg.OnCommandObservedLive()
					}
				}
			}
		}()
	}

	// Sampling loop in background
	samplingDone := make(chan struct{})
	var rs RunningJobState
	rs.RunID = job.RunID
	rs.StartedAt = phases.RunStart
	rs.GPUDevices = gpuDevices
	rs.GPUMemGB = GetJobGPUMem(job, DefaultGPUMemGB)
	rs.DiskPath = diskProbePath
	rs.OutputDirs = job.OutputDirs
	rs.TelemetryIntervalSeconds = int64(cfg.SampleInterval / time.Second)
	rs.TelemetryAdvancedGPU = telemetryPolicy.CollectAdvancedGPU

	takeSample := func() bool {
		if !CheckPIDAlive(proc.PID) {
			return false
		}
		SampleJob(proc.PID, proc.PGID, cpuCount, paths, &rs, "single")
		return true
	}

	go func() {
		defer close(samplingDone)

		// Immediate first sample so short jobs get at least one data point
		if !takeSample() {
			return
		}

		ticker := time.NewTicker(cfg.SampleInterval)
		defer ticker.Stop()

		for {
			select {
			case <-processDone:
				return
			case <-ticker.C:
				if !takeSample() {
					return
				}
			}
		}
	}()

	// Fatal log scanner: periodically check log tail for unrecoverable errors
	// (e.g., CUDA device lost) and kill the job early to avoid wasting rental time.
	var fatalError atomic.Bool
	fatalScanDone := make(chan struct{})
	if job.GPUClass != "" || len(gpuDevices) > 0 {
		go func() {
			defer close(fatalScanDone)
			scanTicker := time.NewTicker(30 * time.Second)
			defer scanTicker.Stop()

			var lastSize int64
			for {
				select {
				case <-processDone:
					return
				case <-scanTicker.C:
				}
				if !CheckPIDAlive(proc.PID) {
					return
				}
				info, err := os.Stat(paths.Log)
				if err != nil || info.Size() == lastSize {
					continue
				}
				lastSize = info.Size()
				tail := readLogTail(paths.Log, 16384)
				if tail == "" {
					continue
				}
				if d := remediation.CheckFatalAtRuntime(tail); d != nil {
					fatalError.Store(true)
					slog.Warn("fatal error detected in job logs, sending SIGTERM",
						"component", "runner", "job_id", cfg.JobID,
						"pattern", d.Pattern, "message", d.Message)
					WriteKillReasonFile(paths, d.Pattern)
					stopOwnedProcess(proc)
					return
				}
			}
		}()
	} else {
		close(fatalScanDone)
	}

	// Hang-detection watchdogs. See specs/job-lifecycle.allium rules
	// GPUIdleKillsJob and StdoutSilenceKillsJob.
	grace := cfg.WatchdogInitialGrace
	if grace <= 0 {
		grace = 5 * time.Minute
	}
	runStartedAt := time.Now()

	startWatchdog := func(reason string, timeout time.Duration, hasActivity func() bool) (chan struct{}, *atomic.Bool) {
		done := make(chan struct{})
		fired := &atomic.Bool{}
		if timeout <= 0 {
			close(done)
			return done, fired
		}
		go func() {
			defer close(done)
			ticker := time.NewTicker(watchdogTickPeriod(timeout))
			defer ticker.Stop()
			var armed bool
			lastActivity := time.Now()
			for {
				select {
				case <-processDone:
					return
				case <-ticker.C:
				}
				if hasActivity() {
					lastActivity = time.Now()
					armed = true
				}
				if !armed && time.Since(runStartedAt) >= grace {
					armed = true
					lastActivity = time.Now()
				}
				if armed && time.Since(lastActivity) >= timeout {
					processExitMu.Lock()
					if processExited {
						// The process already exited cleanly; do not relabel
						// its exit as a watchdog kill.
						processExitMu.Unlock()
						return
					}
					fired.Store(true)
					processExitMu.Unlock()
					slog.Warn("watchdog firing, sending SIGTERM",
						"component", "runner", "job_id", cfg.JobID,
						"reason", reason, "pgid", proc.PGID)
					WriteKillReasonFile(paths, reason)
					stopOwnedProcess(proc)
					return
				}
			}
		}()
		return done, fired
	}

	outputDirs := job.OutputDirs
	if len(outputDirs) == 0 {
		outputDirs = config.DefaultOutputDirs
	}
	// Seed with header bytes and pre-run output mtimes so watchdogs arm only
	// on activity produced by the running command.
	activity := newWatchdogActivityTracker(paths.Log, workingDir, outputDirs, time.Now())
	silenceDone, silenceKill := startWatchdog(KillReasonStdoutSilence, cfg.StdoutSilenceTimeout, activity.newProbe())

	gpuIdleTimeout := cfg.GPUIdleTimeout
	if !JobHasExplicitGPUIntent(job) {
		gpuIdleTimeout = 0
	}
	probe := cfg.GPUActiveProbe
	if probe == nil {
		probe = func() bool { return HostGPUMetrics().UtilPct > 0 }
	}
	logProgress := activity.newProbe()
	gpuIdleDone, gpuIdleKill := startWatchdog(KillReasonGPUIdle, gpuIdleTimeout, func() bool {
		return probe() || logProgress()
	})

	// Wait for process
	waitErr := proc.Wait()
	if stopHostTelemetry != nil {
		stopHostTelemetry()
	}
	ei := ExtractExitInfo(waitErr)
	processExitMu.Lock()
	processExited = true
	processExitMu.Unlock()
	close(processDone)
	if stopCancellation != nil && !stopCancellation() {
		<-cancellationDone
	}
	if spendTimedOut.Load() {
		ei.ExitCode = 124
		ei.Signaled = true
		ei.Signal = syscall.SIGTERM
	}
	if canceled.Load() {
		ei.ExitCode = 130
		ei.Signaled = true
		ei.Signal = syscall.SIGTERM
	}

	// Override exit info if either execution budget expired (like GNU timeout
	// exit code 124).
	if timedOut.Load() {
		ei.ExitCode = 124
		ei.Signaled = true
		ei.Signal = syscall.SIGTERM
		slog.Warn("job timed out", "component", "runner", "job_id", cfg.JobID, "wall_time", cfg.WallTime, "max_time", cfg.MaxTime)
	}

	// Override exit info if killed due to fatal log error
	if fatalError.Load() {
		if ei.ExitCode == 0 {
			ei.ExitCode = 1
		}
		ei.Signaled = true
		ei.Signal = syscall.SIGTERM
	}

	if gpuIdleKill.Load() {
		ei.ExitCode = ExitCodeGPUIdleKill
		ei.Signaled = true
		ei.Signal = syscall.SIGTERM
	}
	if silenceKill.Load() {
		ei.ExitCode = ExitCodeStdoutSilenceKill
		ei.Signaled = true
		ei.Signal = syscall.SIGTERM
	}

	phases.RunEnd = time.Now().Unix()
	endTime := time.Now().Unix()

	// Stop sampling, fatal scanner, and hang watchdogs
	<-samplingDone
	<-fatalScanDone
	<-silenceDone
	<-gpuIdleDone

	// A reaped leader alone is not physical finality. Keep all attempt
	// resources and withhold terminal evidence while descendants may run.
	if errors.Is(waitErr, ErrPhysicalStopUnknown) {
		physicalStopUnknown = true
		return ei, waitErr
	}
	if err := finishOwnedProcess(proc); err != nil {
		physicalStopUnknown = true
		return ei, err
	}

	// Write status and log footer
	WriteStatusFile(paths, ei)
	WriteLogFooter(paths, ei)

	// Failure detection. Budget overruns force exit 124, which the shared
	// classifier otherwise reads as setup_timeout. The execution path knows
	// which budget expired.
	var failureReason string
	if ei.ExitCode != 0 {
		switch {
		case spendTimedOut.Load():
			failureReason = db.FailureReasonJobSpendCap
		case wallTimedOut.Load():
			failureReason = wallFailureReason
		case timedOut.Load() && cfg.RentalLifetimeBudget:
			failureReason = FailureReasonRentalLifetimeTimeout
		case timedOut.Load():
			failureReason = FailureReasonRunTimeout
		default:
			failureReason = DetectFailureReasonFromExitInfoAndLog(ei, paths.Log)
		}
		WriteFailureReasonFile(paths, failureReason)
	}

	// Append end_time to meta file
	if f, err := os.OpenFile(paths.Meta, os.O_APPEND|os.O_WRONLY, 0644); err == nil {
		fmt.Fprintf(f, "end_time=%d\n", endTime)
		f.Close()
	}

	// Reconcile declarations after every command outcome. A failed command can
	// still publish diagnostics, and scripts may replace the manifest during
	// execution, so pre-registration alone cannot retain declared results.
	if err := RecordDeclaredArtifacts(cfg.JobID, job.Produces, job.Outputs); err != nil {
		slog.Warn("failed to write artifact manifest from declared artifacts",
			"component", "runner", "job_id", cfg.JobID, "error", err)
		WriteManifestErrorFile(paths, "post-exit: "+err.Error())
	}

	// Discover convention-based outputs only after success.
	var outputFiles []OutputFile
	if ei.ExitCode == 0 {
		dirs := job.OutputDirs
		if len(dirs) == 0 {
			dirs = config.DefaultOutputDirs
		}
		outputThreshold := AttemptOutputThreshold(phases.WrapperStart)
		if discovered, discErr := DiscoverJobOutputsSince(workingDir, dirs, DeclaredOutputRefs(job.Outputs, job.Produces), outputThreshold); discErr == nil && len(discovered) > 0 {
			outputFiles = discovered
			slog.Debug("discovered output files", "component", "runner", "job_id", cfg.JobID, "count", len(discovered))
		}
	}

	// Write rusage and completion record
	killReason := ReadKillReasonFile(paths.KillReason)
	WriteRusageFile(paths, rs)
	WriteCompletionRecord(paths, ei, rs, killReason, failureReason, phases.RunStart, endTime, outputFiles)

	// Cache probe (post-job) and write phases
	if !cfg.SkipProbes {
		cachePost := ProbeCacheSizesForEnvAtPath(probeEnv, diskProbePath)
		phases.CachePost = &cachePost
	}
	WritePhasesFile(paths, phases)

	CleanupPIDFiles(paths)

	slog.Info("job completed", "component", "runner", "job_id", cfg.JobID, "exit_code", ei.ExitCode)
	return ei, nil
}

func classifyTorchPreflightFailure(stage TorchPreflightFailureStage, exitCode int, err error) (string, bool) {
	phase := torchPreflightFailurePhase(stage)
	// Stage alone is insufficient: ordinary dependency/interpreter errors remain
	// job-attributed. Only the runner's expired setup context is evidence for
	// this bounded infrastructure recovery path.
	if stage == TorchPreflightFailureEnvironment && errors.Is(err, context.DeadlineExceeded) {
		phase = db.PhaseTorchPreflightEnvironmentTimeout
	}
	return db.ClassifyInfraFailure(phase, exitCode, "")
}

func torchPreflightFailurePhase(stage TorchPreflightFailureStage) db.FailurePhase {
	switch stage {
	case TorchPreflightFailureTorchImport:
		return db.PhaseTorchPreflightImport
	case TorchPreflightFailureCUDA:
		return db.PhaseTorchPreflightCUDA
	default:
		return db.PhaseTorchPreflightEnvironment
	}
}

func appendPrewarmLog(jobLog, prewarmLog string) {
	if prewarmLog == "" {
		return
	}
	data, err := os.ReadFile(prewarmLog)
	if err != nil || len(data) == 0 {
		return
	}
	f, err := os.OpenFile(jobLog, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return
	}
	defer f.Close()
	_, _ = f.WriteString("\n=== prewarmed setup ===\n")
	_, _ = f.Write(data)
	if data[len(data)-1] != '\n' {
		_, _ = f.WriteString("\n")
	}
	_, _ = f.WriteString("=== prewarmed setup complete ===\n")
}

// readLogTail reads the last maxBytes of a log file. Returns empty string on error.
func readLogTail(path string, maxBytes int64) string {
	f, err := os.Open(path)
	if err != nil {
		return ""
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		return ""
	}

	size := info.Size()
	if size == 0 {
		return ""
	}

	readSize := maxBytes
	offset := size - maxBytes
	if offset < 0 {
		offset = 0
		readSize = size
	}
	if _, err := f.Seek(offset, io.SeekStart); err != nil {
		return ""
	}

	data := make([]byte, readSize)
	n, err := f.Read(data)
	if n == 0 || err != nil {
		return ""
	}
	return string(data[:n])
}
