package runner

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/osteele/weft/internal/artifacts"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/dataloc"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/inventory"
	"github.com/osteele/weft/internal/oplog"
	"github.com/osteele/weft/internal/opsqueue"
	srcsync "github.com/osteele/weft/internal/sync"
)

// Runner is the main queue runner that manages job execution.
type Runner struct {
	queueDir                 string
	logDir                   string
	setupTimeout             time.Duration
	withLimitsConfiguredPath string
	disableWithLimits        bool
	withLimitsOnce           sync.Once
	withLimitsPath           string
	inheritedChildren        []InheritedChild
	reapInheritedChild       func(InheritedChild)

	state            *State
	cmdProc          *CommandProcessor
	gpuInv           *GPUInventory
	cpuConfig        CPUConfig
	telemetryConfig  TelemetryConfig
	benchCfg         BenchmarkConfig
	cpuCount         int
	ramTargetPercent int
	hostMemoryStats  func() (totalKB, usedKB, availableKB int64)
	processRSSKB     func(pid int) int64
	observeJobCPU    func(jobID int64, cpuCount int) (hostPct int, ok bool)

	// sleepAssertions owns the Darwin idle-sleep assertion shared by every
	// active attempt, from setup start through user-command completion. All
	// of its methods are nil-safe and it no-ops on platforms without a
	// native assertion mechanism.
	sleepAssertions         *sleepAssertionManager
	recoveredSleepAssertion *sleepAssertionHandle

	// File paths
	commandsFile string
	stateFile    string
	currentFile  string
	pidFile      string
	runnerLog    string

	// Runtime state
	processes map[string]*Process // jobID -> process
	// drainingCanceled keeps planned handover/re-exec from discarding a
	// registered waiter's saved exit, including a cancellation racing Wait.
	// Guarded by processesMu; entries are exact registered process pointers.
	drainingCanceled map[string]*Process
	hookStopFuncs    map[string]func() // jobID -> stop function from OnJobStart
	hostSamplers     map[string]runningHostSampler
	// finalizingWorkdirs gates reuse while a terminal attempt is being handed
	// to the post-job manager. It is deliberately separate from Running: a
	// blocked publication admission must not retain CPU/GPU scheduler capacity.
	finalizingWorkdirs map[string]int
	processesMu        sync.Mutex
	// telemetryMu is the completion-visibility fence for Weft-owned raw
	// telemetry. Basic/rich sample appends, host collector starts, and
	// completion publication (after joining the exact host collector) are
	// serialized under it, and collectors re-check the persisted completion
	// marker while holding it. Lock order: telemetryMu before processesMu.
	// It is never held across remote upload, workdir handoff, or the
	// OnJobStart log-uploader stop function.
	telemetryMu         sync.Mutex
	lastSampleTime      time.Time
	restartRequested    bool
	restartEnv          []string
	nowFunc             func() time.Time
	AgentVersion        string
	Capabilities        []string
	ArtifactNeedVersion int

	// Benchmark tracking
	benchmarkIdleCount  int
	benchmarkLastReason string

	// Lifecycle hooks (optional, best-effort)
	OnJobStart            func(jobID, runID int64, logPath string) func() // returns stop function for live upload
	OnJobFinish           func(jobID, runID int64, logDir string, exitCode int)
	RecoverJobPublication func(context.Context, PostJobCapture)

	// PostJobManager coordinates post-job artifact capture with subsequent
	// starts. Runners call WaitForWorkdir before starting a job, then
	// StartPostJob after the job's completion record has been written.
	PostJobManager PostJobManager

	// Input-preparation hooks. The queue loop runs them on a preparation
	// worker, never on the scheduler tick, and passes a context that is
	// cancelled when the attempt is cancelled or replaced, or when the runner
	// stops or re-execs. An implementation must return promptly after
	// cancellation and must not leave child work running; the runner discards
	// whatever a cancelled preparation returns.

	// EnsureSourceFromR2 is a preflight hook used by jobs queued in
	// R2-isolated mode (CommandJob.SourceR2Key != ""). The agent
	// implementation downloads the exact recorded v1 or v2 source key from
	// R2 (rclone) and extracts it into perJobDir, then returns nil. A non-nil
	// error causes the runner to reject the attempt at preflight (no startTime,
	// no meta file, sentinel + failure_reason written) unless it is marked
	// retryable. Without the hook such jobs are rejected as
	// r2_isolated_source_unavailable.
	EnsureSourceFromR2 func(ctx context.Context, jobID int64, r2Key, perJobDir string) error

	// EnsureSourceManifestFromR2 materializes a complete submit-time source
	// closure and returns its project working directory. It takes precedence
	// over the legacy single-tarball hook when SourceManifest is present.
	EnsureSourceManifestFromR2 func(ctx context.Context, jobID int64, manifest opsqueue.SourceManifest, perJobRoot string) (string, error)
	// EnsurePayloadsFromR2 stages logical-job input artifacts and returns the
	// owner-private directory to expose as WEFT_PAYLOAD_DIR.
	EnsurePayloadsFromR2 func(ctx context.Context, jobID int64, payloads []opsqueue.Payload) (string, error)
	// EnsureArtifactNeedsFromR2 stages controller-resolved dependencies into the
	// runtime working directory after any isolated source has been materialized.
	EnsureArtifactNeedsFromR2 func(ctx context.Context, jobID int64, workDir string, needs []opsqueue.ArtifactNeed) error

	// Input preparation and launch state. preparations is owned by the
	// scheduler loop goroutine: workers only write their own
	// attemptPreparation under its mutex and signal preparationWake.
	preparations    map[int64]*attemptPreparation
	preparationWake chan struct{}
	// launching names reserved attempts whose setup and process start run on
	// a launch goroutine; supervision skips them until the process waiter is
	// registered. Guarded by processesMu. launchWG joins launch goroutines.
	launching map[string]*attemptLaunch
	launchWG  sync.WaitGroup
	// lastPreparationToken keeps preparation tokens strictly increasing.
	lastPreparationToken  int64
	stopOnce              sync.Once
	handoverStartsStopped bool
	// postJobEpochs count terminal handoffs per workdir (and in total) so a
	// prepared attempt can tell whether the custody it waited for is still
	// current. Guarded by processesMu.
	postJobEpochs   map[string]uint64
	postJobEpochAll uint64
	// tickInterval is the scheduler cadence; zero selects five seconds.
	tickInterval time.Duration
	// A positive census includes unknown. Tests can force a conservative
	// unknown observation without substituting fabricated absence for ps.
	canceledGroupLiveOrUnknown func(int) bool

	// Shutdown
	stopCh chan struct{}
}

type PostJobCapture struct {
	JobID       int64
	RunID       int64
	WorkDir     string
	LogDir      string
	ExitCode    int
	StartTime   int64
	EndTime     int64
	OutputFiles []OutputFile
	// OutputWindowEnd bounds recovered convention-output attribution; zero
	// means recovery could not establish a safe cutoff.
	OutputWindowEnd time.Time
	SkipOutputs     bool
	OutputDirs      []string
	// CleanupDir remains available to the post-job manager as an upload source
	// and is removed only after publication finishes. This prevents an
	// R2-isolated job's per-job source tree from disappearing while a bounded
	// publication item is queued.
	CleanupDir string
}

type PostJobManager interface {
	// WaitForWorkdir blocks until prior post-job work for workdir finishes.
	// It returns a bounded refusal when unresolved publication custody fences
	// the directory: the caller must not start a job there, every fence,
	// descriptor, and byte stays preserved, and releasing the directory is an
	// explicit operator action.
	WaitForWorkdir(workdir string) error
	WaitForAll()
	// StartPostJob admits one completed attempt for publication. ctx bounds
	// only the admission wait: a caller whose deadline expires is refused
	// without admitting the chain, leaving the finished record, any durable
	// descriptor or custody, and the source cleanup fences untouched for a
	// later recovery. Ordinary callers pass context.Background() and keep
	// the blocking backpressure of the bounded publication queue.
	StartPostJob(ctx context.Context, capture PostJobCapture)
}

// Config holds configuration for the runner.
type Config struct {
	QueueDir          string
	LogDir            string
	SetupTimeout      time.Duration // If >0, kill setup commands after this duration
	WithLimitsPath    string
	WithLimitsEnabled *bool
	InheritedChildren []InheritedChild
}

// InheritedChild is a direct child captured before run-queue startup work can
// create any new subprocesses. Its ownership survives syscall.Exec, but its
// Go exec.Cmd waiter does not.
type InheritedChild struct {
	PID  int
	Comm string
}

// DefaultConfig returns a configuration with standard paths.
func DefaultConfig() Config {
	home, _ := os.UserHomeDir()
	return Config{
		QueueDir: filepath.Join(home, ".cache", "weft", "queue"),
		LogDir:   filepath.Join(home, ".cache", "weft", "logs"),
	}
}

// New creates a new Runner with the given configuration.
func New(cfg Config) *Runner {
	runner := &Runner{
		queueDir:                 cfg.QueueDir,
		logDir:                   cfg.LogDir,
		setupTimeout:             cfg.SetupTimeout,
		withLimitsConfiguredPath: cfg.WithLimitsPath,
		disableWithLimits:        cfg.WithLimitsEnabled != nil && !*cfg.WithLimitsEnabled,
		inheritedChildren:        append([]InheritedChild(nil), cfg.InheritedChildren...),
		reapInheritedChild:       reapInheritedChildProcess,
		commandsFile:             filepath.Join(cfg.QueueDir, opsqueue.CommandsFileName()),
		stateFile:                filepath.Join(cfg.QueueDir, opsqueue.StateFileName()),
		currentFile:              filepath.Join(cfg.QueueDir, opsqueue.CurrentFileName()),
		pidFile:                  filepath.Join(cfg.QueueDir, opsqueue.PidFileName()),
		runnerLog:                filepath.Join(cfg.QueueDir, opsqueue.RunnerLogName()),
		cpuConfig:                DefaultCPUConfig(),
		telemetryConfig:          DefaultTelemetryConfig(),
		benchCfg:                 DefaultBenchmarkConfig(),
		ramTargetPercent:         defaultRAMUtilizationTarget,
		hostMemoryStats:          HostMemoryStatsKB,
		processRSSKB:             ProcCurrentRSSKB,
		processes:                make(map[string]*Process),
		drainingCanceled:         make(map[string]*Process),
		hookStopFuncs:            make(map[string]func()),
		finalizingWorkdirs:       make(map[string]int),
		sleepAssertions:          newSleepAssertionManager(),
		nowFunc:                  time.Now,
		preparations:             make(map[int64]*attemptPreparation),
		preparationWake:          make(chan struct{}, 1),
		launching:                make(map[string]*attemptLaunch),
		postJobEpochs:            make(map[string]uint64),
		stopCh:                   make(chan struct{}),
	}
	runner.observeJobCPU = runner.observeRunningJobCPU
	return runner
}

// withLimitsExecutable resolves once per runner. A missing optional tool is a
// visible warning, not a job-start failure.
func (r *Runner) withLimitsExecutable() string {
	r.withLimitsOnce.Do(func() {
		if r.disableWithLimits {
			return
		}
		path, err := resolveWithLimits(r.withLimitsConfiguredPath)
		if err != nil {
			slog.Warn("with-limits unavailable; starting queue jobs without the wrapper", "component", "runner", "error", err)
			return
		}
		r.withLimitsPath = path
	})
	return r.withLimitsPath
}

func resolveWithLimits(configured string) (string, error) {
	if configured != "" {
		path, err := exec.LookPath(configured)
		if err != nil {
			return "", fmt.Errorf("configured with-limits %q: %w", configured, err)
		}
		return path, nil
	}
	if path, err := exec.LookPath("with-limits"); err == nil {
		return path, nil
	}
	home, err := os.UserHomeDir()
	if err == nil {
		candidate := filepath.Join(home, ".cargo", "bin", "with-limits")
		if path, lookErr := exec.LookPath(candidate); lookErr == nil {
			return path, nil
		}
	}
	return "", fmt.Errorf("with-limits not found on PATH or in ~/.cargo/bin")
}

func (r *Runner) now() time.Time {
	if r.nowFunc != nil {
		return r.nowFunc()
	}
	return time.Now()
}

// Run starts the main loop. Blocks until shutdown.
func (r *Runner) Run() error {
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigCh)
	return r.RunWithSignals(sigCh)
}

// RunWithSignals starts the main loop using a signal channel registered before
// startup. This preserves signals received while run-queue waits for its lock.
func (r *Runner) RunWithSignals(sigCh <-chan os.Signal) error {
	// The inherited-child snapshot is supplied by run-queue before any startup
	// goroutine or subprocess can start. Never rescan here: later children may
	// already have live exec.Cmd waiters in this image.
	// Create directories
	os.MkdirAll(r.queueDir, 0755)
	os.MkdirAll(r.logDir, 0755)

	// Initialize ops logging to runner log
	if err := oplog.Init(r.runnerLog, 0); err != nil {
		fmt.Fprintf(os.Stderr, "warning: init runner log: %v\n", err)
	}
	defer oplog.Close()

	// Discover hardware
	r.gpuInv = DiscoverGPUs()
	r.cpuCount = DetectCPUCount()
	r.cmdProc = NewCommandProcessor(r.commandsFile, r.queueDir, r.logDir)

	// Load state
	var err error
	r.state, err = LoadState(r.stateFile)
	if err != nil {
		return fmt.Errorf("load state: %w", err)
	}
	r.state.SetCapabilities(r.Capabilities, r.ArtifactNeedVersion)
	r.state.SetAgentIdentity(r.AgentVersion, opsqueue.QueueProtocolVersion)
	// syscall.Exec preserves this PID's child relationships but discards the
	// old Go wait goroutines. Adopt persisted running jobs whose wrappers are
	// still direct children so their exits are reaped in this incarnation.
	r.adoptRunningChildren()
	// A preparation record from an earlier runner process names a worker
	// that no longer exists. Its attempt never started, so it stays pending
	// and is staged again; the generation fence keeps a successor
	// preparation from interleaving with any leftover per-job tree.
	for _, jobID := range r.state.RecoverInterruptedPreparations() {
		oplog.LogJob("job.preparation_interrupted", jobID, "", oplog.WithDetail("runner restarted while staging inputs"))
	}
	defer r.sleepAssertions.shutdown()
	if r.state.RunningCount() > 0 {
		r.recoveredSleepAssertion = r.sleepAssertions.acquire(0, r.runnerLog)
	}
	defer r.stopHostSamplers()
	r.saveState()

	// Write PID file
	os.WriteFile(r.pidFile, []byte(fmt.Sprintf("%d\n", os.Getpid())), 0644)

	// Signals are registered before lock acquisition by the queue entrypoint.
	go func() {
		sig := <-sigCh
		oplog.Log(oplog.OpQueueStop, oplog.WithDetailf("signal: %s", sig))
		// Write kill reason for all running jobs before shutdown
		r.processesMu.Lock()
		ids := r.state.RunningIDs()
		r.processesMu.Unlock()
		for _, jobIDStr := range ids {
			jobID := mustParseInt64(jobIDStr)
			paths := NewJobPaths(r.logDir, jobID)
			WriteKillReasonFile(paths, KillReasonRunnerShutdown)
		}
		r.closeStop()
	}()

	// Cleanup on exit
	defer func() {
		os.Remove(r.pidFile)
		os.Remove(r.currentFile)
	}()

	oplog.Log(oplog.OpQueueStart, oplog.WithDetailf("pid=%d", os.Getpid()))
	fmt.Printf("Queue runner started\n")
	fmt.Printf("Commands file: %s\n", r.commandsFile)
	fmt.Printf("State file: %s\n", r.stateFile)
	fmt.Printf("PID: %d\n\n", os.Getpid())

	// Recover retained terminal evidence before consuming retry commands that
	// may archive the original attempt's files.
	if r.RecoverJobPublication != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		r.recoverRetainedPublications(ctx)
		cancel()
	}
	r.resumeHostSamplers()
	return r.mainLoop()
}

func (r *Runner) recoverRetainedPublications(ctx context.Context) {
	visited := 0
	for idText, finished := range r.state.Finished {
		if err := ctx.Err(); err != nil {
			slog.Warn("startup publication recovery budget exhausted; retained records remain for a later recovery",
				"remaining", len(r.state.Finished)-visited, "error", err)
			return
		}
		visited++
		jobID, err := strconv.ParseInt(idText, 10, 64)
		if err != nil {
			slog.Warn("invalid finished job ID", "job_id", idText, "error", err)
			continue
		}
		rec, err := ReadCompletionRecord(NewJobPaths(r.logDir, jobID))
		if err != nil {
			slog.Warn("read retained completion for publication recovery", "job_id", jobID, "error", err)
			continue
		}
		if finished.RunID == 0 || rec.RunID != finished.RunID {
			slog.Warn("retained completion does not match finished attempt; skipping publication recovery",
				"job_id", jobID, "finished_run_id", finished.RunID, "completion_run_id", rec.RunID)
			continue
		}
		if rec.RunID > 0 && rec.EndTime > 0 {
			if rec.OutputDirs == nil {
				slog.Warn("retained completion has no output-directory metadata; recovering conventional outputs only",
					"job_id", jobID, "run_id", rec.RunID)
			}
			r.RecoverJobPublication(ctx, recoveredCompletionCapture(jobID, RunningJobState{}, rec, r.logDir))
		}
	}
}

func (r *Runner) mainLoop() error {
	interval := r.tickInterval
	if interval <= 0 {
		interval = 5 * time.Second
	}
	mainTicker := time.NewTicker(interval)
	defer mainTicker.Stop()
	// Whatever ends the loop, no preparation worker may outlive it with
	// child work in flight, and no reserved attempt may be left mid-launch.
	defer r.stopAsyncStarts()

	sampleTicker := time.NewTicker(time.Duration(r.cpuConfig.SampleInterval) * time.Second)
	defer sampleTicker.Stop()
	var telemetryTicker *time.Ticker
	if r.telemetryConfig.Enabled && r.telemetryConfig.Interval > 0 {
		telemetryTicker = time.NewTicker(r.telemetryConfig.Interval)
		defer telemetryTicker.Stop()
	}

	// Run once immediately before entering the ticker loop
	if err := r.tick(); err != nil {
		return err
	}

	for {
		select {
		case <-r.stopCh:
			oplog.Log(oplog.OpQueueStop, oplog.WithDetail("signal received"))
			return nil

		case <-mainTicker.C:
			if err := r.tick(); err != nil {
				return err
			}

		case <-r.preparationWake:
			// A preparation worker finished; integrate its result now
			// rather than at the next scheduled tick.
			if err := r.tick(); err != nil {
				return err
			}

		case <-sampleTicker.C:
			r.adjustRunningJobAllotments()
		case <-tickerChan(telemetryTicker):
			r.sampleRunningJobs()
		}
	}
}

var execRunner = syscall.Exec

// adoptRunningChildren starts waiters for persisted job wrappers and every
// other direct child captured before run-queue startup. The new image has no
// surviving exec.Cmd waiters, so each child in this immutable snapshot is ours
// to wait for; job wrappers use the normal recovery path after reaping.
func (r *Runner) adoptRunningChildren() {
	children := make(map[int]InheritedChild, len(r.inheritedChildren))
	for _, child := range r.inheritedChildren {
		children[child.PID] = child
	}
	adopted := make(map[int]bool)
	for _, jobID := range r.state.RunningIDs() {
		jobIDStr := jobID
		paths := NewJobPaths(r.logDir, mustParseInt64(jobID))
		pid, hasPID, pidErr := ReadPIDFileDetailed(paths.PID)
		pgid, hasPGID, pgidErr := ReadPIDFileDetailed(paths.PGID)
		child, isDirectChild := children[pid]
		if pidErr != nil || pgidErr != nil || !hasPID || !hasPGID || pid != pgid || !isDirectChild {
			continue
		}
		proc := &Process{PID: pid, PGID: pgid, inherited: true}
		proc.waitOwned.Store(true)
		r.processesMu.Lock()
		if _, alreadyTracked := r.processes[jobIDStr]; alreadyTracked {
			r.processesMu.Unlock()
			continue
		}
		r.processes[jobIDStr] = proc
		r.processesMu.Unlock()
		adopted[pid] = true
		go r.waitForAdoptedChild(jobIDStr, proc, child.Comm)
	}
	for _, child := range r.inheritedChildren {
		if adopted[child.PID] {
			continue
		}
		go r.reapInheritedChild(child)
	}
}

// SnapshotDirectChildren captures PID, PPID and command name before run-queue
// startup. It excludes the ps process used to take the snapshot itself.
func SnapshotDirectChildren() []InheritedChild {
	cmd := exec.Command("ps", "-axo", "pid=,ppid=,comm=")
	var output bytes.Buffer
	cmd.Stdout = &output
	if err := cmd.Start(); err != nil {
		slog.Warn("cannot start direct-child snapshot", "component", "runner", "error", err)
		return nil
	}
	snapshotPID := cmd.Process.Pid
	if err := cmd.Wait(); err != nil {
		slog.Warn("cannot read direct-child snapshot", "component", "runner", "error", err)
		return nil
	}
	children := make([]InheritedChild, 0)
	for _, line := range strings.Split(output.String(), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 3 {
			continue
		}
		pid, pidErr := strconv.Atoi(fields[0])
		ppid, ppidErr := strconv.Atoi(fields[1])
		if pidErr != nil || ppidErr != nil || pid == snapshotPID || ppid != os.Getpid() {
			continue
		}
		children = append(children, InheritedChild{PID: pid, Comm: strings.Join(fields[2:], " ")})
	}
	sort.Slice(children, func(i, j int) bool { return children[i].PID < children[j].PID })
	return children
}

func waitInheritedChild(pid int) (syscall.WaitStatus, error) {
	var status syscall.WaitStatus
	for {
		_, err := syscall.Wait4(pid, &status, 0, nil)
		if errors.Is(err, syscall.EINTR) {
			continue
		}
		return status, err
	}
}

func logInheritedChildExit(pid int, comm string, status syscall.WaitStatus) {
	attrs := []any{"component", "runner", "pid", pid, "comm", comm, "exit_status", status.ExitStatus()}
	if status.Signaled() {
		attrs = append(attrs, "signal", status.Signal().String())
	}
	slog.Info("reaped child inherited across runner exec", attrs...)
}

func reapInheritedChildProcess(child InheritedChild) {
	status, err := waitInheritedChild(child.PID)
	if err != nil {
		slog.Warn("waiting for inherited child failed", "component", "runner", "pid", child.PID, "comm", child.Comm, "error", err)
		return
	}
	logInheritedChildExit(child.PID, child.Comm, status)
}

func (r *Runner) waitForAdoptedChild(jobID string, proc *Process, comm string) {
	if err := proc.awaitOwnedExit(); err != nil {
		slog.Warn("inherited job child exit unverified; retaining attempt", "component", "runner", "job_id", jobID, "pid", proc.PID, "error", err)
		return
	}
	proc.signalMu.Lock()
	proc.waitOwned.Store(false)
	status, err := waitInheritedChild(proc.PID)
	proc.signalMu.Unlock()
	if err != nil {
		slog.Warn("waiting for inherited job child failed; retaining attempt", "component", "runner", "job_id", jobID, "pid", proc.PID, "comm", comm, "error", err)
		return
	}
	logInheritedChildExit(proc.PID, comm, status)
	if err := finishOwnedProcess(proc); err != nil {
		slog.Warn("inherited job group stop unverified; retaining attempt", "component", "runner", "job_id", jobID, "pid", proc.PID, "error", err)
		return
	}
	r.processesMu.Lock()
	if r.processes[jobID] == proc {
		delete(r.processes, jobID)
	}
	r.processesMu.Unlock()
	// The usual refresh path consumes the wrapper's status file (or performs
	// orphan recovery when it was killed before writing one).
	r.wakeScheduler()
}

func (r *Runner) tick() error {
	// Process new commands
	result, err := r.cmdProc.ProcessCommands(r.state)
	if err != nil {
		fmt.Fprintf(os.Stderr, "process commands: %v\n", err)
		if errors.Is(err, errCancelFencePersistence) {
			return err
		}
	}

	for _, capture := range result.RecoveredCompletions {
		if r.RecoverJobPublication != nil {
			r.beginPostJobFinalization(capture.WorkDir)
			go func(capture PostJobCapture) {
				defer r.endPostJobFinalization(capture.WorkDir)
				r.RecoverJobPublication(context.Background(), capture)
			}(capture)
		}
	}
	if result.RestartRequested {
		r.restartRequested = true
		r.restartEnv = result.RestartEnv
	}
	// Fence preparations that the commands just cancelled or replaced, and
	// integrate workers that finished since the last tick.
	r.collectPreparations()
	r.stopCanceledAttempts()
	if r.state.IsHandoverStopRequested() && !r.handoverStartsStopped {
		r.stopPreparationsForHandover()
		r.handoverStartsStopped = true
	}

	restartDeferred := false
	if r.restartRequested {
		restartDeferred = r.restartWhenQuiescent()
	}

	// A handover preserves queued and running state for the successor. Job
	// wrappers are independent process-group leaders, so exiting this runner
	// does not signal their work; the successor recovers Running attempts from
	// their status files. An attempt already moved to Finished has only its
	// in-process handoff to publication, which a later add for the same job can
	// archive, so the exit waits until those handoffs are admitted. While it
	// waits, this loop recovers canceled attempts and starts nothing; other
	// running work remains intact for the successor.
	// A pending restart goes first; the handover is taken up after it.
	if !restartDeferred && r.state.IsHandoverStopRequested() {
		canceledDrained := r.recoverCanceledAttempts()
		r.processesMu.Lock()
		handoverReady := canceledDrained && len(r.launching) == 0 && len(r.preparations) == 0 && len(r.finalizingWorkdirs) == 0 && len(r.drainingCanceled) == 0
		r.processesMu.Unlock()
		if handoverReady {
			r.saveState()
			oplog.Log(oplog.OpQueueStop, oplog.WithDetail("handover stop command received"))
			fmt.Println("Handover stop received, exiting with pending and running jobs preserved...")
			r.closeStop()
			return nil
		}
		r.saveState()
		r.updateCurrentFile()
		return nil
	}

	// Refresh running jobs (check for completion). Supervision continues
	// while a restart waits for in-flight handoffs, launches or staging.
	r.refreshRunningJobs()

	// Save state after processing
	r.saveState()

	if restartDeferred {
		// No new preparation or start while the restart is pending, so the
		// in-flight work it waits for can only drain.
		r.updateCurrentFile()
		return nil
	}

	// Ordinary queue stop drains pending work; handover uses the distinct
	// condition above and deliberately does not share this pending-empty gate.
	if r.state.IsRegularStopRequested() && !r.state.IsHandoverStopRequested() && r.state.PendingEmpty() && r.state.RunningCount() == 0 {
		r.processesMu.Lock()
		finalizing := len(r.finalizingWorkdirs) > 0
		r.processesMu.Unlock()
		if finalizing {
			return nil
		}
		if r.PostJobManager != nil {
			r.PostJobManager.WaitForAll()
		}
		oplog.Log(oplog.OpQueueStop, oplog.WithDetail("stop command received"))
		fmt.Println("Stop command received, exiting...")
		r.closeStop()
		return nil
	}

	// Try to start next job
	r.tryStartNextJob()

	// Write current file
	r.updateCurrentFile()

	return nil
}

// restartWhenQuiescent re-execs the runner once no terminal handoff, launch,
// or byte-transferring preparation is in flight, and reports whether the
// restart is still deferred. Preparations are interrupted first: their
// attempts stay pending (never rejected), and a worker blocked only in a
// custody wait has touched nothing, so exec may abandon it.
func (r *Runner) restartWhenQuiescent() bool {
	r.interruptPreparations(errRunnerRestarting)
	// Hold the finalization lock through exec. A waiter that has not yet
	// entered finalization retains its Running entry for recovery. The
	// telemetry fence is taken first so exec never lands inside a sample
	// append or a completion publication.
	r.telemetryMu.Lock()
	r.processesMu.Lock()
	if len(r.finalizingWorkdirs) > 0 || len(r.launching) > 0 || len(r.drainingCanceled) > 0 || r.preparationWorkersBusy() {
		r.processesMu.Unlock()
		r.telemetryMu.Unlock()
		return true
	}
	r.saveState()
	r.stopHostSamplersLocked()
	// Replace the owned helper across exec; the new runner reacquires
	// protection from its persisted active attempts. Failed exec re-arms
	// the existing shares.
	r.sleepAssertions.stopHelper()
	oplog.Log("cmd.restart")
	exe, err := os.Executable()
	if err == nil {
		err = execKeepingRunnerLock(exe, os.Args, mergeEnvVars(os.Environ(), r.restartEnv))
	}
	r.processesMu.Unlock()
	r.telemetryMu.Unlock()
	r.restartRequested = false
	r.restartEnv = nil
	if err != nil {
		r.resumeHostSamplers()
		r.sleepAssertions.rearm()
		oplog.Log("cmd.restart.failed", oplog.WithError(err))
		slog.Error("runner re-exec failed; continuing supervision", "error", err)
	}
	return false
}

// closeStop ends the main loop exactly once, whether a signal or a drained
// stop command asks first.
func (r *Runner) closeStop() {
	r.stopOnce.Do(func() { close(r.stopCh) })
}

// tryStartNextJob runs one admission pass. Resource admission considers only
// pending attempts whose inputs are ready — attempts that need no
// preparation, or whose preparation finished — in queue order. Afterwards,
// later pending attempts are admitted into bounded input preparation, which
// holds no compute reservation, so a long transfer never keeps an unrelated
// eligible job waiting.
//
// A cordoned host admission policy is a drain, not a preemption: pending
// attempts are held before preparation and before ready -> running, while
// running attempts, in-flight staging and supervision continue untouched.
func (r *Runner) tryStartNextJob() {
	r.promoteDeferredAdds()
	if r.state.AdmissionCordonedValue() {
		for _, jobID := range r.state.PendingSnapshot() {
			r.state.SetPendingReason(jobID, hostAdmissionCordonedReason)
		}
		return
	}
	if r.state.PendingEmpty() {
		return
	}
	r.startNextReadyJob()
	r.admitPreparations()
}

// promoteDeferredAdds publishes the queued descriptor only after the old
// physical attempt has left Running. Until then the predecessor's job file and
// primary artifacts remain its own, including for restart recovery. The
// durable deferred entry is retained on every failed file/state write.
func (r *Runner) promoteDeferredAdds() {
	r.state.mu.Lock()
	defer r.state.mu.Unlock()
	for index := 0; index < len(r.state.DeferredOrder); {
		jobID := r.state.DeferredOrder[index]
		key := strconv.FormatInt(jobID, 10)
		job, ok := r.state.DeferredAdds[key]
		if !ok {
			index++
			continue
		}
		if _, occupied := r.state.Running[key]; occupied ||
			r.state.Current != nil && *r.state.Current == jobID {
			index++
			continue
		}
		if r.state.attemptCanceledLocked(jobID, job.RunID) {
			delete(r.state.DeferredAdds, key)
			r.state.DeferredOrder = slices.Delete(r.state.DeferredOrder, index, index+1)
			if err := r.state.saveLocked(r.stateFile, r.now()); err != nil {
				slog.Warn("save withdrawn deferred add", "job_id", jobID, "error", err)
			}
			continue
		}
		if err := ArchiveExistingFiles(r.logDir, jobID); err != nil {
			slog.Warn("archive prior attempt before successor", "job_id", jobID, "error", err)
			index++
			continue
		}
		if err := persistJobFile(filepath.Join(r.queueDir, fmt.Sprintf("job-%d.json", jobID)), &job); err != nil {
			slog.Warn("write deferred successor", "job_id", jobID, "error", err)
			index++
			continue
		}
		delete(r.state.DeferredAdds, key)
		r.state.DeferredOrder = slices.Delete(r.state.DeferredOrder, index, index+1)
		if r.state.PendingRuns == nil {
			r.state.PendingRuns = make(map[string]int64)
		}
		r.state.PendingRuns[key] = job.RunID
		delete(r.state.Rejected, key)
		retireUpdateAcknowledgmentsForJob(r.state, jobID, job.RunID)
		restoreMoveRecords := r.state.pruneSupersededMoveRecordsLocked(jobID, job.RunID)
		r.state.addPendingLocked(jobID)
		r.state.ResetHoldLocked(jobID)
		r.state.StopRequested = false
		if err := r.state.saveLocked(r.stateFile, r.now()); err != nil {
			// Preserve the original order and retry on a later tick. The
			// successor is not eligible without its durable state commit.
			restoreMoveRecords()
			r.state.removePendingLocked(jobID)
			r.state.DeferredAdds[key] = job
			r.state.DeferredOrder = slices.Insert(r.state.DeferredOrder, index, jobID)
			index++
			slog.Warn("save deferred successor promotion", "job_id", jobID, "error", err)
		}
	}
}

func (r *Runner) startNextReadyJob() {
	candidates := r.readyCandidates()
	if len(candidates) == 0 {
		return
	}

	// A benchmark head waits out every running job's warmup. Other jobs are
	// admitted during warmup only when their reservation fits the books;
	// tryMeasuredLoadAdmission, which trusts measured load, refuses until
	// warmup ends.
	if r.warmupActive() && r.annotateBenchmarkWarmupWait(candidates[0]) {
		return
	}

	if r.state.IsStopRequested() {
		return
	}

	headDecision, ok := r.evaluatePendingJob(candidates[0])
	if !ok {
		r.requeueUnreadablePending(candidates[0])
		return
	}
	if headDecision.benchmarkIdleReason != "" {
		r.markBenchmarkIdleWait(headDecision)
		if r.tryStartAfterGatedBenchmark(candidates[1:]) {
			r.saveState()
			return
		}
		r.saveState()
		return
	}

	r.applyPendingDecision(headDecision)
}

type pendingStartDecision struct {
	jobID               int64
	job                 *opsqueue.CommandJob
	rj                  *RunnerJob
	canStart            bool
	reason              string
	benchmarkIdleReason string
	resolvedGPUDevices  []string
	// allotment is the reservation granted by the admission decision;
	// zero means the default estimate.
	allotment int
}

func (r *Runner) evaluatePendingJob(jobID int64) (pendingStartDecision, bool) {
	job, err := r.candidateJob(jobID)
	if err != nil {
		return pendingStartDecision{}, false
	}
	return r.evaluateLoadedPendingJob(jobID, job), true
}

// evaluateLoadedPendingJob applies the resource and isolation gates to an
// attempt whose inputs are ready. It never waits: workdir custody is
// established by preparation; admission defers while publication or another
// launch still owns that working directory.
func (r *Runner) evaluateLoadedPendingJob(jobID int64, job *opsqueue.CommandJob) pendingStartDecision {
	rj := &RunnerJob{Data: job, ID: jobID}
	decision := pendingStartDecision{
		jobID: jobID,
		job:   job,
		rj:    rj,
	}
	if r.state.AdmissionCordonedValue() {
		decision.reason = hostAdmissionCordonedReason
		return decision
	}
	// A held move destination never goes ready -> running, even with staged
	// inputs, until its exact release is durably applied. The release lifts
	// only this gate: cordon (above) and operator stop stay independent.
	if reason := r.moveHoldGateReason(jobID, job); reason != "" {
		decision.reason = reason
		return decision
	}
	runDir := expandJobDir(job.Dir)
	if p := r.preparations[jobID]; p != nil && p.ready {
		runDir = p.inputs.runDir
	}
	if r.launchOwnsWorkdir(runDir) {
		decision.reason = "setup gate: another attempt is preparing the environment in " + runDir
		return decision
	}

	if r.PostJobManager != nil && r.postJobFinalizationPending(job) {
		decision.reason = "post-job gate: prior terminal attempt is still entering publication"
		return decision
	}

	// Unknown running isolation cannot authorize concurrent admission.
	exclusive, err := AnyRunningExclusive(r.state, r.queueDir)
	if err != nil {
		slog.Warn("running job isolation unknown; deferring admission", "job_id", jobID, "error", err)
		decision.reason = "isolation unknown: waiting for running job descriptors"
		return decision
	}
	if exclusive {
		decision.reason = "exclusive gate: waiting for another exclusive job to finish"
		return decision
	}

	runningCount := r.state.RunningCount()
	if HasExclusiveOrBenchmarkTag(rj) && runningCount > 0 {
		decision.reason = fmt.Sprintf("exclusive gate: waiting for %d running job(s) to finish", runningCount)
		if HasBenchmarkTag(rj) {
			decision.reason = fmt.Sprintf("benchmark gate: waiting for %d running job(s) to finish", runningCount)
		}
		return decision
	}

	// Benchmark: wait for system idle.
	if HasBenchmarkTag(rj) {
		reason := r.benchCfg.SystemIdleCheck()
		if reason != "" {
			decision.reason = "benchmark gate: " + reason
			decision.benchmarkIdleReason = reason
			return decision
		}
	}

	// Check CPU capacity.
	if runningCount > 0 {
		currentAllotment := r.state.TotalAllotment()
		nextAllotment := r.jobAllotment(job)
		if currentAllotment+nextAllotment > r.cpuConfig.HostUtilizationTarget {
			// Idle running jobs hold their decayed reservations
			// indefinitely, so floor-saturated books (three 10% floors plus
			// a default estimate, for example) would wedge the queue while
			// the host is measured-idle. A default-estimated candidate may
			// start at the largest reservation the books afford; explicit
			// percent and core-reserve declarations are never reduced.
			// Post-warmup observation refines the granted reservation, and
			// the host load gate still caps real overload.
			admitted := false
			if (job.CPU == nil || *job.CPU <= 0) && job.CPUReserveCores <= 0 {
				admitted = r.tryMeasuredLoadAdmission(&decision, currentAllotment, nextAllotment)
			}
			if !admitted {
				decision.reason = fmt.Sprintf("cpu gate: %d%% + %d%% > %d%% target", currentAllotment, nextAllotment, r.cpuConfig.HostUtilizationTarget)
				return decision
			}
		}
	}

	// Host-wide measured load gate. Independent of weft's allotment
	// bookkeeping; catches overload from non-weft users on shared hosts,
	// BLAS/OMP overdraft beyond declared cores, and any other source of
	// load the per-job CPU allotment system has no visibility into.
	if r.cpuConfig.HostLoadCeiling > 0 && r.cpuCount > 0 {
		loadPct := int((hostLoadAvg1() * 100.0) / float64(r.cpuCount))
		if loadPct >= r.cpuConfig.HostLoadCeiling {
			decision.reason = fmt.Sprintf("host load gate: %d%% >= %d%% ceiling (1-min loadavg / %d cores)", loadPct, r.cpuConfig.HostLoadCeiling, r.cpuCount)
			return decision
		}
	}

	if ramDecision := r.evaluateRAMAdmission(job); !ramDecision.Admit {
		decision.reason = fmt.Sprintf(
			"ram gate: projected %.1f GiB > %.1f GiB target",
			float64(ramDecision.ProjectedUsedKB)/(1024*1024),
			float64(ramDecision.CapacityKB)/(1024*1024),
		)
		return decision
	}

	// Refresh actual GPU memory snapshot before GPU checks (only for GPU jobs).
	jobHasGPU := job.GPUClass != "" || len(GetJobGPUDevices(job)) > 0
	if jobHasGPU {
		if r.gpuInv == nil {
			decision.reason = "gpu gate: inventory unavailable"
			return decision
		}
		r.gpuInv.RefreshDeviceMemSnapshot()
	}

	// Check GPU capacity and resolve devices.
	var resolvedGPUDevices []string
	if jobHasGPU {
		var canStart bool
		var gpuReason string
		canStart, resolvedGPUDevices, gpuReason = r.gpuInv.CanStartGPUJobWithReason(r.state, rj)
		if !canStart {
			if gpuReason == "" {
				gpuReason = "gpu gate: waiting for requested GPU capacity"
			} else {
				gpuReason = "gpu gate: " + gpuReason
			}
			decision.reason = gpuReason
			return decision
		}
	}

	// Auto-assign GPU on hosts with GPUs when the job has no GPU constraints.
	// Without this, CUDA defaults to GPU 0, causing OOM when GPU 0 is loaded.
	if !jobHasGPU && r.gpuInv != nil && len(r.gpuInv.Devices) > 0 {
		r.gpuInv.RefreshDeviceMemSnapshot()
		if device := r.gpuInv.PickLeastLoadedGPU(r.state); device != "" {
			resolvedGPUDevices = []string{device}
		}
	}

	decision.canStart = true
	decision.resolvedGPUDevices = resolvedGPUDevices
	return decision
}

// tryMeasuredLoadAdmission admits a default-estimated candidate that the
// allotment books cannot fit: it starts at the largest reservation the
// books afford (never below MinAllotment) and only when measured 1-minute
// host load is under the utilization target. On success it records the
// granted reservation on the decision.
func (r *Runner) tryMeasuredLoadAdmission(decision *pendingStartDecision, currentAllotment, nextAllotment int) bool {
	if r.cpuConfig.HostLoadCeiling <= 0 || r.cpuCount <= 0 {
		return false
	}
	// A warming job's load is not yet reflected in the one-minute average,
	// so measured load cannot justify shrinking a reservation until warmup
	// ends.
	if r.warmupActive() {
		return false
	}
	loadPct := int((hostLoadAvg1() * 100.0) / float64(r.cpuCount))
	if loadPct >= r.cpuConfig.HostUtilizationTarget {
		return false
	}
	headroom := r.cpuConfig.HostUtilizationTarget - currentAllotment
	if headroom < r.cpuConfig.MinAllotment {
		return false
	}
	granted := min(nextAllotment, headroom)
	decision.allotment = granted
	oplog.LogJob("job.measured_load_admission", decision.jobID, "", oplog.WithDetailf("books=%d+%d target=%d load=%d%% granted=%d", currentAllotment, nextAllotment, r.cpuConfig.HostUtilizationTarget, loadPct, granted))
	return true
}

// requeueUnreadablePending moves a pending job whose queue descriptor cannot
// be read to the back of the queue with the read error as its gate reason.
func (r *Runner) requeueUnreadablePending(jobID int64) {
	_, err := ReadJobFile(r.queueDir, jobID)
	if err == nil {
		return
	}
	fmt.Fprintf(os.Stderr, "Job %s: cannot read job file: %v\n", ids.FormatJobID(jobID), err)
	if r.state.RequeuePendingWithReason(jobID, fmt.Sprintf("missing queue payload: %v", err)) {
		r.saveState()
	}
}

func (r *Runner) applyPendingDecision(decision pendingStartDecision) {
	jobID := decision.jobID
	rj := decision.rj

	if !decision.canStart {
		if r.state.RequeuePendingWithReason(jobID, decision.reason) {
			r.saveState()
		}
		return
	}

	// Benchmark: confirm consecutive idle samples before starting.
	if HasBenchmarkTag(rj) {
		r.benchmarkIdleCount++
		if r.benchmarkIdleCount < r.benchCfg.IdleSamples {
			if r.state.RequeuePendingWithReason(jobID, fmt.Sprintf("benchmark gate: confirming idle (%d/%d)", r.benchmarkIdleCount, r.benchCfg.IdleSamples)) {
				r.saveState()
			}
			return
		}
		oplog.LogJob("benchmark.idle_confirmed", jobID, "", oplog.WithDetailf("samples=%d", r.benchmarkIdleCount))
		r.benchmarkIdleCount = 0
		r.benchmarkLastReason = ""
	}

	r.startPendingJob(decision)
}

// waitForPostJobCustody drains prior post-job work before a start: everything
// for a benchmark, otherwise just the job's workdir. It returns the workdir
// admission refusal, if any — including for benchmarks, whose barrier drains
// active workers but not parked custody or unknown ownership. It blocks, so
// only preparation workers call it, never the scheduler tick.
func (r *Runner) waitForPostJobCustody(rj *RunnerJob, dir string) error {
	if HasBenchmarkTag(rj) {
		r.PostJobManager.WaitForAll()
	}
	return r.PostJobManager.WaitForWorkdir(ExpandTilde(dir))
}

// postJobCustodyGateReason renders a workdir admission refusal as a pending
// gate reason so the operator-actionable blocker is visible while the job
// stays queued.
func postJobCustodyGateReason(err error) string {
	return postJobCustodyGatePrefix + err.Error()
}

const postJobCustodyGatePrefix = "post-job custody gate: "

func (r *Runner) markBenchmarkIdleWait(decision pendingStartDecision) {
	reason := decision.benchmarkIdleReason
	if reason != r.benchmarkLastReason {
		oplog.LogJob("benchmark.waiting", decision.jobID, "", oplog.WithDetail(reason))
		r.benchmarkLastReason = reason
	}
	r.benchmarkIdleCount = 0
	r.state.SetPendingReason(decision.jobID, decision.reason)
}

// tryStartAfterGatedBenchmark scans later ready candidates past an
// idle-gated benchmark head. The bypass skips the benchmark barrier but not
// custody: a candidate is ready only after its own preparation established
// workdir custody (draining workers does not resolve parked custody or
// unknown ownership), so a refused candidate stays pending with the reason.
func (r *Runner) tryStartAfterGatedBenchmark(candidateIDs []int64) bool {
	for _, jobID := range candidateIDs {
		job, err := r.candidateJob(jobID)
		if err != nil {
			continue
		}
		if HasBenchmarkTag(&RunnerJob{Data: job, ID: jobID}) {
			continue
		}
		decision := r.evaluateLoadedPendingJob(jobID, job)
		if !decision.canStart {
			continue
		}
		if depResult := checkJobDependencies(decision.job, r.logDir); depResult.Result != DepOK {
			continue
		}
		r.startPendingJob(decision)
		return true
	}
	return false
}

// startPendingJob reserves capacity for an admitted pending attempt on the
// scheduler loop and hands setup and process start to a launch goroutine.
// The inputs come from the attempt's finished preparation; an attempt that
// needed none (nothing to transfer and no publication custody to wait for)
// runs its local preflight here.
func (r *Runner) startPendingJob(decision pendingStartDecision) {
	jobID := decision.jobID
	job := decision.job
	paths := NewJobPaths(r.logDir, jobID)
	var (
		inputs    preparedInputs
		stagedFor time.Duration
		token     int64
	)
	if p := r.preparations[jobID]; p != nil {
		if !p.ready || p.fenced {
			return
		}
		inputs, stagedFor, token = p.inputs, p.stagedFor, p.token
	} else {
		if r.needsPreparation(job) {
			// Inputs are not ready; the preparation pass admits it.
			return
		}
		switch r.screenStart(jobID, job) {
		case screenWait:
			r.state.RequeuePendingWithReason(jobID, dependencyGateReason)
			r.saveState()
			return
		case screenClosed:
			r.saveState()
			return
		}
		if err := ArchiveExistingFiles(r.logDir, jobID); err != nil {
			slog.Warn("archive prior attempt artifacts", "component", "runner", "job_id", jobID, "error", err)
		}
		var failure *stageFailure
		stagingStarted := time.Now()
		inputs, failure = r.prepareAttemptInputsBounded(context.Background(), jobID, job)
		if failure == nil {
			failure = r.commitPreparedInputs(job, inputs)
		}
		if failure != nil {
			if r.applyStageFailure(job, paths, failure, stagingEvidence{bytes: inputs.stagedBytes, duration: inputs.needStagingFor}) == errRequeue {
				r.state.RequeuePendingWithReason(jobID, retryableStagingReason(failure))
			}
			r.saveState()
			return
		}
		stagedFor = time.Since(stagingStarted)
	}

	if requested := requestedGPUCount(job); requested > 1 && len(decision.resolvedGPUDevices) < requested {
		r.dropPreparation(jobID)
		detail := fmt.Sprintf("gpu_count_preflight_failed: requested=%d visible=%d", requested, len(decision.resolvedGPUDevices))
		_ = r.rejectPreflight(job, paths, db.FailureReasonGPUCountPreflightFailed, detail)
		return
	}

	slog.Info("job starting", "component", "runner", "job_id", jobID, "running_count", r.state.RunningCount(), "gpu_class", job.GPUClass, "resolved_gpu", decision.resolvedGPUDevices)
	launch := r.reserveAttempt(jobID, job, inputs, decision.resolvedGPUDevices, decision.allotment, stagedFor, func(rs RunningJobState) bool {
		return r.state.AdmitRunningAttempt(jobID, token, rs)
	})
	if launch == nil {
		// A command withdrew the attempt between collection and admission;
		// the next collection pass fences any preparation that remains.
		slog.Warn("job admission withdrawn before reservation", "component", "runner", "job_id", jobID)
		return
	}
	if p := r.preparations[jobID]; p != nil {
		// AdmitRunningAttempt consumed the preparation record with the
		// reservation; the staged inputs now belong to the launch.
		p.cancel(nil)
		delete(r.preparations, jobID)
	}
	r.launchWG.Add(1)
	go func() {
		defer r.launchWG.Done()
		if err := r.runLaunch(launch); err != nil {
			fmt.Fprintf(os.Stderr, "Job %s: start failed: %v\n", ids.FormatJobID(jobID), err)
			return
		}
		slog.Info("job started successfully", "component", "runner", "job_id", jobID)
	}()
}

var errRequeue = fmt.Errorf("requeue")

// RetryablePreflightError marks an infrastructure failure that happened before
// the user command started and can be retried against the same accepted job.
type RetryablePreflightError struct {
	err error
}

func (e *RetryablePreflightError) Error() string {
	return e.err.Error()
}

func (e *RetryablePreflightError) Unwrap() error {
	return e.err
}

// MarkRetryablePreflight preserves an accepted job when source acquisition
// fails transiently instead of recording a terminal preflight rejection.
func MarkRetryablePreflight(err error) error {
	if err == nil {
		return nil
	}
	return &RetryablePreflightError{err: err}
}

func isRetryablePreflight(err error) bool {
	var target *RetryablePreflightError
	return errors.As(err, &target)
}

// annotateBenchmarkWarmupWait records the warmup wait on a benchmark head
// and reports whether the head is one.
func (r *Runner) annotateBenchmarkWarmupWait(jobID int64) bool {
	job, err := r.candidateJob(jobID)
	if err != nil || !HasBenchmarkTag(&RunnerJob{Data: job, ID: jobID}) {
		return false
	}
	r.state.SetPendingReason(jobID, "benchmark gate: waiting for propitious conditions (runner warmup)")
	r.saveState()
	return true
}

type processDeadlineState struct {
	mu            sync.Mutex
	timer         *time.Timer
	processExited bool
	timedOut      bool
}

func (s *processDeadlineState) start(timeout time.Duration, onTimeout func()) {
	s.timer = time.AfterFunc(timeout, func() {
		s.mu.Lock()
		if s.processExited {
			s.mu.Unlock()
			return
		}
		s.timedOut = true
		s.mu.Unlock()
		onTimeout()
	})
}

func (s *processDeadlineState) finish() bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	s.processExited = true
	timedOut := s.timedOut
	if s.timer != nil {
		s.timer.Stop()
	}
	s.mu.Unlock()
	return timedOut
}

// startScreen is the outcome of an attempt's cheap pre-start checks.
type startScreen int

const (
	// screenProceed: the attempt may prepare and start.
	screenProceed startScreen = iota
	// screenWait: dependencies are not yet satisfied; the attempt stays
	// pending.
	screenWait
	// screenClosed: the attempt was skipped, was already complete, or has no
	// command; it has been removed from Pending.
	screenClosed
)

const dependencyGateReason = "dependency gate: waiting for dependencies"

// moveHoldGateReason returns the visible gate reason while the exact attempt
// is held for an automatic move, or "". The durable runner-state record is
// authoritative; the descriptor field keeps the hold if that record's commit
// was lost after the job file was written.
func (r *Runner) moveHoldGateReason(jobID int64, job *opsqueue.CommandJob) string {
	if job == nil {
		return ""
	}
	if intent, held := r.state.MoveHold(jobID, job.RunID, job.HeldForMoveIntentID); held {
		return moveHoldReason(intent)
	}
	return ""
}

// screenStart applies the checks every start path runs before staging any
// input: an empty command or an already-complete job closes the pending
// entry, a failed dependency records the skip, and unmet dependencies wait.
func (r *Runner) screenStart(jobID int64, job *opsqueue.CommandJob) startScreen {
	// A held move destination is queue-accepted only: no preparation, setup
	// or execution, and none of the closures below, until its exact release.
	// Like a held queued update it waits at this screen, which every
	// preparation and inline start path runs first.
	if r.moveHoldGateReason(jobID, job) != "" {
		return screenWait
	}
	if job.Cmd == "" {
		fmt.Printf("Job %s: no command found, skipping\n", ids.FormatJobID(jobID))
		r.state.RemovePending(jobID)
		return screenClosed
	}

	// Check if already completed or running
	if JobCompleted(r.logDir, jobID) {
		fmt.Printf("Job %s: already completed, skipping\n", ids.FormatJobID(jobID))
		removeJobFile(r.queueDir, jobID)
		r.state.RemovePending(jobID)
		return screenClosed
	}

	// Check dependencies
	depResult := checkJobDependencies(job, r.logDir)
	switch depResult.Result {
	case DepWaiting:
		return screenWait
	case DepFailed:
		oplog.LogJob("job.skipped", jobID, "", oplog.WithDetailf("dependency %s failed", depResult.FailedDep))
		fmt.Printf("Job %s: skipped, dependency %s failed\n", ids.FormatJobID(jobID), depResult.FailedDep)
		paths := NewJobPaths(r.logDir, jobID)
		os.WriteFile(paths.Log, []byte(fmt.Sprintf("SKIPPED: dependency %s failed\n", depResult.FailedDep)), 0644)
		os.WriteFile(paths.Status, []byte("1\n"), 0644)
		removeJobFile(r.queueDir, jobID)
		r.state.RemovePending(jobID)
		return screenClosed
	}
	return screenProceed
}

// attemptLaunch is one reserved attempt handed to its launch phase.
type attemptLaunch struct {
	ctx        context.Context
	cancel     context.CancelFunc
	jobID      int64
	job        *opsqueue.CommandJob
	paths      JobPaths
	inputs     preparedInputs
	workKey    string
	gpuDevices []string
	// startTime is the attempt's start clock (meta start_time and the
	// running entry's StartedAt), stamped at reservation after inputs were
	// staged and before setup.
	startTime int64
	// wallStartedAt anchors the job wall-time budget, which begins after
	// input staging and resource admission.
	wallStartedAt time.Time
}

// reserveAttempt publishes the running reservation for an attempt whose
// inputs are staged. admit installs the entry atomically (for queue starts it
// also removes the pending entry and the preparation record). The attempt is
// registered as launching before the entry becomes visible, so supervision
// never mistakes a reserved attempt still in setup for an orphan. It returns
// nil, reserving nothing, when admit refuses.
func (r *Runner) reserveAttempt(jobID int64, job *opsqueue.CommandJob, inputs preparedInputs, gpuDevices []string, allotment int, stagedFor time.Duration, admit func(RunningJobState) bool) *attemptLaunch {
	jobIDStr := strconv.FormatInt(jobID, 10)
	startTime := r.now().Unix()
	if allotment <= 0 {
		allotment = r.jobAllotment(job)
	}
	telemetryPolicy := TelemetryPolicyForJob(job)
	rs := RunningJobState{
		RunID:                    job.RunID,
		StartedAt:                startTime,
		WarmupUntil:              startTime + int64(r.cpuConfig.WarmupDuration),
		LocalAllotment:           allotment,
		StagingBytes:             inputs.stagedBytes,
		StagingDuration:          inputs.needStagingFor.Milliseconds(),
		StagingOutcome:           "success",
		Samples:                  []int{},
		GPUDevices:               gpuDevices,
		GPUMemGB:                 GetJobGPUMem(job, DefaultGPUMemGB),
		RAMReservationKB:         job.RAMReservationKB,
		DiskPath:                 inputs.runDir,
		OutputDirs:               job.OutputDirs,
		TelemetryIntervalSeconds: int64(telemetryPolicy.Interval / time.Second),
		TelemetryAdvancedGPU:     telemetryPolicy.CollectAdvancedGPU,
		HostTelemetryEnabled:     telemetryPolicy.CollectHost && r.telemetryConfig.Enabled,
	}
	launchCtx, launchCancel := context.WithCancel(context.Background())
	launch := &attemptLaunch{
		ctx: launchCtx, cancel: launchCancel,
		jobID:         jobID,
		job:           job,
		paths:         NewJobPaths(r.logDir, jobID),
		inputs:        inputs,
		workKey:       filepath.Clean(inputs.runDir),
		gpuDevices:    gpuDevices,
		startTime:     startTime,
		wallStartedAt: time.Now(),
	}
	r.processesMu.Lock()
	r.launching[jobIDStr] = launch
	r.processesMu.Unlock()
	if !admit(rs) {
		r.endLaunch(launch)
		return nil
	}
	r.saveState()
	return launch
}

// endLaunch removes this exact launch from the launching set. A later launch
// of the same job ID is never cleared by an older one.
func (r *Runner) endLaunch(launch *attemptLaunch) {
	launch.cancel()
	jobIDStr := strconv.FormatInt(launch.jobID, 10)
	r.processesMu.Lock()
	if r.launching[jobIDStr] == launch {
		delete(r.launching, jobIDStr)
	}
	r.processesMu.Unlock()
	r.wakeScheduler()
}

// launchInProgress reports whether jobID's reserved attempt is still in its
// launch phase (setup or process start).
func (r *Runner) launchInProgress(jobIDStr string) bool {
	r.processesMu.Lock()
	defer r.processesMu.Unlock()
	_, ok := r.launching[jobIDStr]
	return ok
}

// launchOwnsWorkdir keeps environment mutation and process start serialized
// for one directory without blocking admission in unrelated directories.
func (r *Runner) launchOwnsWorkdir(runDir string) bool {
	key := filepath.Clean(runDir)
	r.processesMu.Lock()
	defer r.processesMu.Unlock()
	for _, launch := range r.launching {
		if launch.workKey == key {
			return true
		}
	}
	return false
}

// runLaunch performs a reserved attempt's launch phase: metadata, log
// header, start hook, environment and setup, then the user command and its
// waiter. It runs the synchronous environment setup, so the queue loop calls
// it on a launch goroutine. A known setup failure releases the reservation;
// unknown physical stop retains the launch and its workdir ownership.
func (r *Runner) runLaunch(l *attemptLaunch) (launchErr error) {
	defer func() {
		if !errors.Is(launchErr, ErrPhysicalStopUnknown) {
			r.endLaunch(l)
		}
	}()
	jobID := l.jobID
	jobIDStr := strconv.FormatInt(jobID, 10)
	job := l.job
	command := job.Cmd
	paths := l.paths
	expandedDir := l.inputs.runDir
	sourceExecution := l.inputs.sourceExecution
	artifactNeedsStaged := l.inputs.artifactNeedsStaged
	payloadDir := l.inputs.payloadDir
	gpuDevices := l.gpuDevices
	startTime := l.startTime
	wallStartedAt := l.wallStartedAt
	rj := &RunnerJob{Data: job, ID: jobID}

	oplog.LogJob(oplog.OpJobStart, jobID, "", oplog.WithDetailf("cmd=%s", command))
	fmt.Printf("==========================================\n")
	fmt.Printf("Starting job %s\n", ids.FormatJobID(jobID))
	fmt.Printf("  Working dir: %s\n", job.Dir)
	fmt.Printf("  Command: %s\n", command)
	if job.Desc != "" {
		fmt.Printf("  Description: %s\n", job.Desc)
	}
	fmt.Printf("  Log: %s\n", paths.Log)
	fmt.Printf("==========================================\n")

	// Write metadata
	WriteMetaFile(paths, jobID, job.RunID, job.Dir, command, job.Desc, startTime, job.SourceSHA, sourceExecution)

	// Write log header
	WriteLogHeader(paths, jobID, job.Dir, command, job.SourceSHA)

	// Persist declarations before execution so publication survives losing
	// the process waiter during a runner restart.
	if err := RecordDeclaredArtifacts(jobID, job.Produces, job.Outputs); err != nil {
		slog.Warn("failed to pre-register declared artifacts",
			"component", "runner", "job_id", jobID, "error", err)
		WriteManifestErrorFile(paths, "pre-register: "+err.Error())
	}

	// Call OnJobStart hook (best-effort)
	if r.OnJobStart != nil {
		if stopFn := r.OnJobStart(jobID, job.RunID, paths.Log); stopFn != nil {
			r.processesMu.Lock()
			r.hookStopFuncs[jobIDStr] = stopFn
			r.processesMu.Unlock()
		}
	}

	// Write gpu_devices to meta file so sync can discover them
	if len(gpuDevices) > 0 {
		if f, err := os.OpenFile(paths.Meta, os.O_APPEND|os.O_WRONLY, 0644); err == nil {
			fmt.Fprintf(f, "gpu_devices=%s\n", strings.Join(gpuDevices, ","))
			f.Close()
		}
	}

	// From here the attempt is active: hold a Darwin idle-sleep assertion
	// across the setup phase (direnv/env build, setup command) and the user
	// command, so host idle sleep cannot suspend a CPU-bound job (wj19570,
	// wj19397). A failed acquisition is a diagnostic in the job log, never a
	// start failure: the attempt proceeds without protection and says so.
	// The share is released by finishFailedSetup on every setup-failure path
	// below, and by waitForJob once this attempt reaches its end.
	sleepAssertion := r.sleepAssertions.acquire(jobID, paths.Log)

	// Build environment
	var envVars []string

	// Load dotenv files from working directory
	if expandedDir != "" {
		dotenvVars, _ := LoadDotenvFiles(expandedDir)
		envVars = append(envVars, dotenvVars...)
	}

	setupCmd := ResolveSetupCommand(job.SetupPolicy, expandedDir)
	if setupCmd == "uv sync" {
		scriptMeta, _ := dataloc.ScanScriptMeta(expandedDir, command)
		if reason := SetupSkipReason(setupCmd, expandedDir, command, scriptMeta); reason != "" {
			slog.Info("skipping project uv sync",
				"component", "runner", "job_id", jobID, "reason", reason)
			appendSetupLog(paths.Log, []byte("weft: skipping project uv sync: "+reason+"\n"))
			setupCmd = ""
		}
	}
	if setupCmd == direnvSetupCommand {
		timeout, wallLimited, expired := boundedPhaseTimeout(r.setupTimeout, inventory.DefaultSetupTimeout, wallStartedAt, time.Duration(job.WallTimeSeconds)*time.Second)
		if expired {
			ei := ExitInfo{ExitCode: 124}
			appendSetupLog(paths.Log, []byte("weft: job wall time exceeded before direnv setup\n"))
			WriteStatusFile(paths, ei)
			r.finishFailedSetup(jobID, paths, ei, startTime, FailureReasonWallTimeout, sleepAssertion)
			return fmt.Errorf("job wall time exceeded before direnv setup")
		}
		resolvedEnv, ei, err := resolveDirenvEnv(l.ctx, expandedDir, envVars, paths.Log, timeout, nil)
		if err != nil {
			if errors.Is(err, ErrPhysicalStopUnknown) {
				return err
			}
			WriteStatusFile(paths, ei)
			reason := ""
			if wallLimited && ei.ExitCode == 124 {
				reason = FailureReasonWallTimeout
			}
			r.finishFailedSetup(jobID, paths, ei, startTime, reason, sleepAssertion)
			return fmt.Errorf("prepare .envrc environment: %w", err)
		}
		envVars = resolvedEnv
		setupCmd = ""
	}
	if setupCmd == "" {
		WarnIfWorkdirMissingEnv(expandedDir, jobID, paths.Log)
	}

	// Apply job env vars (override dotenv)
	envVars = append(envVars, job.Env...)
	envVars = artifacts.MergeEnvVars(envVars, jobID)
	if payloadDir != "" {
		envVars = append(envVars, "WEFT_PAYLOAD_DIR="+payloadDir)
	}
	if artifactNeedsStaged {
		envVars = append(envVars, "WEFT_ARTIFACT_NEEDS_STAGED=1")
	}

	// Inject resolved GPU device
	if len(gpuDevices) > 0 && job.GPUClass != "" {
		cudaEnv := FormatGPUDeviceEnv(gpuDevices)
		envVars = append(envVars, cudaEnv)
	}
	envVars = append(envVars, WeftGPUShapeEnv(job, gpuDevices)...)
	if job.GPUCapacityGB != nil && *job.GPUCapacityGB > 0 && len(gpuDevices) > 0 {
		envVars = append(envVars, "WEFT_GPU_CAPACITY_ADMITTED=1")
	}

	// Setup is part of the active attempt: the running reservation was
	// published by reserveAttempt before this phase, so status transports do
	// not keep reporting the old pending snapshot for the duration of a slow
	// environment build.

	// Run environment setup as a separate phase. Use expandedDir, not
	// job.Dir: in R2-isolated mode the latter still points at the
	// user-facing dir while the extracted sources live under expandedDir.
	if setupCmd != "" {
		timeout, wallLimited, expired := boundedPhaseTimeout(r.setupTimeout, inventory.DefaultSetupTimeout, wallStartedAt, time.Duration(job.WallTimeSeconds)*time.Second)
		if expired {
			ei := ExitInfo{ExitCode: 124}
			appendSetupLog(paths.Log, []byte("weft: job wall time exceeded before setup\n"))
			WriteStatusFile(paths, ei)
			r.finishFailedSetup(jobID, paths, ei, startTime, FailureReasonWallTimeout, sleepAssertion)
			return fmt.Errorf("job wall time exceeded before setup")
		}
		ei, setupErr := runSetupCommandContext(l.ctx, setupCmd, jobID, expandedDir, envVars, paths, timeout, 0, nil, nil, command)
		if setupErr != nil {
			if errors.Is(setupErr, ErrPhysicalStopUnknown) {
				return setupErr
			}
			reason := ""
			if wallLimited && ei.ExitCode == 124 {
				reason = FailureReasonWallTimeout
			}
			r.finishFailedSetup(jobID, paths, ei, startTime, reason, sleepAssertion)
			return setupErr
		}
		if setupCmd == "uv sync" {
			collectAndWriteUVManifest(jobID, expandedDir, filepath.Dir(paths.Log), envVars)
		}
	}

	envTimeout, envWallLimited, envExpired := boundedPhaseTimeout(r.setupTimeout, inventory.DefaultSetupTimeout, wallStartedAt, time.Duration(job.WallTimeSeconds)*time.Second)
	if envExpired {
		r.finishFailedSetup(jobID, paths, ExitInfo{ExitCode: 124}, startTime, FailureReasonWallTimeout, sleepAssertion)
		return context.DeadlineExceeded
	}
	envCtx, finishEnv := WithPhaseLimits(l.ctx, envTimeout, nil)
	preparedEnv, envErr := applyUVRunEnvAdditions(envCtx, expandedDir, setupCmd, envVars, jobID, paths.Log, command)
	var envExit ExitInfo
	if envCtx.Err() != nil {
		envExit, _ = phaseExit(envCtx)
	} else {
		envExit.ExitCode = 1
	}
	finishEnv()
	if envErr != nil {
		if errors.Is(envErr, ErrPhysicalStopUnknown) {
			return envErr
		}
		reason := FailureReasonError
		if envWallLimited && envExit.ExitCode == 124 {
			reason = FailureReasonWallTimeout
		}
		r.finishFailedSetup(jobID, paths, envExit, startTime, reason, sleepAssertion)
		return envErr
	}
	envVars = preparedEnv
	if job.WallTimeSeconds > 0 && time.Since(wallStartedAt) >= time.Duration(job.WallTimeSeconds)*time.Second {
		ei := ExitInfo{ExitCode: 124}
		appendSetupLog(paths.Log, []byte("weft: job wall time exceeded before command start\n"))
		WriteStatusFile(paths, ei)
		r.finishFailedSetup(jobID, paths, ei, startTime, FailureReasonWallTimeout, sleepAssertion)
		return fmt.Errorf("job wall time exceeded before command start")
	}
	if l.ctx.Err() != nil || r.state.AttemptCanceled(jobID, job.RunID) {
		ei := ExitInfo{ExitCode: 143}
		WriteKillReasonFile(paths, KillReasonCancelAttempt)
		WriteStatusFile(paths, ei)
		r.finishFailedSetup(jobID, paths, ei, startTime, FailureReasonError, sleepAssertion)
		return fmt.Errorf("attempt %d canceled before process start", job.RunID)
	}
	appendSetupLog(paths.Log, []byte("weft: command starting\n"))

	// Wrap the command so bash writes the exit code and log footer even if
	// the Go runner crashes mid-job (e.g., during a runner restart).
	wrappedCommand := WrapCommandWithExitCapture(command, paths.Status)

	// Start the process. Use expandedDir, not job.Dir: in R2-isolated mode
	// job.Dir is the user-facing path but the runtime sources are under
	// expandedDir. In normal mode expandedDir is just job.Dir with ~/
	// expanded, so the call is equivalent.
	slog.Debug("launching process", "component", "runner", "job_id", jobID)
	proc, err := startProcessWithLimits(wrappedCommand, expandedDir, envVars, paths.Log, r.withLimitsExecutable())
	if err != nil {
		oplog.LogJob(oplog.OpJobStartFailed, jobID, "", oplog.WithError(err))
		slog.Warn("job start failed", "component", "runner", "job_id", jobID, "error", err)
		// The attempt is finished, not abandoned: without a completion record
		// the submitter sees a queued job whose attempt never started, and
		// the start is retried against the same failing state.
		appendSetupLog(paths.Log, []byte(fmt.Sprintf("weft: start_process: %v\n", err)))
		ei := ExitInfo{ExitCode: 1}
		WriteStatusFile(paths, ei)
		r.finishFailedSetup(jobID, paths, ei, startTime, FailureReasonError, sleepAssertion)
		return fmt.Errorf("start process: %w", err)
	}
	// Register the waiter before exposing PID evidence to recovery. The
	// launch ends in the same critical section, so supervision always finds
	// either the launch or the waiter for this reservation.
	proc.waitOwned.Store(true)
	r.processesMu.Lock()
	r.processes[jobIDStr] = proc
	if r.launching[jobIDStr] == l {
		delete(r.launching, jobIDStr)
	}
	r.processesMu.Unlock()
	if l.ctx.Err() != nil || r.state.AttemptCanceled(jobID, job.RunID) {
		proc.cancelRequested.Store(true)
		WriteKillReasonFile(paths, KillReasonCancelAttempt)
		_ = proc.Signal(syscall.SIGKILL)
	}

	// Write PID/PGID files
	slog.Debug("started process, writing PID files", "component", "runner", "job_id", jobID, "pid", proc.PID)
	proc.WritePIDFiles(paths)
	if rs, ok := r.state.GetRunning(jobIDStr); ok && rs.HostTelemetryEnabled {
		started := time.Now()
		rs.HostTelemetryStartedAtNano = started.UnixNano()
		if r.state.UpdateRunningAttempt(jobIDStr, rs, rs) {
			r.saveState()
			r.startRunningHostSampler(jobIDStr, rs, paths, proc.PID, proc.PGID, started)
		}
	}

	deadlineState := &processDeadlineState{}
	if job.WallTimeSeconds > 0 {
		remaining := time.Duration(job.WallTimeSeconds)*time.Second - time.Since(wallStartedAt)
		deadlineState.start(remaining, func() {
			slog.Warn("wall-time reached, sending SIGTERM", "component", "runner", "job_id", jobID, "wall_time_seconds", job.WallTimeSeconds, "pgid", proc.PGID)
			KillProcessGroupWithGrace(proc.PGID, DefaultKillGrace, paths, "")
		})
	}

	// Start wait goroutine. Pass the resolved working dir (possibly the
	// per-job R2-isolated source dir) so output discovery and per-job
	// cleanup operate on the directory where the job actually ran. The
	// waiter also inherits this attempt's idle-sleep assertion and releases
	// it on every terminal path.
	go r.waitForJob(jobID, proc, paths, startTime, rj, expandedDir, deadlineState, sleepAssertion)

	if r.telemetryConfig.Enabled {
		// The waiter is already running; a short job may publish completion
		// first, after which this immediate sample must not append.
		r.appendAttemptSample(jobIDStr, RunningJobState{RunID: job.RunID, StartedAt: startTime}, paths, func(rs *RunningJobState) bool {
			SampleJob(proc.PID, proc.PGID, r.cpuCount, paths, rs, "multi")
			return true
		})
	}

	return nil
}

func (r *Runner) evaluateRAMAdmission(job *opsqueue.CommandJob) RAMAdmissionDecision {
	totalKB, usedKB, _ := r.hostMemoryStats()
	running := make([]RAMCommitment, 0, r.state.RunningCount())
	for jobID, state := range r.state.RunningSnapshot() {
		reservationKB := state.RAMReservationKB
		if reservationKB == 0 {
			if queued, err := ReadJobFile(r.queueDir, mustParseInt64(jobID)); err == nil {
				reservationKB = queued.RAMReservationKB
			}
		}
		currentRSSKB := state.FinalRSSKB
		paths := NewJobPaths(r.logDir, mustParseInt64(jobID))
		if pid, ok := ReadPIDFile(paths.PID); ok {
			currentRSSKB = r.processRSSKB(pid)
		}
		running = append(running, RAMCommitment{
			ReservationKB: reservationKB,
			CurrentRSSKB:  currentRSSKB,
		})
	}
	return EvaluateRAMAdmission(RAMAdmissionInput{
		TotalKB:           totalKB,
		UsedKB:            usedKB,
		TargetPercent:     r.ramTargetPercent,
		Running:           running,
		NextReservationKB: job.RAMReservationKB,
	})
}

// finishFailedSetup closes out a job whose setup phase failed before the main
// process started, mirroring RunSingleJob's setup-failure handling: it writes
// the failure-reason file and completion record (so the reconciler sees a
// closed attempt rather than a half-started one), stops the OnJobStart hook,
// releases the attempt's idle-sleep assertion, records the finished state, and
// removes the PID files and queue payload that would otherwise linger as
// debris. The status file has already been written by the setup path
// (RunSetupCommand or the direnv branch).
func (r *Runner) finishFailedSetup(jobID int64, paths JobPaths, ei ExitInfo, startTime int64, failureReason string, sleepAssertion *sleepAssertionHandle) {
	// The attempt ended before its command; its assertion share ends here.
	sleepAssertion.release()
	jobIDStr := strconv.FormatInt(jobID, 10)
	if failureReason == "" {
		failureReason = DetectFailureReasonFromExitInfoAndLog(ei, paths.Log)
	}
	WriteFailureReasonFile(paths, failureReason)
	oplog.LogJob(oplog.OpJobFail, jobID, "", oplog.WithDetailf("setup failed exit=%d reason=%s", ei.ExitCode, failureReason))

	endTime := r.now().Unix()
	if f, err := os.OpenFile(paths.Meta, os.O_APPEND|os.O_WRONLY, 0644); err == nil {
		fmt.Fprintf(f, "end_time=%d\n", endTime)
		f.Close()
	}

	rs, _ := r.state.GetRunning(jobIDStr)
	killReason := ReadKillReasonFile(paths.KillReason)
	WriteCompletionRecord(paths, ei, rs, killReason, failureReason, startTime, endTime, nil, nil)
	if r.state.FinishRunningAttempt(jobIDStr, rs, ei.ExitCode, endTime) {
		oplog.LogJob("job.slot_released", jobID, "", oplog.WithDetailf("run_id=%d exit=%d setup=true", rs.RunID, ei.ExitCode))
		r.saveState()
	}

	r.processesMu.Lock()
	stopFn := r.hookStopFuncs[jobIDStr]
	delete(r.hookStopFuncs, jobIDStr)
	r.processesMu.Unlock()
	CleanupPIDFiles(paths)
	removeJobFile(r.queueDir, jobID)
	if stopFn != nil {
		stopFn()
	}
	if r.OnJobFinish != nil {
		r.OnJobFinish(jobID, rs.RunID, filepath.Dir(paths.Log), ei.ExitCode)
	}
}

// rejectPreflight records a preflight rejection without ever marking the
// attempt as started. It writes the failure_reason file and a
// preflight_rejected sentinel (no status file, no meta, no log header), emits
// oplog.OpJobStartFailed, and removes the job from the runner queue so it
// won't be re-attempted on the next sweep. Reconciliation closes the attempt
// with its rejection time and failure reason, without a process start or exit.
func (r *Runner) rejectPreflight(job *opsqueue.CommandJob, paths JobPaths, reason, detail string, evidence ...stagingEvidence) error {
	jobID := job.ID
	appendSetupLog(paths.Log, []byte("weft: "+detail+"\n"))
	if err := WriteFailureReasonFile(paths, reason); err != nil {
		slog.Warn("preflight reject: write failure_reason failed",
			"component", "runner", "job_id", jobID, "error", err)
	}
	if err := WritePreflightRejectedFile(paths); err != nil {
		slog.Warn("preflight reject: write sentinel failed",
			"component", "runner", "job_id", jobID, "error", err)
	}
	r.state.mu.Lock()
	if r.state.Rejected == nil {
		r.state.Rejected = make(map[string]opsqueue.RunnerRejectedState)
	}
	r.state.removePendingLocked(jobID)
	var stagedBytes, stagedDuration int64
	stagingOutcome := ""
	if reason == db.FailureReasonStagingTimeout && len(evidence) > 0 {
		stagedBytes = evidence[0].bytes
		stagedDuration = evidence[0].duration.Milliseconds()
		stagingOutcome = "timeout"
	}
	r.state.Rejected[strconv.FormatInt(jobID, 10)] = opsqueue.RunnerRejectedState{
		RunID: job.RunID, RejectedAt: r.now().Unix(), FailureReason: reason, Detail: detail,
		StagingBytes: stagedBytes, StagingDuration: stagedDuration, StagingOutcome: stagingOutcome,
	}
	r.state.mu.Unlock()
	r.saveState()
	oplog.LogJob(oplog.OpJobStartFailed, jobID, "", oplog.WithDetail(detail))
	removeJobFile(r.queueDir, jobID)
	return fmt.Errorf("preflight rejected: %s", detail)
}

// tracksProcess checks the in-memory handle, not a PID file: after Wait the
// leader can be reused, but this pointer still names the registered attempt.
func (r *Runner) tracksProcess(jobID string, proc *Process) bool {
	r.processesMu.Lock()
	defer r.processesMu.Unlock()
	return r.processes[jobID] == proc
}

// waitForCanceledGroupDrain runs on the original waiter, after Cmd.Wait has
// reaped the leader. Only a positive absence/zombie-only census permits the
// saved exit to enter normal finalization. Unknown remains occupied. No
// numeric process signal is legal here, even when a census stays positive.
func (r *Runner) waitForCanceledGroupDrain(jobID string, expected RunningJobState, proc *Process) bool {
	id := mustParseInt64(jobID)
	if !r.state.AttemptCanceled(id, expected.RunID) {
		return true
	}
	interval := r.tickInterval
	if interval <= 0 {
		interval = 5 * time.Second
	}
	census := r.canceledGroupLiveOrUnknown
	if census == nil {
		census = CheckProcessGroupAlive
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	warned := false
	for {
		current, ok := r.state.GetRunning(jobID)
		if !ok || !exactRunningAttempt(current, expected) || !r.tracksProcess(jobID, proc) {
			return false
		}
		// Setpgid made the direct child the group leader. A missing or
		// conflicting handle cannot prove the group's absence.
		if proc.PID > 0 && proc.PGID == proc.PID && !census(proc.PGID) {
			return true
		}
		if !warned {
			slog.Warn("canceled attempt group not confirmed drained; retaining running occupancy", "job_id", id, "run_id", expected.RunID, "pgid", proc.PGID)
			warned = true
		}
		select {
		case <-r.stopCh:
			return false
		case <-ticker.C:
		}
	}
}

func (r *Runner) waitForJob(jobID int64, proc *Process, paths JobPaths, startTime int64, rj *RunnerJob, runDir string, deadlineState *processDeadlineState, sleepAssertion *sleepAssertionHandle) {
	proc.waitOwned.Store(true)
	defer proc.waitOwned.Store(false)
	// This waiter owns the attempt through its end, so it owns the
	// idle-sleep assertion share startJob acquired before setup: release it
	// on every return path — published completion, stale attempt, or a
	// refused publication.
	defer sleepAssertion.release()
	jobIDStr := strconv.FormatInt(jobID, 10)
	err := proc.Wait()
	if errors.Is(err, ErrPhysicalStopUnknown) {
		slog.Error("owned process exit unverified; retaining attempt state",
			"component", "runner", "job_id", jobID, "run_id", rj.Data.RunID, "error", err)
		return
	}
	// Wait reaps the retained leader only after owned termination work.
	// Register the saved-outcome drain before a handover can proceed.
	r.processesMu.Lock()
	if r.processes[jobIDStr] == proc {
		if r.drainingCanceled == nil {
			r.drainingCanceled = make(map[string]*Process)
		}
		r.drainingCanceled[jobIDStr] = proc
	}
	proc.waitOwned.Store(false)
	r.processesMu.Unlock()
	defer func() {
		r.processesMu.Lock()
		if r.drainingCanceled[jobIDStr] == proc {
			delete(r.drainingCanceled, jobIDStr)
		}
		r.processesMu.Unlock()
	}()
	expected := RunningJobState{RunID: rj.Data.RunID, StartedAt: startTime}
	wallTimedOut := deadlineState.finish()
	// Save Wait's exact result before observing descendants: neither a later
	// status file nor a second wait can reconstruct this outcome (or timeout).
	ei := ExtractExitInfo(err)
	if wallTimedOut {
		ei.ExitCode = 124
		ei.Signaled = true
		ei.Signal = syscall.SIGTERM
	}
	if !r.waitForCanceledGroupDrain(jobIDStr, expected, proc) {
		r.stopRunningHostSampler(jobIDStr, expected)
		r.processesMu.Lock()
		if r.processes[jobIDStr] == proc {
			delete(r.processes, jobIDStr)
		}
		r.processesMu.Unlock()
		return
	}
	r.stopRunningHostSampler(jobIDStr, expected)
	current, ok := r.state.GetRunning(jobIDStr)
	if !ok || !exactRunningAttempt(current, expected) || !r.tracksProcess(jobIDStr, proc) {
		// A newer attempt owns the shared per-job files. Reap only this exact
		// process pointer; do not publish, clean up, or stop a hook by job ID.
		r.processesMu.Lock()
		if r.processes[jobIDStr] == proc {
			delete(r.processes, jobIDStr)
		}
		r.processesMu.Unlock()
		return
	}
	slog.Info("process exited", "component", "runner", "job_id", jobID, "exit_code", ei.ExitCode, "signaled", ei.Signaled, "error", err)

	endTime := r.now().Unix()
	duration := endTime - startTime

	// Write status and log footer. A wall deadline overrides the wrapper's
	// SIGTERM status (143) with the portable timeout status (124). Otherwise,
	// the wrapper may already have written both.
	if _, statErr := os.Stat(paths.Status); wallTimedOut || statErr != nil {
		WriteStatusFile(paths, ei)
		WriteLogFooter(paths, ei)
	}

	if err := RecordDeclaredArtifacts(jobID, rj.Data.Produces, rj.Data.Outputs); err != nil {
		fmt.Fprintf(os.Stderr, "Job %s: failed to write artifact manifest from declared artifacts: %v\n", ids.FormatJobID(jobID), err)
		WriteManifestErrorFile(paths, "post-exit: "+err.Error())
	}

	// On failure, detect the failure reason using signal-aware detection.
	var failureReason string
	if ei.ExitCode != 0 {
		if wallTimedOut {
			failureReason = FailureReasonWallTimeout
		} else {
			failureReason = DetectFailureReasonFromExitInfoAndLog(ei, paths.Log)
		}
		WriteFailureReasonFile(paths, failureReason)
	}

	// Append end_time to meta file
	if f, err := os.OpenFile(paths.Meta, os.O_APPEND|os.O_WRONLY, 0644); err == nil {
		fmt.Fprintf(f, "end_time=%d\n", endTime)
		f.Close()
	}

	workerResult := db.CaptureWorkerSemanticOutcome(paths.Meta, runDir, startTime, endTime)
	semanticFailed := workerResult != nil && workerResult.Failed()
	if semanticFailed && ei.ExitCode == 0 {
		failureReason = workerResult.FailureReason()
		WriteFailureReasonFile(paths, failureReason)
	}
	// Log completion and discover outputs
	var outputFiles []OutputFile
	if ei.ExitCode == 0 {
		dirs := rj.Data.OutputDirs
		if len(dirs) == 0 {
			dirs = config.DefaultOutputDirs
		}
		outputThreshold := AttemptOutputThreshold(startTime)
		if discovered, err := DiscoverJobOutputsSince(runDir, dirs, DeclaredOutputRefs(rj.Data.Outputs, rj.Data.Produces), outputThreshold); err == nil && len(discovered) > 0 {
			outputFiles = discovered
			oplog.LogJob("job.outputs_discovered", jobID, "", oplog.WithDetailf("files=%d total_mb=%d", len(discovered), TotalSizeMB(discovered)))
			fmt.Printf("Job %s: discovered %d output files\n", ids.FormatJobID(jobID), len(discovered))
		}
	}
	if ei.ExitCode == 0 && !semanticFailed {
		oplog.LogJob(oplog.OpJobComplete, jobID, "", oplog.WithDetailf("exit=0 duration=%ds", duration))
		fmt.Printf("Job %s completed successfully\n", ids.FormatJobID(jobID))
	} else {
		reason := ReadFailureReasonFile(paths.FailureReason)
		if reason == "" && semanticFailed {
			reason = workerResult.FailureReason()
		}
		detail := fmt.Sprintf("exit=%d duration=%ds reason=%s", ei.ExitCode, duration, reason)
		if ei.Signaled {
			detail += fmt.Sprintf(" signal=%s", ei.SignalName())
		}
		oplog.LogJob(oplog.OpJobFail, jobID, "", oplog.WithDetail(detail))
		fmt.Printf("Job %s failed with exit code %d (%s)\n", ids.FormatJobID(jobID), ei.ExitCode, reason)
	}

	// Write rusage and completion record through the attempt's telemetry
	// fence: the host collector is joined and basic/rich sampling is
	// excluded, so no Weft collector appends once completion is visible. A
	// refusal means this exact attempt no longer owns the running entry or
	// its completion is already visible (recovery published it). Like the
	// stale check above, reap only this process pointer and leave the
	// published record, the hook stop function, and any newer attempt alone.
	var stopFn func()
	published, completionErr := r.publishAttemptCompletion(jobIDStr, expected, paths, func(rs RunningJobState) error {
		r.processesMu.Lock()
		stopFn = r.hookStopFuncs[jobIDStr]
		delete(r.hookStopFuncs, jobIDStr)
		r.processesMu.Unlock()
		WriteRusageFile(paths, rs)
		killReason := ReadKillReasonFile(paths.KillReason)
		return WriteCompletionRecord(paths, ei, rs, killReason, failureReason, startTime, endTime, outputFiles, workerResult)
	})
	if !published {
		r.processesMu.Lock()
		if r.processes[jobIDStr] == proc {
			delete(r.processes, jobIDStr)
		}
		r.processesMu.Unlock()
		return
	}
	satisfiedExitCode := ei.ExitCode
	if completionErr != nil {
		fmt.Fprintf(os.Stderr, "Job %s: failed to write completion record: %v\n", ids.FormatJobID(jobID), completionErr)
		satisfiedExitCode = 1
	} else if semanticFailed {
		satisfiedExitCode = 1
	}
	for _, spec := range rj.Data.Produces {
		parsed := ParseProducesSpec(spec)
		version := parsed.Version
		if version == 0 {
			version = jobID
		}
		satisfiedPath := ArtifactSatisfiedFile(r.logDir, parsed.Path, version)
		if err := os.WriteFile(satisfiedPath, []byte(fmt.Sprintf("%d\n", satisfiedExitCode)), 0644); err != nil {
			fmt.Fprintf(os.Stderr, "Job %s: failed to write artifact satisfied file %s: %v\n", ids.FormatJobID(jobID), satisfiedPath, err)
		}
	}

	// Execution is terminal once the completion record exists. Release the
	// scheduler slot before any network publication, queue admission, log
	// draining, or cleanup callback can block. The attempt fence prevents a
	// delayed waiter from releasing a newer retry of the same logical job.
	r.beginPostJobFinalization(runDir)
	defer r.endPostJobFinalization(runDir)
	released := r.state.FinishRunningAttempt(jobIDStr, expected, ei.ExitCode, endTime)
	if released {
		oplog.LogJob("job.slot_released", jobID, "", oplog.WithDetailf("run_id=%d exit=%d", rj.Data.RunID, ei.ExitCode))
		r.saveState()
	}

	// The process has been observed through Wait, so local supervisor cleanup
	// no longer owns capacity. Delete only this exact process pointer: a newer
	// retry may already have installed its own supervisor under the same job ID.
	r.processesMu.Lock()
	if r.processes[jobIDStr] == proc {
		delete(r.processes, jobIDStr)
	}
	r.processesMu.Unlock()
	if !released {
		if stopFn != nil {
			stopFn()
		}
		return
	}
	CleanupPIDFiles(paths)
	removeJobFile(r.queueDir, jobID)
	removePerJobSourceMarker(rj.Data.Dir, jobID)

	// Stop live log uploader, then hand durable publication work off. These
	// steps are intentionally downstream of slot release.
	if stopFn != nil {
		stopFn()
	}
	cleanupDir := ""
	if usesIsolatedSource(rj.Data) && r.PostJobManager != nil {
		cleanupDir = PerJobRuntimeRoot(jobID)
	}
	if r.PostJobManager != nil {
		// Publication admission after an observed completion has no caller
		// deadline: ordinary backpressure applies until the chain is
		// admitted, and the workdir is fenced meanwhile.
		r.PostJobManager.StartPostJob(context.Background(), PostJobCapture{
			JobID:       jobID,
			RunID:       rj.Data.RunID,
			WorkDir:     runDir,
			LogDir:      filepath.Dir(paths.Log),
			ExitCode:    ei.ExitCode,
			StartTime:   startTime,
			EndTime:     endTime,
			OutputFiles: append([]OutputFile(nil), outputFiles...),
			OutputDirs:  rj.Data.OutputDirs,
			CleanupDir:  cleanupDir,
		})
	}
	if r.OnJobFinish != nil {
		r.OnJobFinish(jobID, rj.Data.RunID, filepath.Dir(paths.Log), ei.ExitCode)
	}
	// Without a post-job manager nothing reads the per-job runtime tree after
	// execution; release this attempt's generation now through the same
	// generation fence publication uses.
	if usesIsolatedSource(rj.Data) && cleanupDir == "" {
		removePerJobSourceDir(jobID, rj.Data.RunID)
	}

	r.saveState()
}

func (r *Runner) beginPostJobFinalization(workdir string) {
	workdir = ExpandTilde(workdir)
	r.processesMu.Lock()
	r.finalizingWorkdirs[workdir]++
	// A terminal handoff may admit new publication work in this workdir, so
	// custody established by an earlier preparation is no longer current.
	if r.postJobEpochs == nil {
		r.postJobEpochs = make(map[string]uint64)
	}
	r.postJobEpochs[workdir]++
	r.postJobEpochAll++
	r.processesMu.Unlock()
}

// postJobEpoch is the terminal-handoff count that custody for job's start
// depends on: all handoffs for a benchmark (whose custody barrier drains
// every workdir), otherwise those of the job's workdir.
func (r *Runner) postJobEpoch(job *opsqueue.CommandJob) uint64 {
	r.processesMu.Lock()
	defer r.processesMu.Unlock()
	if HasBenchmarkTag(&RunnerJob{Data: job}) {
		return r.postJobEpochAll
	}
	return r.postJobEpochs[ExpandTilde(job.Dir)]
}

func (r *Runner) endPostJobFinalization(workdir string) {
	workdir = ExpandTilde(workdir)
	r.processesMu.Lock()
	if r.finalizingWorkdirs[workdir] <= 1 {
		delete(r.finalizingWorkdirs, workdir)
	} else {
		r.finalizingWorkdirs[workdir]--
	}
	r.processesMu.Unlock()
}

func (r *Runner) postJobFinalizationPending(job *opsqueue.CommandJob) bool {
	r.processesMu.Lock()
	defer r.processesMu.Unlock()
	if HasBenchmarkTag(&RunnerJob{Data: job}) {
		return len(r.finalizingWorkdirs) > 0
	}
	return r.finalizingWorkdirs[ExpandTilde(job.Dir)] > 0
}

// perJobSourceDir returns the per-job working directory used in R2-isolated
// mode (CommandJob.SourceR2Key). Tarballs are extracted here so jobs running
// off the same project don't share filesystem state.
func perJobSourceDir(jobID int64) string {
	return filepath.Join(PerJobRuntimeRoot(jobID), "source")
}

func usesIsolatedSource(job *opsqueue.CommandJob) bool {
	return job != nil && (job.SourceManifest != nil || job.SourceR2Key != "")
}

// removePerJobSourceDir releases ~/.cache/weft/jobs/<id>/ for an R2-isolated
// attempt when no post-job manager owns its publication. It removes the tree
// only while the job's generation record names this attempt and its admitted
// root. A refusal or failure is logged as an error and the generation record
// is kept, so the tree stays attributable; it is never guessed away.
func removePerJobSourceDir(jobID, runID int64) {
	root := PerJobRuntimeRoot(jobID)
	if root == "" {
		return
	}
	if err := RemoveRuntimeGeneration(root, AttemptOwnership{JobID: jobID, RunID: runID}); err != nil {
		slog.Error("per-job runtime generation not removed; tree preserved",
			"component", "runner", "job_id", jobID, "run_id", runID, "root", root, "error", err)
	}
}

// removePerJobSourceMarker deletes the per-job .weft-source.<jobid>.sha256
// file from the working directory. Best-effort: a leftover marker is
// harmless (the next dispatch overwrites it).
func removePerJobSourceMarker(workingDir string, jobID int64) {
	if workingDir == "" {
		return
	}
	expanded := workingDir
	if len(expanded) > 1 && expanded[0] == '~' {
		if home, err := os.UserHomeDir(); err == nil {
			expanded = home + expanded[1:]
		}
	}
	_ = os.Remove(filepath.Join(expanded, srcsync.PerJobSourceMarkerFile(jobID)))
}

// stopCanceledAttempts acts only on the runner's registered direct-child
// handle. A persisted Running row and PID files are not process ownership:
// after re-exec without an adopted child they leave a visible unresolved slot.
func (r *Runner) stopCanceledAttempts() {
	for key, rs := range r.state.RunningSnapshot() {
		jobID, err := strconv.ParseInt(key, 10, 64)
		if err != nil || !r.state.AttemptCanceled(jobID, rs.RunID) {
			continue
		}
		r.processesMu.Lock()
		if launch := r.launching[key]; launch != nil && launch.job.RunID == rs.RunID {
			launch.cancel()
		}
		proc := r.processes[key]
		if proc == nil || !proc.waitOwned.Load() || proc.cancelRequested.Load() {
			r.processesMu.Unlock()
			continue
		}
		// PID==PGID is the Setpgid direct-child contract. Refuse an
		// unobservable or conflicting leader instead of signaling by name.
		if proc.PID <= 0 || proc.PGID != proc.PID {
			r.processesMu.Unlock()
			slog.Warn("cancel_attempt process ownership unknown", "job_id", jobID, "run_id", rs.RunID)
			continue
		}
		pgid, err := syscall.Getpgid(proc.PID)
		if err != nil || pgid != proc.PGID {
			r.processesMu.Unlock()
			slog.Warn("cancel_attempt leader identity not observable", "job_id", jobID, "run_id", rs.RunID, "error", err)
			continue
		}
		if !proc.waitOwned.Load() || !proc.cancelRequested.CompareAndSwap(false, true) {
			r.processesMu.Unlock()
			continue
		}
		paths := NewJobPaths(r.logDir, jobID)
		WriteKillReasonFile(paths, KillReasonCancelAttempt)
		// Force cancellation uses one group signal while the leader is owned:
		// a TERM trap must not reap it before a later numeric-PGID escalation.
		if err := proc.Signal(syscall.SIGKILL); err != nil {
			proc.cancelRequested.Store(false)
			slog.Warn("cancel_attempt signal failed; retaining attempt for retry", "job_id", jobID, "run_id", rs.RunID, "error", err)
		}
		r.processesMu.Unlock()
	}
}

func (r *Runner) refreshRunningJobs() {
	changed := false
	for _, jobIDStr := range r.state.RunningIDs() {
		jobID := mustParseInt64(jobIDStr)
		paths := NewJobPaths(r.logDir, jobID)
		rs, ok := r.state.GetRunning(jobIDStr)
		if !ok {
			continue
		}
		if r.state.AttemptCanceled(jobID, rs.RunID) {
			if r.recoverCanceledAttempt(jobIDStr, rs, paths) {
				changed = true
			}
			continue
		}
		// A reservation whose launch goroutine is still in setup has no
		// process evidence yet; its launch closes it on every failure path.
		if r.launchInProgress(jobIDStr) {
			continue
		}

		// A matching completion record is authoritative terminal evidence. It
		// releases occupancy even if a stale in-memory waiter remains after a
		// callback blocked, or after restart lost the original observation.
		if rec, err := ReadCompletionRecord(paths); err == nil {
			if completionMatchesRunningAttempt(rec, rs) {
				r.recordRecoveredDeclaredArtifacts(jobID, paths)
				if r.finishRecoveredAttempt(jobIDStr, rs, paths, rec.ExitCode, rec.EndTime, recoveredCompletionCapture(jobID, rs, rec, filepath.Dir(paths.Log))) {
					oplog.LogJob("job.slot_released", jobID, "", oplog.WithDetailf("run_id=%d exit=%d recovered=true", rec.RunID, rec.ExitCode))
					changed = true
				}
			} else {
				slog.Warn("completion record does not match running attempt; terminality unknown", "component", "runner", "job_id", jobID, "completion_run_id", rec.RunID, "running_run_id", rs.RunID)
			}
			continue
		} else if err != nil && !os.IsNotExist(err) {
			slog.Warn("completion record unreadable; terminality unknown", "component", "runner", "job_id", jobID, "error", err)
			continue
		}

		// Check if status file appeared (job completed outside our wait goroutine).
		// This covers two cases: (1) the bash wrapper captured the exit code
		// after the runner restarted, (2) normal completion race with refresh.
		if _, err := os.Stat(paths.Status); err == nil {
			pid, hasPID, pidErr := ReadPIDFileDetailed(paths.PID)
			pgid, hasPGID, pgidErr := ReadPIDFileDetailed(paths.PGID)
			if pidErr != nil || pgidErr != nil {
				continue
			}
			zombiePGID, zombieWrapper := 0, false
			if hasPID {
				zombiePGID, zombieWrapper = zombieProcessGroup(pid)
			}
			r.processesMu.Lock()
			proc, hasProc := r.processes[jobIDStr]
			waitOwned := hasProc && proc.waitOwned.Load()
			r.processesMu.Unlock()
			if hasProc && !zombieWrapper {
				continue
			}
			exitCode, found := ReadStatusFile(paths.Status)
			if !found || !statusFileFreshForRunningAttempt(paths.Status, rs) {
				slog.Warn("status file is unreadable or stale; terminality unknown", "component", "runner", "job_id", jobID, "status_path", paths.Status)
				continue
			}
			if zombieWrapper {
				// A fresh status does not drain descendants. Bind the dead
				// wrapper to this attempt's group before overriding its waiter.
				current, present := r.state.GetRunning(jobIDStr)
				if !hasPGID || pgid != pid || zombiePGID != pgid ||
					!present || current.RunID != rs.RunID || current.StartedAt != rs.StartedAt {
					continue
				}
				oplog.LogJob("job.zombie_detected", jobID, "", oplog.WithDetailf("pid=%d state=Z", pid))
				groupState := observeProcessGroup(pgid)
				if groupState == processGroupUnknown {
					slog.Warn("orphan group census unknown; retaining occupancy", "job_id", jobID, "run_id", rs.RunID, "pgid", pgid)
					continue
				}
				if groupState == processGroupPresent {
					WriteKillReasonFile(paths, KillReasonOrphan)
					KillProcessGroup(pgid)
					oplog.LogJob("job.orphan_killed", jobID, "", oplog.WithDetailf("pgid=%d", pgid))
					if CheckProcessGroupAlive(pgid) {
						continue
					}
				}
				// A registered waiter owns Cmd.Wait and its terminal publication.
				// Descendants have been drained above, but recovery must not steal
				// the child status with Wait4.
				if waitOwned {
					continue
				}
				reapZombie(pid)
			}
			if runningProcessEvidence(hasPID, pid, hasPGID, pgid) {
				continue
			}
			ei := ExitInfo{ExitCode: exitCode}
			endTime := r.now().Unix()
			if exitCode == 0 {
				oplog.LogJob(oplog.OpJobComplete, jobID, "", oplog.WithDetail("exit=0 (recovered)"))
				slog.Info("job completed (recovered)", "component", "runner", "job_id", jobID)
			} else {
				failureReason := DetectFailureReasonFromExitInfo(ei)
				WriteFailureReasonFile(paths, failureReason)
				oplog.LogJob(oplog.OpJobFail, jobID, "", oplog.WithDetailf("exit=%d (recovered)", exitCode))
				slog.Warn("job failed (recovered)", "component", "runner", "job_id", jobID, "exit_code", exitCode)
			}
			r.recordRecoveredDeclaredArtifacts(jobID, paths)
			outputFiles := r.discoverRecoveredOutputs(jobID, exitCode, rs, paths)
			if published, _ := r.publishAttemptCompletion(jobIDStr, rs, paths, func(RunningJobState) error {
				return WriteCompletionRecord(paths, ei, rs, "", "", rs.StartedAt, endTime, outputFiles)
			}); !published {
				continue
			}
			WriteRusageFile(paths, rs)
			if r.finishRecoveredAttempt(jobIDStr, rs, paths, exitCode, endTime, PostJobCapture{
				JobID: jobID, RunID: rs.RunID, WorkDir: rs.DiskPath,
				LogDir: filepath.Dir(paths.Log), ExitCode: exitCode, StartTime: rs.StartedAt,
				EndTime: endTime, OutputDirs: rs.OutputDirs, OutputFiles: outputFiles,
			}) {
				changed = true
			}
			continue
		} else if err != nil && !os.IsNotExist(err) {
			slog.Warn("status file state unknown", "component", "runner", "job_id", jobID, "status_path", paths.Status, "error", err)
			continue
		}

		// Check if process is stopped (state T) without .paused marker
		pgid, hasPGID, pgidErr := ReadPIDFileDetailed(paths.PGID)
		pid, hasPID, pidErr := ReadPIDFileDetailed(paths.PID)
		if pgidErr != nil || pidErr != nil {
			oplog.LogJob("job.pidfile_unknown", jobID, "",
				oplog.WithDetailf("pid_err=%v pgid_err=%v", pidErr, pgidErr))
			continue
		}

		checkPID := 0
		if hasPGID {
			checkPID = pgid
		} else if hasPID {
			checkPID = pid
		}

		if checkPID > 0 && CheckProcessStopped(checkPID) {
			if _, err := os.Stat(paths.Paused); err == nil {
				continue // Intentionally paused
			}
			fmt.Printf("Job %s process %d is stopped (state T) - marking as failed\n", ids.FormatJobID(jobID), checkPID)
			oplog.LogJob("job.stopped_detected", jobID, "", oplog.WithDetailf("pid=%d state=T", checkPID))

			WriteKillReasonFile(paths, KillReasonStoppedDetected)

			if hasPGID {
				KillProcessGroup(pgid)
			}
			if hasPID && pid != pgid {
				syscall.Kill(pid, syscall.SIGKILL)
			}

			stoppedEI := ExitInfo{ExitCode: 1}
			WriteStatusFile(paths, stoppedEI)
			oplog.LogJob(oplog.OpJobFail, jobID, "", oplog.WithDetail("exit=1 reason=stopped"))
			WriteRusageFile(paths, rs)
			endTime := r.now().Unix()
			if published, _ := r.publishAttemptCompletion(jobIDStr, rs, paths, func(RunningJobState) error {
				return WriteCompletionRecord(paths, stoppedEI, rs, KillReasonStoppedDetected, FailureReasonError, rs.StartedAt, endTime, nil)
			}); !published {
				continue
			}
			if r.finishRecoveredAttempt(jobIDStr, rs, paths, 1, endTime, PostJobCapture{
				JobID: jobID, RunID: rs.RunID, WorkDir: rs.DiskPath,
				LogDir: filepath.Dir(paths.Log), ExitCode: 1, StartTime: rs.StartedAt,
				EndTime: endTime, OutputDirs: rs.OutputDirs, SkipOutputs: true,
			}) {
				changed = true
			}
			continue
		}

		// Check if wrapper process is still alive. Zombies (state Z) pass
		// kill -0 because the kernel keeps a process table entry, but they
		// will never write the status file — their parent (the agent) lost
		// its Wait() goroutine across a re-exec or never installed one.
		// Treat zombies as gone so the slot doesn't stay occupied forever.
		zombieWrapper := false
		if hasPID && CheckPIDAlive(pid) {
			if !CheckProcessZombie(pid) {
				continue
			}
			zombieWrapper = true
			fmt.Printf("Job %s wrapper pid %d is zombie - treating as gone\n", ids.FormatJobID(jobID), pid)
			oplog.LogJob("job.zombie_detected", jobID, "", oplog.WithDetailf("pid=%d state=Z", pid))
		}

		// If a waiter (the original exec.Cmd or an adopted Wait4) still tracks
		// this process, it will handle the exit — don't treat it as an orphan.
		// This applies to zombies too: the zombie stays until that waiter
		// reaps it, and its completion path writes the status, so recovery
		// must not race it.
		r.processesMu.Lock()
		_, hasWaiter := r.processes[jobIDStr]
		r.processesMu.Unlock()
		if hasWaiter {
			// Both the original exec.Cmd waiter and an adopted Wait4 waiter own
			// this PID. Never steal its status during recovery.
			continue
		}

		// A failed census cannot authorize an orphan signal or terminality.
		if hasPGID {
			groupState := observeProcessGroup(pgid)
			if groupState == processGroupUnknown {
				slog.Warn("orphan group census unknown; retaining occupancy", "job_id", jobID, "run_id", rs.RunID, "pgid", pgid)
				continue
			}
			if groupState == processGroupPresent {
				WriteKillReasonFile(paths, KillReasonOrphan)
				fmt.Printf("Killing orphaned process group %d for job %s\n", pgid, ids.FormatJobID(jobID))
				KillProcessGroup(pgid)
				oplog.LogJob("job.orphan_killed", jobID, "", oplog.WithDetailf("pgid=%d", pgid))
				if CheckProcessGroupAlive(pgid) {
					continue
				}
			}
		}

		// Reap the zombie wrapper (if any) so the process table entry clears.
		// Best-effort: if syscall.Exec preserved the parent-child relation
		// we should succeed; if Wait returns ECHILD we silently move on.
		if zombieWrapper {
			reapZombie(pid)
		}

		// Re-check for a status file before declaring the job orphaned. The
		// wrapper's SIGTERM trap (WrapCommandWithExitCapture) writes the
		// status file at process exit, and the gap between the top-of-loop
		// stat at paths.Status and this point is wide enough for the trap
		// to land. If a real status file arrived, use the existing recovery
		// path (read its exit code) rather than clobbering it with a
		// synthetic ExitCode: 1.
		if _, statErr := os.Stat(paths.Status); statErr == nil {
			exitCode, found := ReadStatusFile(paths.Status)
			if !found || !statusFileFreshForRunningAttempt(paths.Status, rs) || runningProcessEvidence(hasPID, pid, hasPGID, pgid) {
				continue
			}
			ei := ExitInfo{ExitCode: exitCode}
			endTime := r.now().Unix()
			if exitCode == 0 {
				oplog.LogJob(oplog.OpJobComplete, jobID, "", oplog.WithDetail("exit=0 (recovered after orphan check)"))
			} else {
				failureReason := DetectFailureReasonFromExitInfo(ei)
				WriteFailureReasonFile(paths, failureReason)
				oplog.LogJob(oplog.OpJobFail, jobID, "", oplog.WithDetailf("exit=%d (recovered after orphan check)", exitCode))
			}
			r.recordRecoveredDeclaredArtifacts(jobID, paths)
			outputFiles := r.discoverRecoveredOutputs(jobID, exitCode, rs, paths)
			if published, _ := r.publishAttemptCompletion(jobIDStr, rs, paths, func(RunningJobState) error {
				return WriteCompletionRecord(paths, ei, rs, "", "", rs.StartedAt, endTime, outputFiles)
			}); !published {
				continue
			}
			WriteRusageFile(paths, rs)
			if r.finishRecoveredAttempt(jobIDStr, rs, paths, exitCode, endTime, PostJobCapture{
				JobID: jobID, RunID: rs.RunID, WorkDir: rs.DiskPath,
				LogDir: filepath.Dir(paths.Log), ExitCode: exitCode, StartTime: rs.StartedAt,
				EndTime: endTime, OutputDirs: rs.OutputDirs, OutputFiles: outputFiles,
			}) {
				changed = true
			}
			continue
		} else if !os.IsNotExist(statErr) {
			continue
		}

		// No status file — truly orphaned, exit code unknown
		orphanEI := ExitInfo{ExitCode: 1}
		WriteStatusFile(paths, orphanEI)
		oplog.LogJob(oplog.OpJobFail, jobID, "", oplog.WithDetail("exit=1 duration=0"))
		endTime := r.now().Unix()
		if published, _ := r.publishAttemptCompletion(jobIDStr, rs, paths, func(RunningJobState) error {
			return WriteCompletionRecord(paths, orphanEI, rs, KillReasonOrphan, FailureReasonError, rs.StartedAt, endTime, nil)
		}); !published {
			continue
		}
		WriteRusageFile(paths, rs)
		if r.finishRecoveredAttempt(jobIDStr, rs, paths, 1, endTime, PostJobCapture{
			JobID: jobID, RunID: rs.RunID, WorkDir: rs.DiskPath,
			LogDir: filepath.Dir(paths.Log), ExitCode: 1, StartTime: rs.StartedAt,
			EndTime: endTime, OutputDirs: rs.OutputDirs, SkipOutputs: true,
		}) {
			changed = true
		}
	}

	if changed {
		r.saveState()
	}
	if r.recoveredSleepAssertion != nil && r.state.RunningCount() == 0 {
		r.recoveredSleepAssertion.release()
		r.recoveredSleepAssertion = nil
	}
}

func completionMatchesRunningAttempt(rec CompletionRecord, running RunningJobState) bool {
	if running.RunID != 0 || rec.RunID != 0 {
		return running.RunID != 0 && running.RunID == rec.RunID
	}
	return running.StartedAt != 0 && running.StartedAt == rec.StartTime
}

func (r *Runner) recordRecoveredDeclaredArtifacts(jobID int64, paths JobPaths) {
	rj, err := ReadJobFile(r.queueDir, jobID)
	if err != nil {
		return
	}
	if err := RecordDeclaredArtifacts(jobID, rj.Produces, rj.Outputs); err != nil {
		slog.Warn("record recovered declared artifacts", "component", "runner", "job_id", jobID, "error", err)
		WriteManifestErrorFile(paths, "recovered post-exit: "+err.Error())
	}
}

func (r *Runner) finishRecoveredAttempt(jobIDStr string, expected RunningJobState, paths JobPaths, exitCode int, finishedAt int64, capture PostJobCapture) bool {
	if finishedAt <= 0 {
		finishedAt = r.now().Unix()
	}
	if capture.RunID == 0 {
		capture.RunID = expected.RunID
	}
	if capture.WorkDir == "" {
		capture.WorkDir = expected.DiskPath
	}
	if capture.CleanupDir == "" {
		// Every recovery path (completion, status, stopped, orphan) releases
		// the attempt's per-job runtime generation like a normally observed
		// completion, under the same run-ID generation fence.
		capture.CleanupDir = perJobRuntimeCleanupRoot(capture.JobID, capture.WorkDir)
	}
	if capture.LogDir == "" {
		capture.LogDir = filepath.Dir(paths.Log)
	}
	if capture.StartTime == 0 {
		capture.StartTime = expected.StartedAt
	}
	if capture.OutputDirs == nil {
		capture.OutputDirs = expected.OutputDirs
	}
	if !capture.SkipOutputs && capture.OutputWindowEnd.IsZero() {
		capture.OutputWindowEnd = recoveredOutputWindowEnd(paths, capture.StartTime, capture.EndTime)
		capture.SkipOutputs = capture.OutputWindowEnd.IsZero()
	}
	r.beginPostJobFinalization(capture.WorkDir)
	if !r.state.FinishRunningAttempt(jobIDStr, expected, exitCode, finishedAt) {
		r.endPostJobFinalization(capture.WorkDir)
		return false
	}
	CleanupPIDFiles(paths)
	// Recovery paths that write completion join the exact host collector
	// inside publishAttemptCompletion. This synchronous join covers a matching
	// completion that was already visible when recovery observed it; it is a
	// no-op whenever the publisher already sealed the attempt.
	r.stopRunningHostSampler(jobIDStr, expected)
	r.processesMu.Lock()
	stopFn := r.hookStopFuncs[jobIDStr]
	delete(r.hookStopFuncs, jobIDStr)
	r.processesMu.Unlock()
	manager, hook := r.PostJobManager, r.OnJobFinish
	go func() {
		defer r.endPostJobFinalization(capture.WorkDir)
		if stopFn != nil {
			stopFn()
		}
		if manager != nil && capture.WorkDir != "" {
			manager.StartPostJob(context.Background(), capture)
		}
		if hook != nil {
			hook(capture.JobID, capture.RunID, capture.LogDir, capture.ExitCode)
		}
		if manager == nil && capture.CleanupDir != "" {
			removePerJobSourceDir(capture.JobID, capture.RunID)
		}
	}()
	return true
}

// recoveredCompletionCapture reconstructs the normal post-job capture from
// durable completion and running-attempt records after a runner restart.
func recoveredCompletionCapture(jobID int64, running RunningJobState, rec CompletionRecord, logDir string) PostJobCapture {
	workDir := rec.RuntimeWorkingDir
	if workDir == "" {
		workDir = running.DiskPath
	}
	start := rec.StartTime
	if start == 0 {
		start = running.StartedAt
	}
	outputDirs := rec.OutputDirs
	if outputDirs == nil {
		outputDirs = running.OutputDirs
	}
	runID := rec.RunID
	if runID == 0 {
		runID = running.RunID
	}
	end := recoveredOutputWindowEnd(NewJobPaths(logDir, jobID), start, rec.EndTime)
	if rec.KillReason == KillReasonOrphan || rec.KillReason == KillReasonStoppedDetected {
		end = time.Time{}
	}
	capture := PostJobCapture{
		JobID: jobID, RunID: runID, WorkDir: workDir, LogDir: logDir,
		ExitCode: rec.ExitCode, StartTime: start, EndTime: rec.EndTime,
		OutputFiles: append([]OutputFile(nil), rec.OutputFiles...),
		OutputDirs:  outputDirs, OutputWindowEnd: end, SkipOutputs: end.IsZero(),
	}
	// A recovered attempt that ran from the job's per-job runtime root hands
	// that root's release to publication exactly like a normally observed
	// completion. The release is the same generation-fenced removal, bound to
	// this attempt's run ID: a root a newer attempt has since re-prepared is
	// preserved.
	capture.CleanupDir = perJobRuntimeCleanupRoot(jobID, workDir)
	return capture
}

// perJobRuntimeCleanupRoot returns the job-scoped runtime root when workDir
// lies inside it, or "" when this attempt did not run from a per-job tree.
func perJobRuntimeCleanupRoot(jobID int64, workDir string) string {
	root := PerJobRuntimeRoot(jobID)
	if root == "" || workDir == "" {
		return ""
	}
	workDir = filepath.Clean(ExpandTilde(workDir))
	if workDir == root || strings.HasPrefix(workDir, root+string(filepath.Separator)) {
		return root
	}
	return ""
}

func recoveredOutputWindowEnd(paths JobPaths, startTime, completionEnd int64) time.Time {
	if startTime <= 0 {
		return time.Time{}
	}
	start := time.Unix(startTime, 0)
	if info, err := os.Stat(paths.Status); err == nil && !info.ModTime().Before(start) {
		return info.ModTime().Add(artifacts.AttemptOutputEndSlack)
	}
	if completionEnd >= startTime {
		return time.Unix(completionEnd, 0).Add(artifacts.AttemptOutputEndSlack)
	}
	return time.Time{}
}

func statusFileFreshForRunningAttempt(path string, running RunningJobState) bool {
	if running.StartedAt <= 0 {
		return false
	}
	info, err := os.Stat(path)
	return err == nil && !info.ModTime().Before(time.Unix(running.StartedAt, 0))
}

func runningProcessEvidence(hasPID bool, pid int, hasPGID bool, pgid int) bool {
	if hasPID && CheckPIDAlive(pid) && !CheckProcessZombie(pid) {
		return true
	}
	return hasPGID && CheckProcessGroupAlive(pgid)
}

// discoverRecoveredOutputs discovers convention and declared output files for a job
// whose completion was recovered outside waitForJob (runner restart, wrapper
// exit trap). It mirrors waitForJob's success-path discovery so the
// completion record carries output_files, which `weft artifact sync` uses to
// fetch results without guessing.
//
// Recovery can run long after the process actually exited, so the discovery
// window is bounded on both sides: at attempt start − 1s (spec:
// OutputDiscoveryUsesAttemptStartCutoff in specs/job-lifecycle.allium) and at
// the status-file mtime + artifacts.AttemptOutputEndSlack (the wrapper writes
// the status file at process exit), so files written later by sibling jobs
// sharing the output tree are not attributed to this job. A job with no
// recorded start has no attribution window and gets no discovery — matching
// everything would claim other jobs' files.
func (r *Runner) discoverRecoveredOutputs(jobID int64, exitCode int, rs RunningJobState, paths JobPaths) []OutputFile {
	if exitCode != 0 || rs.StartedAt == 0 {
		return nil
	}
	upper := recoveredOutputWindowEnd(paths, rs.StartedAt, 0)
	if upper.IsZero() {
		return nil
	}
	workDir := rs.DiskPath
	var dirs, refs []string
	if rj, err := ReadJobFile(r.queueDir, jobID); err == nil {
		if rj.ID != jobID || rj.RunID != rs.RunID {
			slog.Warn("queue declaration belongs to another attempt; skipping recovered outputs",
				"job_id", jobID, "run_id", rs.RunID, "declaration_run_id", rj.RunID)
			return nil
		}
		dirs = rj.OutputDirs
		refs = DeclaredOutputRefs(rj.Outputs, rj.Produces)
		if workDir == "" {
			workDir = rj.Dir
		}
		if err := RecordDeclaredArtifacts(jobID, rj.Produces, rj.Outputs); err != nil {
			slog.Warn("failed to recover declared artifact manifest", "job_id", jobID, "error", err)
			WriteManifestErrorFile(paths, "recovery: "+err.Error())
		}
	} else if !os.IsNotExist(err) {
		slog.Warn("cannot read recovered output declarations", "job_id", jobID, "error", err)
		return nil
	}
	if workDir == "" {
		return nil
	}
	if len(dirs) == 0 {
		dirs = config.DefaultOutputDirs
	}
	lower := AttemptOutputThreshold(rs.StartedAt)
	discovered, err := DiscoverJobOutputsSince(workDir, dirs, refs, lower)
	if err != nil || len(discovered) == 0 {
		return nil
	}
	discovered = FilterOutputFilesUntil(workDir, discovered, upper)
	if len(discovered) > 0 {
		oplog.LogJob("job.outputs_discovered", jobID, "", oplog.WithDetailf("files=%d total_mb=%d (recovered)", len(discovered), TotalSizeMB(discovered)))
	}
	return discovered
}

func (r *Runner) sampleRunningJobs() {
	now := r.now()
	updated := false

	for _, jobIDStr := range r.state.RunningIDs() {
		jobID := mustParseInt64(jobIDStr)
		paths := NewJobPaths(r.logDir, jobID)

		rs, ok := r.state.GetRunning(jobIDStr)
		if !ok {
			continue
		}
		// Setup runs on the launch goroutine; its process files belong to
		// the setup command, not the user command, so it is not sampled.
		if r.launchInProgress(jobIDStr) {
			continue
		}
		interval := rs.TelemetryIntervalSeconds
		if interval <= 0 {
			interval = int64(DefaultJobTelemetryPolicy().Interval / time.Second)
		}
		if rs.LastSample > 0 && now.Unix()-rs.LastSample < interval {
			continue
		}

		// Liveness is checked inside the fence and after the persisted
		// completion marker: a matching completion seals the streams even
		// when the recorded PID is alive (stale or reused).
		var oldPressure, pressure MemPressureLevel
		appended, stored := r.appendAttemptSample(jobIDStr, rs, paths, func(current *RunningJobState) bool {
			pid, ok := ReadPIDFile(paths.PID)
			if !ok || !CheckPIDAlive(pid) {
				return false
			}
			// Resolve PGID for resource usage
			pgid := 0
			if pg, ok := ReadPIDFile(paths.PGID); ok {
				pgid = pg
			}
			if current.TelemetryIntervalSeconds <= 0 {
				current.TelemetryIntervalSeconds = int64(DefaultJobTelemetryPolicy().Interval / time.Second)
				current.TelemetryAdvancedGPU = DefaultJobTelemetryPolicy().CollectAdvancedGPU
			}
			oldPressure = current.PeakMemPressure
			pressure, _ = SampleJob(pid, pgid, r.cpuCount, paths, current, "multi")
			return true
		})
		if !appended {
			continue
		}

		// Log pressure escalation
		if MemPressureSeverity(pressure) > MemPressureSeverity(oldPressure) {
			if oldPressure != "" && oldPressure != MemPressureNormal {
				oplog.LogJob("job.mem_pressure", jobID, "", oplog.WithDetailf("level=%s", pressure))
			}
		}

		if stored {
			updated = true
		}
	}

	if updated {
		r.saveState()
	}
}

func (r *Runner) adjustRunningJobAllotments() {
	now := r.now()
	updated := false

	for _, jobIDStr := range r.state.RunningIDs() {
		jobID := mustParseInt64(jobIDStr)
		rs, ok := r.state.GetRunning(jobIDStr)
		if !ok || rs.WarmupUntil > now.Unix() {
			continue
		}
		// A quiet setup phase is never observed as idleness.
		if r.launchInProgress(jobIDStr) {
			continue
		}

		hostPct, ok := r.observeJobCPU(jobID, r.cpuCount)
		if !ok {
			continue
		}

		oldAllotment := rs.LocalAllotment
		next, changed := r.cpuConfig.ApplyCPUObservation(CPUAllotmentState{
			WarmupUntil:    rs.WarmupUntil,
			LocalAllotment: rs.LocalAllotment,
			Samples:        rs.Samples,
			OverHist:       rs.OverHist,
			UnderHist:      rs.UnderHist,
		}, now.Unix(), hostPct, r.state.TotalAllotment())
		if changed {
			if next.LocalAllotment > oldAllotment {
				oplog.LogJob("job.allotment_increase", jobID, "", oplog.WithDetailf("cpu=%d", next.LocalAllotment))
			} else {
				oplog.LogJob("job.allotment_decay", jobID, "", oplog.WithDetailf("cpu=%d", next.LocalAllotment))
			}
		}
		rs.LocalAllotment = next.LocalAllotment
		rs.Samples = next.Samples
		rs.OverHist = next.OverHist
		rs.UnderHist = next.UnderHist

		if r.state.UpdateRunningAttempt(jobIDStr, rs, rs) {
			updated = true
		}
	}

	if updated {
		r.saveState()
	}
}

func (r *Runner) observeRunningJobCPU(jobID int64, cpuCount int) (int, bool) {
	paths := NewJobPaths(r.logDir, jobID)
	pid, ok := ReadPIDFile(paths.PID)
	if !ok || !CheckPIDAlive(pid) {
		return 0, false
	}
	return ProcCPUHostPct(pid, cpuCount), true
}

// saveState saves the runner state to disk, logging any error.
// All callers use this instead of r.state.Save directly so that
// write failures (e.g. NFS unavailability) are never silently swallowed.
func (r *Runner) saveState() {
	if err := r.state.saveAt(r.stateFile, r.now()); err != nil {
		fmt.Fprintf(os.Stderr, "warning: save state: %v\n", err)
		oplog.Log("queue.save_state_failed", oplog.WithError(err))
	}
}

func tickerChan(ticker *time.Ticker) <-chan time.Time {
	if ticker == nil {
		return nil
	}
	return ticker.C
}

func (r *Runner) warmupActive() bool {
	now := r.now().Unix()
	for _, rs := range r.state.RunningSnapshot() {
		if rs.WarmupUntil > now {
			return true
		}
	}
	return false
}

func (r *Runner) jobAllotment(job *opsqueue.CommandJob) int {
	// Explicit CPU percent wins: it is already destination-relative.
	if job.CPU != nil && *job.CPU > 0 {
		return *job.CPU
	}
	// An explicit core reservation is absolute, so normalize it against
	// this host's core count.
	if job.CPUReserveCores > 0 {
		return ReserveCoresAllotment(job.CPUReserveCores, r.cpuCount)
	}
	// GPU jobs get a lower default (GPU-bound, need fewer CPU cores)
	if job.GPU != "" || job.GPUClass != "" || job.GPUMem != nil {
		return r.cpuConfig.DefaultGPUAllotment(r.cpuCount)
	}
	return r.cpuConfig.DefaultAllotment(r.cpuCount)
}

func (r *Runner) updateCurrentFile() {
	current, ok := r.state.CurrentJobID()
	if !ok {
		os.Remove(r.currentFile)
	} else {
		os.WriteFile(r.currentFile, []byte(fmt.Sprintf("%d\n", current)), 0644)
	}
}

func appendLine(path, line string) {
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		return
	}
	defer f.Close()
	_, _ = fmt.Fprintf(f, "%s\n", line)
}
