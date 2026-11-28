package cmd

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/osteele/weft/internal/app/dbwatch"
	hostsyncapp "github.com/osteele/weft/internal/app/hostsync"
	"github.com/osteele/weft/internal/campaign"
	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/daemonapi"
	"github.com/osteele/weft/internal/daemoncontrol"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/localmutate"
	logutil "github.com/osteele/weft/internal/logging"
	"github.com/osteele/weft/internal/notify"
	"github.com/osteele/weft/internal/orchestration"
	"github.com/osteele/weft/internal/secrets"
	"github.com/osteele/weft/internal/syncorch"
	"github.com/osteele/weft/internal/sysload"
	"github.com/osteele/weft/internal/util"
	"github.com/spf13/cobra"
)

var (
	daemonStatusJSON bool
	daemonLogsFollow bool
)

const (
	daemonInterruptiblePollInterval = 15 * time.Second
	daemonStopTimeout               = 30 * time.Second
)

var (
	daemonSyncAll          = syncorch.SyncAll
	daemonPrePassSyncGrace = 5 * time.Second
)

var daemonCmd = &cobra.Command{
	Use:   "daemon",
	Short: "Run and control the sync + autopilot daemon",
	Long: `Run and control the background daemon that continuously syncs job state
and runs gated autopilot passes. The daemon PID file is for local process
control only; autopilot ownership and sync exclusivity stay in the database.`,
}

var daemonRunCmd = &cobra.Command{
	Use:   "run",
	Short: "Run the sync + autopilot daemon in the foreground",
	Args:  cobra.NoArgs,
	RunE:  runDaemonRun,
}

var daemonStartCmd = &cobra.Command{
	Use:   "start",
	Short: "Start the sync + autopilot daemon",
	Args:  cobra.NoArgs,
	RunE:  runDaemonStart,
}

var daemonStopCmd = &cobra.Command{
	Use:   "stop",
	Short: "Stop the sync + autopilot daemon",
	Args:  cobra.NoArgs,
	RunE:  runDaemonStop,
}

var daemonRestartCmd = &cobra.Command{
	Use:   "restart",
	Short: "Restart the sync + autopilot daemon",
	Args:  cobra.NoArgs,
	RunE:  runDaemonRestart,
}

var daemonStatusCmd = &cobra.Command{
	Use:   "status",
	Short: "Show sync + autopilot daemon status",
	Args:  cobra.NoArgs,
	RunE:  runDaemonStatus,
}

var daemonInstallCmd = &cobra.Command{
	Use:   "install",
	Short: "Install the sync + autopilot daemon as a launchd service",
	Args:  cobra.NoArgs,
	RunE:  runDaemonInstall,
}

var daemonUninstallCmd = &cobra.Command{
	Use:   "uninstall",
	Short: "Remove the sync + autopilot launchd service",
	Args:  cobra.NoArgs,
	RunE:  runDaemonUninstall,
}

var daemonLogsCmd = &cobra.Command{
	Use:   "logs",
	Short: "Show sync + autopilot daemon logs",
	Args:  cobra.NoArgs,
	RunE:  runDaemonLogs,
}

func init() {
	rootCmd.AddCommand(daemonCmd)
	daemonCmd.AddCommand(daemonRunCmd)
	daemonCmd.AddCommand(daemonStartCmd)
	daemonCmd.AddCommand(daemonStopCmd)
	daemonCmd.AddCommand(daemonRestartCmd)
	daemonCmd.AddCommand(daemonStatusCmd)
	daemonCmd.AddCommand(daemonInstallCmd)
	daemonCmd.AddCommand(daemonUninstallCmd)
	daemonCmd.AddCommand(daemonLogsCmd)
	daemonStatusCmd.Flags().BoolVar(&daemonStatusJSON, "json", false, "Emit machine-readable JSON")
	daemonLogsCmd.Flags().BoolVarP(&daemonLogsFollow, "follow", "f", false, "Follow log output")
}

func runDaemonRun(cmd *cobra.Command, args []string) error {
	paths := daemoncontrol.DefaultPaths()
	pid := os.Getpid()
	release, err := daemoncontrol.ClaimIdentity(paths, pid, Version)
	if err != nil {
		return err
	}
	defer release()
	finishCoalescing := logutil.EnableDaemonCoalescing(slog.Default())
	defer finishCoalescing()

	rotation, rotateErr := logutil.StartDaemonStdioRotation(paths.StdoutLog, paths.StderrLog)
	if rotateErr != nil {
		slog.Error("daemon log rotation unavailable; retaining existing output descriptors", "error", rotateErr)
	} else {
		defer rotation.Stop()
	}

	database, err := db.Open()
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer database.Close()

	cfg, cfgErr := config.Load()
	if cfgErr != nil {
		fmt.Fprintf(os.Stderr, "warning: load config: %s\n", secrets.RedactText(cfgErr.Error()))
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	// The autopilot loop below owns rental --needs observation for its passes. Close cancels and joins every observation; it is deferred after the database close so it runs first.
	needsObserver := campaign.NewNeedsObserver(ctx, campaign.NeedsObserverOptions{})
	defer needsObserver.Close()
	info := daemonInfo(pid, Version)
	health := newDaemonHealthRecorder(info)
	writeExecutor := daemonapi.NewWriteExecutor(ctx, database)
	watchServer, err := daemonapi.StartServerWithOptions(ctx, database, paths.SocketFile, daemonapi.ServerOptions{
		Info:     info,
		Health:   health.snapshot,
		Shutdown: stop,
		Mutate:   localmutate.Handler,
		Writer:   writeExecutor,

		BudgetCentsPerHour: cfg.AutoRunRateSoftTargetCentsPerHour(),
	})
	if err != nil {
		return fmt.Errorf("start daemon watch socket: %w", err)
	}
	defer watchServer.Close()
	if address := cfg.Daemon.ActivityHTTPListen; address != "" {
		stopActivityHTTP, httpErr := watchServer.StartActivityHTTP(ctx, database, address)
		if httpErr != nil {
			slog.Error("activity HTTP listener not started", "error", httpErr)
		} else {
			defer func() {
				shutdownCtx, cancel := context.WithTimeout(context.Background(), daemonStopTimeout)
				defer cancel()
				if err := stopActivityHTTP(shutdownCtx); err != nil {
					slog.Warn("activity HTTP listener shutdown incomplete", "error", err)
				}
			}()
			slog.Info("activity HTTP listener started", "address", address)
		}
	}
	changeSource := openDBChangeSource("daemon")
	if changeSource != nil {
		defer changeSource.Close()
	}
	if !cfg.Edge.IsEdge() && !cfg.Edge.View.Configured() {
		fmt.Fprintln(os.Stderr, "edge view publisher not configured; set [edge.view] to publish mirror reads")
	} else if shouldPublishEdgeView(cfg) {
		go runEdgeViewPublisher(ctx, database, cfg)
	}
	if !cfg.Edge.IsEdge() && cfg.Edge.Inbound.Bucket == "" {
		fmt.Fprintln(os.Stderr, "edge inbox poller not configured; set [edge.inbound] to accept edge submissions")
	} else if shouldPollEdgeInbox(cfg) {
		go runEdgeInboxPoller(ctx, database, cfg)
	}
	if shouldRenewEdgeKeys(cfg) {
		go runEdgeKeyRenewer(ctx, cfg)
	}
	deployRecovery := startDaemonDeployRecovery(database)
	defer deployRecovery.Stop()
	if cfg.DiagnosisShadow.Enabled {
		go runDiagnosisShadow(ctx, database, cfg)
	}
	wakeSnapshot, snapshotErr := readAutopilotWakeSnapshot(ctx, database)
	if snapshotErr != nil {
		fmt.Fprintf(os.Stderr, "warning: read autopilot wake state: %s\n", secrets.RedactText(snapshotErr.Error()))
	}

	fmt.Printf("[%s] daemon started pid=%d\n", util.FormatCLITime(time.Now(), "15:04:05"), pid)
	go runDaemonReconcileLoop(ctx, database, cfg, campaign.NewReconciler())
	// Renewals have a lifecycle separate from provider reconciliation. Shutdown
	// joins only this service, which honors cancellation; the reconcile loop is
	// never joined because provider calls cannot be interrupted and can outlast
	// the stop deadline.
	stopRenewals := startDaemonJobSpendRenewals(ctx, database, cfg)
	defer stopRenewals()
	stopHostSync := startDaemonHostSync(ctx, database, cfg)
	defer stopHostSync()
	loop := newDaemonAutopilotLoop(database, cfg, changeSource, needsObserver)
	loop.health = health
	loop.run(ctx, wakeSnapshot)
	return nil
}

// daemonAutopilotLoop is the daemon's pass/wait cycle. Each iteration either
// plans or only refreshes (orchestration.PassMode), and the planning deadline
// is carried across iterations by orchestration.PlanningLiveness, so the
// daemon's own refresh cadence can never postpone planning. The function
// fields are the cycle's effects, kept apart so the schedule can be driven
// deterministically.
type daemonAutopilotLoop struct {
	backstop     time.Duration
	now          func() time.Time
	runPass      func(ctx context.Context, pass int, mode orchestration.PassMode) daemonPassResult
	readSnapshot func(ctx context.Context) (autopilotWakeSnapshot, error)
	wait         func(ctx context.Context, p autopilotWaitParams) (autopilotWakeSnapshot, autopilotWakeReason)
	emit         func(p daemonPassResult, wait time.Duration)
	health       *daemonHealthRecorder
}

func newDaemonAutopilotLoop(database *sql.DB, cfg *config.Config, changeSource *dbwatch.Source, needsObserver *campaign.NeedsObserver) daemonAutopilotLoop {
	needs := campaign.ObserveNeeds(needsObserver)
	return daemonAutopilotLoop{
		backstop: orchestration.AutopilotQuietBackstop,
		now:      time.Now,
		runPass: func(ctx context.Context, pass int, mode orchestration.PassMode) daemonPassResult {
			return runDaemonPass(ctx, database, cfg, pass, mode, needs)
		},
		readSnapshot: func(ctx context.Context) (autopilotWakeSnapshot, error) {
			return readAutopilotWakeSnapshot(ctx, database)
		},
		wait: func(ctx context.Context, p autopilotWaitParams) (autopilotWakeSnapshot, autopilotWakeReason) {
			p.changeSource = changeSource
			p.database = database
			p.label = "daemon"
			p.needsWake = needsObserver.Wake()
			return waitForAutopilotInvalidation(ctx, p)
		},
		emit: emitDaemonPass,
	}
}

func (l daemonAutopilotLoop) run(ctx context.Context, wakeSnapshot autopilotWakeSnapshot) {
	liveness := orchestration.NewPlanningLiveness(l.backstop, l.now())
	mode := orchestration.PassPlanning
	for pass := 1; ctx.Err() == nil; pass++ {
		if l.health != nil {
			l.health.startIteration(pass, l.now())
		}
		before := wakeSnapshot
		passResult := l.runPass(ctx, pass, mode)
		liveness.Record(passResult.mode, passResult.outcome, l.now())

		// Optional wake-state observation shares the next cadence and
		// planning deadline. A failed read preserves the known baseline.
		readCtx, cancel := liveness.Observe(ctx, l.now(), passResult.wait)
		nextSnapshot, err := l.readSnapshot(readCtx)
		cancel()
		if err == nil {
			wakeSnapshot = nextSnapshot
		} else if strings.Contains(err.Error(), "wake job projection") && strings.Contains(err.Error(), "context deadline exceeded") {
			logutil.WarnDaemonCoalesced(slog.Default(), logutil.SiteWakeProjectionDeadline, "job-status-projection", "read autopilot wake state", "source", "job-status-projection", "error", err)
		} else {
			fmt.Fprintf(os.Stderr, "warning: read autopilot wake state: %s\n", secrets.RedactText(err.Error()))
		}

		// Other writers can change placement inputs during a pass. The next
		// snapshot absorbs those writes, so schedule the resulting pass here.
		selfMoved := wakeSnapshot != before
		timerRunsPass := selfMoved || autopilotTimerRunsPass(passResult.outcome, passResult.blockedReasons)
		wait := passResult.wait
		if selfMoved && wait > orchestration.AutopilotCooldownProgress {
			wait = orchestration.AutopilotCooldownProgress
		}

		// Host and cloud refresh have independent workers. Placement retains
		// its quiet cadence and wakes sooner when its database inputs change.
		quietWait := daemonAutopilotCadence(wakeSnapshot, wait)
		planningDeadline := liveness.Deadline()
		l.emit(passResult, daemonEffectiveWait(wait, quietWait, timerRunsPass, planningDeadline, l.now()))
		if l.health != nil {
			l.health.finishIteration(l.now())
		}

		var reason autopilotWakeReason
		wakeSnapshot, reason = l.wait(ctx, autopilotWaitParams{
			baseline:         wakeSnapshot,
			wait:             wait,
			timerRunsPass:    timerRunsPass,
			quietWait:        quietWait,
			planningDeadline: planningDeadline,
		})
		if reason == autopilotWakeDone {
			return
		}
		mode = orchestration.NextPassMode(reason, timerRunsPass)
	}
}

// daemonQuietSyncInterval bounds idle host refresh and autopilot wakeups.
// Relevant database changes wake both loops sooner.
const daemonQuietSyncInterval = 5 * time.Minute

func daemonAutopilotCadence(snapshot autopilotWakeSnapshot, wait time.Duration) time.Duration {
	if snapshot.Quiet() && wait < daemonQuietSyncInterval {
		return daemonQuietSyncInterval
	}
	return wait
}

// nextIncompleteSyncStreak counts failed refreshes, resetting after a complete
// observation so the next transient failure starts at the short cadence.
func nextIncompleteSyncStreak(streak int, syncIncomplete bool) int {
	if !syncIncomplete {
		return 0
	}
	return streak + 1
}

// daemonSyncCadence backs off incomplete idle-host refreshes to the quiet
// interval. Active work keeps the short cadence; unknown state remains retryable.
func daemonSyncCadence(snapshot autopilotWakeSnapshot, wait time.Duration, syncIncomplete bool, incompleteStreak int) time.Duration {
	if !snapshot.Quiet() {
		return wait
	}
	if syncIncomplete {
		// A wait at or above the quiet interval is not an escalation target;
		// never shorten it.
		if wait >= daemonQuietSyncInterval {
			return wait
		}
		backoff := wait
		for i := 1; i < incompleteStreak; i++ {
			backoff *= 2
			if backoff >= daemonQuietSyncInterval {
				return daemonQuietSyncInterval
			}
		}
		return backoff
	}
	if wait > daemonQuietSyncInterval {
		return wait
	}
	return daemonQuietSyncInterval
}

func daemonInfo(pid int, version string) daemonapi.DaemonInfo {
	info := daemonapi.DaemonInfo{
		PID:       pid,
		Version:   version,
		StartedAt: time.Now().Unix(),
	}
	if exe, err := os.Executable(); err == nil {
		info.Executable = exe
		if stat, err := os.Stat(exe); err == nil {
			info.ExecutableModTime = stat.ModTime().Unix()
		}
	}
	return info
}

// startDaemonDeployRecovery owns persisted failed-deployment recovery
// independently from queue sync, so idle hosts are also retried.
func startDaemonDeployRecovery(database *sql.DB) *hostsyncapp.Worker {
	worker := hostsyncapp.New(database, nil, nil, nil)
	worker.StartDeploymentRecovery()
	return worker
}

// daemonPrePassHostTimeout is the per-host budget for the daemon's host sync.
// FastSyncHostTimeout is an idle-machine budget, so it is scaled by the
// machine's current load (idle × clamp(load₁ ÷ CPUs, 1, 6)): at high load a
// fixed 30s fired on the observer's own slowness and left every host
// "unknown", which holds queued jobs. A timeout still means unknown.
func daemonPrePassHostTimeout() time.Duration {
	return daemonPrePassHostTimeoutFor(sysload.LoadPerCPU())
}

func daemonPrePassHostTimeoutFor(perCPU float64) time.Duration {
	return sysload.ScaleBudgetFor(FastSyncHostTimeout, perCPU)
}

// daemonPrePassSSHTimeout scales the per-SSH-call timeout the same way.
func daemonPrePassSSHTimeout() time.Duration {
	return daemonPrePassSSHTimeoutFor(sysload.LoadPerCPU())
}

func daemonPrePassSSHTimeoutFor(perCPU float64) time.Duration {
	return sysload.ScaleBudgetFor(FastSyncTimeout, perCPU)
}

// daemonHookDispatchBudget bounds one pass's structured-hook drain. Deliveries
// left over stay pending for the next pass; without a bound, a backlog of
// timing-out hooks delayed autopilot and sync by many minutes per pass.
const daemonHookDispatchBudget = 30 * time.Second

// dispatchDaemonLifecycleHooks retries the durable structured-hook backlog.
// CLI command completion never calls this: read-only commands must return after
// producing their result, while mutation paths retain their explicit delivery
// semantics in notify.
func dispatchDaemonLifecycleHooks(database *sql.DB, cfg *config.Config) (notify.DispatchSummary, bool) {
	if database == nil {
		return notify.DispatchSummary{}, false
	}
	// The legacy notification command remains tied to the terminal transition
	// that invoked it, so the daemon never runs it; it only closes legacy
	// deliveries whose transition has passed. Retry drains run structured hooks.
	if settled, err := notify.SettleLegacyNotifications(database, time.Now()); err != nil {
		slog.Warn("daemon: settle legacy notifications", "error", err)
	} else if settled > 0 {
		slog.Info("daemon: settled legacy notifications", "count", settled)
	}
	if cfg == nil || len(cfg.Events.Hooks) == 0 {
		return notify.DispatchSummary{}, false
	}
	eventConfig := &config.Config{Events: cfg.Events}
	return notify.DispatchLifecycleEvents(database, eventConfig, daemonHookDispatchBudget), true
}

// runDaemonPass runs one daemon iteration. Hook delivery runs in both modes;
// only a planning iteration consults the pause flag and the planner, and a
// paused autopilot never reaches the planner.
func runDaemonPass(ctx context.Context, database *sql.DB, cfg *config.Config, pass int, mode orchestration.PassMode, needs campaign.NeedsSource) daemonPassResult {
	started := time.Now()
	hookSummary, hooksRan := dispatchDaemonLifecycleHooks(database, cfg)
	hookDuration := time.Since(started)
	var (
		result *orchestration.GroupedAutoPilotResult
		runErr error
	)
	if mode == orchestration.PassPlanning {
		paused, perr := orchestration.IsAutopilotPaused(database)
		if perr == nil && paused {
			runErr = orchestration.ErrAutopilotPaused
		} else {
			result, runErr = orchestration.RunGroupedAutoPilotPassGated(ctx, database, nil, fmt.Sprintf("daemon/%d", os.Getpid()), needs)
		}
	}

	outcome, wait := classifyAutopilotPass(result, runErr, autopilotRunPausedWait)
	wait = capDaemonWaitForInterruptibles(database, wait)

	out := daemonPassResult{
		pass:         pass,
		mode:         mode,
		started:      started,
		wait:         wait,
		outcome:      outcome,
		result:       result,
		runErr:       runErr,
		hooksRan:     hooksRan,
		hookSummary:  hookSummary,
		hookDuration: hookDuration,
	}
	if result != nil {
		out.blockedReasons = result.BlockedReasons
	}
	return out
}

// daemonPassResult is one daemon iteration's report to the wait loop. The pass
// is reported to the user by the loop rather than here, because the loop is
// what settles the actual wait — printing "next in" before that produced a
// number the daemon then ignored.
type daemonPassResult struct {
	pass int
	// mode records whether this iteration asked the planner for a pass;
	// only those iterations can satisfy the planning deadline.
	mode           orchestration.PassMode
	started        time.Time
	wait           time.Duration
	outcome        autopilotOutcome
	blockedReasons map[int64]string
	result         *orchestration.GroupedAutoPilotResult
	runErr         error
	// Hook dispatch runs first in the pass and is included in its duration.
	hooksRan     bool
	hookSummary  notify.DispatchSummary
	hookDuration time.Duration
}

func runDaemonHostSync(ctx context.Context, database *sql.DB, cfg *config.Config, opts syncorch.SyncOptions) syncorch.SyncResult {
	budget := daemonPrePassSyncBudget(opts)
	syncCtx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	opts.Context = syncCtx
	opts.Lifetime = ctx

	result := daemonSyncAll(database, cfg, opts)
	if ctx.Err() != nil {
		return syncorch.SyncResult{
			Warnings:     []string{"daemon host sync canceled; continuing shutdown"},
			AllCompleted: false,
		}
	}
	if syncCtx.Err() != nil && !result.AllCompleted {
		result.Warnings = append(result.Warnings, fmt.Sprintf("daemon host sync exceeded %s; state remains unknown", budget.Truncate(time.Second)))
		result.AllCompleted = false
	}
	return result
}

func daemonPrePassSyncBudget(opts syncorch.SyncOptions) time.Duration {
	budget := opts.HostTimeout
	if budget <= 0 {
		budget = daemonPrePassHostTimeout()
	}
	if opts.CloudMode != syncorch.CloudDisabled {
		cloudTimeout := opts.CloudTimeout
		if cloudTimeout > budget {
			budget = cloudTimeout
		}
	}
	if budget <= 0 {
		budget = daemonPrePassHostTimeout()
	}
	return budget + daemonPrePassSyncGrace
}

func capDaemonWaitForInterruptibles(database *sql.DB, wait time.Duration) time.Duration {
	if database == nil || wait <= daemonInterruptiblePollInterval {
		return wait
	}
	var count int
	err := database.QueryRow(`
		SELECT COUNT(*)
		  FROM launches
		 WHERE instance_type = ?
		   AND status IN (?, ?, ?, ?)`,
		cloud.InstanceTypeInterruptible,
		db.LaunchStatusLaunching,
		db.LaunchStatusRunning,
		db.LaunchStatusPaused,
		db.LaunchStatusGrace).Scan(&count)
	if err != nil || count == 0 {
		return wait
	}
	return daemonInterruptiblePollInterval
}

// daemonEffectiveWait reports how long the daemon will at most sleep, so the
// per-pass log line matches what happens next. Whichever timer is armed first
// ends the wait; the planning deadline, measured from now, bounds both. A
// paused daemon has no planning deadline and reports its timers alone.
func daemonEffectiveWait(wait, quietWait time.Duration, timerRunsPass bool, planningDeadline, now time.Time) time.Duration {
	effective := quietWait
	if timerRunsPass && wait > 0 && (effective <= 0 || wait < effective) {
		effective = wait
	}
	if !planningDeadline.IsZero() {
		untilPlanning := max(planningDeadline.Sub(now), 0)
		if effective <= 0 || effective > untilPlanning {
			effective = untilPlanning
		}
	}
	return effective
}

func emitDaemonPass(p daemonPassResult, wait time.Duration) {
	placed, launched, rebalanced, blocked := 0, 0, 0, 0
	if p.result != nil {
		placed = p.result.Placed
		launched = p.result.Launched
		rebalanced = p.result.Rebalanced
		blocked = orchestration.AutoPilotBlockedReasonCount(p.result.BlockedReasons)
	}
	parts := []string{
		fmt.Sprintf("pass %d", p.pass),
		string(p.outcome),
		fmt.Sprintf("placed=%d", placed),
		fmt.Sprintf("launched=%d", launched),
		fmt.Sprintf("rebalanced=%d", rebalanced),
		fmt.Sprintf("blocked=%d", blocked),
		fmt.Sprintf("dur=%s", time.Since(p.started).Truncate(time.Millisecond)),
	}
	if p.hooksRan {
		parts = append(parts,
			fmt.Sprintf("hooks=%d", p.hookSummary.Delivered),
			fmt.Sprintf("hookdur=%s", p.hookDuration.Truncate(time.Millisecond)))
		if p.hookSummary.Deferred {
			parts = append(parts, "hooks-deferred")
		}
	}
	if p.runErr != nil && !errors.Is(p.runErr, orchestration.ErrAutopilotPaused) && !errors.Is(p.runErr, orchestration.ErrAutopilotBusy) {
		parts = append(parts, fmt.Sprintf("err=%q", secrets.RedactText(p.runErr.Error())))
	}
	fmt.Printf("[%s] %s (next in %s)\n", util.FormatCLITime(time.Now(), "15:04:05"), strings.Join(parts, " "), wait.Truncate(time.Second))
}

func runDaemonStart(cmd *cobra.Command, args []string) error {
	paths := daemoncontrol.DefaultPaths()
	status, action, err := ensureDaemonStarted(paths, 2*time.Second)
	if err != nil {
		return err
	}
	if action == daemoncontrol.EnsureStarted && status.Installed {
		fmt.Printf("Started daemon via launchd (%s)\n", daemoncontrol.Label)
	} else if action == daemoncontrol.EnsureStarted {
		fmt.Printf("Started daemon (PID %d)\n", status.PID)
	} else if action == daemoncontrol.EnsureRestarted {
		fmt.Printf("Restarted daemon (PID %d)\n", status.PID)
	} else {
		fmt.Printf("Daemon already running (PID %d)\n", status.PID)
	}
	fmt.Printf("stdout: %s\n", paths.StdoutLog)
	fmt.Printf("stderr: %s\n", paths.StderrLog)
	return nil
}

func runDaemonStop(cmd *cobra.Command, args []string) error {
	paths := daemoncontrol.DefaultPaths()
	before, _ := daemoncontrol.CurrentStatus(paths)
	if daemoncontrol.IsInstalled(paths) {
		if err := daemoncontrol.Unload(paths); err != nil {
			return err
		}
	}
	pid, hadProcess, err := daemoncontrol.StopPID(paths, daemonStopTimeout)
	if err != nil {
		return err
	}
	if pid == 0 && before.PID > 0 && !daemoncontrol.ProcessLive(before.PID) {
		pid = before.PID
		hadProcess = before.Live
	}
	if pid > 0 {
		if err := releaseDaemonAutopilotClaim(pid, "daemon stopped"); err != nil {
			return err
		}
	}
	switch {
	case pid == 0:
		fmt.Println("Daemon is not running (no PID file)")
	case hadProcess:
		fmt.Printf("Stopped daemon (PID %d)\n", pid)
	default:
		fmt.Printf("Removed stale daemon PID file (PID %d)\n", pid)
	}
	return nil
}

func runDaemonRestart(cmd *cobra.Command, args []string) error {
	if err := runDaemonStop(cmd, args); err != nil {
		return err
	}
	return runDaemonStart(cmd, args)
}

type daemonStatusView struct {
	State             string             `json:"state"`
	PID               int                `json:"pid,omitempty"`
	PIDFile           string             `json:"pid_file"`
	StdoutLog         string             `json:"stdout_log"`
	StderrLog         string             `json:"stderr_log"`
	Installed         bool               `json:"installed"`
	LaunchdLabel      string             `json:"launchd_label"`
	ActiveBinaryStale bool               `json:"active_binary_stale,omitempty"`
	DaemonVersion     string             `json:"daemon_version,omitempty"`
	DaemonExecutable  string             `json:"daemon_executable,omitempty"`
	Autopilot         autopilotStateView `json:"autopilot"`
}

func runDaemonStatus(cmd *cobra.Command, args []string) error {
	paths := daemoncontrol.DefaultPaths()
	status, err := daemoncontrol.CurrentStatus(paths)
	if err != nil {
		return err
	}
	database, err := db.Open()
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer database.Close()
	apState, err := db.LoadAutopilotState(database)
	if err != nil {
		return fmt.Errorf("load autopilot state: %w", err)
	}
	view := daemonStatusView{
		State:             daemonProcessState(status),
		PID:               status.PID,
		PIDFile:           paths.PIDFile,
		StdoutLog:         paths.StdoutLog,
		StderrLog:         paths.StderrLog,
		Installed:         status.Installed,
		LaunchdLabel:      daemoncontrol.Label,
		ActiveBinaryStale: status.ActiveBinaryStale,
		Autopilot:         buildAutopilotStateView(apState),
	}
	if status.Metadata != nil {
		view.DaemonVersion = status.Metadata.Version
		view.DaemonExecutable = status.Metadata.Executable
	}
	if daemonStatusJSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(view)
	}
	fmt.Printf("daemon: %s", view.State)
	if status.HasPID {
		fmt.Printf(" (pid %d)", status.PID)
	}
	fmt.Println()
	if status.ActiveBinaryStale {
		fmt.Println("warning: daemon binary is older than the current weft executable; run `weft daemon restart`")
	}
	fmt.Printf("pidfile: %s\n", paths.PIDFile)
	fmt.Printf("stdout: %s\n", paths.StdoutLog)
	fmt.Printf("stderr: %s\n", paths.StderrLog)
	if status.Installed {
		fmt.Printf("launchd: installed (%s)\n", daemoncontrol.Label)
	} else {
		fmt.Println("launchd: not installed")
	}
	fmt.Println(formatAutopilotStatusText(view.Autopilot))
	return nil
}

func daemonProcessState(status daemoncontrol.Status) string {
	switch {
	case status.Live && status.ActiveBinaryStale:
		return "stale"
	case status.Live:
		return "running"
	case status.Stale:
		return "stale"
	default:
		return "stopped"
	}
}

func runDaemonInstall(cmd *cobra.Command, args []string) error {
	paths := daemoncontrol.DefaultPaths()
	installed := daemoncontrol.IsInstalled(paths)
	transition, err := daemoncontrol.InstallTransition(paths, daemonStopTimeout)
	if err != nil {
		return err
	}
	if transition.OldPID > 0 {
		if err := releaseDaemonAutopilotClaim(transition.OldPID, "daemon service updated"); err != nil {
			return err
		}
	}
	if installed {
		fmt.Println("Updated daemon launchd service")
	} else {
		fmt.Println("Installed daemon launchd service")
	}
	fmt.Printf("plist: %s\n", paths.PlistFile)
	return nil
}

func releaseDaemonAutopilotClaim(pid int, summary string) error {
	database, err := db.Open()
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer database.Close()
	if err := db.ReleaseAutopilotPass(database, pid, 0, summary, context.Canceled, db.AutopilotPassErrorCanceled); err != nil {
		return fmt.Errorf("release daemon autopilot claim: %w", err)
	}
	return nil
}

func runDaemonUninstall(cmd *cobra.Command, args []string) error {
	paths := daemoncontrol.DefaultPaths()
	if !daemoncontrol.IsInstalled(paths) {
		fmt.Println("Daemon launchd service is not installed")
		return nil
	}
	if err := daemoncontrol.Uninstall(paths); err != nil {
		return err
	}
	fmt.Println("Uninstalled daemon launchd service")
	return nil
}

func runDaemonLogs(cmd *cobra.Command, args []string) error {
	paths := daemoncontrol.DefaultPaths()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return printDaemonLogs(ctx, paths, daemonLogsFollow)
}

func printDaemonLogs(ctx context.Context, paths daemoncontrol.Paths, follow bool) error {
	offsets := map[string]int64{}
	for _, path := range []string{paths.StdoutLog, paths.StderrLog} {
		n, err := printLogFile(os.Stdout, path, 0)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		offsets[path] = n
	}
	if !follow {
		return nil
	}
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			for _, path := range []string{paths.StdoutLog, paths.StderrLog} {
				n, err := printLogFile(os.Stdout, path, offsets[path])
				if err != nil && !errors.Is(err, os.ErrNotExist) {
					return err
				}
				offsets[path] = n
			}
		}
	}
}

func printLogFile(out io.Writer, path string, offset int64) (int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return offset, err
	}
	defer f.Close()
	stat, err := f.Stat()
	if err != nil {
		return offset, err
	}
	size := stat.Size()
	if offset > size {
		offset = 0
	}
	if offset == size {
		return size, nil
	}
	if _, err := f.Seek(offset, io.SeekStart); err != nil {
		return offset, err
	}
	if offset == 0 {
		fmt.Fprintf(out, "==> %s (historical log; undated entries have unknown age) <==\n", path)
	}
	if _, err := io.Copy(out, f); err != nil {
		return offset, err
	}
	return size, nil
}
