package hostsync

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"time"

	"github.com/osteele/weft/internal/agentdeploy"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/inventory"
	"github.com/osteele/weft/internal/queuerunner"
	"github.com/osteele/weft/internal/slack"
)

var (
	findHostSpecFunc               = inventory.FindHost
	localAgentVersionFunc          = agentdeploy.LocalAgentVersionForTarget
	ensureAgentUpToDateFunc        = agentdeploy.EnsureAgentUpToDateWithOptions
	checkQueueRunnerSupervisorFunc = func(host string, spec *inventory.HostSpec) (queuerunner.SupervisorCheck, error) {
		if spec != nil && strings.EqualFold(spec.OS, "linux") {
			return queuerunner.SupervisorCheck{State: "unknown"}, nil
		}
		return CheckQueueRunnerSupervisor(host, spec)
	}
	runnerProcessAliveFunc   = queuerunner.RunnerProcessAlive
	ensureRcloneConfigFunc   = agentdeploy.EnsureRcloneConfig
	loadConfigFunc           = config.Load
	getSlackWebhookFunc      = slack.GetWebhook
	deployNotifyScriptFunc   = slack.DeployNotifyScript
	buildRunnerEnvPrefixFunc = slack.BuildRunnerEnvPrefix
	ensureRunnerStartedFunc  = func(host, envPrefix, r2Bucket, r2QueueHost string, setupTimeout time.Duration, supervisor queuerunner.SupervisorCheck, runnerAlive bool) (bool, error) {
		command := queuerunner.RunnerCommandForHost(envPrefix, r2Bucket, r2QueueHost, setupTimeout)
		return queuerunner.EnsureRunnerStartedWithSupervisorCheck(host, command, supervisor, runnerAlive)
	}
	ensureQueueRunnerSupervisorFunc    = queuerunner.BootstrapQueueRunnerSupervisor
	ensureQueueRunnerFallbackFunc      = ensureQueueRunnerFallback
	kickstartQueueRunnerSupervisorFunc = queuerunner.KickstartQueueRunnerSupervisor
	restartRunnerFunc                  = func(host string) error {
		return queuerunner.NewRunner(host).SendRestartSignal()
	}
	nowFunc = time.Now
)

// CheckQueueRunnerSupervisor probes the runner account's LaunchAgent without
// changing its plist or loaded service.
func CheckQueueRunnerSupervisor(host string, spec *inventory.HostSpec) (queuerunner.SupervisorCheck, error) {
	var bucket, queueHost string
	var setupTimeout time.Duration
	if cfg, err := loadConfigFunc(); err == nil && cfg != nil && cfg.R2Settings().Bucket != "" {
		bucket = cfg.R2Settings().Bucket
		if cfg.HostQueueTransport(host) == "r2_pull" {
			queueHost = host
		}
	}
	env := buildRunnerEnvPrefixFunc()
	if spec != nil {
		env += spec.BenchmarkEnvPrefix()
		setupTimeout = spec.SetupTimeoutDuration()
	}
	command := queuerunner.RunnerCommandForHost(env, bucket, queueHost, setupTimeout)
	return queuerunner.CheckLaunchAgent(host, command)
}

// EnsureQueueRunnerSupervisor installs or refreshes the per-user LaunchAgent.
// Handover exits the runner without waiting for active jobs; the successor
// recovers their persisted Running entries and wrapper status files. A failed
// change may already have stopped the runner, so the failure path restores one
// before reporting the error.
func EnsureQueueRunnerSupervisor(host string, spec *inventory.HostSpec, check queuerunner.SupervisorCheck, tmuxPresent bool) (queuerunner.SupervisorCheck, bool, error) {
	updated, err := ensureQueueRunnerSupervisorFunc(host, check, tmuxPresent)
	if err != nil {
		started, restoreErr := restoreQueueRunnerAfterFailedSupervisorChange(host, spec)
		if restoreErr != nil {
			return updated, started, fmt.Errorf("%w; %v", err, restoreErr)
		}
		if started {
			return updated, true, fmt.Errorf("%w; a replacement queue runner was started", err)
		}
		return updated, false, err
	}
	if updated.State == db.HostQueueSupervisorNeedsGUI {
		started, err := ensureQueueRunnerFallbackFunc(host, spec, updated)
		return updated, started, err
	}
	return updated, false, nil
}

// restoreQueueRunnerAfterFailedSupervisorChange starts a runner when none is
// running: the loaded LaunchAgent if there is one, otherwise tmux. Unknown
// liveness or supervisor state starts nothing, since a second runner would
// contend with one this check could not see.
func restoreQueueRunnerAfterFailedSupervisorChange(host string, spec *inventory.HostSpec) (bool, error) {
	alive, err := runnerProcessAliveFunc(host)
	if err != nil {
		return false, fmt.Errorf("queue runner status unknown after the failed change: %w", err)
	}
	if alive {
		return false, nil
	}
	current, err := checkQueueRunnerSupervisorFunc(host, spec)
	if err != nil {
		return false, fmt.Errorf("no queue runner is running and LaunchAgent status is unknown: %w", err)
	}
	if current.Loaded {
		started, err := kickstartQueueRunnerSupervisorFunc(host, current)
		if err != nil {
			return started, fmt.Errorf("no queue runner is running; restarting the loaded LaunchAgent failed: %w", err)
		}
		return started, nil
	}
	if queuerunner.LaunchAgentOwnershipUnknown(current) {
		return false, fmt.Errorf("no queue runner is running and LaunchAgent status is unknown; not starting tmux")
	}
	started, err := ensureQueueRunnerFallbackFunc(host, spec, current)
	if err != nil {
		return started, fmt.Errorf("no queue runner is running; starting the tmux fallback failed: %w", err)
	}
	return started, nil
}

// SupervisorChangeStopsRunner reports whether installing or refreshing the
// LaunchAgent requires stopping or handing over a live runner. It does not
// gate the change on queue idleness: running jobs survive through their
// process-group and status-file recovery contract.
func SupervisorChangeStopsRunner(check queuerunner.SupervisorCheck, tmuxPresent bool) bool {
	return check.State == string(db.HostQueueSupervisorLoadedOutdated) ||
		(tmuxPresent && !check.Loaded && (check.State == string(db.HostQueueSupervisorNotInstalled) || check.DomainUnavailable))
}

func ensureQueueRunnerFallback(host string, spec *inventory.HostSpec, check queuerunner.SupervisorCheck) (bool, error) {
	var bucket, queueHost string
	if cfg, err := loadConfigFunc(); err == nil && cfg != nil && cfg.R2Settings().Bucket != "" {
		bucket = cfg.R2Settings().Bucket
		if cfg.HostQueueTransport(host) == "r2_pull" {
			queueHost = host
		}
	}
	env := buildRunnerEnvPrefixFunc()
	var setupTimeout time.Duration
	if spec != nil {
		env += spec.BenchmarkEnvPrefix()
		setupTimeout = spec.SetupTimeoutDuration()
	}
	command := queuerunner.RunnerCommandForHost(env, bucket, queueHost, setupTimeout)
	return queuerunner.EnsureRunnerStartedWithSupervisorCheck(host, command, check, false)
}

// EnsureQueueRunnerStarted is the no-database variant for manual callers that
// already coordinate their own deployment state.
func EnsureQueueRunnerStarted(host string) (bool, error) {
	return ensureQueueRunnerStarted(nil, host, agentdeploy.EnsureAgentOptions{Output: os.Stderr}, false, true)
}

// EnsureQueueRunnerStartedWithDatabase is used by automatic startup paths.
func EnsureQueueRunnerStartedWithDatabase(database *sql.DB, host string) (bool, error) {
	return ensureQueueRunnerStarted(database, host, agentdeploy.EnsureAgentOptions{Output: os.Stderr}, false, false)
}

// EnsureQueueRunnerStartedManualWithDatabase serializes a user-requested
// deployment and bypasses automatic retry backoff.
func EnsureQueueRunnerStartedManualWithDatabase(database *sql.DB, host string) (bool, error) {
	return ensureQueueRunnerStarted(database, host, agentdeploy.EnsureAgentOptions{Output: os.Stderr}, false, true)
}

func EnsureQueueRunnerStartedQuiet(host string) (bool, error) {
	return EnsureQueueRunnerStartedQuietWithDatabase(nil, host)
}

func EnsureQueueRunnerStartedQuietWithDatabase(database *sql.DB, host string) (bool, error) {
	return ensureQueueRunnerStartedQuiet(database, host, false)
}

func ensureQueueRunnerStartedQuiet(database *sql.DB, host string, retryOnly bool) (bool, error) {
	return ensureQueueRunnerStarted(database, host, agentdeploy.EnsureAgentOptions{
		Output: io.Discard,
		OnProgress: func(phase string) {
			agentdeploy.SetBuildPhase(host, phase)
			slog.Info("agent deploy progress", "component", "hostsync", "host", host, "phase", phase)
		},
	}, retryOnly, false)
}

func ensureQueueRunnerStarted(database *sql.DB, host string, agentOpts agentdeploy.EnsureAgentOptions, retryOnly, manual bool) (bool, error) {
	spec := findHostSpecFunc(host)
	if retryOnly && spec == nil {
		return false, nil
	}
	deployed := false
	targetVersion := ""
	recoverRunner := false
	supervisorOwnsStartup := false
	var recoveryState *db.HostAgentState
	if spec != nil && database != nil {
		lock, err := agentdeploy.AcquireDeploymentLock(host)
		if err != nil {
			return false, err
		}
		defer lock.Close()
		recoveryState, err = db.GetHostAgentState(context.Background(), database, host)
		if err != nil {
			return false, fmt.Errorf("read agent recovery state: %w", err)
		}
		recoverRunner = recoveryState != nil && recoveryState.DeployLastError != ""
		if retryOnly && !recoverRunner {
			return false, nil
		}
		if recoverRunner && !manual && !hostAgentDeployRetryDue(context.Background(), database, host) {
			if retryOnly {
				return false, nil
			}
			retryAt := recoveryState.DeployNextRetryAt
			if retryAt == 0 {
				return false, fmt.Errorf("agent deployment retry is not currently eligible")
			}
			return false, fmt.Errorf("agent deployment retry scheduled for %s", time.Unix(retryAt, 0).UTC().Format(time.RFC3339))
		}
	}
	if spec != nil {
		if database != nil {
			agentOpts.OnDesiredVersion = func(version string) { targetVersion = version }
			agentOpts.OnVerified = func(version string) {
				if err := db.RecordHostAgentDeployment(database, host, version, nowFunc()); err != nil {
					slog.Warn("failed to cache verified agent", "component", "hostsync", "host", host, "error", err)
				}
			}
		}
		var err error
		deployed, err = ensureAgentUpToDateFunc(host, *spec, agentOpts)
		if err != nil {
			recordHostAgentDeployFailure(database, host, targetVersion, err)
			return false, fmt.Errorf("agent deploy failed: %w", err)
		}
	}

	var r2Bucket, r2QueueHost string
	if cfg, err := loadConfigFunc(); err == nil && cfg != nil && cfg.R2Settings().Bucket != "" {
		r2Bucket = cfg.R2Settings().Bucket
		if cfg.HostQueueTransport(host) == "r2_pull" {
			r2QueueHost = host
		}
		cloudR2, err := cfg.R2Settings().ToCloudR2Config()
		if err != nil {
			return false, fmt.Errorf("deploy rclone config: %w", err)
		}
		if err := ensureRcloneConfigFunc(host, cloudR2); err != nil {
			slog.Warn("failed to deploy rclone config", "host", host, "error", err)
		}
	}

	slackWebhook, err := getSlackWebhookFunc()
	if err != nil {
		return false, fmt.Errorf("read Slack webhook: %w", err)
	}
	deployNotifyScriptFunc(host, slackWebhook)
	envVars := buildRunnerEnvPrefixFunc()
	var setupTimeout time.Duration
	if spec != nil {
		envVars += spec.BenchmarkEnvPrefix()
		setupTimeout = spec.SetupTimeoutDuration()
	}

	started := false
	var startErr error
	var supervisor queuerunner.SupervisorCheck
	runnerAlive := false
	if !supervisorOwnsStartup {
		var probeErr error
		supervisor, probeErr = checkQueueRunnerSupervisorFunc(host, spec)
		if probeErr != nil {
			supervisor.State = string(db.HostQueueSupervisorUnknown)
		}
		if probeErr == nil && supervisor.Loaded || probeErr != nil || (supervisor.Supported && supervisor.State == string(db.HostQueueSupervisorUnknown)) {
			runnerAlive, startErr = runnerProcessAliveFunc(host)
			if startErr != nil {
				return false, fmt.Errorf("check queue runner process on %s: %w", host, startErr)
			}
			if runnerAlive {
				supervisorOwnsStartup = true
			} else if probeErr != nil {
				// Without the probe a loaded LaunchAgent cannot be ruled out,
				// and a tmux runner would take the lock from it.
				startErr = fmt.Errorf("no queue runner is running and its LaunchAgent status is unknown; not starting tmux: %w", probeErr)
			}
		}
	}
	if !supervisorOwnsStartup && startErr == nil {
		started, startErr = ensureRunnerStartedFunc(host, envVars, r2Bucket, r2QueueHost, setupTimeout, supervisor, runnerAlive)
	}
	if err := startErr; err != nil {
		// Persist start failures too, including a current installed binary; an
		// idle host otherwise has no later job-driven pass to recover it.
		recordHostAgentDeployFailure(database, host, targetVersion, err)
		return false, fmt.Errorf("queue runner start failed: %w", err)
	}
	if (deployed || recoverRunner) && !started {
		if err := restartRunnerFunc(host); err != nil {
			recordHostAgentDeployFailure(database, host, targetVersion, err)
			return false, fmt.Errorf("queue runner restart after agent update failed: %w", err)
		}
		clearHostAgentDeployFailure(database, host, recoveryState)
		return true, nil
	}
	clearHostAgentDeployFailure(database, host, recoveryState)
	return started, nil
}

func recordHostAgentDeployFailure(database *sql.DB, host, targetVersion string, err error) {
	if database == nil || err == nil {
		return
	}
	if recordErr := db.RecordHostAgentDeployFailure(database, host, targetVersion, err.Error(), nowFunc()); recordErr != nil {
		slog.Warn("failed to cache agent deploy failure", "component", "hostsync", "host", host, "error", recordErr)
	}
}

func clearHostAgentDeployFailure(database *sql.DB, host string, expected *db.HostAgentState) {
	if database == nil {
		return
	}
	if err := db.ClearHostAgentDeployFailure(database, host, expected, nowFunc()); err != nil {
		slog.Warn("failed to clear agent deploy failure", "component", "hostsync", "host", host, "error", err)
	}
}

func hostAgentDeployRetryDue(ctx context.Context, database *sql.DB, host string) bool {
	if database == nil {
		return false
	}
	state, err := db.GetHostAgentState(ctx, database, host)
	if err != nil {
		slog.Debug("failed to inspect agent deploy retry state", "component", "hostsync", "host", host, "error", err)
		return false
	}
	if state == nil || state.DeployLastError == "" {
		return false
	}
	spec := findHostSpecFunc(host)
	if spec == nil {
		return false
	}
	if state.DeployNextRetryAt == 0 || nowFunc().Unix() >= state.DeployNextRetryAt {
		return true
	}
	// Unknown failed targets cannot be compared with the current source.
	if state.DeployTargetVersion == "" {
		return false
	}
	desiredVersion := ""
	if version, err := localAgentVersionFunc(spec.OS, spec.Arch); err == nil {
		desiredVersion = version
	}
	due, err := db.HostAgentDeployRetryDue(ctx, database, host, desiredVersion, nowFunc())
	if err != nil {
		slog.Debug("failed to inspect agent deploy retry state", "component", "hostsync", "host", host, "error", err)
		return false
	}
	return due
}
