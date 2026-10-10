package hostsync

import (
	"database/sql"
	"fmt"
	"io"
	"log/slog"
	"os"
	"time"

	"github.com/osteele/weft/internal/agentdeploy"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/inventory"
	"github.com/osteele/weft/internal/queuerunner"
	"github.com/osteele/weft/internal/slack"
)

var (
	findHostSpecFunc         = inventory.FindHost
	ensureAgentUpToDateFunc  = agentdeploy.EnsureAgentUpToDateWithOptions
	ensureRcloneConfigFunc   = agentdeploy.EnsureRcloneConfig
	loadConfigFunc           = config.Load
	getSlackWebhookFunc      = slack.GetWebhook
	deployNotifyScriptFunc   = slack.DeployNotifyScript
	buildRunnerEnvPrefixFunc = slack.BuildRunnerEnvPrefix
	ensureRunnerStartedFunc  = func(host, envPrefix, r2Bucket, r2QueueHost string, setupTimeout time.Duration) (bool, error) {
		runner := queuerunner.NewRunner(host)
		return runner.EnsureStartedForHost(envPrefix, r2Bucket, r2QueueHost, setupTimeout)
	}
	restartRunnerFunc = func(host string) error {
		return queuerunner.NewRunner(host).SendRestartSignal()
	}
)

// EnsureQueueRunnerStarted ensures the queue runner is present and running.
// Subprocess output from agent builds is streamed to os.Stderr; for callers
// that render their own UI (autopilot/TUI) use EnsureQueueRunnerStartedQuiet.
// It does not record the verified agent version; callers holding the state
// database use EnsureQueueRunnerStartedWithDatabase.
func EnsureQueueRunnerStarted(host string) (bool, error) {
	return ensureQueueRunnerStarted(nil, host, agentdeploy.EnsureAgentOptions{Output: os.Stderr})
}

// EnsureQueueRunnerStartedWithDatabase is EnsureQueueRunnerStarted that also
// records the installed agent fingerprint once deployment verification
// succeeds, so `weft host agent-status` sees what is deployed.
func EnsureQueueRunnerStartedWithDatabase(database *sql.DB, host string) (bool, error) {
	return ensureQueueRunnerStarted(database, host, agentdeploy.EnsureAgentOptions{Output: os.Stderr})
}

// EnsureQueueRunnerStartedQuiet is like EnsureQueueRunnerStarted but suppresses
// raw subprocess output and publishes build phases via
// agentdeploy.SetBuildPhase so a TUI can render them.
func EnsureQueueRunnerStartedQuiet(host string) (bool, error) {
	return EnsureQueueRunnerStartedQuietWithDatabase(nil, host)
}

// EnsureQueueRunnerStartedQuietWithDatabase also records the installed agent
// fingerprint after deployment verification succeeds.
func EnsureQueueRunnerStartedQuietWithDatabase(database *sql.DB, host string) (bool, error) {
	return ensureQueueRunnerStarted(database, host, agentdeploy.EnsureAgentOptions{
		Output: io.Discard,
		OnProgress: func(phase string) {
			agentdeploy.SetBuildPhase(host, phase)
			slog.Info("agent deploy progress", "component", "hostsync", "host", host, "phase", phase)
		},
	})
}

func ensureQueueRunnerStarted(database *sql.DB, host string, agentOpts agentdeploy.EnsureAgentOptions) (bool, error) {
	spec := findHostSpecFunc(host)
	deployed := false
	if spec != nil {
		if database != nil {
			agentOpts.OnVerified = func(version string) {
				if err := db.RecordHostAgentDeployment(database, host, version, time.Now()); err != nil {
					slog.Warn("failed to cache verified agent", "component", "hostsync", "host", host, "error", err)
				}
			}
		}
		var err error
		deployed, err = ensureAgentUpToDateFunc(host, *spec, agentOpts)
		if err != nil {
			return false, fmt.Errorf("agent deploy failed: %w", err)
		}
	}

	var r2Bucket, r2QueueHost string
	if cfg, err := loadConfigFunc(); err == nil && cfg != nil && cfg.R2Settings().Bucket != "" {
		r2Bucket = cfg.R2Settings().Bucket
		if cfg.HostQueueTransport(host) == "r2_pull" {
			r2QueueHost = host
		}
		if err := ensureRcloneConfigFunc(host, cfg.R2Settings().ToCloudR2Config()); err != nil {
			slog.Warn("failed to deploy rclone config", "host", host, "error", err)
		}
	}

	slackWebhook := getSlackWebhookFunc()
	deployNotifyScriptFunc(host, slackWebhook)
	envVars := buildRunnerEnvPrefixFunc()

	var setupTimeout time.Duration
	if spec != nil {
		envVars += spec.BenchmarkEnvPrefix()
		setupTimeout = spec.SetupTimeoutDuration()
	}

	started, err := ensureRunnerStartedFunc(host, envVars, r2Bucket, r2QueueHost, setupTimeout)
	if err != nil {
		return false, fmt.Errorf("queue runner start failed: %w", err)
	}
	if deployed && !started {
		if err := restartRunnerFunc(host); err != nil {
			return false, fmt.Errorf("queue runner restart after agent update failed: %w", err)
		}
		return true, nil
	}
	return started, nil
}
