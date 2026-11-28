package cmd

import (
	"context"
	"database/sql"
	"log/slog"
	"strings"
	"time"

	hostsyncapp "github.com/osteele/weft/internal/app/hostsync"
	"github.com/osteele/weft/internal/config"
	logutil "github.com/osteele/weft/internal/logging"
	"github.com/osteele/weft/internal/secrets"
	"github.com/osteele/weft/internal/syncorch"
)

const daemonActiveHostSyncInterval = 5 * time.Second

// startDaemonHostSync owns its worker until shutdown, before the DB is closed.
func startDaemonHostSync(ctx context.Context, database *sql.DB, cfg *config.Config) func() {
	workerCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		runDaemonHostSyncLoop(workerCtx, database, cfg)
	}()
	return func() {
		cancel()
		<-done
	}
}

// Inventory dispatch must keep making progress while placement waits on rental
// providers. Host synchronization retains its existing deadline and queue fences.
func runDaemonHostSyncLoop(ctx context.Context, database *sql.DB, cfg *config.Config) {
	if ctx.Err() != nil {
		return
	}
	changes := openDBChangeSource("daemon host sync")
	if changes != nil {
		defer changes.Close()
	}
	incompleteStreak := 0
	for ctx.Err() == nil {
		result := runDaemonHostSync(ctx, database, cfg, syncorch.SyncOptions{
			SSHTimeout:       daemonPrePassSSHTimeout(),
			HostTimeout:      daemonPrePassHostTimeout(),
			CloudMode:        syncorch.CloudDisabled,
			StartQueueRunner: true,
			EnsureQueueRunner: func(host string) (bool, error) {
				return hostsyncapp.EnsureQueueRunnerStartedWithDatabase(database, host)
			},
			Verbose: verbose,
		})
		if ctx.Err() != nil {
			return
		}
		for _, warning := range result.Warnings {
			if strings.HasPrefix(warning, "daemon host sync exceeded ") && strings.HasSuffix(warning, "; state remains unknown") {
				logutil.WarnDaemonCoalesced(slog.Default(), logutil.SiteDaemonHostUnknown, "host-sync-budget", "daemon host sync", "source", "host-sync-budget", "detail", warning)
			} else {
				slog.Warn("daemon host sync", "detail", secrets.RedactText(warning))
			}
		}
		for _, host := range result.HostsUnreachable {
			logutil.WarnDaemonCoalesced(slog.Default(), logutil.SiteDaemonHostUnknown, host, "daemon host status unknown", "host", host, "reason", "unreachable")
		}
		for _, host := range result.HostsSlow {
			logutil.WarnDaemonCoalesced(slog.Default(), logutil.SiteDaemonHostUnknown, host, "daemon host status unknown", "host", host, "reason", "slow")
		}
		incomplete := !result.AllCompleted
		incompleteStreak = nextIncompleteSyncStreak(incompleteStreak, incomplete)
		// Cadence selection is advisory; a blocked read must not prevent the
		// next inventory dispatch attempt.
		snapshotCtx, cancelSnapshot := context.WithTimeout(ctx, daemonActiveHostSyncInterval)
		snapshot, err := readAutopilotWakeSnapshot(snapshotCtx, database)
		cancelSnapshot()
		wait := daemonActiveHostSyncInterval
		if err != nil {
			slog.Warn("daemon host sync wake state unknown", "error", secrets.RedactText(err.Error()))
		} else {
			wait = daemonSyncCadence(snapshot, wait, incomplete, incompleteStreak)
		}
		_, reason := waitForAutopilotInvalidation(ctx, autopilotWaitParams{
			changeSource: changes,
			database:     database,
			baseline:     snapshot,
			wait:         wait,
			quietWait:    wait,
			label:        "daemon host sync",
		})
		if reason == autopilotWakeDone {
			return
		}
	}
}
