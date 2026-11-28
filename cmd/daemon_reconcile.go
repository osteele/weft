package cmd

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"time"

	"github.com/osteele/weft/internal/campaign"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/secrets"
	"github.com/osteele/weft/internal/syncorch"
)

const (
	// daemonReconcileBudget bounds one cloud reconcile. Every rental watchdog
	// runs inside the reconcile, so the bound must exceed the slowest provider
	// call it waits on (vastai show instances is cut off at 1m30s) with room
	// for the instance checks after it. The 30s pre-pass deadline this
	// replaces was always exceeded on a loaded laptop, and rentals with no
	// agent ran 2.5h past their bootstrap deadline.
	daemonReconcileBudget = 10 * time.Minute
	// daemonReconcileInterval is the pause between reconciles.
	daemonReconcileInterval = time.Minute
	// daemonReconcileStaleAfter is how long live rentals may go without a
	// completed reconcile before the daemon reports that their watchdogs are
	// not running.
	daemonReconcileStaleAfter = 15 * time.Minute
)

var daemonSyncCloud = syncorch.SyncCloud

// runDaemonReconcileLoop reconciles cloud instances on its own cadence,
// independent of autopilot passes, so a long pass or a slow provider cannot
// starve the rental watchdogs. Each reconcile runs to completion or to its
// deadline before the next starts; the cloud-sync lease keeps it from running
// alongside another process's reconcile.
func runDaemonReconcileLoop(ctx context.Context, database *sql.DB, cfg *config.Config, reconciler *campaign.Reconciler) {
	alarm := &reconcileStalenessAlarm{}
	for {
		runDaemonReconcile(ctx, database, cfg, reconciler)
		if ctx.Err() != nil {
			return
		}
		alarm.check(database, time.Now())
		select {
		case <-ctx.Done():
			return
		case <-time.After(daemonReconcileInterval):
		}
	}
}

func runDaemonReconcile(ctx context.Context, database *sql.DB, cfg *config.Config, reconciler *campaign.Reconciler) {
	reconcileCtx, cancel := context.WithTimeout(ctx, daemonReconcileBudget)
	defer cancel()
	// Timeout 0: run synchronously under reconcileCtx. The bounded mode
	// returns at its deadline while the worker drains in the background,
	// which would let the next iteration overlap it.
	result := daemonSyncCloud(cfg, database, syncorch.CloudSyncOptions{
		Context:     reconcileCtx,
		Reconciler:  reconciler,
		LeaseTTL:    daemonReconcileBudget + time.Minute,
		SyncResults: true,
	})
	for _, warning := range result.Warnings {
		slog.Warn("daemon cloud reconcile", "detail", secrets.RedactText(warning))
	}
	if ctx.Err() == nil && reconcileCtx.Err() != nil {
		slog.Warn("daemon cloud reconcile exceeded its deadline", "budget", daemonReconcileBudget)
	}
}

// reconcileStalenessAlarm reports, once per episode, that live rentals have
// gone without a completed reconcile. Silence here hid a 2.5h outage of every
// rental watchdog.
type reconcileStalenessAlarm struct {
	raised bool
}

func (a *reconcileStalenessAlarm) check(database *sql.DB, now time.Time) {
	message, stale := reconcileStaleness(database, now)
	switch {
	case stale && !a.raised:
		a.raised = true
		slog.Error("rental watchdogs are not running", "detail", message)
	case !stale && a.raised:
		a.raised = false
		slog.Info("cloud reconcile completed again; rental watchdogs running")
	}
}

// reconcileStaleness reports whether non-terminal rentals exist while the last
// completed cloud reconcile is older than daemonReconcileStaleAfter. A failed
// read reports nothing: it is not evidence of staleness.
func reconcileStaleness(database *sql.DB, now time.Time) (string, bool) {
	launches, err := db.ListNonTerminalLaunches(database)
	if err != nil || len(launches) == 0 {
		return "", false
	}
	last := db.GetLastCloudSync(database)
	if !last.IsZero() && now.Sub(last) < daemonReconcileStaleAfter {
		return "", false
	}
	age := "never"
	if !last.IsZero() {
		age = now.Sub(last).Truncate(time.Second).String() + " ago"
	}
	return fmt.Sprintf("%d live rental(s); last completed cloud reconcile: %s", len(launches), age), true
}
