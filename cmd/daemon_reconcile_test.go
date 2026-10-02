package cmd

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/osteele/weft/internal/campaign"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/syncorch"
)

// Each reconcile runs synchronously under its own deadline, which is far
// longer than the provider listing it waits on, and the lease outlives it so
// another process cannot start a concurrent reconcile part-way through.
func TestRunDaemonReconcileRunsSynchronouslyWithItsOwnBudget(t *testing.T) {
	old := daemonSyncCloud
	t.Cleanup(func() { daemonSyncCloud = old })

	var got syncorch.CloudSyncOptions
	var remaining time.Duration
	daemonSyncCloud = func(_ *config.Config, _ *sql.DB, opts syncorch.CloudSyncOptions) syncorch.CloudSyncResult {
		got = opts
		if deadline, ok := opts.Context.Deadline(); ok {
			remaining = time.Until(deadline)
		}
		return syncorch.CloudSyncResult{Completed: true}
	}
	reconciler := campaign.NewReconciler()
	runDaemonReconcile(context.Background(), nil, nil, reconciler)

	if got.Timeout != 0 {
		t.Fatalf("Timeout = %s, want 0 (synchronous under the context deadline)", got.Timeout)
	}
	if remaining < daemonReconcileBudget-time.Minute || remaining > daemonReconcileBudget {
		t.Fatalf("context deadline in %s, want about %s", remaining, daemonReconcileBudget)
	}
	if daemonReconcileBudget < 5*time.Minute {
		t.Fatalf("budget %s does not cover a 1m30s provider listing plus instance checks", daemonReconcileBudget)
	}
	if got.LeaseTTL <= daemonReconcileBudget {
		t.Fatalf("LeaseTTL = %s, must outlive the %s budget", got.LeaseTTL, daemonReconcileBudget)
	}
	if got.Reconciler != reconciler || !got.SyncResults {
		t.Fatalf("options = %+v", got)
	}
}

func TestReconcileStaleness(t *testing.T) {
	database := setupDaemonTestDB(t)
	now := time.Now()

	if _, stale := reconcileStaleness(database, now); stale {
		t.Fatal("stale with no live rentals")
	}
	if _, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning}); err != nil {
		t.Fatal(err)
	}
	if msg, stale := reconcileStaleness(database, now); !stale {
		t.Fatal("live rental with no completed reconcile ever is not stale")
	} else if msg == "" {
		t.Fatal("empty staleness message")
	}
	if err := db.RecordCloudSync(database, now.Add(-daemonReconcileStaleAfter-time.Minute)); err != nil {
		t.Fatal(err)
	}
	if _, stale := reconcileStaleness(database, now); !stale {
		t.Fatal("reconcile older than the bound is not stale")
	}
	if err := db.RecordCloudSync(database, now.Add(-time.Minute)); err != nil {
		t.Fatal(err)
	}
	if _, stale := reconcileStaleness(database, now); stale {
		t.Fatal("recent reconcile reported stale")
	}
}

func TestReconcileStalenessAlarmRaisesOncePerEpisode(t *testing.T) {
	database := setupDaemonTestDB(t)
	if _, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning}); err != nil {
		t.Fatal(err)
	}
	alarm := &reconcileStalenessAlarm{}
	now := time.Now()
	alarm.check(database, now)
	if !alarm.raised {
		t.Fatal("alarm not raised")
	}
	alarm.check(database, now)
	if !alarm.raised {
		t.Fatal("alarm cleared without a completed reconcile")
	}
	if err := db.RecordCloudSync(database, now); err != nil {
		t.Fatal(err)
	}
	alarm.check(database, now)
	if alarm.raised {
		t.Fatal("alarm still raised after a completed reconcile")
	}
}
