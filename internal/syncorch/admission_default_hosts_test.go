package syncorch

import (
	"context"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
)

// The default sync set gains exactly the idle cordoned hosts whose cordon is
// due for delivery; every other host is selected exactly as before.
func TestDefaultSyncHostsAddsOnlyIdleCordonedHostsAwaitingDelivery(t *testing.T) {
	t.Cleanup(config.SetConfigPathsForTesting(filepath.Join(t.TempDir(), "config.toml"), filepath.Join(t.TempDir(), "config.yaml")))
	database := db.SetupTestDB(t)
	ctx := context.Background()
	for _, host := range []string{"sync-active-open", "sync-active-cordoned"} {
		if _, err := db.RecordQueued(database, host, "/tmp", "true", "default host fixture"); err != nil {
			t.Fatal(err)
		}
	}
	for _, host := range []string{"sync-idle-open", "sync-idle-cordoned", "sync-idle-acked", "sync-idle-recent", "sync-idle-released"} {
		if err := db.UpsertInventoryExecutionTarget(database, host); err != nil {
			t.Fatal(err)
		}
	}
	sorted := func(hosts []string, err error) []string {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		hosts = slices.Clone(hosts)
		slices.Sort(hosts)
		return hosts
	}

	before := sorted(DefaultSyncHosts(ctx, database))
	if want := []string{"sync-active-cordoned", "sync-active-open"}; !slices.Equal(before, want) {
		t.Fatalf("default hosts without cordons = %v, want %v", before, want)
	}

	cordon := func(host string) {
		t.Helper()
		if err := db.SetInventoryExecutionTargetCordoned(database, host, true, "drain"); err != nil {
			t.Fatal(err)
		}
	}
	cordon("sync-active-cordoned")
	cordon("sync-idle-cordoned")
	cordon("sync-idle-acked")
	if _, err := db.RecordInventoryHostAdmissionObservation(ctx, database, "sync-idle-acked", 1, true, time.Now()); err != nil {
		t.Fatal(err)
	}
	cordon("sync-idle-recent")
	if err := db.RecordInventoryHostAdmissionUnobserved(ctx, database, "sync-idle-recent", db.HostAdmissionObservationUnknown, "connection refused", time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	cordon("sync-idle-released")
	if err := db.SetInventoryExecutionTargetCordonedManually(database, "sync-idle-released", false, ""); err != nil {
		t.Fatal(err)
	}

	after := sorted(DefaultSyncHosts(ctx, database))
	want := append(slices.Clone(before), "sync-idle-cordoned")
	slices.Sort(want)
	if !slices.Equal(after, want) {
		t.Fatalf("default hosts with cordons = %v, want %v", after, want)
	}
}
