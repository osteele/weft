package syncorch

import (
	"context"
	"slices"
	"testing"

	"github.com/osteele/weft/internal/db"
)

func TestDefaultSyncHostsKeepsConfirmedActiveHostsWhenTelemetryDiscoveryFails(t *testing.T) {
	database := db.SetupTestDB(t)
	const host = "host-alpha"
	if _, err := db.RecordQueued(database, host, "/tmp", "true", "private discovery fixture"); err != nil {
		t.Fatal(err)
	}
	hosts, err := DefaultSyncHosts(context.Background(), database)
	if err != nil || !slices.Contains(hosts, host) {
		t.Fatalf("healthy discovery = %v, %v", hosts, err)
	}
	if _, err := database.Exec("DROP TABLE job_timeseries_raw_objects"); err != nil {
		t.Fatal(err)
	}
	active, err := db.ListUniqueActiveHosts(context.Background(), database)
	if err != nil || !slices.Contains(active, host) {
		t.Fatalf("instrument lost independent active-host evidence: %v, %v", active, err)
	}
	hosts, err = DefaultSyncHosts(context.Background(), database)
	if err == nil {
		t.Fatal("failed telemetry discovery was presented as complete")
	}
	if !slices.Contains(hosts, host) {
		t.Fatalf("independent telemetry failure suppressed confirmed active host: hosts=%v err=%v", hosts, err)
	}
}
