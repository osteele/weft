package syncorch

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ops"
)

// A host-discovery scan slower than the caller's wait budget still starts the
// discovered hosts' syncs. On a loaded controller the scans alone outlasted
// the daemon's budget, so a pass that stopped at discovery synced no host for
// as long as the load lasted.
func TestSyncHostsStartsDiscoveredHostsAfterSlowDiscovery(t *testing.T) {
	database := db.SetupTestDB(t)
	if _, err := db.RecordQueued(database, "alpha", "/tmp", "true", "active job"); err != nil {
		t.Fatal(err)
	}
	synced := make(chan string, 1)
	withHostSyncFn(t, func(_ context.Context, _ *sql.DB, host string, _, _ time.Duration, _ bool, _ func(string) (bool, error)) (ops.HostSyncResult, error) {
		synced <- host
		return ops.HostSyncResult{}, nil
	})

	// Discovery waits for the only pooled connection longer than the budget.
	database.SetMaxOpenConns(1)
	occupied, err := database.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	release := time.AfterFunc(500*time.Millisecond, func() { _ = occupied.Close() })
	defer release.Stop()

	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	result := SyncHosts(database, SyncOptions{Context: ctx, HostTimeout: 5 * time.Second})
	if result.Completed {
		t.Fatal("a pass whose budget expired during discovery reported completion")
	}
	select {
	case host := <-synced:
		if host != "alpha" {
			t.Fatalf("synced %q, want alpha", host)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("discovered host was never synced after discovery outlasted the budget")
	}
}

// Ending the owner's lifetime (daemon shutdown) stops discovery that has
// outlived the pass's deadline.
func TestSyncHostsDiscoveryStopsWithLifetimeAfterPassDeadline(t *testing.T) {
	database := db.SetupTestDB(t)
	if _, err := db.RecordQueued(database, "alpha", "/tmp", "true", "active job"); err != nil {
		t.Fatal(err)
	}
	withHostSyncFn(t, func(_ context.Context, _ *sql.DB, _ string, _, _ time.Duration, _ bool, _ func(string) (bool, error)) (ops.HostSyncResult, error) {
		return ops.HostSyncResult{}, nil
	})
	database.SetMaxOpenConns(1)
	occupied, err := database.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = occupied.Close() })

	lifetime, shutdown := context.WithCancel(t.Context())
	defer shutdown()
	ctx, cancel := context.WithTimeout(lifetime, 100*time.Millisecond)
	defer cancel()
	time.AfterFunc(500*time.Millisecond, shutdown)

	done := make(chan HostSyncResult, 1)
	go func() {
		done <- SyncHosts(database, SyncOptions{Context: ctx, Lifetime: lifetime, HostTimeout: 5 * time.Second})
	}()
	select {
	case result := <-done:
		if result.Completed {
			t.Fatal("a pass stopped by shutdown reported completion")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("shutdown after the pass deadline did not stop host discovery")
	}
}
