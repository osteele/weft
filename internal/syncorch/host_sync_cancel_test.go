package syncorch

import (
	"context"
	"database/sql"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
)

// waitForPoolWaiter blocks until database reports a new pool wait, proving the
// caller entered the wait against the deliberately held sole connection.
func waitForPoolWaiter(t *testing.T, database *sql.DB) {
	t.Helper()
	baseline := database.Stats().WaitCount
	deadline := time.Now().Add(10 * time.Second)
	for database.Stats().WaitCount == baseline {
		if time.Now().After(deadline) {
			t.Fatal("caller never entered the pool wait (DBStats.WaitCount did not advance)")
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// TestSyncHostsDiscoveryCancellationIsIncompleteNotHealthy reproduces the
// stalled host-observer incident: host discovery and executing queries share
// one live pool. With the pool's sole connection deliberately held, discovery
// waits for it; canceling the owning SyncOptions.Context must make the
// unchanged public SyncHosts entry return promptly as an incomplete pass —
// not hang on the stuck query, and not report a healthy empty pass or
// fabricated host labels. Releasing the connection must let an uncancelled
// discovery still find the seeded host.
func TestSyncHostsDiscoveryCancellationIsIncompleteNotHealthy(t *testing.T) {
	const host = "cancel-studio"
	database := db.SetupTestDB(t)
	database.SetMaxOpenConns(1)

	if _, err := db.RecordQueued(database, host, "/tmp", "true", "active host seed"); err != nil {
		t.Fatal(err)
	}

	// Hold the pool's sole connection, as an executing query would.
	conn, err := database.Conn(context.Background())
	if err != nil {
		t.Fatalf("hold sole connection: %v", err)
	}
	var releaseOnce sync.Once
	release := func() {
		releaseOnce.Do(func() {
			if closeErr := conn.Close(); closeErr != nil {
				t.Errorf("release sole connection: %v", closeErr)
			}
		})
	}
	t.Cleanup(release)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan HostSyncResult, 1)
	go func() {
		done <- SyncHosts(database, SyncOptions{Context: ctx})
	}()
	waitForPoolWaiter(t, database)

	start := time.Now()
	cancel()
	select {
	case res := <-done:
		if elapsed := time.Since(start); elapsed > 5*time.Second {
			t.Fatalf("canceled discovery returned after %s", elapsed)
		}
		if res.Completed {
			t.Fatalf("canceled discovery reported a healthy completed pass: %+v", res)
		}
		if len(res.Unreachable) != 0 || len(res.Slow) != 0 {
			t.Fatalf("canceled discovery fabricated host labels: unreachable=%v slow=%v", res.Unreachable, res.Slow)
		}
		if len(res.Warnings) == 0 {
			t.Fatalf("canceled discovery lost the truthful discovery error: %+v", res)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("SyncHosts did not return after its owning context was canceled; the discovery query was not canceled")
	}

	// Release the sole connection; an uncancelled discovery must still see
	// the seeded host through the same healthy database.
	release()
	hosts, err := DefaultSyncHosts(context.Background(), database)
	if err != nil {
		t.Fatalf("uncancelled discovery: %v", err)
	}
	if !slices.Contains(hosts, host) {
		t.Fatalf("uncancelled discovery = %v, want %q", hosts, host)
	}
}
