package ops

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/osteele/weft/internal/config"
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

// TestEnsureQueuedJobsOnRemoteCancellationCancelsQueuedScan covers the queued
// dispatch scans through their real consumer: they run under the per-host
// sync's owning context instead of Background. With the pool's sole
// connection deliberately held, the consumer enters the pool wait; canceling
// the owning context must return promptly with the truthful cancellation
// instead of holding a pool connection to completion. Releasing the
// connection must leave an uncancelled scan reading the seeded job normally.
func TestEnsureQueuedJobsOnRemoteCancellationCancelsQueuedScan(t *testing.T) {
	const host = "cancel-dispatch-host"
	database := db.SetupTestDB(t)
	database.SetMaxOpenConns(1)

	jobID, err := db.RecordQueued(database, host, "/tmp", "echo hello", "queued dispatch seed")
	if err != nil {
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

	done := make(chan error, 1)
	go func() {
		_, _, err := ensureQueuedJobsOnRemote(ctx, database, host, time.Second, time.Second, slog.Default())
		done <- err
	}()
	waitForPoolWaiter(t, database)

	start := time.Now()
	cancel()
	select {
	case err := <-done:
		if elapsed := time.Since(start); elapsed > 5*time.Second {
			t.Fatalf("canceled queued scan returned after %s", elapsed)
		}
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled queued scan error = %v, want the owning context's cancellation", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("ensureQueuedJobsOnRemote did not return after its owning context was canceled; the queued scan was not canceled")
	}

	// Release the connection; the uncancelled scan must still find the seed.
	release()
	jobs, err := db.ListUnsyncedQueuedJobs(context.Background(), database, host)
	if err != nil {
		t.Fatalf("uncancelled unsynced scan: %v", err)
	}
	if len(jobs) != 1 || jobs[0].ID != jobID {
		t.Fatalf("uncancelled unsynced scan = %+v, want job %d", jobs, jobID)
	}
}

// TestHostsWithSettlingPublicationCancellationIsUnknownNotEmpty covers the
// settling-host discovery scan under its owning context: with the pool's sole
// connection held, the scan waits for it; canceling the context makes the
// discovery unknown — an error, not a confirmed empty host list — and an
// uncancelled discovery afterwards still returns the seeded R2-pull host.
func TestHostsWithSettlingPublicationCancellationIsUnknownNotEmpty(t *testing.T) {
	const host = "studio"
	database := db.SetupTestDB(t)
	database.SetMaxOpenConns(1)
	originalLoad := loadQueueConfig
	t.Cleanup(func() { loadQueueConfig = originalLoad })
	loadQueueConfig = func() (*config.Config, error) {
		return &config.Config{Hosts: map[string]config.HostConfig{
			host: {QueueTransport: queueTransportR2Pull},
		}}, nil
	}

	jobID, err := db.RecordQueued(database, host, "/tmp", "true", "settling publication seed")
	if err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	report := fmt.Appendf(nil, `{"sequence":2,"observed_at_unix":%d,"facets":{"execution_state":"complete","required_artifacts_state":"ready","drain_state":"pending"}}`, now.Unix())
	if _, err := db.IngestAttemptPublicationReport(database, report, jobID, *job.LatestRunID); err != nil {
		t.Fatal(err)
	}
	if err := db.RecordCompletionByID(database, jobID, 0, now.Unix()); err != nil {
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

	done := make(chan error, 1)
	go func() {
		_, err := HostsWithSettlingPublication(ctx, database, time.Now())
		done <- err
	}()
	waitForPoolWaiter(t, database)

	start := time.Now()
	cancel()
	select {
	case err := <-done:
		if elapsed := time.Since(start); elapsed > 5*time.Second {
			t.Fatalf("canceled settling discovery returned after %s", elapsed)
		}
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled settling discovery error = %v, want the owning context's cancellation", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("HostsWithSettlingPublication did not return after its owning context was canceled; the settling scan was not canceled")
	}

	// Release the connection; uncancelled discovery must still find the host.
	release()
	hosts, err := HostsWithSettlingPublication(context.Background(), database, time.Now())
	if err != nil {
		t.Fatalf("uncancelled settling discovery: %v", err)
	}
	if !slices.Contains(hosts, host) {
		t.Fatalf("uncancelled settling discovery = %v, want %q", hosts, host)
	}
}
