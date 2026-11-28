package db

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

// TestListSyncedQueuedJobsOwningContextCancelsPoolWait covers the synced-
// queued dispatch scan named in the stalled host-observer incident: it runs
// under its owning context instead of Background. With the pool's sole
// connection deliberately held, the scan waits for it; canceling the owning
// context must return promptly with that cancellation instead of holding a
// pool connection to completion. An uncancelled scan afterwards still returns
// the seeded job.
func TestListSyncedQueuedJobsOwningContextCancelsPoolWait(t *testing.T) {
	const host = "cancel-dispatch-host"
	database := SetupTestDB(t)
	database.SetMaxOpenConns(1)

	jobID, err := RecordQueued(database, host, "/tmp", "echo hello", "synced dispatch seed")
	if err != nil {
		t.Fatal(err)
	}
	if err := UpdateLastSyncedStatus(database, jobID, StatusQueued); err != nil {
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

	type scanOutcome struct {
		jobs []*Job
		err  error
	}
	baseline := database.Stats().WaitCount
	done := make(chan scanOutcome, 1)
	go func() {
		jobs, err := ListSyncedQueuedJobs(ctx, database, host)
		done <- scanOutcome{jobs: jobs, err: err}
	}()

	deadline := time.Now().Add(10 * time.Second)
	for database.Stats().WaitCount == baseline {
		if time.Now().After(deadline) {
			t.Fatal("queued scan never entered the pool wait (DBStats.WaitCount did not advance)")
		}
		time.Sleep(2 * time.Millisecond)
	}

	start := time.Now()
	cancel()
	select {
	case out := <-done:
		if elapsed := time.Since(start); elapsed > 5*time.Second {
			t.Fatalf("canceled queued scan returned after %s", elapsed)
		}
		if !errors.Is(out.err, context.Canceled) {
			t.Fatalf("canceled queued scan error = %v, want the owning context's cancellation", out.err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("ListSyncedQueuedJobs did not return after its owning context was canceled; the scan was not canceled")
	}

	// Release the connection; the uncancelled scan must still find the seed.
	release()
	jobs, err := ListSyncedQueuedJobs(context.Background(), database, host)
	if err != nil {
		t.Fatalf("uncancelled queued scan: %v", err)
	}
	if len(jobs) != 1 || jobs[0].ID != jobID {
		t.Fatalf("uncancelled queued scan = %+v, want job %d", jobs, jobID)
	}
}
