package db

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"runtime"
	"testing"
	"time"
)

func TestLifecycleHookMaterializationCheckpointsBoundedWindows(t *testing.T) {
	database := SetupTestDB(t)
	database.SetMaxOpenConns(1)
	var originalTimeout int
	if err := database.QueryRow("PRAGMA busy_timeout").Scan(&originalTimeout); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	if _, err := database.Exec(`INSERT INTO lifecycle_hook_registrations VALUES (?, ?)`, "bounded", now.Add(-time.Minute).Unix()); err != nil {
		t.Fatal(err)
	}
	jobID, err := RecordQueued(database, "test-host", t.TempDir(), "true", "bounded events")
	if err != nil {
		t.Fatal(err)
	}
	const total = 4*maxLifecycleHookBatch + 1
	for sequence := 2; sequence <= total; sequence++ {
		insertBudgetHookEvent(t, database, jobID, sequence, now.Unix())
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	seen := make(map[string]bool, total)
	first := true
	for len(seen) < total {
		limit := maxLifecycleHookBatch
		if first {
			limit = 1
		}
		claims, err := ClaimLifecycleHookDeliveries(ctx, database, "bounded", 0, 0, now, time.Minute, limit)
		if err != nil {
			t.Fatal(err)
		}
		if len(claims) == 0 {
			t.Fatalf("backlog stopped after %d of %d events", len(seen), total)
		}
		if first {
			var materialized int
			if err := database.QueryRow(`SELECT COUNT(*) FROM lifecycle_hook_deliveries WHERE hook_id = ?`, "bounded").Scan(&materialized); err != nil {
				t.Fatal(err)
			}
			if materialized > maxLifecycleHookBatch || materialized >= total {
				t.Fatalf("one claim materialized %d rows from a %d-event backlog", materialized, total)
			}
			first = false
		}
		// This is a separate real writer, between chunks, on a one-connection
		// pool. The claim must release both its transaction and connection.
		if _, err := database.ExecContext(ctx, `UPDATE jobs SET description = ? WHERE id = ?`, fmt.Sprintf("drained %d", len(seen)), jobID); err != nil {
			t.Fatalf("unrelated writer could not progress between chunks: %v", err)
		}
		var restoredTimeout int
		if err := database.QueryRowContext(ctx, "PRAGMA busy_timeout").Scan(&restoredTimeout); err != nil {
			t.Fatal(err)
		}
		if restoredTimeout != originalTimeout {
			t.Fatalf("pooled connection busy timeout = %d, want original %d", restoredTimeout, originalTimeout)
		}
		for _, claim := range claims {
			if seen[claim.Event.EventID] || claim.Attempts != 1 {
				t.Fatalf("duplicate delivery or lease: %+v", claim)
			}
			seen[claim.Event.EventID] = true
			won, err := FinishLifecycleHookDelivery(database, claim.Event.EventID, claim.HookID, claim.LeaseToken, "handled", "", now, 0)
			if err != nil || !won {
				t.Fatalf("finish owned lease: %v, %v", won, err)
			}
		}
	}
	var delivered int
	if err := database.QueryRow(`SELECT COUNT(*) FROM lifecycle_hook_deliveries WHERE hook_id = ? AND state = 'delivered'`, "bounded").Scan(&delivered); err != nil {
		t.Fatal(err)
	}
	if delivered != total {
		t.Fatalf("durable delivered events = %d, want %d", delivered, total)
	}
	claims, err := ClaimLifecycleHookDeliveries(ctx, database, "bounded", 0, 0, now, time.Minute, maxLifecycleHookBatch)
	if err != nil || len(claims) != 0 {
		t.Fatalf("drained backlog redelivered: %+v, %v", claims, err)
	}
}

func TestLifecycleHookCursorSurvivesVacuumDeletionAndFocusedBackfill(t *testing.T) {
	database := SetupTestDB(t)
	now := time.Now()
	registeredAt := now.Add(-time.Minute).Unix()
	if _, err := database.Exec(`INSERT INTO lifecycle_hook_registrations VALUES (?, ?)`, "stable", registeredAt); err != nil {
		t.Fatal(err)
	}
	jobID, err := RecordQueued(database, "test-host", t.TempDir(), "true", "stable event cursor")
	if err != nil {
		t.Fatal(err)
	}
	claims, err := ClaimLifecycleHookDeliveries(t.Context(), database, "stable", 0, 0, now, time.Minute, 1)
	if err != nil || len(claims) != 1 {
		t.Fatalf("initial claim: %+v, %v", claims, err)
	}
	var previous int64
	if err := database.QueryRow(`SELECT position FROM lifecycle_event_positions WHERE event_id = ?`, claims[0].Event.EventID).Scan(&previous); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`DELETE FROM job_lifecycle_events WHERE event_id = ?`, claims[0].Event.EventID); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec("VACUUM"); err != nil {
		t.Fatal(err)
	}
	insertBudgetHookEvent(t, database, jobID, 2, registeredAt-1)
	var next int64
	if err := database.QueryRow(`SELECT position FROM lifecycle_event_positions WHERE event_id = ?`, "budget-event-2").Scan(&next); err != nil {
		t.Fatal(err)
	}
	if next <= previous {
		t.Fatalf("deleted event position was reused: previous=%d next=%d", previous, next)
	}
	claims, err = ClaimLifecycleHookDeliveries(t.Context(), database, "stable", 0, 0, now, time.Minute, 1)
	if err != nil || len(claims) != 0 {
		t.Fatalf("global claim included a pre-registration event: %+v, %v", claims, err)
	}
	claims, err = ClaimLifecycleHookDeliveries(t.Context(), database, "stable", jobID, jobID, now, time.Minute, 1)
	if err != nil || len(claims) != 1 || claims[0].Event.EventID != "budget-event-2" {
		t.Fatalf("focused backfill lost the older-clock event: %+v, %v", claims, err)
	}
}

func TestLifecycleHookClaimCancellationReleasesPooledConnection(t *testing.T) {
	database := SetupTestDB(t)
	database.SetMaxOpenConns(1)
	// The claimant needs a per-connection busy budget to wait for a writer.
	// A zero timeout returns SQLITE_BUSY instead of retaining the lease.
	claimant, err := sql.Open("sqlite", fmt.Sprintf("file:%s?_pragma=busy_timeout(30000)&_pragma=foreign_keys(ON)&_txlock=immediate", Path()))
	if err != nil {
		t.Fatal(err)
	}
	defer claimant.Close()
	claimant.SetMaxOpenConns(1)
	var configuredTimeout int
	if err := claimant.QueryRow("PRAGMA busy_timeout").Scan(&configuredTimeout); err != nil {
		t.Fatal(err)
	}
	if configuredTimeout <= 0 {
		t.Fatal("claim fixture must wait for writer contention")
	}
	holder, err := database.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer holder.Rollback()
	if _, err := holder.Exec(`INSERT INTO lifecycle_hook_registrations VALUES (?, ?)`, "writer-holder", 0); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := ClaimLifecycleHookDeliveries(ctx, claimant, "canceled", 0, 0, time.Now(), time.Minute, 1)
		done <- err
	}()
	guard, stopGuard := context.WithTimeout(t.Context(), 2*time.Second)
	defer stopGuard()
	for claimant.Stats().InUse < 1 && guard.Err() == nil {
		runtime.Gosched()
	}
	if claimant.Stats().InUse < 1 {
		cancel()
		_ = holder.Rollback()
		err := <-done
		t.Fatalf("claim did not acquire its pooled connection: %v", err)
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled claim: %v", err)
		}
	case <-guard.Done():
		_ = holder.Rollback()
		<-done
		t.Fatal("canceled claim kept waiting for the SQLite writer")
	}
	if err := holder.Rollback(); err != nil {
		t.Fatal(err)
	}
	var restoredTimeout int
	if err := claimant.QueryRowContext(guard, "PRAGMA busy_timeout").Scan(&restoredTimeout); err != nil {
		t.Fatalf("pooled connection after cancellation: %v", err)
	}
	if restoredTimeout != configuredTimeout {
		t.Fatalf("cancellation left busy timeout = %d, want %d", restoredTimeout, configuredTimeout)
	}
	var registrations int
	if err := database.QueryRow(`SELECT COUNT(*) FROM lifecycle_hook_registrations WHERE hook_id = ?`, "canceled").Scan(&registrations); err != nil {
		t.Fatal(err)
	}
	if registrations != 0 {
		t.Fatalf("canceled claim committed %d registrations", registrations)
	}
	if _, err := claimant.ExecContext(guard, `INSERT INTO lifecycle_hook_registrations VALUES (?, ?)`, "after-cancellation", 0); err != nil {
		t.Fatalf("writer after canceled claim: %v", err)
	}
}

func insertBudgetHookEvent(t *testing.T, database *sql.DB, jobID int64, sequence int, occurredAt int64) {
	t.Helper()
	if _, err := database.Exec(`
		INSERT INTO job_lifecycle_events
			(event_id, job_id, event_sequence, attempt_number, event_kind, status,
			 occurred_at, project, project_root, submitter_session)
		VALUES (?, ?, ?, 0, 'job.status_changed', 'running', ?, '', '', '')`,
		fmt.Sprintf("budget-event-%d", sequence), jobID, sequence, occurredAt); err != nil {
		t.Fatal(err)
	}
}

func TestLifecycleHookFindsEligibleEventBeyondEmptyWindows(t *testing.T) {
	database := SetupTestDB(t)
	now := time.Now()
	jobID, err := RecordQueued(database, "test-host", t.TempDir(), "true", "older history")
	if err != nil {
		t.Fatal(err)
	}
	oldTime := now.Add(-time.Hour).Unix()
	if _, err := database.Exec(`UPDATE job_lifecycle_events SET occurred_at = ?`, oldTime); err != nil {
		t.Fatal(err)
	}
	for sequence := 2; sequence <= 2*maxLifecycleHookBatch; sequence++ {
		insertBudgetHookEvent(t, database, jobID, sequence, oldTime)
	}
	if _, err := database.Exec(`INSERT INTO lifecycle_hook_registrations VALUES (?, ?)`, "skip-history", now.Add(-time.Minute).Unix()); err != nil {
		t.Fatal(err)
	}
	const eligibleSequence = 2*maxLifecycleHookBatch + 1
	insertBudgetHookEvent(t, database, jobID, eligibleSequence, now.Unix())
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	claims, err := ClaimLifecycleHookDeliveries(ctx, database, "skip-history", 0, 0, now, time.Minute, 1)
	if err != nil || len(claims) != 1 || claims[0].Event.EventSequence != eligibleSequence {
		t.Fatalf("eligible event beyond older history: %+v, %v", claims, err)
	}
	var materialized int
	if err := database.QueryRow(`SELECT COUNT(*) FROM lifecycle_hook_deliveries WHERE hook_id = ?`, "skip-history").Scan(&materialized); err != nil {
		t.Fatal(err)
	}
	if materialized != 1 {
		t.Fatalf("materialized %d events, want only the post-registration event", materialized)
	}
}
