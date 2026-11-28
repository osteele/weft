package notify

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
)

func TestLifecycleDispatchBudgetBoundsDatabaseWait(t *testing.T) {
	for _, mode := range []string{"writer-lock", "connection-pool"} {
		t.Run(mode, func(t *testing.T) {
			database := db.SetupTestDBWithOpen(t)
			if _, err := database.Exec(`INSERT INTO lifecycle_hook_registrations VALUES (?, ?)`, "deadline-capture", 0); err != nil {
				t.Fatal(err)
			}
			jobID := completedJob(t, database)
			if mode == "connection-pool" {
				database.SetMaxOpenConns(1)
			} else {
				database.SetMaxOpenConns(2)
			}
			holder, err := database.Begin()
			if err != nil {
				t.Fatal(err)
			}
			defer holder.Rollback()
			if _, err := holder.Exec(`UPDATE jobs SET description = 'held writer' WHERE id = ?`, jobID); err != nil {
				t.Fatal(err)
			}
			capture := filepath.Join(t.TempDir(), "invocations.jsonl")
			cfg := &config.Config{Events: config.EventsConfig{Hooks: []config.EventHookConfig{{
				ID:      "deadline-capture",
				Command: []string{"sh", "-c", `cat >> "$1"; printf '%s\n' '{"schema_version":"weft-hook-ack/v1","disposition":"handled"}'`, "hook", capture},
			}}}}
			done := make(chan DispatchSummary, 1)
			go func() {
				done <- DispatchLifecycleEvents(database, cfg, 20*time.Millisecond)
			}()
			// The writer remains held until dispatch returns. This guard bounds
			// a broken implementation; it is not a claimed latency threshold.
			guard, stopGuard := context.WithTimeout(t.Context(), 2*time.Second)
			defer stopGuard()
			var summary DispatchSummary
			returnedWhileHeld := false
			select {
			case summary = <-done:
				returnedWhileHeld = true
			case <-guard.Done():
			}
			if err := holder.Rollback(); err != nil {
				t.Fatal(err)
			}
			if !returnedWhileHeld {
				select {
				case summary = <-done:
				case <-time.After(2 * time.Second):
					t.Fatal("dispatch did not return after controlled writer release")
				}
				t.Error("dispatch budget did not end the database wait while the writer was held")
			}
			if !summary.Deferred || summary.Delivered != 0 {
				t.Errorf("expired dispatch = %+v, want deferred with no invocation", summary)
			}
			if _, err := os.Stat(capture); !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("hook invoked after its database-wait budget expired: %v", err)
			}
			var claimed int
			if err := database.QueryRow(`SELECT COALESCE(SUM(attempts), 0) FROM lifecycle_hook_deliveries WHERE hook_id = ?`, "deadline-capture").Scan(&claimed); err != nil {
				t.Fatal(err)
			}
			if claimed != 0 {
				t.Errorf("expired dispatch committed %d claims", claimed)
			}
			// A fresh dispatch must still deliver both durable events exactly
			// once after contention ends, without a stranded lease.
			resumed := DispatchLifecycleEvents(database, cfg, 5*time.Second)
			if resumed.Delivered != 2 || resumed.Deferred {
				t.Fatalf("dispatch after writer release = %+v, want both queued and terminal events", resumed)
			}
			var delivered int
			if err := database.QueryRow(`SELECT COUNT(*) FROM lifecycle_hook_deliveries WHERE hook_id = ? AND state = 'delivered' AND attempts = 1`, "deadline-capture").Scan(&delivered); err != nil {
				t.Fatal(err)
			}
			if delivered != 2 {
				t.Fatalf("durable exactly-once deliveries = %d, want 2", delivered)
			}
		})
	}
}

func TestLifecycleLockTimeoutDoesNotExhaustDispatchBudget(t *testing.T) {
	database := db.SetupTestDBWithOpen(t)
	database.SetMaxOpenConns(2)
	if _, err := database.Exec(`INSERT INTO lifecycle_hook_registrations VALUES (?, ?)`, "lock-timeout", 0); err != nil {
		t.Fatal(err)
	}
	jobID := completedJob(t, database)
	holder, err := database.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer holder.Rollback()
	if _, err := holder.Exec(`UPDATE jobs SET description = 'held writer' WHERE id = ?`, jobID); err != nil {
		t.Fatal(err)
	}
	// The other connection supplies the claim's database lock timeout. There
	// is deliberately no caller deadline: lock failure is not budget deferral.
	claimConn, err := database.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := claimConn.ExecContext(t.Context(), `PRAGMA busy_timeout = 25`); err != nil {
		claimConn.Close()
		t.Fatal(err)
	}
	if err := claimConn.Close(); err != nil {
		t.Fatal(err)
	}
	cfg := &config.Config{Events: config.EventsConfig{Hooks: []config.EventHookConfig{{
		ID:      "lock-timeout",
		Command: []string{"sh", "-c", `cat >/dev/null; printf '%s\n' '{"schema_version":"weft-hook-ack/v1","disposition":"handled"}'`},
	}}}}
	done := make(chan DispatchSummary, 1)
	go func() {
		done <- DispatchLifecycleEvents(database, cfg, 0)
	}()
	var summary DispatchSummary
	select {
	case summary = <-done:
	case <-time.After(2 * time.Second):
		holder.Rollback()
		<-done
		t.Fatal("database lock timeout did not end the claim while the writer remained held")
	}
	if err := holder.Rollback(); err != nil {
		t.Fatal(err)
	}
	if summary.Deferred || summary.Delivered != 0 {
		t.Fatalf("lock timeout without a dispatch deadline = %+v, want no delivery and no budget deferral", summary)
	}
	resumed := DispatchLifecycleEvents(database, cfg, 0)
	if resumed.Delivered != 2 || resumed.Deferred {
		t.Fatalf("dispatch after lock release = %+v, want both pending events", resumed)
	}
}
