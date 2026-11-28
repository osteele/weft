package db

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"sync"
	"time"
)

// AcquireAutoLease attempts to acquire (or renew) a scoped lease for the caller.
// It returns true when the lease is held by owner after this call.
func AcquireAutoLease(ctx context.Context, database *sql.DB, scope string, owner string, ttl time.Duration) (bool, error) {
	return RetryOnDatabaseLockedValue(ctx, "acquire auto lease", func() (bool, error) {
		return acquireAutoLeaseOnce(ctx, database, scope, owner, ttl)
	})
}

func acquireAutoLeaseOnce(ctx context.Context, database *sql.DB, scope string, owner string, ttl time.Duration) (bool, error) {
	if database == nil || scope == "" || owner == "" || ttl <= 0 {
		return false, nil
	}
	now := time.Now().Unix()
	expiresAt := now + int64(ttl/time.Second)
	if expiresAt <= now {
		expiresAt = now + 1
	}

	tx, err := database.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()

	var currentOwner string
	var currentExpires int64
	row := tx.QueryRowContext(ctx, `SELECT owner, expires_at FROM auto_leases WHERE scope = ?`, scope)
	switch err := row.Scan(&currentOwner, &currentExpires); {
	case err == nil:
		if currentOwner != owner && currentExpires > now {
			return false, nil
		}
	case errors.Is(err, sql.ErrNoRows):
		// No current owner.
	case isNoSuchTable(err):
		// Mixed-version DB: best-effort schema repair, then fail open if unavailable.
		if ensureErr := ensureAutoLeasesTable(ctx, database); ensureErr != nil {
			if shouldFailOpenLease(ensureErr) {
				return true, nil
			}
			return false, ensureErr
		}
		return AcquireAutoLease(ctx, database, scope, owner, ttl)
	default:
		return false, err
	}

	if _, err := tx.ExecContext(ctx, `
		INSERT INTO auto_leases(scope, owner, expires_at, updated_at)
		VALUES (?, ?, ?, ?)
		ON CONFLICT(scope) DO UPDATE SET
			owner = excluded.owner,
			expires_at = excluded.expires_at,
			updated_at = excluded.updated_at
	`, scope, owner, expiresAt, now); err != nil {
		if isNoSuchTable(err) {
			if ensureErr := ensureAutoLeasesTable(ctx, database); ensureErr != nil {
				if shouldFailOpenLease(ensureErr) {
					return true, nil
				}
				return false, ensureErr
			}
			return AcquireAutoLease(ctx, database, scope, owner, ttl)
		}
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	return true, nil
}

// ReleaseAutoLease releases a scoped lease if it is owned by owner.
func ReleaseAutoLease(database *sql.DB, scope string, owner string) error {
	if database == nil || scope == "" || owner == "" {
		return nil
	}
	// Cleanup remains possible after the work's context expires, but cannot
	// retain a worker indefinitely while waiting for a database connection.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return RetryOnDatabaseLocked(ctx, "release auto lease", func() error {
		_, err := database.ExecContext(ctx, `DELETE FROM auto_leases WHERE scope = ? AND owner = ?`, scope, owner)
		if isNoSuchTable(err) {
			return nil
		}
		return err
	})
}

func ensureAutoLeasesTable(ctx context.Context, database *sql.DB) error {
	_, err := database.ExecContext(ctx, `
		CREATE TABLE IF NOT EXISTS auto_leases (
			scope TEXT PRIMARY KEY,
			owner TEXT NOT NULL,
			expires_at INTEGER NOT NULL,
			updated_at INTEGER NOT NULL
		);
		CREATE INDEX IF NOT EXISTS idx_auto_leases_expires ON auto_leases(expires_at);
	`)
	return err
}

func shouldFailOpenLease(err error) bool {
	if err == nil {
		return false
	}
	e := strings.ToLower(err.Error())
	return strings.Contains(e, "readonly") || strings.Contains(e, "read-only")
}

// KeepAutoLease renews owner's lease every third of ttl until stop is called
// or ctx ends, so work that outlasts one ttl keeps exclusive custody. If a
// renewal finds another owner holding the lease, or renewals keep failing
// until the lease would have expired, it calls lost once and stops: the caller
// no longer holds the lease and must stop the work it guards.
func KeepAutoLease(ctx context.Context, database *sql.DB, scope, owner string, ttl time.Duration, lost func()) (stop func()) {
	interval := max(ttl/3, time.Second)
	done := make(chan struct{})
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		renewed := time.Now()
		for {
			select {
			case <-done:
				return
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
			renewCtx, cancel := context.WithTimeout(ctx, interval)
			held, err := AcquireAutoLease(renewCtx, database, scope, owner, ttl)
			cancel()
			switch {
			case err == nil && held:
				renewed = time.Now()
			case err == nil:
				lost()
				return
			case time.Since(renewed)+interval >= ttl:
				lost()
				return
			}
		}
	}()
	var once sync.Once
	return func() {
		once.Do(func() {
			close(done)
			<-finished
		})
	}
}
