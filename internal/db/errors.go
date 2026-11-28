package db

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	sqlite "modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
)

// ErrJobNotFound is returned when a job ID does not exist in the database.
var ErrJobNotFound = errors.New("job not found")

// ErrJobAlreadyClaimed is returned by SetJobLaunchID when the job is already
// assigned to an active launch (launching/running/grace/completed).
var ErrJobAlreadyClaimed = errors.New("job already claimed by another launch")

// ErrJobCanceled is returned by SetJobLaunchID when the job has been canceled or killed.
var ErrJobCanceled = errors.New("job is canceled")

// ErrSubmitterSessionConflict is returned by AttachJobSubmitterSessionContext
// when a job already carries a different non-empty submitter session. Routing
// attachment only fills a missing identity; it never reassigns one.
var ErrSubmitterSessionConflict = errors.New("already has a different submitter session")

// IsDatabaseLocked reports whether err is a SQLite SQLITE_BUSY error.
func IsDatabaseLocked(err error) bool {
	var sqliteErr *sqlite.Error
	if errors.As(err, &sqliteErr) {
		return sqliteErr.Code() == sqlite3.SQLITE_BUSY
	}
	msg := strings.ToLower(errString(err))
	return strings.Contains(msg, "database is locked") || strings.Contains(msg, "sqlite_busy")
}

// IsDatabaseReadOnly reports whether err indicates SQLite denied writes
// because the database is read-only.
func IsDatabaseReadOnly(err error) bool {
	var sqliteErr *sqlite.Error
	if errors.As(err, &sqliteErr) {
		return sqliteErr.Code() == sqlite3.SQLITE_READONLY
	}
	msg := strings.ToLower(errString(err))
	return strings.Contains(msg, "readonly database") ||
		strings.Contains(msg, "read-only database") ||
		strings.Contains(msg, "sqlite_readonly")
}

func errString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

// RetryOnDatabaseLocked retries fn when SQLite returns SQLITE_BUSY.
// Retries are unbounded and stop only when fn succeeds, returns a non-lock
// error, or ctx is canceled.
func RetryOnDatabaseLocked(ctx context.Context, op string, fn func() error) error {
	if fn == nil {
		return fmt.Errorf("%s: nil operation", strings.TrimSpace(op))
	}
	if ctx == nil {
		ctx = context.Background()
	}
	name := strings.TrimSpace(op)
	if name == "" {
		name = "database operation"
	}

	var lastErr error
	for attempt := 0; ; attempt++ {
		err := fn()
		if err == nil {
			return nil
		}
		if !IsDatabaseLocked(err) {
			return err
		}
		lastErr = err

		delay := databaseLockRetryDelay(attempt)
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return fmt.Errorf("%s: database remained locked: %w (last error: %v)", name, ctx.Err(), lastErr)
		case <-timer.C:
		}
	}
}

// RetryOnDatabaseLockedValue is RetryOnDatabaseLocked for functions that return a value.
func RetryOnDatabaseLockedValue[T any](ctx context.Context, op string, fn func() (T, error)) (T, error) {
	var zero T
	if fn == nil {
		return zero, fmt.Errorf("%s: nil operation", strings.TrimSpace(op))
	}
	var out T
	err := RetryOnDatabaseLocked(ctx, op, func() error {
		var opErr error
		out, opErr = fn()
		return opErr
	})
	if err != nil {
		return zero, err
	}
	return out, nil
}

// retryWriteTxOnDatabaseLocked commits fn in a write transaction on one pinned
// pool connection, retrying SQLITE_BUSY until fn commits, fails otherwise, or
// ctx ends. modernc's SQLite busy handler can outlive context cancellation,
// including in BeginTx, so it is disabled on the pinned connection while
// RetryOnDatabaseLocked waits; the original busy_timeout is restored on that
// same connection before it returns to the pool. fn may run more than once and
// must derive its writes from what it reads inside the transaction.
func retryWriteTxOnDatabaseLocked(ctx context.Context, database *sql.DB, op string, fn func(*sql.Tx) error) (err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	// Acquiring a new pool connection runs SQLite initialization, which can
	// itself contend with a writer before the transaction begins.
	conn, err := RetryOnDatabaseLockedValue(ctx, op+" connection", func() (*sql.Conn, error) {
		return database.Conn(ctx)
	})
	if err != nil {
		return fmt.Errorf("%s: acquire database connection: %w", op, err)
	}
	defer func() {
		if closeErr := conn.Close(); closeErr != nil && !errors.Is(closeErr, sql.ErrConnDone) {
			err = errors.Join(err, fmt.Errorf("%s: close database connection: %w", op, closeErr))
		}
	}()
	var busyTimeout int
	if err := conn.QueryRowContext(ctx, "PRAGMA busy_timeout").Scan(&busyTimeout); err != nil {
		return fmt.Errorf("%s: read busy timeout: %w", op, err)
	}
	defer func() {
		if _, restoreErr := conn.ExecContext(context.Background(), "PRAGMA busy_timeout="+strconv.Itoa(busyTimeout)); restoreErr != nil {
			// A connection with unrestored settings must not return to the pool.
			_ = conn.Raw(func(any) error { return driver.ErrBadConn })
			err = errors.Join(err, fmt.Errorf("%s: restore busy timeout: %w", op, restoreErr))
		}
	}()
	if _, err := conn.ExecContext(ctx, "PRAGMA busy_timeout=0"); err != nil {
		return fmt.Errorf("%s: disable busy handler: %w", op, err)
	}
	err = RetryOnDatabaseLocked(ctx, op, func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		tx, err := conn.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer tx.Rollback()
		if err := fn(tx); err != nil {
			return err
		}
		return tx.Commit()
	})
	// A canceled driver call can surface as an interrupt rather than a
	// context error; the caller's cancellation remains visible either way.
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil && !errors.Is(err, ctxErr) {
			err = errors.Join(err, ctxErr)
		}
	}
	return err
}

// RunWriteTxContext commits fn in one write transaction on a pinned pool
// connection, retrying SQLITE_BUSY until fn commits, fails otherwise, or ctx
// ends. Multi-statement admission paths (fresh retry attempts plus their
// submission metadata) use it so the whole requeue waits out concurrent
// writers with the same bounded, cancellation-aware behavior as the
// single-write helpers. fn may run more than once and must derive its writes
// from what it reads inside the transaction.
func RunWriteTxContext(ctx context.Context, database *sql.DB, op string, fn func(*sql.Tx) error) error {
	return retryWriteTxOnDatabaseLocked(ctx, database, op, fn)
}

func databaseLockRetryDelay(attempt int) time.Duration {
	if attempt < 0 {
		attempt = 0
	}
	backoff := 25 * time.Millisecond
	for i := 0; i < attempt && i < 5; i++ {
		backoff *= 2
	}
	if backoff > 800*time.Millisecond {
		backoff = 800 * time.Millisecond
	}
	jitter := time.Duration((attempt%7)*15) * time.Millisecond
	return backoff + jitter
}

// isDuplicateColumnError checks if an error is a "duplicate column name" SQLite error.
func isDuplicateColumnError(err error) bool {
	if err == nil {
		return false
	}
	return strings.Contains(strings.ToLower(err.Error()), "duplicate column name")
}

// isNoSuchTable checks if an error is a "no such table" SQLite error.
func isNoSuchTable(err error) bool {
	return err != nil && strings.Contains(err.Error(), "no such table:")
}
