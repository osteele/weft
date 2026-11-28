package db

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/google/uuid"
)

const JobEventSchemaVersion = "weft-job-event/v1"

// JobLifecycleEvent is the durable, versioned fact delivered to lifecycle hooks.
type JobLifecycleEvent struct {
	SchemaVersion    string `json:"schema_version"`
	EventID          string `json:"event_id"`
	JobID            string `json:"job_id"`
	JobNumericID     int64  `json:"-"`
	EventSequence    int64  `json:"event_sequence"`
	AttemptID        int64  `json:"attempt_id"`
	AttemptNumber    int    `json:"attempt_number"`
	EventKind        string `json:"event_kind"`
	Status           string `json:"status"`
	OccurredAt       int64  `json:"occurred_at"`
	Project          string `json:"project"`
	ProjectRoot      string `json:"project_root"`
	SubmitterSession string `json:"submitter_session"`
	// Attributes carries the job's opaque client key/value metadata,
	// populated at delivery time from the job's stored metadata (it is not a
	// column of job_lifecycle_events). Additive field: schema_version stays
	// weft-job-event/v1. Weft never attaches behaviour to any key.
	Attributes map[string]string `json:"attributes,omitempty"`
}

// EnsureJobTerminalEvent backfills the trigger-owned event when a legacy
// caller invokes the terminal notification seam without performing the status
// transition itself. The unique index makes this a no-op on normal paths.
func EnsureJobTerminalEvent(database *sql.DB, jobID int64, status string, occurredAt time.Time) error {
	if database == nil {
		return fmt.Errorf("ensure terminal job event: nil database")
	}
	_, err := database.Exec(`
		INSERT OR IGNORE INTO job_lifecycle_events (
			event_id, job_id, event_sequence, attempt_id, attempt_number,
			event_kind, status, occurred_at, project, project_root, submitter_session
		)
		SELECT ?, j.id,
		       (SELECT COALESCE(MAX(event_sequence), 0) + 1
		          FROM job_lifecycle_events WHERE job_id = j.id),
		       a.id, COALESCE(a.attempt_number, 0), 'job.terminal', ?, ?,
		       COALESCE(j.project, ''), COALESCE(j.project_root, ''),
		       COALESCE(j.submitter_session, '')
		FROM jobs AS j
		LEFT JOIN authoritative_job_attempts AS a
		  ON a.id = (SELECT a2.id FROM authoritative_job_attempts AS a2
		             WHERE a2.job_id = j.id
		             ORDER BY a2.attempt_number DESC LIMIT 1)
		WHERE j.id = ?`,
		uuid.NewString(), status, occurredAt.Unix(), jobID)
	if err != nil {
		return fmt.Errorf("ensure terminal job event for job %d: %w", jobID, err)
	}
	return nil
}

// LifecycleHookDelivery is one leased delivery. LeaseToken fences completion
// writes from a worker whose lease expired and was reclaimed.
type LifecycleHookDelivery struct {
	Event      JobLifecycleEvent
	HookID     string
	LeaseToken string
	Attempts   int
	// FailedAttempts counts consecutive invocations, before this claim, that
	// produced no valid acknowledgement.
	FailedAttempts int
}

const maxLifecycleHookBatch = 64

type lifecycleHookBatch struct {
	deliveries []LifecycleHookDelivery
	advanced   bool
}

// ClaimLifecycleHookDeliveries registers hookID, checkpoints bounded event
// windows, and leases at most min(limit, maxLifecycleHookBatch) due deliveries.
// Focused jobs include events before registration without advancing the global
// cursor. Empty windows commit their progress before scanning the next window,
// releasing the writer between chunks. ctx bounds pool, lock and query work.
func ClaimLifecycleHookDeliveries(ctx context.Context, database *sql.DB, hookID string, materializeJobID, claimJobID int64, now time.Time, lease time.Duration, limit int) (deliveries []LifecycleHookDelivery, err error) {
	if database == nil {
		return nil, fmt.Errorf("claim lifecycle hook deliveries: nil database")
	}
	if hookID == "" {
		return nil, fmt.Errorf("claim lifecycle hook deliveries: empty hook id")
	}
	if limit <= 0 {
		return nil, nil
	}
	if err := lifecycleHookContextError(ctx); err != nil {
		return nil, err
	}
	conn, err := database.Conn(ctx)
	if err != nil {
		return nil, fmt.Errorf("acquire lifecycle hook connection: %w", err)
	}
	defer func() {
		if closeErr := conn.Close(); closeErr != nil && !errors.Is(closeErr, sql.ErrConnDone) {
			err = errors.Join(err, fmt.Errorf("close lifecycle hook connection: %w", closeErr))
		}
	}()
	var busyTimeout int
	if err := conn.QueryRowContext(ctx, "PRAGMA busy_timeout").Scan(&busyTimeout); err != nil {
		return nil, fmt.Errorf("read lifecycle hook busy timeout: %w", err)
	}
	// modernc's SQLite busy handler can outlive context cancellation, including
	// in BeginTx. Disable it only on this pinned connection; the existing
	// context-aware DB retry handles contention within the original lock budget.
	defer func() {
		if _, restoreErr := conn.ExecContext(context.Background(), "PRAGMA busy_timeout="+strconv.Itoa(busyTimeout)); restoreErr != nil {
			// A connection with unrestored settings must not return to the pool.
			_ = conn.Raw(func(any) error { return driver.ErrBadConn })
			err = errors.Join(err, fmt.Errorf("restore lifecycle hook busy timeout: %w", restoreErr))
		}
	}()
	if _, err := conn.ExecContext(ctx, "PRAGMA busy_timeout=0"); err != nil {
		return nil, fmt.Errorf("set lifecycle hook busy timeout: %w", err)
	}
	limit = min(limit, maxLifecycleHookBatch)
	for {
		batch, err := claimLifecycleHookBatch(ctx, conn, hookID, materializeJobID, claimJobID, now, lease, limit)
		if IsDatabaseLocked(err) && busyTimeout > 0 {
			retryCtx, cancel := context.WithTimeout(ctx, time.Duration(busyTimeout)*time.Millisecond)
			batch, err = RetryOnDatabaseLockedValue(retryCtx, "claim lifecycle hook deliveries", func() (lifecycleHookBatch, error) {
				return claimLifecycleHookBatch(retryCtx, conn, hookID, materializeJobID, claimJobID, now, lease, limit)
			})
			cancel()
		}
		if err != nil {
			return nil, errors.Join(err, lifecycleHookContextError(ctx))
		}
		if len(batch.deliveries) != 0 || !batch.advanced {
			return batch.deliveries, nil
		}
	}
}

func lifecycleHookContextError(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
		return context.DeadlineExceeded
	}
	return nil
}

func claimLifecycleHookBatch(ctx context.Context, conn *sql.Conn, hookID string, materializeJobID, claimJobID int64, now time.Time, lease time.Duration, limit int) (lifecycleHookBatch, error) {
	if err := lifecycleHookContextError(ctx); err != nil {
		return lifecycleHookBatch{}, err
	}
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return lifecycleHookBatch{}, fmt.Errorf("begin lifecycle hook claim: %w", err)
	}
	defer tx.Rollback()
	nowUnix := now.Unix()
	if err := lifecycleHookContextError(ctx); err != nil {
		return lifecycleHookBatch{}, err
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO lifecycle_hook_registrations (hook_id, registered_at)
		VALUES (?, ?)
		ON CONFLICT(hook_id) DO NOTHING`, hookID, nowUnix); err != nil {
		return lifecycleHookBatch{}, fmt.Errorf("register lifecycle hook %q: %w", hookID, err)
	}
	advanced := false
	if materializeJobID != 0 {
		advanced, err = materializeLifecycleHookWindow(ctx, tx, hookID, materializeJobID, nowUnix)
		if err != nil {
			return lifecycleHookBatch{}, err
		}
	}
	// Transition dispatch must not scan another job's history. A background
	// claim advances the global stream independently of focused backfills.
	if claimJobID == 0 || materializeJobID == 0 {
		globalAdvanced, err := materializeLifecycleHookWindow(ctx, tx, hookID, 0, nowUnix)
		if err != nil {
			return lifecycleHookBatch{}, err
		}
		advanced = advanced || globalAdvanced
	}

	rows, err := tx.QueryContext(ctx, `
		SELECT d.event_id
		FROM lifecycle_hook_deliveries AS d
		JOIN job_lifecycle_events AS e ON e.event_id = d.event_id
		WHERE d.hook_id = ? AND d.state = 'pending' AND d.next_attempt_at <= ?
		  AND (d.lease_until IS NULL OR d.lease_until <= ?)
		  AND (? = 0 OR e.job_id = ?)
		ORDER BY d.next_attempt_at, e.job_id, e.event_sequence
		LIMIT ?`, hookID, nowUnix, nowUnix, claimJobID, claimJobID, limit)
	if err != nil {
		return lifecycleHookBatch{}, fmt.Errorf("select lifecycle deliveries for %q: %w", hookID, err)
	}
	var eventIDs []string
	for rows.Next() {
		var eventID string
		if err := rows.Scan(&eventID); err != nil {
			rows.Close()
			return lifecycleHookBatch{}, fmt.Errorf("scan lifecycle delivery id: %w", err)
		}
		eventIDs = append(eventIDs, eventID)
	}
	if err := rows.Close(); err != nil {
		return lifecycleHookBatch{}, fmt.Errorf("close lifecycle delivery ids: %w", err)
	}
	if err := rows.Err(); err != nil {
		return lifecycleHookBatch{}, fmt.Errorf("iterate lifecycle delivery ids: %w", err)
	}

	claimed := make([]LifecycleHookDelivery, 0, len(eventIDs))
	leaseUntil := now.Add(lease).Unix()
	for _, eventID := range eventIDs {
		if err := lifecycleHookContextError(ctx); err != nil {
			return lifecycleHookBatch{}, err
		}
		token := uuid.NewString()
		result, err := tx.ExecContext(ctx, `
			UPDATE lifecycle_hook_deliveries
			SET lease_token = ?, lease_until = ?, attempts = attempts + 1, updated_at = ?
			WHERE event_id = ? AND hook_id = ? AND state = 'pending'
			  AND next_attempt_at <= ? AND (lease_until IS NULL OR lease_until <= ?)`,
			token, leaseUntil, nowUnix, eventID, hookID, nowUnix, nowUnix)
		if err != nil {
			return lifecycleHookBatch{}, fmt.Errorf("lease lifecycle delivery %s/%s: %w", eventID, hookID, err)
		}
		count, err := result.RowsAffected()
		if err != nil {
			return lifecycleHookBatch{}, fmt.Errorf("count lifecycle delivery lease %s/%s: %w", eventID, hookID, err)
		}
		if count != 1 {
			continue
		}
		var delivery LifecycleHookDelivery
		delivery.HookID = hookID
		delivery.LeaseToken = token
		delivery.Event.SchemaVersion = JobEventSchemaVersion
		if err := tx.QueryRowContext(ctx, `
			SELECT e.event_id, e.job_id, e.event_sequence, COALESCE(e.attempt_id, 0),
			       e.attempt_number, e.event_kind, e.status, e.occurred_at,
			       e.project, e.project_root, e.submitter_session, d.attempts,
			       d.failed_attempts
			FROM job_lifecycle_events AS e
			JOIN lifecycle_hook_deliveries AS d ON d.event_id = e.event_id
			WHERE e.event_id = ? AND d.hook_id = ?`, eventID, hookID).Scan(
			&delivery.Event.EventID,
			&delivery.Event.JobNumericID,
			&delivery.Event.EventSequence,
			&delivery.Event.AttemptID,
			&delivery.Event.AttemptNumber,
			&delivery.Event.EventKind,
			&delivery.Event.Status,
			&delivery.Event.OccurredAt,
			&delivery.Event.Project,
			&delivery.Event.ProjectRoot,
			&delivery.Event.SubmitterSession,
			&delivery.Attempts,
			&delivery.FailedAttempts,
		); err != nil {
			return lifecycleHookBatch{}, fmt.Errorf("load lifecycle delivery %s/%s: %w", eventID, hookID, err)
		}
		delivery.Event.JobID = fmt.Sprintf("wj%d", delivery.Event.JobNumericID)
		// Attributes are delivered from the job's stored metadata, not from
		// an event column: the event row keeps its original schema, and every
		// delivery of the same event reflects the job's submission-time
		// attributes.
		if err := attachJobAttributesToLifecycleEvent(ctx, tx, delivery.Event.JobNumericID, &delivery.Event); err != nil {
			return lifecycleHookBatch{}, fmt.Errorf("load job attributes for lifecycle delivery %s/%s: %w", eventID, hookID, err)
		}
		claimed = append(claimed, delivery)
	}
	if err := lifecycleHookContextError(ctx); err != nil {
		return lifecycleHookBatch{}, err
	}
	if err := tx.Commit(); err != nil {
		return lifecycleHookBatch{}, fmt.Errorf("commit lifecycle hook claims: %w", err)
	}
	return lifecycleHookBatch{deliveries: claimed, advanced: advanced}, nil
}

func materializeLifecycleHookWindow(ctx context.Context, tx *sql.Tx, hookID string, jobID, nowUnix int64) (bool, error) {
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO lifecycle_hook_materialization (hook_id, job_id, position)
		VALUES (?, ?, 0) ON CONFLICT(hook_id, job_id) DO NOTHING`, hookID, jobID); err != nil {
		return false, fmt.Errorf("register lifecycle materialization cursor: %w", err)
	}
	var previous, end int64
	if err := tx.QueryRowContext(ctx, `
		SELECT position FROM lifecycle_hook_materialization
		WHERE hook_id = ? AND job_id = ?`, hookID, jobID).Scan(&previous); err != nil {
		return false, fmt.Errorf("read lifecycle materialization cursor: %w", err)
	}
	if jobID == 0 {
		if err := tx.QueryRowContext(ctx, `
			SELECT COALESCE(MAX(position), ?) FROM (
				SELECT position FROM lifecycle_event_positions
				WHERE position > ? ORDER BY position LIMIT ?
			)`, previous, previous, maxLifecycleHookBatch).Scan(&end); err != nil {
			return false, fmt.Errorf("read lifecycle event window: %w", err)
		}
		if end == previous {
			return false, nil
		}
		// CROSS JOIN fixes the bounded position window as the outer loop.
		// Otherwise the planner may scan eligible event history first.
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO lifecycle_hook_deliveries
				(event_id, hook_id, state, attempts, next_attempt_at, updated_at)
			SELECT e.event_id, ?, 'pending', 0, 0, ?
			FROM lifecycle_event_positions AS p
			CROSS JOIN job_lifecycle_events AS e ON e.event_id = p.event_id
			WHERE p.position > ? AND p.position <= ?
			  AND e.occurred_at >= (
				SELECT registered_at FROM lifecycle_hook_registrations WHERE hook_id = ?
			  )
			ON CONFLICT(event_id, hook_id) DO NOTHING`, hookID, nowUnix, previous, end, hookID); err != nil {
			return false, fmt.Errorf("materialize lifecycle event window: %w", err)
		}
	} else {
		if err := tx.QueryRowContext(ctx, `
			SELECT COALESCE(MAX(event_sequence), ?) FROM (
				SELECT event_sequence FROM job_lifecycle_events
				WHERE job_id = ? AND event_sequence > ?
				ORDER BY event_sequence LIMIT ?
			)`, previous, jobID, previous, maxLifecycleHookBatch).Scan(&end); err != nil {
			return false, fmt.Errorf("read focused lifecycle event window: %w", err)
		}
		if end == previous {
			return false, nil
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO lifecycle_hook_deliveries
				(event_id, hook_id, state, attempts, next_attempt_at, updated_at)
			SELECT event_id, ?, 'pending', 0, 0, ?
			FROM job_lifecycle_events
			WHERE job_id = ? AND event_sequence > ? AND event_sequence <= ?
			ON CONFLICT(event_id, hook_id) DO NOTHING`, hookID, nowUnix, jobID, previous, end); err != nil {
			return false, fmt.Errorf("materialize focused lifecycle event window: %w", err)
		}
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE lifecycle_hook_materialization SET position = ?
		WHERE hook_id = ? AND job_id = ?`, end, hookID, jobID); err != nil {
		return false, fmt.Errorf("checkpoint lifecycle materialization: %w", err)
	}
	return true, nil
}

// attachJobAttributesToLifecycleEvent loads the job's stored metadata and
// copies its opaque client attributes onto the event delivered to hooks. The
// lookup mirrors the job_status view's metadata projection
// (COALESCE(latest_attempt.job_metadata, jobs.job_metadata)); attributes are
// carried across attempts, so any attempt's copy is the submission's copy.
func attachJobAttributesToLifecycleEvent(ctx context.Context, tx *sql.Tx, jobID int64, event *JobLifecycleEvent) error {
	var raw sql.NullString
	err := tx.QueryRowContext(ctx,
		`SELECT COALESCE(
			(SELECT job_metadata FROM job_attempts WHERE job_id = ? ORDER BY attempt_number DESC LIMIT 1),
			j.job_metadata)
		 FROM jobs j WHERE j.id = ?`,
		jobID, jobID,
	).Scan(&raw)
	if err == sql.ErrNoRows {
		return nil
	}
	if err != nil {
		return err
	}
	meta := decodeJobMetadata(raw)
	if meta != nil {
		event.Attributes = CloneJobAttributes(meta.Attributes)
	}
	return nil
}

// FinishLifecycleHookDelivery records an acknowledgement from the worker that
// owns leaseToken. A stale worker cannot overwrite a later claimant's result.
func FinishLifecycleHookDelivery(database *sql.DB, eventID, hookID, leaseToken, disposition, detail string, now time.Time, retryAfter time.Duration) (bool, error) {
	state := "delivered"
	deliveredAt := any(now.Unix())
	nextAttemptAt := int64(0)
	switch disposition {
	case "handled", "ignored":
	case "rejected":
		state = "rejected"
	case "retry":
		state = "pending"
		deliveredAt = nil
		nextAttemptAt = lifecycleHookRetryAtUnix(now, retryAfter)
	default:
		return false, fmt.Errorf("finish lifecycle hook delivery: invalid disposition %q", disposition)
	}
	result, err := database.Exec(`
		UPDATE lifecycle_hook_deliveries
		SET state = ?, disposition = ?, next_attempt_at = ?, lease_token = NULL,
		    lease_until = NULL, last_error = NULLIF(?, ''), delivered_at = ?, updated_at = ?
		WHERE event_id = ? AND hook_id = ? AND state = 'pending' AND lease_token = ?`,
		state, disposition, nextAttemptAt, detail, deliveredAt, now.Unix(), eventID, hookID, leaseToken)
	if err != nil {
		return false, fmt.Errorf("finish lifecycle hook delivery %s/%s: %w", eventID, hookID, err)
	}
	count, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("count finished lifecycle delivery %s/%s: %w", eventID, hookID, err)
	}
	return count == 1, nil
}

// RecordLifecycleHookRetry releases a claimed delivery whose hook acknowledged
// retry. An acknowledgement ends any run of failed invocations.
func RecordLifecycleHookRetry(database *sql.DB, delivery LifecycleHookDelivery, detail string, now time.Time, retryAfter time.Duration) (bool, error) {
	return releaseLifecycleHookDelivery(database, delivery, detail, now, retryAfter, "0")
}

// RecordLifecycleHookFailure releases a claimed delivery after an invocation
// that produced no valid acknowledgement. The error stays inspectable while
// the event remains due.
func RecordLifecycleHookFailure(database *sql.DB, delivery LifecycleHookDelivery, detail string, now time.Time, retryAfter time.Duration) (bool, error) {
	return releaseLifecycleHookDelivery(database, delivery, detail, now, retryAfter, "failed_attempts + 1")
}

func releaseLifecycleHookDelivery(database *sql.DB, delivery LifecycleHookDelivery, detail string, now time.Time, retryAfter time.Duration, failedAttempts string) (bool, error) {
	result, err := database.Exec(`
		UPDATE lifecycle_hook_deliveries
		SET next_attempt_at = ?, lease_token = NULL, lease_until = NULL,
		    last_error = ?, failed_attempts = `+failedAttempts+`, updated_at = ?
		WHERE event_id = ? AND hook_id = ? AND state = 'pending' AND lease_token = ?`,
		lifecycleHookRetryAtUnix(now, retryAfter), detail, now.Unix(), delivery.Event.EventID, delivery.HookID, delivery.LeaseToken)
	if err != nil {
		return false, fmt.Errorf("retry lifecycle hook delivery %s/%s: %w", delivery.Event.EventID, delivery.HookID, err)
	}
	count, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("count retried lifecycle delivery %s/%s: %w", delivery.Event.EventID, delivery.HookID, err)
	}
	return count == 1, nil
}

// Retry timestamps store whole seconds. Round up so storage precision cannot
// shorten the requested delay.
func lifecycleHookRetryAtUnix(now time.Time, delay time.Duration) int64 {
	deadline := now.Add(delay)
	at := deadline.Unix()
	if deadline.Nanosecond() != 0 {
		at++
	}
	return at
}

// SettleLifecycleHookDeliveriesBefore closes every pending, unleased delivery
// for hookID whose event occurred before cutoff, without invoking the hook. A
// never-attempted delivery is recorded as ignored with neverAttemptedDetail; an
// attempted one as rejected, keeping its last error, or with interruptedDetail
// when its claim expired before any outcome was recorded. It is for a hook
// whose only delivery opportunity is the moment its event is recorded.
func SettleLifecycleHookDeliveriesBefore(database *sql.DB, hookID string, cutoff, now time.Time, neverAttemptedDetail, interruptedDetail string) (int64, error) {
	// Resolve age only for pending deliveries, without materializing unrelated
	// event history before the daemon can enter its placement pass.
	result, err := database.Exec(`
		UPDATE lifecycle_hook_deliveries
		SET state = CASE WHEN attempts = 0 THEN 'delivered' ELSE 'rejected' END,
		    disposition = CASE WHEN attempts = 0 THEN 'ignored' ELSE 'rejected' END,
		    last_error = CASE WHEN attempts = 0 THEN ?
		                      WHEN last_error IS NULL OR last_error = '' THEN ?
		                      ELSE last_error END,
		    lease_token = NULL, lease_until = NULL, next_attempt_at = 0,
		    delivered_at = ?, updated_at = ?
		WHERE hook_id = ? AND state = 'pending'
		  AND (lease_until IS NULL OR lease_until <= ?)
		  AND EXISTS (
			SELECT 1 FROM job_lifecycle_events e
			WHERE e.event_id = lifecycle_hook_deliveries.event_id
			  AND e.occurred_at < ?
		  )`,
		neverAttemptedDetail, interruptedDetail, now.Unix(), now.Unix(), hookID, now.Unix(), cutoff.Unix())
	if err != nil {
		return 0, fmt.Errorf("settle lifecycle deliveries for %q: %w", hookID, err)
	}
	return result.RowsAffected()
}
