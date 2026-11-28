package db

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
)

// wakeJobChunkSize bounds the untombstoned job-id range one job_status
// statement in ReadWakeJobProjection evaluates. The view resolves each job's
// latest authoritative attempt per row. Bounding each statement limits that
// work and lets cancellation take effect at a statement boundary even if the
// driver's interrupt is late. A reserved connection owns the per-read
// prepared statements through their cleanup.
const wakeJobChunkSize int64 = 512

// DispatchRunSubject is one queued inventory-host job whose dispatch backoff
// the wake snapshot evaluates. Floor is DispatchRunFloor of the job_status
// row the subject was read from.
type DispatchRunSubject struct {
	JobID int64
	Floor int64
}

// WakeJobProjection is the job_status-derived part of the autopilot wake
// snapshot, read in one pass over the canonical view.
type WakeJobProjection struct {
	// UnplacedJobs counts untombstoned jobs whose effective target is
	// unplaced and whose COALESCE(pending_status, status) is queued or
	// pending_placement.
	UnplacedJobs int
	// ActiveJobs counts untombstoned jobs whose COALESCE(pending_status,
	// status) is queued or running.
	ActiveJobs int
	// QueuedInventoryJobs are untombstoned jobs with queued job_status status
	// and an inventory-host target, in ascending job-id order.
	QueuedInventoryJobs []DispatchRunSubject
}

// The tombstone and id predicates permit a ranged jobs-index search before
// canonical status evaluation. Each statement visits at most one chunk.
const wakeJobProjectionSQL = `
SELECT id, wake_unplaced, wake_active, wake_queued_inventory, wake_queued_at, wake_created_at
  FROM (
	SELECT id,
	       CASE WHEN effective_target_kind = ? AND COALESCE(pending_status, status) IN (?, ?) THEN 1 ELSE 0 END AS wake_unplaced,
	       CASE WHEN COALESCE(pending_status, status) IN (?, ?) THEN 1 ELSE 0 END AS wake_active,
	       CASE WHEN status = ? AND effective_target_kind = ? THEN 1 ELSE 0 END AS wake_queued_inventory,
	       COALESCE(queued_at, 0) AS wake_queued_at,
	       COALESCE(created_at, 0) AS wake_created_at
	  FROM job_status
	 WHERE tombstoned = 0
	   AND id >= ?%s
  )
 WHERE wake_unplaced = 1 OR wake_active = 1 OR wake_queued_inventory = 1
 ORDER BY id`

var (
	wakeJobProjectionBoundedSQL = fmt.Sprintf(wakeJobProjectionSQL, "\n\t   AND id < ?")
	wakeJobProjectionOpenSQL    = fmt.Sprintf(wakeJobProjectionSQL, "")
)

// ReadWakeJobProjection reads the job_status inputs of the autopilot wake
// snapshot under ctx, in bounded id-range statements over untombstoned jobs.
//
// Each job is evaluated by the canonical job_status view exactly once, inside
// one statement, so its latest-authoritative-attempt resolution (move and
// hedge exclusions, requested and pending status, zero terminal timestamps,
// execution-target precedence) is never approximated. Chunks use separate
// statements; a write between them emits the change notification that
// triggers the next read. One reserved connection owns both prepared
// statements for the complete read, so closing them cannot contend with
// unrelated work that has reused their former pool connection.
//
// Any failure, including cancellation, returns an error and a zero
// projection; a partial count is never reported.
func ReadWakeJobProjection(ctx context.Context, database *sql.DB) (WakeJobProjection, error) {
	return readWakeJobProjection(ctx, database, wakeJobChunkSize)
}

func readWakeJobProjection(ctx context.Context, database *sql.DB, chunk int64) (out WakeJobProjection, retErr error) {
	if database == nil {
		return WakeJobProjection{}, errors.New("wake job projection: database unavailable")
	}
	conn, err := database.Conn(ctx)
	if err != nil {
		return WakeJobProjection{}, withContextCause(ctx, fmt.Errorf("wake job projection connection: %w", err))
	}
	var seek, boundedChunk *sql.Stmt
	defer func() {
		// Statements prepared on Conn remain owned by this reserved connection.
		// Close both before returning it to the pool, so their finalization
		// cannot wait behind unrelated borrowers of that physical connection.
		if boundedChunk != nil {
			if err := boundedChunk.Close(); err != nil {
				retErr = errors.Join(retErr, withContextCause(ctx, fmt.Errorf("wake job projection close: %w", err)))
			}
		}
		if seek != nil {
			if err := seek.Close(); err != nil {
				retErr = errors.Join(retErr, withContextCause(ctx, fmt.Errorf("wake job projection bounds close: %w", err)))
			}
		}
		if err := conn.Close(); err != nil {
			retErr = errors.Join(retErr, withContextCause(ctx, fmt.Errorf("wake job projection connection close: %w", err)))
		}
		if retErr != nil {
			out = WakeJobProjection{}
		}
	}()
	// Both statements are prepared once per read: the chunk statement plans
	// the whole job_status view, and re-planning it per chunk would add a
	// cost proportional to history to every read.
	seek, err = conn.PrepareContext(ctx, `SELECT MIN(id) FROM jobs WHERE tombstoned = 0 AND id >= ?`)
	if err != nil {
		return WakeJobProjection{}, withContextCause(ctx, fmt.Errorf("wake job projection bounds: %w", err))
	}
	lo, ok, err := nextUntombstonedJobID(ctx, seek, math.MinInt64)
	if err != nil || !ok {
		return WakeJobProjection{}, err
	}
	boundedChunk, err = conn.PrepareContext(ctx, wakeJobProjectionBoundedSQL)
	if err != nil {
		return WakeJobProjection{}, withContextCause(ctx, fmt.Errorf("wake job projection: %w", err))
	}
	args := []any{
		string(JobTargetUnplaced), StatusQueued, StatusPendingPlacement,
		StatusQueued, StatusRunning,
		StatusQueued, string(JobTargetInventoryHost),
		nil, nil,
	}
	for {
		if err := ctx.Err(); err != nil {
			return WakeJobProjection{}, err
		}
		args[7] = lo
		bounded := lo <= math.MaxInt64-chunk
		var rows *sql.Rows
		if bounded {
			args[8] = lo + chunk
			rows, err = boundedChunk.QueryContext(ctx, args...)
		} else {
			// Keep the overflow tail on this reserved connection too; asking
			// the DB pool for it could deadlock when the pool has one slot.
			rows, err = conn.QueryContext(ctx, wakeJobProjectionOpenSQL, args[:8]...)
		}
		if err != nil {
			return WakeJobProjection{}, withContextCause(ctx, fmt.Errorf("wake job projection: %w", err))
		}
		if err := scanWakeJobChunk(ctx, rows, &out); err != nil {
			return WakeJobProjection{}, err
		}
		if !bounded {
			return out, nil
		}
		next, found, err := nextUntombstonedJobID(ctx, seek, lo+chunk)
		if err != nil {
			return WakeJobProjection{}, err
		}
		if !found {
			return out, nil
		}
		lo = next
	}
}

// nextUntombstonedJobID returns the smallest untombstoned job id >= from, by
// a seek on idx_jobs_untombstoned. It skips id gaps so chunk count is bounded
// by job count rather than id range.
func nextUntombstonedJobID(ctx context.Context, seek *sql.Stmt, from int64) (int64, bool, error) {
	var next sql.NullInt64
	if err := seek.QueryRowContext(ctx, from).Scan(&next); err != nil {
		return 0, false, withContextCause(ctx, fmt.Errorf("wake job projection bounds: %w", err))
	}
	return next.Int64, next.Valid, nil
}

// scanWakeJobChunk drains and closes one chunk's rows before the next
// statement runs. The caller retains its reserved connection across chunks.
func scanWakeJobChunk(ctx context.Context, rows *sql.Rows, out *WakeJobProjection) error {
	defer rows.Close()
	for rows.Next() {
		var id, queuedAt, createdAt int64
		var unplaced, active, queuedInventory int
		if err := rows.Scan(&id, &unplaced, &active, &queuedInventory, &queuedAt, &createdAt); err != nil {
			return withContextCause(ctx, fmt.Errorf("wake job projection: %w", err))
		}
		if unplaced == 1 {
			out.UnplacedJobs++
		}
		if active == 1 {
			out.ActiveJobs++
		}
		if queuedInventory == 1 {
			out.QueuedInventoryJobs = append(out.QueuedInventoryJobs, DispatchRunSubject{
				JobID: id,
				Floor: DispatchRunFloor(&Job{QueuedAt: queuedAt, CreatedAt: createdAt}),
			})
		}
	}
	if err := rows.Err(); err != nil {
		return withContextCause(ctx, fmt.Errorf("wake job projection: %w", err))
	}
	if err := rows.Close(); err != nil {
		return withContextCause(ctx, fmt.Errorf("wake job projection: %w", err))
	}
	return nil
}

// withContextCause keeps a caller's cancellation visible when the driver
// reports it as an SQLite interrupt rather than a context error, so callers
// can tell a canceled read from a failed one with errors.Is.
func withContextCause(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if ctxErr := ctx.Err(); ctxErr != nil && !errors.Is(err, ctxErr) {
		return errors.Join(err, ctxErr)
	}
	return err
}
