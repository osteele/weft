package db

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/osteele/weft/internal/status"
)

// StopCustody is what weft knows about a job's physical execution at the
// moment a user stop (cancel or kill) is requested, read from the job's open
// attempt rows rather than from job_status.
//
// The distinction it draws is between intent and execution evidence. A stop
// request is intent: it is recorded on the job (requested_status, cancel/kill
// time) and is authoritative for what the user wants. Whether the attempt
// ran, and when it stopped, is execution evidence, and only an observation of
// the attempt itself (its instance's own start/exit/completion reports, a
// host probe, or a teardown record) may write it. A local request time is
// never such an observation.
//
// Custody is read from raw attempt facts on purpose. job_status hides a
// closed attempt's launch behind a canceled/orphaned cloud outcome and
// classifies a job on a failed/canceled launch as unplaced; neither is
// evidence that the open attempt was never handed to an instance.
type StopCustody struct {
	// AttemptID is the open attempt the stop concerns (0 when none is open).
	// When several attempts are open (hedges, move targets), the one bound
	// to a rental is preferred.
	AttemptID int64
	// LaunchID is the rental recorded on an open attempt — its own launch_id
	// or its rental target's launch. 0 means none is recorded. A recorded
	// launch is custody whether or not the launch row is still present, live,
	// or terminal: none of those observations shows the instance never
	// received the attempt.
	LaunchID int64
	// Started reports an observed start on an open attempt.
	Started bool
}

// MayHaveExecuted reports whether an open attempt may have run outside local
// observation, so that a stop may record only intent and must leave the
// attempt's physical facts (status, start, end, exit) to the evidence that
// will report them. False means the job is truly undispatched: no instance
// holds it and nothing observed it start, so the stop can close it locally.
func (c StopCustody) MayHaveExecuted() bool {
	return c.LaunchID > 0 || c.Started
}

// StopCustodyForJob reads the stop custody of a job's open attempts.
// Abandoned audit rows are excluded; every other open attempt counts, because
// a hedge sibling or hidden move target on a rental is still physical custody.
func StopCustodyForJob(database *sql.DB, jobID int64) (StopCustody, error) {
	rows, err := database.Query(`
		SELECT ja.id, COALESCE(et.launch_id, ja.launch_id), COALESCE(ja.start_time, 0)
		FROM job_attempts ja
		LEFT JOIN execution_targets et ON et.id = ja.target_id AND et.kind = 'rental_instance'
		WHERE ja.job_id = ? AND ja.end_time IS NULL AND ja.abandoned_at IS NULL
		ORDER BY (COALESCE(et.launch_id, ja.launch_id) IS NOT NULL) DESC, ja.attempt_number DESC, ja.id DESC`,
		jobID)
	if err != nil {
		return StopCustody{}, fmt.Errorf("read stop custody for job %d: %w", jobID, err)
	}
	defer rows.Close()
	var custody StopCustody
	for rows.Next() {
		var (
			attemptID int64
			launchID  sql.NullInt64
			startTime int64
		)
		if err := rows.Scan(&attemptID, &launchID, &startTime); err != nil {
			return StopCustody{}, err
		}
		if custody.AttemptID == 0 {
			custody.AttemptID = attemptID
		}
		if custody.LaunchID == 0 && launchID.Valid && launchID.Int64 > 0 {
			custody.LaunchID = launchID.Int64
		}
		if startTime > 0 {
			custody.Started = true
		}
	}
	if err := rows.Err(); err != nil {
		return StopCustody{}, err
	}
	return custody, nil
}

// ErrStopNotUndispatched reports that CloseUndispatchedAttemptForStop refused
// to close an attempt because, at the write, it was no longer provably
// undispatched (a rental was assigned or a start was observed concurrently).
var ErrStopNotUndispatched = errors.New("attempt may have executed; stop recorded as intent only")

// stopUndispatchedFence is the write-side mirror of StopCustody.MayHaveExecuted:
// no open, non-abandoned attempt of the job may be bound to a rental (directly
// or through a rental target) or carry an observed start. Bind arg: jobID.
const stopUndispatchedFence = `AND NOT EXISTS (
	SELECT 1 FROM job_attempts sc
	LEFT JOIN execution_targets sct ON sct.id = sc.target_id AND sct.kind = 'rental_instance'
	WHERE sc.job_id = ? AND sc.end_time IS NULL AND sc.abandoned_at IS NULL
	  AND (sc.launch_id IS NOT NULL OR sct.launch_id IS NOT NULL OR COALESCE(sc.start_time, 0) > 0)
)`

// CloseUndispatchedAttemptForStop is the only local close a user stop may
// write: it closes the job's open attempt as stopStatus (canceled or killed)
// at the request time, and only while no open attempt of the job may have
// executed. The custody predicate is re-derived atomically inside the UPDATE,
// so an assignment or start that lands after the caller read custody makes the
// write match nothing and returns ErrStopNotUndispatched rather than stamping
// a physical end on work an instance may be running.
//
// A job with no open attempt has nothing to close and returns nil.
func CloseUndispatchedAttemptForStop(database *sql.DB, jobID int64, stopStatus string) error {
	if stopStatus != StatusCanceled && stopStatus != StatusKilled {
		return fmt.Errorf("unsupported stop status %q for job %d", stopStatus, jobID)
	}
	if err := checkOpenTransition(database, jobID, stopStatus, false, status.SourceUserAction); err != nil {
		return err
	}
	return RetryOnDatabaseLocked(context.Background(), "close undispatched attempt for stop", func() error {
		var openID sql.NullInt64
		if err := database.QueryRow(`SELECT `+latestOpenAttemptSubquery, jobID).Scan(&openID); err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if !openID.Valid {
			return nil
		}
		now := time.Now().Unix()
		res, err := database.Exec(`
			UPDATE job_attempts
			   SET status = ?, last_synced_status = ?,
			       end_time = CASE WHEN end_time IS NULL OR end_time = 0 THEN ? ELSE end_time END
			 WHERE id = ? AND job_id = ? AND end_time IS NULL
			   `+stopUndispatchedFence,
			stopStatus, stopStatus, now, openID.Int64, jobID, jobID)
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if n == 0 {
			return fmt.Errorf("job %d attempt %d: %w", jobID, openID.Int64, ErrStopNotUndispatched)
		}
		return nil
	})
}

// RecordStopIntent records a user stop on the job without touching any
// attempt's physical facts. Kills carry their attribution (actor, reason,
// request time); cancels stamp cancel_requested_at so a later start can be
// recognised as one the user had already asked not to happen.
func RecordStopIntent(database *sql.DB, jobID int64, stopStatus, actor, reason string, requestedAt int64) error {
	switch stopStatus {
	case StatusKilled:
		return RetryOnDatabaseLocked(context.Background(), "record kill intent", func() error {
			return SetKillRequestedStatus(database, jobID, actor, reason, requestedAt)
		})
	case StatusCanceled:
		return SetRequestedStatus(database, jobID, StatusCanceled)
	default:
		return fmt.Errorf("unsupported stop status %q for job %d", stopStatus, jobID)
	}
}

// ErrTerminalDraftCustody means a logical draft could race unresolved physical
// or control custody. The refusal leaves both the job and its attempts untouched.
var ErrTerminalDraftCustody = errors.New("terminal draft requires decisively closed attempts without pending custody")

// A never-run host-bound draft has a closed draft placeholder, not execution
// history. It may activate once; a held physical outcome needs a new attempt.
const heldDraftExecutionHistory = `
	job_attempts.end_time IS NOT NULL
	AND (
		job_attempts.status <> 'draft'
		OR COALESCE(job_attempts.start_time, 0) > 0
		OR job_attempts.exit_code IS NOT NULL
		OR COALESCE(job_attempts.launch_id, 0) > 0
		OR COALESCE(job_attempts.cloud_outcome, '') <> ''
		OR EXISTS (
			SELECT 1 FROM execution_targets draft_target
			WHERE draft_target.id = job_attempts.target_id
			  AND draft_target.kind = 'rental_instance'
			  AND COALESCE(draft_target.launch_id, 0) > 0
		)
	)
	AND EXISTS (
		SELECT 1 FROM jobs
		WHERE jobs.id = job_attempts.job_id AND requested_status = 'draft'
	)`

// RecordTerminalDraftIntent holds a finished logical job without rewriting any
// physical attempt or historical stop attribution. All non-abandoned attempts,
// including hidden move and hedge attempts, must be decisively closed, and no
// move, placement, or reuse acknowledgment may remain pending. The reads and
// intent write share the database's immediate transaction so a concurrent claim
// cannot pass between them.
func RecordTerminalDraftIntent(database *sql.DB, jobID int64) error {
	tx, err := database.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var backend string
	var tombstoned bool
	err = tx.QueryRow(`SELECT COALESCE(backend, ''), tombstoned FROM job_status WHERE id = ?`, jobID).Scan(&backend, &tombstoned)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrJobNotFound
	}
	if err != nil {
		return err
	}
	if backend == BackendSkyPilot || tombstoned {
		return ErrTerminalDraftCustody
	}

	rows, err := tx.Query(`
		SELECT status, COALESCE(end_time, 0), exit_code, COALESCE(cloud_outcome, ''),
		       COALESCE(pending_status, '')
		FROM job_attempts
		WHERE job_id = ? AND abandoned_at IS NULL`, jobID)
	if err != nil {
		return err
	}
	defer rows.Close()
	hasAttempt := false
	var exitCode int
	for rows.Next() {
		var attempt RetrySourceAttempt
		var ended int64
		var exit sql.NullInt64
		if err := rows.Scan(&attempt.Status, &ended, &exit, &attempt.CloudOutcome, &attempt.PendingStatus); err != nil {
			return err
		}
		hasAttempt = true
		attempt.Ended = ended > 0
		if exit.Valid {
			exitCode = int(exit.Int64)
			attempt.ExitCode = &exitCode
		}
		if !attempt.DecisivelyClosed() ||
			(attempt.PendingStatus != "" && attempt.PendingStatus != StatusDraft) {
			return ErrTerminalDraftCustody
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}
	if !hasAttempt {
		return ErrTerminalDraftCustody
	}

	var pending bool
	if err := tx.QueryRow(`
		SELECT EXISTS(SELECT 1 FROM move_intents WHERE job_id = ? AND state = ?)
		    OR EXISTS(SELECT 1 FROM placement_intents WHERE job_id = ? AND state = ?)
		    OR EXISTS(SELECT 1 FROM deferred_operations WHERE job_id = ? AND operation = ?)`,
		jobID, MoveIntentStateOpen, jobID, PlacementIntentStateOpen, jobID, OpAwaitReuseJobsAck).Scan(&pending); err != nil {
		return err
	}
	if pending {
		return ErrTerminalDraftCustody
	}
	if _, err := tx.Exec(`UPDATE jobs SET requested_status = ? WHERE id = ?`, StatusDraft, jobID); err != nil {
		return err
	}
	return tx.Commit()
}

// CloudAttemptAwaitsStopEvidence reports whether the exact cloud attempt
// still owes the physical facts a user stop could not supply: the job carries
// stop intent, the attempt is bound to a rental, it is not abandoned, no exit
// has been observed for it, and it is either still open or was closed only by
// stop/teardown bookkeeping (status canceled or killed). Such an attempt's own
// completion record must be read even if its marker was settled before, since
// a settlement made while the attempt read terminal by intent alone drained it
// unread (wb303).
func CloudAttemptAwaitsStopEvidence(database *sql.DB, jobID, runID int64) (bool, error) {
	if jobID <= 0 || runID <= 0 {
		return false, nil
	}
	var awaiting int
	err := database.QueryRow(`
		SELECT EXISTS (
			SELECT 1 FROM job_attempts ja
			JOIN jobs j ON j.id = ja.job_id
			WHERE ja.id = ? AND ja.job_id = ?
			  AND ja.launch_id IS NOT NULL
			  AND ja.abandoned_at IS NULL
			  AND ja.exit_code IS NULL
			  AND (ja.end_time IS NULL OR ja.status IN (?, ?))
			  AND j.requested_status IN (?, ?)
			  -- Hedge attempts keep their own stop/authority rules: a
			  -- user-stopped hedge refuses completion, so re-reading its
			  -- settled marker could never record anything.
			  AND NOT EXISTS (SELECT 1 FROM hedge_attempts ha WHERE ha.attempt_id = ja.id)
		)`,
		runID, jobID, StatusCanceled, StatusKilled, StatusCanceled, StatusKilled,
	).Scan(&awaiting)
	if err != nil {
		return false, err
	}
	return awaiting != 0, nil
}

// LatestCloudAttemptAwaitingStopEvidence returns the job's latest
// authoritative attempt when CloudAttemptAwaitsStopEvidence holds for it.
func LatestCloudAttemptAwaitingStopEvidence(database *sql.DB, jobID int64) (int64, bool, error) {
	var runID sql.NullInt64
	err := database.QueryRow(`SELECT `+latestAuthoritativeAttemptSubquery, jobID).Scan(&runID)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && !runID.Valid) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	awaiting, err := CloudAttemptAwaitsStopEvidence(database, jobID, runID.Int64)
	if err != nil || !awaiting {
		return 0, false, err
	}
	return runID.Int64, true, nil
}
