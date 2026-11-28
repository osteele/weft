package db

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"
)

// AuthorizeRetryTime permits the named unstarted, unplaced queued attempt to
// pass the historical retry-time gate. Claiming a launch creates a successor
// attempt, so this grant cannot authorize a second placement. Spend, attempt
// count, source, resource and execution-time limits remain unchanged.
func AuthorizeRetryTime(database *sql.DB, jobID, attemptID int64, reason string) error {
	reason = strings.TrimSpace(reason)
	if jobID <= 0 || attemptID <= 0 || reason == "" {
		return fmt.Errorf("job, expected attempt and a nonempty authorization reason are required")
	}
	now := time.Now().Unix()
	return RetryOnDatabaseLocked(context.Background(), "authorize retry time", func() error {
		result, err := database.Exec(`
			INSERT INTO retry_time_authorizations (attempt_id, job_id, authorized_at, reason)
			SELECT ja.id, js.id, ?, ?
			FROM job_status js JOIN job_attempts ja ON ja.id = js.latest_run_id
			WHERE js.id = ? AND ja.id = ? AND js.tombstoned = 0
			  AND js.status = 'queued' AND js.effective_target_kind = 'unplaced'
			  AND js.launch_id IS NULL AND COALESCE(js.host, '') = ''
			  AND COALESCE(ja.start_time, 0) = 0 AND COALESCE(ja.end_time, 0) = 0
			ON CONFLICT(attempt_id) DO NOTHING`, now, reason, jobID, attemptID)
		if err != nil {
			return err
		}
		n, err := result.RowsAffected()
		if err != nil {
			return err
		}
		if n == 1 {
			return nil
		}
		// A repeated identical grant is idempotent only while that exact
		// attempt remains eligible. Never rebind an earlier authorization.
		active, err := HasRetryTimeAuthorization(database, jobID, attemptID)
		if err != nil {
			return err
		}
		if active {
			var existing string
			if err := database.QueryRow(`SELECT reason FROM retry_time_authorizations WHERE attempt_id = ? AND job_id = ?`, attemptID, jobID).Scan(&existing); err != nil {
				return err
			}
			if existing == reason {
				return nil
			}
		}
		return fmt.Errorf("job %d attempt %d is not the current unstarted, unplaced queued attempt, or has a different authorization", jobID, attemptID)
	})
}

// HasRetryTimeAuthorization checks current canonical authority, not merely the
// presence of an audit row. A successor, placement, start or terminal intent
// invalidates the grant without deleting its historical evidence.
func HasRetryTimeAuthorization(database *sql.DB, jobID, attemptID int64) (bool, error) {
	var active bool
	err := database.QueryRow(retryTimeAuthorizationQuery, jobID, attemptID).Scan(&active)
	return active, err
}

const retryTimeAuthorizationQuery = `SELECT EXISTS (
		SELECT 1 FROM retry_time_authorizations a
		JOIN job_status js ON js.id = a.job_id
		JOIN job_attempts ja ON ja.id = a.attempt_id
		WHERE a.job_id = ? AND a.attempt_id = ? AND js.latest_run_id = a.attempt_id
		  AND js.tombstoned = 0 AND js.status = 'queued'
		  AND js.effective_target_kind = 'unplaced' AND js.launch_id IS NULL
		  AND COALESCE(js.host, '') = '' AND COALESCE(ja.start_time, 0) = 0
		  AND COALESCE(ja.end_time, 0) = 0
	)`

// ClaimJobWithRetryTimeAuthorization checks and consumes the exact grant in
// the same transaction that creates its successor placement attempt.
func ClaimJobWithRetryTimeAuthorization(database *sql.DB, jobID, launchID, attemptID int64) error {
	if attemptID <= 0 {
		return fmt.Errorf("expected authorized queued attempt is required")
	}
	return RetryOnDatabaseLocked(context.Background(), "claim authorized retry", func() error {
		return setJobLaunchIDOnce(database, jobID, launchID, false, attemptID)
	})
}
