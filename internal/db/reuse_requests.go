package db

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

// OpAwaitReuseJobsAck binds an ordinary (non-move) reuse jobs request to the
// exact launch and attempts it claimed until the receiver's acknowledgment
// has been reconciled. It reuses deferred_operations (no schema change); the
// rows carry an empty host so host-scoped deferred-operation processing never
// sees them.
const OpAwaitReuseJobsAck = "await_reuse_jobs_ack"

// ReuseRequestClaim is one claimed attempt carried by a reuse jobs request.
type ReuseRequestClaim struct {
	JobID     int64
	AttemptID int64
}

// PendingReuseJobsRequest is a bound reuse jobs request whose receiver
// decision has not been reconciled yet.
type PendingReuseJobsRequest struct {
	LaunchID  int64
	RequestID string
	CreatedAt int64
	Claims    []ReuseRequestClaim
}

type pendingReusePayload struct {
	LaunchID  int64  `json:"launch_id"`
	RequestID string `json:"request_id"`
	AttemptID int64  `json:"attempt_id"`
}

// RecordPendingReuseJobsRequest durably binds requestID on launchID to the
// claimed attempts. Callers record the binding before publishing the request
// so a receiver decision can never arrive for an unbound request.
func RecordPendingReuseJobsRequest(database *sql.DB, launchID int64, requestID string, claims []ReuseRequestClaim) error {
	if launchID <= 0 || strings.TrimSpace(requestID) == "" || len(claims) == 0 {
		return fmt.Errorf("launch, request ID and claims are required")
	}
	tx, err := database.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	now := time.Now().Unix()
	for _, claim := range claims {
		if claim.JobID <= 0 || claim.AttemptID <= 0 {
			return fmt.Errorf("invalid reuse claim %+v", claim)
		}
		payload, err := json.Marshal(pendingReusePayload{LaunchID: launchID, RequestID: requestID, AttemptID: claim.AttemptID})
		if err != nil {
			return err
		}
		if _, err := tx.Exec(
			`INSERT INTO deferred_operations (host, operation, job_id, payload, created_at)
			 VALUES ('', ?, ?, ?, ?)`,
			OpAwaitReuseJobsAck, claim.JobID, string(payload), now,
		); err != nil {
			return fmt.Errorf("record pending reuse request: %w", err)
		}
	}
	return tx.Commit()
}

// ListPendingReuseJobsRequests returns every unreconciled reuse jobs request,
// oldest first, with its claims grouped by (launch, request). Invalid bindings
// remain stored and are reported alongside any readable requests.
func ListPendingReuseJobsRequests(database *sql.DB) ([]PendingReuseJobsRequest, error) {
	rows, err := database.Query(
		`SELECT id, job_id, COALESCE(payload, ''), created_at
		   FROM deferred_operations
		  WHERE operation = ?
		  ORDER BY id`,
		OpAwaitReuseJobsAck,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	type requestKey struct {
		launchID  int64
		requestID string
	}
	index := map[requestKey]int{}
	var out []PendingReuseJobsRequest
	var invalid error
	for rows.Next() {
		var operationID, jobID, createdAt int64
		var raw string
		if err := rows.Scan(&operationID, &jobID, &raw, &createdAt); err != nil {
			return out, errors.Join(invalid, err)
		}
		var payload pendingReusePayload
		if err := json.Unmarshal([]byte(raw), &payload); err != nil ||
			payload.LaunchID <= 0 || payload.RequestID == "" || payload.AttemptID <= 0 {
			// Keep the undecodable binding without hiding it or blocking
			// reconciliation of other, readable requests.
			invalid = errors.Join(invalid, fmt.Errorf("invalid pending reuse binding %d for job %d", operationID, jobID))
			continue
		}
		key := requestKey{payload.LaunchID, payload.RequestID}
		i, ok := index[key]
		if !ok {
			i = len(out)
			index[key] = i
			out = append(out, PendingReuseJobsRequest{LaunchID: payload.LaunchID, RequestID: payload.RequestID, CreatedAt: createdAt})
		}
		out[i].Claims = append(out[i].Claims, ReuseRequestClaim{JobID: jobID, AttemptID: payload.AttemptID})
	}
	return out, errors.Join(invalid, rows.Err())
}

// ResolvePendingReuseJobsRequest removes the binding after its decision has
// been durably applied.
func ResolvePendingReuseJobsRequest(database *sql.DB, launchID int64, requestID string) error {
	_, err := database.Exec(
		`DELETE FROM deferred_operations
		  WHERE operation = ?
		    AND CAST(json_extract(CASE WHEN json_valid(payload) THEN payload END, '$.launch_id') AS INTEGER) = ?
		    AND json_extract(CASE WHEN json_valid(payload) THEN payload END, '$.request_id') = ?`,
		OpAwaitReuseJobsAck, launchID, requestID,
	)
	return err
}

// ReuseClaimsStarted reports whether every claimed attempt has recorded a
// command start. A started attempt is positive evidence that the receiver
// admitted the request even if its acknowledgment was lost.
func ReuseClaimsStarted(database *sql.DB, claims []ReuseRequestClaim) (bool, error) {
	if len(claims) == 0 {
		return false, nil
	}
	for _, claim := range claims {
		var start sql.NullInt64
		err := database.QueryRow(`SELECT start_time FROM job_attempts WHERE id = ? AND job_id = ?`, claim.AttemptID, claim.JobID).Scan(&start)
		if errors.Is(err, sql.ErrNoRows) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		if !start.Valid || start.Int64 <= 0 {
			return false, nil
		}
	}
	return true, nil
}

// ReuseRollbackOutcome describes what RollbackRejectedReuseClaim did.
type ReuseRollbackOutcome string

const (
	// ReuseRollbackRequeued: the never-started claim was the job's current
	// attempt; it was closed, marked rejected, and the job returned to the
	// unplaced queue.
	ReuseRollbackRequeued ReuseRollbackOutcome = "requeued"
	// ReuseRollbackNeutralized: a newer attempt already superseded the
	// claim; only the rejection evidence was recorded on it.
	ReuseRollbackNeutralized ReuseRollbackOutcome = "neutralized"
	// ReuseRollbackStarted: the attempt recorded a command start, so it is
	// never rolled back.
	ReuseRollbackStarted ReuseRollbackOutcome = "started"
	// ReuseRollbackUserIntent: the job was retracted (canceled, killed,
	// skipped or drafted); its current attempt is left to that flow.
	ReuseRollbackUserIntent ReuseRollbackOutcome = "user_intent"
	// ReuseRollbackMismatch: the attempt no longer belongs to this job and
	// launch; nothing was changed.
	ReuseRollbackMismatch ReuseRollbackOutcome = "mismatch"
)

// RollbackRejectedReuseClaim applies positive receiver evidence that the
// reuse request carrying claim was not admitted on launchID. It only ever
// touches an attempt of that job on that launch that has not started, so the
// rollback can never undo or duplicate execution. The attempt is marked with
// AttemptAbandonedReuseDestinationRejected, which runaway accounting treats
// as neutral.
func RollbackRejectedReuseClaim(database *sql.DB, launchID int64, claim ReuseRequestClaim, reason string) (ReuseRollbackOutcome, error) {
	if strings.TrimSpace(reason) == "" {
		reason = "reuse destination rejected jobs request"
	}
	tx, err := database.Begin()
	if err != nil {
		return "", err
	}
	defer tx.Rollback()

	var jobID, attemptNumber int64
	var attemptLaunch, start sql.NullInt64
	var requested sql.NullString
	err = tx.QueryRow(
		`SELECT ja.job_id, ja.launch_id, ja.start_time, ja.attempt_number, j.requested_status
		   FROM job_attempts ja
		   JOIN jobs j ON j.id = ja.job_id
		  WHERE ja.id = ?`,
		claim.AttemptID,
	).Scan(&jobID, &attemptLaunch, &start, &attemptNumber, &requested)
	if errors.Is(err, sql.ErrNoRows) {
		return ReuseRollbackMismatch, nil
	}
	if err != nil {
		return "", err
	}
	if jobID != claim.JobID || !attemptLaunch.Valid || attemptLaunch.Int64 != launchID {
		return ReuseRollbackMismatch, nil
	}
	if start.Valid && start.Int64 > 0 {
		return ReuseRollbackStarted, nil
	}
	var newer int
	if err := tx.QueryRow(
		`SELECT COUNT(*) FROM job_attempts
		  WHERE job_id = ? AND id != ?
		    AND (attempt_number > ? OR (attempt_number = ? AND id > ?))`,
		jobID, claim.AttemptID, attemptNumber, attemptNumber, claim.AttemptID,
	).Scan(&newer); err != nil {
		return "", err
	}
	if newer > 0 {
		if err := AbandonAttempt(tx, claim.AttemptID, AttemptAbandonedReuseDestinationRejected, nil); err != nil {
			return "", err
		}
		if err := tx.Commit(); err != nil {
			return "", err
		}
		return ReuseRollbackNeutralized, nil
	}
	switch requested.String {
	case StatusCanceled, StatusKilled, StatusSkipped, StatusDraft:
		return ReuseRollbackUserIntent, nil
	}
	if err := ResetJobToUnplacedTx(tx, jobID, nil); err != nil {
		return "", err
	}
	if err := AbandonAttempt(tx, claim.AttemptID, AttemptAbandonedReuseDestinationRejected, nil); err != nil {
		return "", err
	}
	if _, err := tx.Exec(`UPDATE jobs SET placement_reasons = ? WHERE id = ?`,
		encodeStringSlice([]string{reason}), jobID); err != nil {
		return "", err
	}
	if err := tx.Commit(); err != nil {
		return "", err
	}
	return ReuseRollbackRequeued, nil
}
