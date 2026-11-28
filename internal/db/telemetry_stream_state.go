package db

import (
	"database/sql"
	"fmt"
	"time"
)

// TelemetryStreamState records a sealed absent stream or a persistent retry
// deadline for an absence that could not be sealed (for example, a legacy runner).
type TelemetryStreamState struct {
	SettledAbsentAt int64
	SettleReason    string
	RetryCount      int
	RetryAfter      int64
}

// GetTelemetryStreamState returns the persisted state for one attempt stream.
func GetTelemetryStreamState(database *sql.DB, attemptID int64, kind string) (*TelemetryStreamState, error) {
	var state TelemetryStreamState
	var settledAt, retryAfter sql.NullInt64
	var settleReason sql.NullString
	err := database.QueryRow(`SELECT settled_absent_at, settle_reason, retry_count, retry_after
		FROM job_telemetry_stream_states WHERE attempt_id = ? AND kind = ?`, attemptID, kind).
		Scan(&settledAt, &settleReason, &state.RetryCount, &retryAfter)
	if settledAt.Valid {
		state.SettledAbsentAt = settledAt.Int64
	}
	if retryAfter.Valid {
		state.RetryAfter = retryAfter.Int64
	}
	if settleReason.Valid {
		state.SettleReason = settleReason.String
	}
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get telemetry stream state: %w", err)
	}
	return &state, nil
}

// SetTelemetryStreamAbsent seals a positively observed absent stream. Callers
// must first verify the exact attempt's completion record both before and after
// the remote probe.
func SetTelemetryStreamAbsent(database *sql.DB, attemptID int64, kind string, at time.Time) error {
	_, err := database.Exec(`INSERT INTO job_telemetry_stream_states
		(attempt_id, kind, settled_absent_at, settle_reason, retry_count, retry_after, updated_at)
		VALUES (?, ?, ?, ?, 0, NULL, ?)
		ON CONFLICT(attempt_id, kind) DO UPDATE SET
		settled_absent_at = excluded.settled_absent_at, settle_reason = excluded.settle_reason,
		retry_count = 0, retry_after = NULL, updated_at = excluded.updated_at`,
		attemptID, kind, at.Unix(), "absent on host at "+at.UTC().Format(time.RFC3339), at.Unix())
	if err != nil {
		return fmt.Errorf("settle absent telemetry stream: %w", err)
	}
	return nil
}

// DeferTelemetryStreamAbsence persists capped exponential backoff. The first
// retry is delayed 30 seconds; the delay doubles to a six-hour ceiling.
func DeferTelemetryStreamAbsence(database *sql.DB, attemptID int64, kind string, now time.Time) (time.Time, error) {
	state, err := GetTelemetryStreamState(database, attemptID, kind)
	if err != nil {
		return time.Time{}, err
	}
	if state != nil && state.SettledAbsentAt != 0 {
		return time.Time{}, nil
	}
	count := 1
	if state != nil {
		count = state.RetryCount + 1
	}
	delay := 30 * time.Second
	for i := 1; i < count && delay < 6*time.Hour; i++ {
		delay *= 2
	}
	if delay > 6*time.Hour {
		delay = 6 * time.Hour
	}
	after := now.Add(delay)
	_, err = database.Exec(`INSERT INTO job_telemetry_stream_states
		(attempt_id, kind, settled_absent_at, settle_reason, retry_count, retry_after, updated_at)
		VALUES (?, ?, NULL, NULL, ?, ?, ?)
		ON CONFLICT(attempt_id, kind) DO UPDATE SET
		settled_absent_at = NULL, settle_reason = NULL, retry_count = excluded.retry_count,
		retry_after = excluded.retry_after, updated_at = excluded.updated_at`,
		attemptID, kind, count, after.Unix(), now.Unix())
	if err != nil {
		return time.Time{}, fmt.Errorf("defer telemetry stream absence: %w", err)
	}
	return after, nil
}

// ClearTelemetryStreamRetry clears only retry state after a readable stream.
func ClearTelemetryStreamRetry(database *sql.DB, attemptID int64, kind string) error {
	_, err := database.Exec(`DELETE FROM job_telemetry_stream_states
		WHERE attempt_id = ? AND kind = ? AND settled_absent_at IS NULL`, attemptID, kind)
	if err != nil {
		return fmt.Errorf("clear telemetry stream retry: %w", err)
	}
	return nil
}
