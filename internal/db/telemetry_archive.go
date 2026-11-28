package db

import (
	"database/sql"
	"fmt"
)

type TelemetryArchiveCandidate struct {
	JobID             int64
	AttemptID         int64
	AttemptStatus     string
	TimeseriesSamples int64
	RichSamples       int64
	HostSamples       int64
}

func AttemptHasRawTelemetryRows(database *sql.DB, attemptID int64) (bool, error) {
	var present int
	err := database.QueryRow(`
		SELECT EXISTS(SELECT 1 FROM job_timeseries WHERE attempt_id = ?)
		    OR EXISTS(SELECT 1 FROM job_telemetry_samples WHERE attempt_id = ?)
		    OR EXISTS(SELECT 1 FROM job_host_telemetry_samples WHERE attempt_id = ?)`, attemptID, attemptID, attemptID).Scan(&present)
	return present != 0, err
}

// ListTelemetryArchiveCandidates returns terminal attempts that still retain
// raw relational telemetry. Active attempts are deliberately excluded.
func ListTelemetryArchiveCandidates(database *sql.DB, limit int) ([]TelemetryArchiveCandidate, error) {
	return ListTelemetryArchiveCandidatesForAttempt(database, 0, limit)
}

// ListTelemetryArchiveCandidatesForAttempt is ListTelemetryArchiveCandidates
// restricted to one attempt when attemptID is positive.
func ListTelemetryArchiveCandidatesForAttempt(database *sql.DB, attemptID int64, limit int) ([]TelemetryArchiveCandidate, error) {
	rows, err := database.Query(`
		SELECT a.job_id, a.id, a.status,
		       (SELECT COUNT(*) FROM job_timeseries jt WHERE jt.attempt_id = a.id),
		       (SELECT COUNT(*) FROM job_telemetry_samples ts WHERE ts.attempt_id = a.id),
		       (SELECT COUNT(*) FROM job_host_telemetry_samples hs WHERE hs.attempt_id = a.id)
		  FROM job_attempts a
		 WHERE (? = 0 OR a.id = ?)
		   AND (EXISTS (SELECT 1 FROM job_timeseries jt WHERE jt.attempt_id = a.id)
		    OR EXISTS (SELECT 1 FROM job_telemetry_samples ts WHERE ts.attempt_id = a.id)
		    OR EXISTS (SELECT 1 FROM job_host_telemetry_samples hs WHERE hs.attempt_id = a.id))
		 ORDER BY a.id`, attemptID, attemptID)
	if err != nil {
		return nil, fmt.Errorf("list telemetry archive candidates: %w", err)
	}
	defer rows.Close()
	var candidates []TelemetryArchiveCandidate
	for rows.Next() {
		var candidate TelemetryArchiveCandidate
		if err := rows.Scan(&candidate.JobID, &candidate.AttemptID, &candidate.AttemptStatus,
			&candidate.TimeseriesSamples, &candidate.RichSamples, &candidate.HostSamples); err != nil {
			return nil, err
		}
		if !IsTerminalStatus(candidate.AttemptStatus) {
			continue
		}
		candidates = append(candidates, candidate)
		if limit > 0 && len(candidates) >= limit {
			break
		}
	}
	return candidates, rows.Err()
}

// Compact repacks the database and checkpoints the result to reclaim physical
// storage. A final checkpoint failure leaves a repacked database pending release.
func Compact(database *sql.DB) error {
	if err := checkpointForCompaction(database); err != nil {
		return fmt.Errorf("checkpoint before compact: %w", err)
	}
	if _, err := database.Exec(`VACUUM`); err != nil {
		return fmt.Errorf("compact database: %w", err)
	}
	if err := checkpointForCompaction(database); err != nil {
		return fmt.Errorf("database repacked, but physical space reclamation is pending: %w", err)
	}
	return nil
}

func checkpointForCompaction(database *sql.DB) error {
	var busy, frames, checkpointed int
	if err := database.QueryRow(`PRAGMA wal_checkpoint(TRUNCATE)`).Scan(&busy, &frames, &checkpointed); err != nil {
		return err
	}
	if busy != 0 {
		return fmt.Errorf("WAL checkpoint busy (frames=%d, checkpointed=%d)", frames, checkpointed)
	}
	return nil
}
