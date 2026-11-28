package db

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
)

// attemptRuntimeSchemaVersion is the only producer runtime-evidence schema
// this projection exposes. RecordAttemptRuntimeObservation persists
// schema_version 1; evidence recorded under any other schema is diagnosed
// rather than partially projected.
const attemptRuntimeSchemaVersion = 1

// AttemptExecution contains producer-observed physical runtime facts for one
// physical attempt. Every fact comes from the worker that executed the
// attempt (db.AttemptRuntimeObservation schema 1, recorded on that exact
// attempt in job_attempts.job_metadata.runtime): the host is the hostname the
// worker reported, and the times are the producer's own Weft setup/execution
// UTC Unix seconds. Placement targets, display hosts, admission clocks, raw
// attempt columns, source verification, and earlier attempts are never
// substituted; unobserved facts stay nil.
type AttemptExecution struct {
	AttemptID     int64   `json:"attempt_id"`
	ExecutionHost *string `json:"execution_host"`
	StartTime     *int64  `json:"start_time"`
	EndTime       *int64  `json:"end_time"`
	jobID         int64
}

// PopulateAttemptExecutions reads each job's selected physical attempt in
// bounded batches and exposes only that attempt's own worker-observed
// runtime. Unobserved evidence stays null. Failed, missing, inconsistent, or
// malformed evidence is an error, not a fabricated projection.
func PopulateAttemptExecutions(ctx context.Context, database *sql.DB, jobs []*Job) error {
	byID := make(map[int64]*AttemptExecution, len(jobs))
	ids := make([]any, 0, len(jobs))
	for _, job := range jobs {
		if job == nil {
			continue
		}
		job.AttemptExecution = nil
		if job.LatestRunID == nil || *job.LatestRunID <= 0 {
			continue
		}
		id := *job.LatestRunID
		if _, seen := byID[id]; !seen {
			ids = append(ids, id)
			byID[id] = nil
		}
	}
	if len(ids) != 0 && database == nil {
		return fmt.Errorf("selected attempt execution metadata unavailable: no database")
	}
	if err := forEachIDBatch(ids, func(batch []any) error {
		return readAttemptExecutions(ctx, database, batch, byID)
	}); err != nil {
		return err
	}
	for _, job := range jobs {
		if job == nil || job.LatestRunID == nil || *job.LatestRunID <= 0 {
			continue
		}
		execution := byID[*job.LatestRunID]
		if execution == nil || execution.jobID != job.ID {
			return fmt.Errorf("execution metadata unavailable for job %d selected attempt %d", job.ID, *job.LatestRunID)
		}
		job.AttemptExecution = execution
	}
	return nil
}

func readAttemptExecutions(ctx context.Context, database *sql.DB, ids []any, byID map[int64]*AttemptExecution) error {
	rows, err := database.QueryContext(ctx, `SELECT id, job_id,
			json_extract(NULLIF(job_metadata, ''), '$.runtime')
		FROM authoritative_job_attempts WHERE id IN (`+sqlPlaceholders(len(ids))+`)`, ids...)
	if err != nil {
		return fmt.Errorf("read selected attempt execution metadata: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var attemptID, jobID int64
		var runtime sql.NullString
		if err := rows.Scan(&attemptID, &jobID, &runtime); err != nil {
			return fmt.Errorf("scan selected attempt execution metadata: %w", err)
		}
		// The attempt ID stays available even when no worker has reported.
		execution := &AttemptExecution{AttemptID: attemptID, jobID: jobID}
		observed, recorded, err := decodeAttemptRuntime(attemptID, runtime)
		if err != nil {
			return err
		}
		if recorded {
			if host := strings.TrimSpace(observed.Host); host != "" {
				execution.ExecutionHost = &host
			}
			if observed.StartTime > 0 {
				start := observed.StartTime
				execution.StartTime = &start
			}
			if observed.EndTime > 0 {
				end := observed.EndTime
				execution.EndTime = &end
			}
		}
		byID[attemptID] = execution
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("read selected attempt execution metadata: %w", err)
	}
	return nil
}

// decodeAttemptRuntime decodes the producer runtime observation recorded on
// one attempt. Absent metadata is unobserved evidence, projected as null
// rather than an error; zero and empty fields inside a schema-1 object are
// likewise unobserved. A runtime value that cannot be decoded, that was
// written under an unknown schema, or that contradicts itself (a negative
// clock, an end before the start it claims) is diagnosed through the shared
// integrity check instead of being silently dropped, partially exposed, or
// projected as fabricated absence.
func decodeAttemptRuntime(attemptID int64, runtime sql.NullString) (observed AttemptRuntimeObservation, recorded bool, err error) {
	raw := strings.TrimSpace(runtime.String)
	if raw == "" {
		return observed, false, nil
	}
	if err := json.Unmarshal([]byte(raw), &observed); err != nil {
		return observed, false, fmt.Errorf("runtime evidence for attempt %d is not a readable runtime observation: %w", attemptID, err)
	}
	if observed.SchemaVersion != attemptRuntimeSchemaVersion {
		return observed, false, fmt.Errorf("runtime evidence for attempt %d uses unsupported schema version %d", attemptID, observed.SchemaVersion)
	}
	if err := observed.integrity(); err != nil {
		return observed, false, fmt.Errorf("runtime evidence for attempt %d: %w", attemptID, err)
	}
	return observed, true, nil
}
