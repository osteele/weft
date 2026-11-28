package db

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"math"
	"time"

	"github.com/osteele/weft/internal/hosttelemetry"
)

const HostTelemetryRawKind = "host_telemetry"

// HostTelemetryRollup is the retained per-attempt coverage and observation-status
// summary. Raw samples remain available through the verified archive receipt.
type HostTelemetryRollup struct {
	JobID               int64                       `json:"job_id"`
	AttemptID           int64                       `json:"attempt_id"`
	SampleCount         int                         `json:"sample_count"`
	TSMin               int64                       `json:"ts_min"`
	TSMax               int64                       `json:"ts_max"`
	TsNanoMin           int64                       `json:"ts_unix_nano_min"`
	TsNanoMax           int64                       `json:"ts_unix_nano_max"`
	ElapsedMinS         float64                     `json:"elapsed_min_s"`
	ElapsedMaxS         float64                     `json:"elapsed_max_s"`
	ObservationStatuses map[string]int              `json:"observation_statuses"`
	ObservationErrors   []hosttelemetry.Observation `json:"observation_errors,omitempty"`
}

// InsertHostTelemetrySamples inserts observations for an explicitly identified
// attempt. It never redirects data to a job's latest attempt.
func InsertHostTelemetrySamples(database *sql.DB, jobID, runID int64, samples []hosttelemetry.Sample) error {
	if jobID <= 0 || runID <= 0 {
		return fmt.Errorf("host telemetry requires positive job and attempt IDs")
	}
	var owner int64
	if err := database.QueryRow(`SELECT job_id FROM job_attempts WHERE id = ?`, runID).Scan(&owner); err != nil {
		return fmt.Errorf("resolve host telemetry attempt %d: %w", runID, err)
	}
	if owner != jobID {
		return fmt.Errorf("attempt %d belongs to job %d, not job %d", runID, owner, jobID)
	}
	if len(samples) == 0 {
		return nil
	}
	tx, err := database.Begin()
	if err != nil {
		return fmt.Errorf("begin host telemetry transaction: %w", err)
	}
	defer tx.Rollback()
	var rollup HostTelemetryRollup
	var summaryJSON sql.NullString
	err = tx.QueryRow(`SELECT sample_count, ts_min, ts_max, ts_unix_nano_min, ts_unix_nano_max,
		elapsed_min_s, elapsed_max_s, summary_json FROM job_host_telemetry_summaries WHERE attempt_id = ?`, runID).
		Scan(&rollup.SampleCount, &rollup.TSMin, &rollup.TSMax, &rollup.TsNanoMin, &rollup.TsNanoMax,
			&rollup.ElapsedMinS, &rollup.ElapsedMaxS, &summaryJSON)
	if err != nil && err != sql.ErrNoRows {
		return fmt.Errorf("read host telemetry rollup: %w", err)
	}
	rollup.JobID, rollup.AttemptID = jobID, runID
	rollup.ObservationStatuses = map[string]int{}
	if summaryJSON.Valid && summaryJSON.String != "" {
		var previous HostTelemetryRollup
		if err := json.Unmarshal([]byte(summaryJSON.String), &previous); err != nil {
			return fmt.Errorf("decode host telemetry rollup: %w", err)
		}
		rollup.ObservationStatuses = previous.ObservationStatuses
		rollup.ObservationErrors = previous.ObservationErrors
	}
	if rollup.ObservationStatuses == nil {
		rollup.ObservationStatuses = map[string]int{}
	}
	insert, err := tx.Prepare(`INSERT OR IGNORE INTO job_host_telemetry_samples
		(job_id, attempt_id, ts, ts_unix_nano, elapsed_s, sample_json) VALUES (?, ?, ?, ?, ?, ?)`)
	if err != nil {
		return fmt.Errorf("prepare host telemetry insert: %w", err)
	}
	defer insert.Close()
	for _, sample := range samples {
		if sample.AttemptID < 0 || sample.AttemptID > 0 && sample.AttemptID != runID {
			return fmt.Errorf("host telemetry sample belongs to attempt %d, not %d", sample.AttemptID, runID)
		}
		if sample.Version != hosttelemetry.Version || sample.Ts <= 0 || sample.TsUnixNano <= 0 ||
			sample.ElapsedClock != "monotonic" && sample.ElapsedClock != "wall_recovered" ||
			math.IsNaN(sample.ElapsedS) || math.IsInf(sample.ElapsedS, 0) || sample.ElapsedS < 0 ||
			math.IsNaN(sample.CollectionDurationS) || math.IsInf(sample.CollectionDurationS, 0) || sample.CollectionDurationS < 0 {
			return fmt.Errorf("invalid host telemetry sample at timestamp %d", sample.TsUnixNano)
		}
		data, err := json.Marshal(sample)
		if err != nil {
			return fmt.Errorf("encode host telemetry sample: %w", err)
		}
		result, err := insert.Exec(jobID, runID, sample.Ts, sample.TsUnixNano, sample.ElapsedS, string(data))
		if err != nil {
			return fmt.Errorf("insert host telemetry sample: %w", err)
		}
		added, err := result.RowsAffected()
		if err != nil {
			return fmt.Errorf("count inserted host telemetry sample: %w", err)
		}
		if added == 0 {
			continue
		}
		if rollup.SampleCount == 0 || sample.Ts < rollup.TSMin {
			rollup.TSMin = sample.Ts
		}
		if rollup.SampleCount == 0 || sample.Ts > rollup.TSMax {
			rollup.TSMax = sample.Ts
		}
		if rollup.SampleCount == 0 || sample.TsUnixNano < rollup.TsNanoMin {
			rollup.TsNanoMin = sample.TsUnixNano
		}
		if rollup.SampleCount == 0 || sample.TsUnixNano > rollup.TsNanoMax {
			rollup.TsNanoMax = sample.TsUnixNano
		}
		if rollup.SampleCount == 0 || sample.ElapsedS < rollup.ElapsedMinS {
			rollup.ElapsedMinS = sample.ElapsedS
		}
		if rollup.SampleCount == 0 || sample.ElapsedS > rollup.ElapsedMaxS {
			rollup.ElapsedMaxS = sample.ElapsedS
		}
		rollup.SampleCount++
		for _, observation := range sample.Observations {
			key := observation.Source + "/" + observation.Scope + "/" + observation.Status
			rollup.ObservationStatuses[key]++
			if observation.Error != "" && !hasHostObservationError(rollup.ObservationErrors, observation) {
				rollup.ObservationErrors = append(rollup.ObservationErrors, observation)
			}
		}
	}

	if rollup.SampleCount > 0 {
		rollupJSON, err := json.Marshal(rollup)
		if err != nil {
			return fmt.Errorf("encode host telemetry rollup: %w", err)
		}
		_, err = tx.Exec(`INSERT INTO job_host_telemetry_summaries
			(job_id, attempt_id, sample_count, ts_min, ts_max, ts_unix_nano_min, ts_unix_nano_max,
			 elapsed_min_s, elapsed_max_s, summary_json, updated_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT(attempt_id) DO UPDATE SET job_id=excluded.job_id, sample_count=excluded.sample_count,
			 ts_min=excluded.ts_min, ts_max=excluded.ts_max, ts_unix_nano_min=excluded.ts_unix_nano_min,
			 ts_unix_nano_max=excluded.ts_unix_nano_max, elapsed_min_s=excluded.elapsed_min_s,
			 elapsed_max_s=excluded.elapsed_max_s, summary_json=excluded.summary_json, updated_at=excluded.updated_at`,
			jobID, runID, rollup.SampleCount, rollup.TSMin, rollup.TSMax, rollup.TsNanoMin, rollup.TsNanoMax,
			rollup.ElapsedMinS, rollup.ElapsedMaxS, string(rollupJSON), time.Now().Unix())
		if err != nil {
			return fmt.Errorf("upsert host telemetry rollup: %w", err)
		}
	}
	return tx.Commit()
}
func hasHostObservationError(existing []hosttelemetry.Observation, candidate hosttelemetry.Observation) bool {
	for _, observation := range existing {
		if observation == candidate {
			return true
		}
	}
	return false
}

// GetHostTelemetryByRun returns one attempt's samples in stable nanosecond
// order. Pass a *sql.Tx to read inside a write transaction.
func GetHostTelemetryByRun(database dbQuerier, runID int64) ([]hosttelemetry.Sample, error) {
	rows, err := database.Query(`SELECT sample_json FROM job_host_telemetry_samples WHERE attempt_id = ? ORDER BY ts_unix_nano`, runID)
	if err != nil {
		return nil, fmt.Errorf("query host telemetry: %w", err)
	}
	defer rows.Close()
	var samples []hosttelemetry.Sample
	for rows.Next() {
		var raw string
		var sample hosttelemetry.Sample
		if err := rows.Scan(&raw); err != nil {
			return nil, fmt.Errorf("scan host telemetry: %w", err)
		}
		if err := json.Unmarshal([]byte(raw), &sample); err != nil {
			return nil, fmt.Errorf("decode host telemetry: %w", err)
		}
		samples = append(samples, sample)
	}
	return samples, rows.Err()
}

// GetHostTelemetryRollup returns the retained coverage rollup for one
// attempt, or nil when none is recorded. Pass a *sql.Tx to read inside a
// write transaction.
func GetHostTelemetryRollup(database dbExecer, runID int64) (*HostTelemetryRollup, error) {
	var raw string
	err := database.QueryRow(`SELECT summary_json FROM job_host_telemetry_summaries WHERE attempt_id = ?`, runID).Scan(&raw)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get host telemetry rollup: %w", err)
	}
	var summary HostTelemetryRollup
	if err := json.Unmarshal([]byte(raw), &summary); err != nil {
		return nil, fmt.Errorf("decode host telemetry rollup: %w", err)
	}
	return &summary, nil
}
