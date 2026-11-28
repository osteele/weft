package db

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
)

// AttemptRuntimeSchemaVersion is the schema of the runtime evidence persisted
// under an attempt's job_metadata.runtime. A stored record carrying any other
// schema_version is malformed and is diagnosed rather than rewritten.
const AttemptRuntimeSchemaVersion = 1

// AttemptRuntimeObservation is the worker's own runtime evidence for exactly
// one physical job attempt: the hostname the worker recorded for itself (the
// native worker's os.Hostname, not the requested placement) and the clocks
// the worker itself wrote (its setup/execution clock in the .meta sidecar,
// and — once terminal — the end clock from the worker's completion record).
//
// Zero/empty fields mean unobserved. They never stand in for the attempt's
// requested placement, a source-verification conclusion, or a controller
// admission/optimistic timestamp.
//
// The observation lives only in the exact attempt's job_metadata.runtime.
// Retries start empty: the evidence describes the attempt that produced it,
// so carryForwardPersistentMetadata deliberately does not carry it forward.
type AttemptRuntimeObservation struct {
	SchemaVersion int    `json:"schema_version"`
	Host          string `json:"host,omitempty"`
	StartTime     int64  `json:"start_time,omitempty"`
	EndTime       int64  `json:"end_time,omitempty"`
}

// normalized validates an observation for persistence and returns the record
// to store. An entirely empty observation carries no evidence and records
// nothing. Evidence without an explicit schema version is stored under the
// current schema; any other version is unsupported and refused, so a future
// producer's records can never be silently relabeled as current-schema
// evidence. Internally contradictory evidence — a negative clock, or an end
// that predates the start both fields claim — is refused here too, before any
// write, so even a first record can never establish corrupt evidence.
func (o AttemptRuntimeObservation) normalized() (*AttemptRuntimeObservation, error) {
	if o.SchemaVersion == 0 && o.Host == "" && o.StartTime == 0 && o.EndTime == 0 {
		return nil, nil
	}
	if o.SchemaVersion != 0 && o.SchemaVersion != AttemptRuntimeSchemaVersion {
		return nil, fmt.Errorf("unsupported runtime observation schema version %d", o.SchemaVersion)
	}
	if o.Host == "" && o.StartTime == 0 && o.EndTime == 0 {
		return nil, fmt.Errorf("runtime observation carries no evidence")
	}
	if err := o.integrity(); err != nil {
		return nil, err
	}
	out := o
	out.SchemaVersion = AttemptRuntimeSchemaVersion
	return &out, nil
}

// integrity diagnoses evidence that contradicts itself: a negative clock, or
// an end time that precedes the start time both fields carry. Zero and empty
// fields are internally unknown — never invalid — so an unobserved field
// passes and only present values can conflict. The producer recorder refuses
// to record such evidence, and readers diagnose it instead of projecting or
// silently dropping it.
func (o AttemptRuntimeObservation) integrity() error {
	if o.StartTime < 0 || o.EndTime < 0 {
		return fmt.Errorf("negative runtime observation timestamp")
	}
	if o.StartTime > 0 && o.EndTime > 0 && o.EndTime < o.StartTime {
		return fmt.Errorf("runtime end time %d ends before start time %d", o.EndTime, o.StartTime)
	}
	return nil
}

// mergeRuntimeObservation folds a later observation of one physical attempt
// into the evidence already recorded for it. Later evidence may only complete
// earlier evidence — a running observation gaining its producer end clock —
// never contradict it: a different worker hostname, or a clock that moves, is
// diagnosed instead of overwriting what was observed.
func mergeRuntimeObservation(previous, observed AttemptRuntimeObservation) (AttemptRuntimeObservation, error) {
	merged := previous
	if observed.Host != "" {
		if merged.Host != "" && merged.Host != observed.Host {
			return AttemptRuntimeObservation{}, fmt.Errorf("conflicting runtime host %q vs recorded %q", observed.Host, merged.Host)
		}
		merged.Host = observed.Host
	}
	if observed.StartTime != 0 {
		if merged.StartTime != 0 && merged.StartTime != observed.StartTime {
			return AttemptRuntimeObservation{}, fmt.Errorf("conflicting runtime start time %d vs recorded %d", observed.StartTime, merged.StartTime)
		}
		merged.StartTime = observed.StartTime
	}
	if observed.EndTime != 0 {
		if merged.EndTime != 0 && merged.EndTime != observed.EndTime {
			return AttemptRuntimeObservation{}, fmt.Errorf("conflicting runtime end time %d vs recorded %d", observed.EndTime, merged.EndTime)
		}
		merged.EndTime = observed.EndTime
	}
	if err := merged.integrity(); err != nil {
		return AttemptRuntimeObservation{}, err
	}
	merged.SchemaVersion = AttemptRuntimeSchemaVersion
	return merged, nil
}

// RecordAttemptRuntimeObservation persists the worker's runtime evidence in
// the exact physical attempt's job_metadata.runtime (schema_version=1,
// host/start_time/end_time), merging with — and refusing to contradict —
// what earlier observations of the same attempt already recorded. Unrelated
// metadata is preserved, including fields unknown to this process both beside
// the runtime object and inside it: members of the stored runtime object that
// this schema does not define survive an ordinary running→completed update
// beside the validated schema-1 fields, and can never replace the known host
// or clocks.
//
// The write is fenced to the given job and attempt pair; a stale run cannot
// contaminate a different attempt, and a retried job's new attempt has no
// runtime evidence until its own worker reports one. It reports whether the
// attempt's stored evidence changed.
func RecordAttemptRuntimeObservation(ctx context.Context, database *sql.DB, jobID, attemptID int64, observed AttemptRuntimeObservation) (bool, error) {
	normalized, err := observed.normalized()
	if err != nil {
		return false, fmt.Errorf("record runtime observation for job %d attempt %d: %w", jobID, attemptID, err)
	}
	if normalized == nil {
		return false, nil
	}
	changed := false
	err = retryWriteTxOnDatabaseLocked(ctx, database, "record attempt runtime observation", func(tx *sql.Tx) error {
		changed = false
		var current sql.NullString
		if err := tx.QueryRowContext(ctx, `SELECT json_extract(job_metadata, '$.runtime')
			FROM job_attempts WHERE job_id = ? AND id = ?`, jobID, attemptID).Scan(&current); err != nil {
			return fmt.Errorf("read runtime metadata for job %d attempt %d: %w", jobID, attemptID, err)
		}
		merged := *normalized
		if current.Valid && current.String != "" {
			var previous AttemptRuntimeObservation
			if err := json.Unmarshal([]byte(current.String), &previous); err != nil {
				return fmt.Errorf("decode runtime metadata for job %d attempt %d: %w", jobID, attemptID, err)
			}
			if previous.SchemaVersion != AttemptRuntimeSchemaVersion {
				return fmt.Errorf("stored runtime observation for job %d attempt %d has unsupported schema version %d", jobID, attemptID, previous.SchemaVersion)
			}
			// A stored record that already contradicts itself is corrupt
			// evidence: diagnose it before completing or merging, so corrupt
			// observations are never quietly extended into plausible evidence.
			if corrupt := previous.integrity(); corrupt != nil {
				return fmt.Errorf("corrupt stored runtime observation for job %d attempt %d: %w", jobID, attemptID, corrupt)
			}
			var conflict error
			merged, conflict = mergeRuntimeObservation(previous, *normalized)
			if conflict != nil {
				return fmt.Errorf("runtime observation for job %d attempt %d: %w", jobID, attemptID, conflict)
			}
			if merged == previous {
				return nil
			}
		}
		data, err := json.Marshal(merged)
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE job_attempts
			SET job_metadata = json_set(COALESCE(NULLIF(job_metadata, ''), '{}'),
				'$.runtime', json_patch(COALESCE(json_extract(job_metadata, '$.runtime'), '{}'), json(?)))
			WHERE job_id = ? AND id = ?`, string(data), jobID, attemptID); err != nil {
			return err
		}
		changed = true
		return nil
	})
	return changed && err == nil, err
}
