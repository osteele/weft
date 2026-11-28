package db

import (
	"database/sql"
	"strings"
	"time"
)

// RecordQueueAdmission records that the target was observed holding the
// queued attempt, with the gate it reported; an empty reason means no gate.
// The record is also the evidence that the target holds the attempt.
func RecordQueueAdmission(database *sql.DB, jobID, runID int64, reason string, observedAt time.Time) error {
	reason = strings.TrimSpace(reason)
	_, err := database.Exec(`
		INSERT INTO job_queue_admission (job_id, run_id, reason, known, observed_at)
		VALUES (?, ?, ?, 1, ?)
		ON CONFLICT(job_id) DO UPDATE SET run_id = excluded.run_id, reason = excluded.reason,
			known = 1, observed_at = excluded.observed_at`,
		jobID, runID, reason, observedAt.Unix())
	return err
}

// RecordQueueAdmissionUnknown records that the attempt was observed queued
// by an observation that names no attempt, so whether a gate holds it is
// unknown. Readers must not present it as ungated.
func RecordQueueAdmissionUnknown(database *sql.DB, jobID, runID int64, observedAt time.Time) error {
	_, err := database.Exec(`
		INSERT INTO job_queue_admission (job_id, run_id, reason, known, observed_at)
		VALUES (?, ?, '', 0, ?)
		ON CONFLICT(job_id) DO UPDATE SET run_id = excluded.run_id, reason = '',
			known = 0, observed_at = excluded.observed_at`,
		jobID, runID, observedAt.Unix())
	return err
}

// ClearQueueAdmission removes a job's recorded gate, once its attempt is
// observed not queued.
func ClearQueueAdmission(database *sql.DB, jobID int64) error {
	_, err := database.Exec(`DELETE FROM job_queue_admission WHERE job_id = ?`, jobID)
	return err
}

// QueueAdmission is a recorded gate for one attempt.
type QueueAdmission struct {
	RunID  int64
	Reason string
	// Known is false when the attempt was observed queued but the
	// observation could not say whether a gate holds it.
	Known bool
}

// LoadQueueAdmissions returns the recorded gates keyed by job ID. Callers
// match RunID against the job's current attempt: a gate observed for an
// earlier attempt does not hold a newer one.
func LoadQueueAdmissions(database *sql.DB) (map[int64]QueueAdmission, error) {
	rows, err := database.Query(`SELECT job_id, run_id, reason, known FROM job_queue_admission`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[int64]QueueAdmission{}
	for rows.Next() {
		var jobID int64
		var admission QueueAdmission
		if err := rows.Scan(&jobID, &admission.RunID, &admission.Reason, &admission.Known); err != nil {
			return nil, err
		}
		out[jobID] = admission
	}
	return out, rows.Err()
}

// RecordHostStatusSync stores when every active-job status on host was last
// observed. It does not advance on host contact alone.
func RecordHostStatusSync(database *sql.DB, host string, syncedAt time.Time) error {
	if host == "" {
		return nil
	}
	_, err := database.Exec(`
		INSERT INTO host_syncs (name, last_synced, last_status_synced)
		VALUES (?, ?, ?)
		ON CONFLICT(name) DO UPDATE SET last_status_synced = excluded.last_status_synced`,
		host, syncedAt.Unix(), syncedAt.Unix())
	return err
}

// LoadHostStatusSyncTimes returns, per host, when its active-job statuses
// were last all observed. Hosts never so observed are absent.
func LoadHostStatusSyncTimes(database *sql.DB) (map[string]time.Time, error) {
	rows, err := database.Query(`SELECT name, last_status_synced FROM host_syncs WHERE last_status_synced > 0`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	times := map[string]time.Time{}
	for rows.Next() {
		var name string
		var synced int64
		if err := rows.Scan(&name, &synced); err != nil {
			return nil, err
		}
		if name != "" && name != CloudSyncTargetName {
			times[name] = time.Unix(synced, 0)
		}
	}
	return times, rows.Err()
}
