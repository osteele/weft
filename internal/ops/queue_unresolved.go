package ops

import (
	"database/sql"
	"time"

	"github.com/osteele/weft/internal/db"
)

const queueOutcomeUnknownAfter = 15 * time.Minute

const queueOutcomeWriterUnknownReason = "exact queue writer ownership is unobservable; no execution outcome established"
const queueOutcomeCurrentMarkerUnknownReason = "queue runner current-job marker remains without a worker process; execution outcome is unknown"

const queueOutcomeUnresolvedReason = "status file absent and worker process absent; queue-runner state did not resolve the outcome"

func effectiveQueueUnknownAfter(override time.Duration) time.Duration {
	if override > 0 {
		return override
	}
	return queueOutcomeUnknownAfter
}

func syncNow(now func() time.Time) time.Time {
	if now != nil {
		return now()
	}
	return time.Now()
}

func observeQueueOutcomeUnresolved(database *sql.DB, job *db.Job, now time.Time, bound time.Duration, reason string) (bool, error) {
	if job == nil || job.LatestRunID == nil {
		return false, nil
	}
	becameUnresolved, err := db.ObserveQueueWorkerAbsent(database, job.ID, *job.LatestRunID, now, bound, reason)
	if err != nil {
		return false, err
	}
	if err := refreshQueueOutcomeMetadata(database, job); err != nil {
		return false, err
	}
	return becameUnresolved, nil
}

func clearQueueOutcomeUnknown(database *sql.DB, job *db.Job) error {
	if job == nil || job.LatestRunID == nil {
		return nil
	}
	if err := db.ClearQueueWorkerAbsentObservation(database, job.ID, *job.LatestRunID); err != nil {
		return err
	}
	return refreshQueueOutcomeMetadata(database, job)
}

func refreshQueueOutcomeMetadata(database *sql.DB, job *db.Job) error {
	updated, err := db.GetJobByID(database, job.ID)
	if err != nil {
		return err
	}
	if updated == nil {
		return sql.ErrNoRows
	}
	job.Metadata = updated.Metadata
	return nil
}
