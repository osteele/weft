-- +goose Up
-- The last time a host's active-job statuses were all observed. last_synced
-- also advances on any host contact (deferred queue operations, repair mode),
-- so it cannot say how current a job's status is.
ALTER TABLE host_syncs ADD COLUMN last_status_synced INTEGER NOT NULL DEFAULT 0;

-- The latest observation of a target holding a queued attempt, with the gate
-- it reported ('' for none). Cleared when the attempt is observed not
-- queued. known = 0 records that the latest observation was queued but could
-- not be attributed to this attempt, so whether a gate holds it is unknown.
CREATE TABLE IF NOT EXISTS job_queue_admission (
    job_id INTEGER PRIMARY KEY,
    run_id INTEGER NOT NULL,
    reason TEXT NOT NULL,
    known INTEGER NOT NULL DEFAULT 1,
    observed_at INTEGER NOT NULL
);

-- +goose Down
DROP TABLE IF EXISTS job_queue_admission;
ALTER TABLE host_syncs DROP COLUMN last_status_synced;
