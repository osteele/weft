-- A sparse superset of attempts that can project an active inventory job.
-- Canonical job_status predicates retain target, status, and latest-attempt
-- authority. Closed preflight rejections can still project queued status.

-- +goose Up
CREATE INDEX IF NOT EXISTS idx_job_attempts_inventory_active_candidates
	ON job_attempts(job_id)
	WHERE end_time IS NULL OR end_time = 0
	   OR (start_time IS NULL AND exit_code IS NULL AND COALESCE(failure_reason, '') != '');

-- +goose Down
DROP INDEX IF EXISTS idx_job_attempts_inventory_active_candidates;
