-- Bound terminal-history candidates by attempt end time. Final lifecycle
-- predicates remain on job_status; superseded ended attempts are only candidates.

-- +goose Up
CREATE INDEX IF NOT EXISTS idx_job_attempts_recent_end
	ON job_attempts(end_time, job_id) WHERE end_time IS NOT NULL AND end_time != 0;

-- +goose Down
DROP INDEX IF EXISTS idx_job_attempts_recent_end;
