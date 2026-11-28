-- Failure-risk prediction selects exact commands without a project predicate,
-- and falls back to closed attempts on a host. Keep both scope probes indexed.

-- +goose Up
CREATE INDEX IF NOT EXISTS idx_jobs_failure_history_command
	ON jobs(command);

CREATE INDEX IF NOT EXISTS idx_job_attempts_failure_history_host
	ON job_attempts(host, job_id) WHERE end_time IS NOT NULL;

-- +goose Down
DROP INDEX IF EXISTS idx_job_attempts_failure_history_host;
DROP INDEX IF EXISTS idx_jobs_failure_history_command;
