-- +goose Up
CREATE TABLE retry_time_authorizations (
    attempt_id INTEGER PRIMARY KEY REFERENCES job_attempts(id) ON DELETE CASCADE,
    job_id INTEGER NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    authorized_at INTEGER NOT NULL,
    reason TEXT NOT NULL CHECK (length(trim(reason)) > 0)
);

-- +goose Down
DROP TABLE retry_time_authorizations;
