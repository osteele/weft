-- Persist confirmed stream absence and defer legacy/unsealed absence probes.
-- +goose Up
CREATE TABLE IF NOT EXISTS job_telemetry_stream_states (
    attempt_id INTEGER NOT NULL REFERENCES job_attempts(id) ON DELETE CASCADE,
    kind TEXT NOT NULL CHECK (kind IN ('timeseries', 'telemetry', 'host_telemetry')),
    settled_absent_at INTEGER,
    settle_reason TEXT,
    retry_count INTEGER NOT NULL DEFAULT 0 CHECK (retry_count >= 0),
    retry_after INTEGER,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (attempt_id, kind),
    CHECK (settled_absent_at IS NULL OR retry_after IS NULL)
);

-- +goose Down
DROP TABLE IF EXISTS job_telemetry_stream_states;
