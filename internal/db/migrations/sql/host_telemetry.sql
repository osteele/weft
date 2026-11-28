CREATE TABLE IF NOT EXISTS job_host_telemetry_samples (
    job_id INTEGER NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    attempt_id INTEGER NOT NULL REFERENCES job_attempts(id) ON DELETE CASCADE,
    ts INTEGER NOT NULL,
    ts_unix_nano INTEGER NOT NULL,
    elapsed_s REAL NOT NULL,
    sample_json TEXT NOT NULL,
    UNIQUE(attempt_id, ts_unix_nano)
);
CREATE INDEX IF NOT EXISTS idx_job_host_telemetry_samples_attempt ON job_host_telemetry_samples(attempt_id, ts_unix_nano);

CREATE TABLE IF NOT EXISTS job_host_telemetry_summaries (
    job_id INTEGER NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    attempt_id INTEGER PRIMARY KEY REFERENCES job_attempts(id) ON DELETE CASCADE,
    sample_count INTEGER NOT NULL,
    ts_min INTEGER NOT NULL,
    ts_max INTEGER NOT NULL,
    ts_unix_nano_min INTEGER NOT NULL,
    ts_unix_nano_max INTEGER NOT NULL,
    elapsed_min_s REAL NOT NULL,
    elapsed_max_s REAL NOT NULL,
    summary_json TEXT NOT NULL,
    updated_at INTEGER NOT NULL
);
