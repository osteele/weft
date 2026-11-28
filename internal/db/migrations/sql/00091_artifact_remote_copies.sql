-- +goose Up
-- Remote locators recorded by metadata-first output registration. A row here
-- is provenance, not residency: it says where the exact remote body for one
-- registered output lives, so large R2-backed outputs and frozen host-custody
-- outputs can be registered without materializing their bytes and re-fetched
-- by recorded attempt later. Exactly one of r2_key or host+remote_path is set.
-- attempt_id NULL means the legacy pre-attempt (run zero) R2 layout.
CREATE TABLE artifact_remote_copies (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    job_id INTEGER NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    attempt_id INTEGER REFERENCES job_attempts(id) ON DELETE CASCADE,
    path TEXT NOT NULL,
    name TEXT NOT NULL DEFAULT '',
    r2_key TEXT NOT NULL DEFAULT '',
    host TEXT NOT NULL DEFAULT '',
    remote_path TEXT NOT NULL DEFAULT '',
    size_bytes INTEGER NOT NULL DEFAULT -1,
    observed_at INTEGER NOT NULL
);

CREATE UNIQUE INDEX artifact_remote_copies_identity
    ON artifact_remote_copies (job_id, COALESCE(attempt_id, 0), path, name);

-- +goose Down
DROP TABLE artifact_remote_copies;
