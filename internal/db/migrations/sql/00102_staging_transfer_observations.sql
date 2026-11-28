-- +goose Up
ALTER TABLE transfer_observations ADD COLUMN attempt_key TEXT;
CREATE UNIQUE INDEX transfer_observations_attempt_key_idx
    ON transfer_observations(attempt_key) WHERE attempt_key IS NOT NULL;
CREATE TABLE transfer_censored_observations (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    attempt_key TEXT NOT NULL UNIQUE,
    source_key TEXT NOT NULL,
    dest_key TEXT NOT NULL,
    bytes_transferred INTEGER NOT NULL,
    duration_ms INTEGER NOT NULL,
    max_bw_bps REAL NOT NULL,
    created_at INTEGER NOT NULL
);

-- +goose Down
DROP TABLE transfer_censored_observations;
DROP INDEX transfer_observations_attempt_key_idx;
ALTER TABLE transfer_observations DROP COLUMN attempt_key;
