-- Optional artifacts (wb394): a per-artifact publication state 'absent' records
-- an optional declaration whose source was confirmed missing. It is valid only
-- for attempt_publication_artifacts; the facet states in
-- attempt_publication_state stay pending/ready/failed/unknown.
--
-- SQLite cannot alter a CHECK constraint in place, so the table is rebuilt.
-- Nothing references attempt_publication_artifacts, so no foreign key points at
-- the dropped table.

-- +goose Up
-- +goose StatementBegin
CREATE TABLE attempt_publication_artifacts_new (
    attempt_id INTEGER NOT NULL REFERENCES job_attempts(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    path TEXT,
    state TEXT NOT NULL CHECK (state IN ('pending', 'ready', 'failed', 'unknown', 'absent')),
    ready_at INTEGER,
    payload_key TEXT,
    detail TEXT,
    sequence INTEGER NOT NULL CHECK (sequence > 0),
    PRIMARY KEY (attempt_id, name)
);
-- +goose StatementEnd

-- +goose StatementBegin
INSERT INTO attempt_publication_artifacts_new
    (attempt_id, name, path, state, ready_at, payload_key, detail, sequence)
SELECT attempt_id, name, path, state, ready_at, payload_key, detail, sequence
FROM attempt_publication_artifacts;
-- +goose StatementEnd

-- +goose StatementBegin
DROP INDEX IF EXISTS idx_attempt_publication_artifacts_state;
-- +goose StatementEnd

-- +goose StatementBegin
DROP TABLE attempt_publication_artifacts;
-- +goose StatementEnd

-- +goose StatementBegin
ALTER TABLE attempt_publication_artifacts_new RENAME TO attempt_publication_artifacts;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE INDEX idx_attempt_publication_artifacts_state
    ON attempt_publication_artifacts(attempt_id, state);
-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin
DELETE FROM attempt_publication_artifacts WHERE state = 'absent';
-- +goose StatementEnd

-- +goose StatementBegin
CREATE TABLE attempt_publication_artifacts_old (
    attempt_id INTEGER NOT NULL REFERENCES job_attempts(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    path TEXT,
    state TEXT NOT NULL CHECK (state IN ('pending', 'ready', 'failed', 'unknown')),
    ready_at INTEGER,
    payload_key TEXT,
    detail TEXT,
    sequence INTEGER NOT NULL CHECK (sequence > 0),
    PRIMARY KEY (attempt_id, name)
);
-- +goose StatementEnd

-- +goose StatementBegin
INSERT INTO attempt_publication_artifacts_old
    (attempt_id, name, path, state, ready_at, payload_key, detail, sequence)
SELECT attempt_id, name, path, state, ready_at, payload_key, detail, sequence
FROM attempt_publication_artifacts;
-- +goose StatementEnd

-- +goose StatementBegin
DROP INDEX IF EXISTS idx_attempt_publication_artifacts_state;
-- +goose StatementEnd

-- +goose StatementBegin
DROP TABLE attempt_publication_artifacts;
-- +goose StatementEnd

-- +goose StatementBegin
ALTER TABLE attempt_publication_artifacts_old RENAME TO attempt_publication_artifacts;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE INDEX idx_attempt_publication_artifacts_state
    ON attempt_publication_artifacts(attempt_id, state);
-- +goose StatementEnd
