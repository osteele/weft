-- +goose Up
-- A fence permanently reserves a submit token. bound_job_id is the job that
-- held the token when it was fenced, or NULL when none did; no other job may
-- ever bind the token, so a reported job that is later deleted (for example a
-- provisional --if-online record) cannot free its key for a new submission.
CREATE TABLE IF NOT EXISTS submit_token_fences (
    token TEXT PRIMARY KEY,
    fenced_at TEXT NOT NULL,
    bound_job_id INTEGER
);

-- +goose StatementBegin
CREATE TRIGGER IF NOT EXISTS jobs_submit_token_fence_insert
BEFORE INSERT ON jobs
WHEN NEW.submit_token IS NOT NULL AND NEW.submit_token != ''
 AND EXISTS (SELECT 1 FROM submit_token_fences
             WHERE token = NEW.submit_token
               AND (bound_job_id IS NULL OR bound_job_id IS NOT NEW.id))
BEGIN
    SELECT RAISE(ABORT, 'weft: submit token fenced');
END;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE TRIGGER IF NOT EXISTS jobs_submit_token_fence_update
BEFORE UPDATE OF submit_token ON jobs
WHEN NEW.submit_token IS NOT NULL AND NEW.submit_token != ''
 AND EXISTS (SELECT 1 FROM submit_token_fences
             WHERE token = NEW.submit_token
               AND (bound_job_id IS NULL OR bound_job_id IS NOT NEW.id))
BEGIN
    SELECT RAISE(ABORT, 'weft: submit token fenced');
END;
-- +goose StatementEnd

-- +goose Down
DROP TRIGGER IF EXISTS jobs_submit_token_fence_update;
DROP TRIGGER IF EXISTS jobs_submit_token_fence_insert;
DROP TABLE IF EXISTS submit_token_fences;
