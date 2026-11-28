-- +goose Up
ALTER TABLE job_rental_accounting ADD COLUMN started_unix_nano INTEGER;
ALTER TABLE job_rental_accounting ADD COLUMN observed_unix_nano INTEGER;
-- NULL means legacy/unknown custody; never backfill it from missing anchors.
ALTER TABLE job_rental_accounting ADD COLUMN admission_state TEXT CHECK(admission_state IN ('unoffered','offered'));
-- IDs allocated before this migration can never be retrospectively claimed
-- as newly unoffered merely because their meter/journal is missing.
CREATE TABLE job_rental_admission_fence (id INTEGER PRIMARY KEY CHECK(id=1), last_legacy_attempt_id INTEGER NOT NULL);
INSERT INTO job_rental_admission_fence(id,last_legacy_attempt_id) SELECT 1,COALESCE(MAX(id),0) FROM job_attempts;
CREATE TABLE job_rental_grant_history (
 attempt_id INTEGER NOT NULL REFERENCES job_attempts(id),
 generation INTEGER NOT NULL CHECK(generation > 0),
 grant_json TEXT NOT NULL,
 PRIMARY KEY(attempt_id,generation)
);
-- +goose Down
DROP TABLE job_rental_grant_history;
DROP TABLE job_rental_admission_fence;
ALTER TABLE job_rental_accounting DROP COLUMN admission_state;
ALTER TABLE job_rental_accounting DROP COLUMN observed_unix_nano;
ALTER TABLE job_rental_accounting DROP COLUMN started_unix_nano;
