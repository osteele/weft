-- +goose Up
-- Existing launches.max_spend_cents is deliberately untouched: even ambiguous
-- pre-upgrade caps remain hard instance ceilings. Job scope lives separately.
CREATE TABLE job_rental_accounting (
 attempt_id INTEGER PRIMARY KEY REFERENCES job_attempts(id),
 job_id INTEGER NOT NULL REFERENCES jobs(id),
 grant_json TEXT,
 receipt_json TEXT,
 charged_micros INTEGER CHECK(charged_micros >= 0),
 settled INTEGER NOT NULL DEFAULT 0 CHECK(settled IN (0,1))
);
CREATE INDEX job_rental_accounting_job ON job_rental_accounting(job_id);
-- +goose Down
DROP TABLE job_rental_accounting;
