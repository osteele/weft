-- +goose Up
CREATE TABLE IF NOT EXISTS hedge_cohorts (
    cohort_id INTEGER PRIMARY KEY REFERENCES launches(id) ON DELETE CASCADE,
    max_attempts INTEGER NOT NULL CHECK (max_attempts BETWEEN 2 AND 3),
    deadline_unix INTEGER NOT NULL,
    created_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS hedge_cohort_launches (
    cohort_id INTEGER NOT NULL REFERENCES hedge_cohorts(cohort_id) ON DELETE CASCADE,
    launch_id INTEGER NOT NULL REFERENCES launches(id) ON DELETE CASCADE,
    PRIMARY KEY (cohort_id, launch_id)
);
CREATE INDEX IF NOT EXISTS idx_hedge_cohort_launches_launch ON hedge_cohort_launches(launch_id);

CREATE TABLE IF NOT EXISTS hedge_attempts (
    attempt_id INTEGER PRIMARY KEY REFERENCES job_attempts(id) ON DELETE CASCADE,
    cohort_id INTEGER NOT NULL REFERENCES hedge_cohorts(cohort_id) ON DELETE CASCADE,
    launch_id INTEGER NOT NULL REFERENCES launches(id) ON DELETE CASCADE,
    execution_started_at INTEGER,
    execution_live_at INTEGER,
    adopted_at INTEGER,
    cancel_requested_at INTEGER,
    cancel_delivered_at INTEGER,
    UNIQUE (cohort_id, launch_id, attempt_id),
    UNIQUE (cohort_id, attempt_id),
    FOREIGN KEY (cohort_id, launch_id) REFERENCES hedge_cohort_launches(cohort_id, launch_id)
);
CREATE INDEX IF NOT EXISTS idx_hedge_attempts_cohort ON hedge_attempts(cohort_id, launch_id, attempt_id);
CREATE INDEX IF NOT EXISTS idx_hedge_attempts_pending_cancel ON hedge_attempts(cohort_id, cancel_requested_at) WHERE cancel_requested_at IS NOT NULL AND cancel_delivered_at IS NULL;

CREATE TABLE IF NOT EXISTS hedge_job_authority (
    job_id INTEGER PRIMARY KEY REFERENCES jobs(id) ON DELETE CASCADE,
    cohort_id INTEGER NOT NULL REFERENCES hedge_cohorts(cohort_id) ON DELETE CASCADE,
    selected_attempt_id INTEGER NOT NULL REFERENCES job_attempts(id),
    decided_at INTEGER NOT NULL,
    authority_epoch INTEGER NOT NULL DEFAULT 1,
    reason TEXT NOT NULL,
    FOREIGN KEY (cohort_id, selected_attempt_id) REFERENCES hedge_attempts(cohort_id, attempt_id)
);
CREATE INDEX IF NOT EXISTS idx_hedge_job_authority_cohort ON hedge_job_authority(cohort_id, job_id);


-- +goose Down
DROP TABLE IF EXISTS hedge_job_authority;
DROP TABLE IF EXISTS hedge_attempts;
DROP TABLE IF EXISTS hedge_cohort_launches;
DROP TABLE IF EXISTS hedge_cohorts;
-- The next database migration recreates canonical views on upgrade; down is not used by the application.
