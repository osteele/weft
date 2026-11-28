-- Hook materialization advances across bounded, durable event windows. A
-- separate integer key avoids rebuilding the event table and its foreign keys;
-- UUIDs, event timestamps, and implicit rowids are not append-only cursors.
-- +goose Up
CREATE TABLE lifecycle_event_positions (
    position INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id TEXT NOT NULL UNIQUE
        REFERENCES job_lifecycle_events(event_id) ON DELETE CASCADE
);
INSERT INTO lifecycle_event_positions (event_id)
    SELECT event_id FROM job_lifecycle_events ORDER BY rowid;

-- +goose StatementBegin
CREATE TRIGGER job_lifecycle_events_assign_position
AFTER INSERT ON job_lifecycle_events
FOR EACH ROW
BEGIN
    INSERT INTO lifecycle_event_positions (event_id) VALUES (NEW.event_id);
END;
-- +goose StatementEnd

-- job_id = 0 tracks the global event position. A focused job tracks its own
-- existing event_sequence, independently of global background progress.
CREATE TABLE lifecycle_hook_materialization (
    hook_id TEXT NOT NULL REFERENCES lifecycle_hook_registrations(hook_id)
        ON DELETE CASCADE,
    job_id INTEGER NOT NULL,
    position INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (hook_id, job_id)
);
CREATE INDEX idx_lifecycle_hook_deliveries_hook_due
    ON lifecycle_hook_deliveries(hook_id, state, next_attempt_at, lease_until);

-- +goose Down
DROP INDEX idx_lifecycle_hook_deliveries_hook_due;
DROP TABLE lifecycle_hook_materialization;
DROP TRIGGER job_lifecycle_events_assign_position;
DROP TABLE lifecycle_event_positions;
