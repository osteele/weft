-- +goose Up
-- One row per inventory host with an active or unfinished scheduled-cordon
-- occurrence. restore_on_exit is tri-state: 0 = the host was already cordoned
-- at window start, so the schedule does not own the cordon; 1 = the schedule
-- applied the cordon and removes it at window end; 2 = an operator uncordoned
-- the host during the occurrence (tombstone: not re-applied or restored).
CREATE TABLE IF NOT EXISTS inventory_cordon_schedule_state (
    host TEXT PRIMARY KEY,
    occurrence_start INTEGER NOT NULL,
    occurrence_end INTEGER NOT NULL,
    restore_on_exit INTEGER NOT NULL,
    reason TEXT NOT NULL
);

-- +goose Down
DROP TABLE IF EXISTS inventory_cordon_schedule_state;
