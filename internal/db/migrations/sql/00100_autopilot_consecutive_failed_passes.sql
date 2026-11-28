-- +goose Up
-- Consecutive autopilot passes that returned an error, reset by a pass that
-- returned none. Status surfaces use it to tell one failed pass from a pass
-- that keeps failing.
ALTER TABLE autopilot_state ADD COLUMN consecutive_failed_passes INTEGER NOT NULL DEFAULT 0;

-- +goose Down
ALTER TABLE autopilot_state DROP COLUMN consecutive_failed_passes;
