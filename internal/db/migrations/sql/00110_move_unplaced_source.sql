-- A queued unplaced source has no inventory process to stop. Preserve that
-- constructor observation separately from an inventory source with missing
-- host custody. Legacy intents keep unknown custody; mutable placement is not
-- sufficient evidence to backfill absence.
-- +goose Up
ALTER TABLE move_intents ADD COLUMN source_unplaced INTEGER NOT NULL DEFAULT 0
    CHECK (source_unplaced IN (0, 1) AND (source_unplaced = 0 OR (
        source_attempt_id IS NOT NULL AND source_launch_id IS NULL
        AND source_inventory_host IS NULL
    )));

-- +goose Down
ALTER TABLE move_intents DROP COLUMN source_unplaced;
