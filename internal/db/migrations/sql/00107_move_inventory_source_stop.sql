-- Move intents themselves carry the inventory-source stop obligation. The
-- source host is pinned before destination handoff; only confirmed intents
-- are eligible for publication. Published, fenced, and running-absent
-- observations are distinct and remain available for audit after delivery.
-- +goose Up
ALTER TABLE move_intents ADD COLUMN source_inventory_host TEXT;
ALTER TABLE move_intents ADD COLUMN source_stop_published_at INTEGER;
ALTER TABLE move_intents ADD COLUMN source_stop_fence_observed_at INTEGER;
ALTER TABLE move_intents ADD COLUMN source_stop_running_absent_at INTEGER;

-- Older open and confirmed moves retain the exact attempt-owned source fence.
UPDATE move_intents
   SET source_inventory_host = (SELECT ja.host FROM job_attempts ja
                                 WHERE ja.id = move_intents.source_attempt_id
                                   AND ja.job_id = move_intents.job_id
                                   AND ja.launch_id IS NULL)
 WHERE state IN ('open', 'confirmed') AND source_attempt_id IS NOT NULL
   AND source_launch_id IS NULL;

CREATE INDEX idx_move_intents_inventory_source_stops
    ON move_intents(source_inventory_host, id)
    WHERE state = 'confirmed' AND source_inventory_host IS NOT NULL
      AND (source_stop_fence_observed_at IS NULL OR source_stop_running_absent_at IS NULL);

-- +goose Down
DROP INDEX idx_move_intents_inventory_source_stops;
ALTER TABLE move_intents DROP COLUMN source_stop_running_absent_at;
ALTER TABLE move_intents DROP COLUMN source_stop_fence_observed_at;
ALTER TABLE move_intents DROP COLUMN source_stop_published_at;
ALTER TABLE move_intents DROP COLUMN source_inventory_host;
