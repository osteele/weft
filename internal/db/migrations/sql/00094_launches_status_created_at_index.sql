-- Bound live-launch selection by status before reading historical launch rows.
-- Multiple live statuses can still require sorting their small matching set.

-- +goose Up
CREATE INDEX IF NOT EXISTS idx_launches_status_created_at
	ON launches(status, created_at DESC);

-- +goose Down
DROP INDEX IF EXISTS idx_launches_status_created_at;
