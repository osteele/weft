-- +goose Up
ALTER TABLE jobs ADD COLUMN project_root_repair_attempted INTEGER NOT NULL DEFAULT 0;

-- +goose Down
ALTER TABLE jobs DROP COLUMN project_root_repair_attempted;
