-- +goose Up
CREATE INDEX IF NOT EXISTS idx_jobs_project_command
ON jobs(project, command);

-- +goose Down
DROP INDEX IF EXISTS idx_jobs_project_command;
