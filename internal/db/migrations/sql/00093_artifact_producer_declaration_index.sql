-- Scan compact producer declarations newest-job first; NULL declarations
-- contribute no candidates. The partial index covers the lookup projection.

-- +goose Up
CREATE INDEX IF NOT EXISTS idx_jobs_produces_declaration
	ON jobs(id DESC, produces) WHERE produces IS NOT NULL;

-- +goose Down
DROP INDEX IF EXISTS idx_jobs_produces_declaration;
