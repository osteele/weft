-- +goose Up
-- Restore missing intent only for the latest, never-started host-bound draft.
-- Explicit user intent and attempts with execution or supersession evidence win.
UPDATE jobs
SET requested_status = 'draft'
WHERE requested_status IS NULL
  AND tombstoned = 0
  AND cancel_requested_at IS NULL
  AND EXISTS (
      SELECT 1 FROM job_attempts ja
      WHERE ja.job_id = jobs.id
        AND ja.id = (SELECT MAX(id) FROM job_attempts WHERE job_id = jobs.id)
        AND ja.status = 'draft'
        AND ja.host != ''
        AND ja.launch_id IS NULL
        AND ja.end_time IS NOT NULL
        AND ja.start_time IS NULL
        AND ja.exit_code IS NULL
        AND ja.cloud_outcome IS NULL
        AND ja.failure_reason IS NULL
        AND ja.pending_status IS NULL
        AND ja.abandoned_at IS NULL
        AND ja.move_intent_id IS NULL
  );

-- +goose Down
-- Repaired intent cannot be distinguished from an explicit user draft request.
SELECT 1;
