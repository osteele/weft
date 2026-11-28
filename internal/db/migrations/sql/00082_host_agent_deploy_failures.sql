-- Persist the latest per-host agent deployment failure and retry timing.

-- +goose Up
ALTER TABLE host_agent_state ADD COLUMN deploy_target_version TEXT;
ALTER TABLE host_agent_state ADD COLUMN deploy_attempts INTEGER NOT NULL DEFAULT 0;
ALTER TABLE host_agent_state ADD COLUMN deploy_last_attempt_at INTEGER;
ALTER TABLE host_agent_state ADD COLUMN deploy_last_error TEXT;
ALTER TABLE host_agent_state ADD COLUMN deploy_failed_at INTEGER;
ALTER TABLE host_agent_state ADD COLUMN deploy_next_retry_at INTEGER;

-- +goose Down
ALTER TABLE host_agent_state DROP COLUMN deploy_next_retry_at;
ALTER TABLE host_agent_state DROP COLUMN deploy_failed_at;
ALTER TABLE host_agent_state DROP COLUMN deploy_last_error;
ALTER TABLE host_agent_state DROP COLUMN deploy_last_attempt_at;
ALTER TABLE host_agent_state DROP COLUMN deploy_attempts;
ALTER TABLE host_agent_state DROP COLUMN deploy_target_version;
