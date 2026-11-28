-- Cache the latest queue-runner boot-supervisor probe and required session detail.

-- +goose Up
ALTER TABLE host_agent_state ADD COLUMN queue_supervisor_state TEXT;
ALTER TABLE host_agent_state ADD COLUMN queue_supervisor_observed_at INTEGER;
ALTER TABLE host_agent_state ADD COLUMN queue_supervisor_detail TEXT;

-- +goose Down
ALTER TABLE host_agent_state DROP COLUMN queue_supervisor_detail;
ALTER TABLE host_agent_state DROP COLUMN queue_supervisor_observed_at;
ALTER TABLE host_agent_state DROP COLUMN queue_supervisor_state;
