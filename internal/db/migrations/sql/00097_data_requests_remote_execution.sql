-- Persist the exact remote execution a data request owns, alongside the
-- request's running transition, BEFORE the detached remote process is spawned
-- (wb340). remote_host + remote_run_id name the one ~/.cache/weft/data-fetch/
-- run directory whose pid/status files carry the run's terminal evidence;
-- bound_at is when the identity was bound (always at or before the actual
-- spawn). With this durable binding a replacement observer can find and
-- honestly settle the request's own run after the original CLI observer dies.
--
-- Rows that predate this migration get the empty-string default: an unbound
-- request. An empty binding reads as "custody unknown" and must never be
-- reconstructed from timestamps, pid files, or directory shapes — see
-- dataloc.ReconcileDataRequest.

-- +goose Up
ALTER TABLE data_requests ADD COLUMN remote_host TEXT NOT NULL DEFAULT '';
ALTER TABLE data_requests ADD COLUMN remote_run_id TEXT NOT NULL DEFAULT '';
ALTER TABLE data_requests ADD COLUMN bound_at INTEGER;

-- +goose Down
ALTER TABLE data_requests DROP COLUMN bound_at;
ALTER TABLE data_requests DROP COLUMN remote_run_id;
ALTER TABLE data_requests DROP COLUMN remote_host;
