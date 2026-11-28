-- Automatic-drain move cutover ledger (unreleased protocol 7).
--
-- move_intents.cutover_policy is the durable, never-inferred policy of a move:
-- 'manual' keeps the existing destination-first confirm-then-stop semantics;
-- 'automatic_drain' is the cordon-driven inventory-to-inventory handoff whose
-- destination stays HELD until a positive, exact, conditional retirement of the
-- queued physical source. Existing intents migrate as manual.
--
-- move_automatic_handoffs is the single typed phase record per automatic
-- intent. Its identity (intent/job/source run/target/source policy generation
-- and the original admission qualification) is immutable; the target run is
-- bound exactly once. Phases:
--   target_pending   -> target_held        exact held queue acceptance
--   target_held      -> retirement_armed   fresh exact cordon ack + queued custody
--   retirement_armed -> source_retired     receiver outcome 'retired'
--   retirement_armed -> source_unknown     receiver outcome 'unknown_attempt'
--   source_retired   -> confirmed          current qualification; target authority
--   confirmed        -> released           exact receiver 'released' observation
--   any pre-cutover  -> source_won         source start/completion (target canceled)
--   pre-arm          -> canceled           destination failure / expiry / admission_changed
-- Once retirement is armed the held target is retained: neither a rollback nor
-- a requeue may cancel the intent, and after a positive retirement only a user
-- kill/cancel or a job-owned source result may obsolete it.
--
-- jobs.cli_overrides.host_placement_intent is the original job's immutable
-- host placement intent: once that object exists it can never be replaced or
-- cleared, nor can the job's bound command change. Unrelated overrides remain
-- editable.
-- +goose Up
ALTER TABLE move_intents ADD COLUMN cutover_policy TEXT NOT NULL DEFAULT 'manual' CHECK (cutover_policy IN ('manual', 'automatic_drain'));

CREATE TABLE move_automatic_handoffs (
    intent_id INTEGER PRIMARY KEY REFERENCES move_intents(id),
    record_version INTEGER NOT NULL DEFAULT 1 CHECK (record_version = 1),
    job_id INTEGER NOT NULL REFERENCES jobs(id),
    source_host TEXT NOT NULL CHECK (source_host != ''),
    source_run_id INTEGER NOT NULL REFERENCES job_attempts(id),
    target_host TEXT NOT NULL CHECK (target_host != '' AND target_host != source_host),
    target_run_id INTEGER REFERENCES job_attempts(id),
    source_policy_generation INTEGER NOT NULL CHECK (source_policy_generation > 0),
    phase TEXT NOT NULL CHECK (phase IN ('target_pending', 'target_held', 'retirement_armed', 'source_retired', 'source_unknown', 'confirmed', 'released', 'source_won', 'canceled')),
    phase_changed_at INTEGER NOT NULL,
    created_at INTEGER NOT NULL,
    admission_evidence TEXT NOT NULL CHECK (json_valid(admission_evidence)),
    admission_expires_at INTEGER NOT NULL,
    target_held_at INTEGER,
    retirement_generation INTEGER CHECK (retirement_generation IS NULL OR retirement_generation = source_policy_generation),
    retirement_armed_at INTEGER,
    retirement_published_at INTEGER,
    retirement_outcome TEXT CHECK (retirement_outcome IS NULL OR retirement_outcome IN ('retired', 'source_started', 'admission_changed', 'unknown_attempt')),
    retirement_outcome_at INTEGER,
    source_start_evidence TEXT CHECK (source_start_evidence IS NULL OR json_valid(source_start_evidence)),
    cutover_evidence TEXT CHECK (cutover_evidence IS NULL OR json_valid(cutover_evidence)),
    cutover_expires_at INTEGER,
    confirmed_at INTEGER,
    target_released_at INTEGER,
    target_cancel_published_at INTEGER,
    target_cancel_fenced_at INTEGER,
    target_cancel_running_absent_at INTEGER,
    resolution TEXT NOT NULL DEFAULT '',
    CHECK (phase NOT IN ('target_held', 'retirement_armed', 'source_retired', 'source_unknown', 'confirmed', 'released') OR (target_run_id IS NOT NULL AND target_held_at IS NOT NULL)),
    CHECK (phase NOT IN ('retirement_armed', 'source_retired', 'source_unknown', 'confirmed', 'released') OR (retirement_generation IS NOT NULL AND retirement_armed_at IS NOT NULL)),
    CHECK (phase NOT IN ('source_retired', 'confirmed', 'released') OR retirement_outcome = 'retired'),
    CHECK (phase != 'source_unknown' OR retirement_outcome = 'unknown_attempt'),
    CHECK (phase NOT IN ('confirmed', 'released') OR (cutover_evidence IS NOT NULL AND confirmed_at IS NOT NULL)),
    CHECK (phase != 'released' OR target_released_at IS NOT NULL)
);

CREATE INDEX idx_move_automatic_handoffs_phase
    ON move_automatic_handoffs(phase, intent_id);
CREATE INDEX idx_move_automatic_handoffs_source_host
    ON move_automatic_handoffs(source_host, intent_id)
    WHERE phase = 'retirement_armed';
CREATE INDEX idx_move_automatic_handoffs_target_host
    ON move_automatic_handoffs(target_host, intent_id);

-- +goose StatementBegin
CREATE TRIGGER move_automatic_handoffs_identity_immutable
BEFORE UPDATE ON move_automatic_handoffs
FOR EACH ROW
WHEN NEW.intent_id IS NOT OLD.intent_id
  OR NEW.record_version IS NOT OLD.record_version
  OR NEW.job_id IS NOT OLD.job_id
  OR NEW.source_host IS NOT OLD.source_host
  OR NEW.source_run_id IS NOT OLD.source_run_id
  OR NEW.target_host IS NOT OLD.target_host
  OR (OLD.target_run_id IS NOT NULL AND NEW.target_run_id IS NOT OLD.target_run_id)
  OR NEW.source_policy_generation IS NOT OLD.source_policy_generation
  OR NEW.admission_evidence IS NOT OLD.admission_evidence
  OR NEW.admission_expires_at IS NOT OLD.admission_expires_at
  OR (OLD.phase IN ('released', 'source_won', 'canceled') AND NEW.phase IS NOT OLD.phase)
BEGIN
    SELECT RAISE(ABORT, 'weft: automatic move handoff identity and terminal phase are immutable');
END;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE TRIGGER move_intents_cutover_policy_immutable
BEFORE UPDATE OF cutover_policy ON move_intents
FOR EACH ROW
WHEN NEW.cutover_policy IS NOT OLD.cutover_policy
BEGIN
    SELECT RAISE(ABORT, 'weft: move intent cutover policy is immutable');
END;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE TRIGGER move_intents_automatic_cutover_guard
BEFORE UPDATE OF state ON move_intents
FOR EACH ROW
WHEN OLD.cutover_policy = 'automatic_drain' AND OLD.state = 'open' AND NEW.state != 'open'
BEGIN
    SELECT RAISE(ABORT, 'weft: automatic move cutover requires positive source retirement and current qualification')
     WHERE NEW.state = 'confirmed'
       AND NOT EXISTS (SELECT 1 FROM move_automatic_handoffs h WHERE h.intent_id = OLD.id AND h.phase = 'source_retired' AND h.retirement_outcome = 'retired' AND h.cutover_evidence IS NOT NULL);
    SELECT RAISE(ABORT, 'weft: automatic move target is retained once source retirement is armed')
     WHERE NEW.state = 'canceled'
       AND EXISTS (SELECT 1 FROM move_automatic_handoffs h WHERE h.intent_id = OLD.id AND h.phase IN ('retirement_armed', 'source_retired'));
    SELECT RAISE(ABORT, 'weft: automatic move target is retained after positive source retirement')
     WHERE NEW.state = 'obsoleted'
       AND EXISTS (SELECT 1 FROM move_automatic_handoffs h WHERE h.intent_id = OLD.id AND h.phase = 'source_retired')
       AND NOT EXISTS (SELECT 1 FROM jobs j WHERE j.id = OLD.job_id AND j.requested_status IN ('killed', 'canceled'))
       AND NOT EXISTS (SELECT 1 FROM job_attempts sa WHERE sa.id = OLD.source_attempt_id AND sa.status IN ('completed', 'failed'));
END;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE TRIGGER move_intents_automatic_handoff_follow_resolution
AFTER UPDATE OF state ON move_intents
FOR EACH ROW
WHEN OLD.cutover_policy = 'automatic_drain' AND OLD.state = 'open' AND NEW.state IN ('canceled', 'obsoleted')
BEGIN
    UPDATE job_attempts
       SET abandoned_at = COALESCE(abandoned_at, strftime('%s','now')),
           abandoned_reason = COALESCE(NULLIF(abandoned_reason, ''), CASE WHEN NEW.state = 'obsoleted' THEN 'move_source_won' ELSE 'move_destination_rejected' END),
           abandoned_by_intent_id = COALESCE(abandoned_by_intent_id, NEW.id)
     WHERE id = NEW.target_attempt_id;
    UPDATE move_automatic_handoffs
       SET phase = CASE WHEN NEW.state = 'obsoleted' THEN 'source_won' ELSE 'canceled' END,
           phase_changed_at = strftime('%s','now'),
           resolution = COALESCE(NULLIF(NEW.resolution, ''), NEW.state)
     WHERE intent_id = NEW.id
       AND phase IN ('target_pending', 'target_held', 'retirement_armed', 'source_retired', 'source_unknown');
END;
-- +goose StatementEnd

-- Generic legacy confirmations never apply to automatic intents: only
-- ConfirmAutomaticMoveCutover may make an automatic target authoritative.
DROP TRIGGER IF EXISTS move_intents_auto_confirm_on_attempt_insert;
DROP TRIGGER IF EXISTS move_intents_auto_confirm_on_attempt_launch_update;
DROP TRIGGER IF EXISTS move_intents_auto_confirm_on_target_attempt_end;

-- +goose StatementBegin
CREATE TRIGGER move_intents_auto_confirm_on_attempt_insert
AFTER INSERT ON job_attempts
WHEN NEW.launch_id IS NOT NULL
 AND NEW.move_intent_id IS NULL
 AND EXISTS (
	SELECT 1 FROM launches l
	 WHERE l.id = NEW.launch_id
	   AND l.status IN ('planned','launching','running','paused','grace','completed')
 )
BEGIN
	UPDATE move_intents
	   SET state = 'confirmed',
	       resolved_at = strftime('%s','now'),
	       resolution = 'auto-confirmed by job_attempts insert on live launch ' || NEW.launch_id,
	       target_launch_id = COALESCE(target_launch_id, NEW.launch_id)
	 WHERE job_id = NEW.job_id
	   AND state = 'open'
	   AND (target_launch_id IS NULL OR target_launch_id = NEW.launch_id)
	   AND cutover_policy = 'manual';
END;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE TRIGGER move_intents_auto_confirm_on_attempt_launch_update
AFTER UPDATE OF launch_id ON job_attempts
WHEN NEW.launch_id IS NOT NULL
 AND NEW.move_intent_id IS NULL
 AND (OLD.launch_id IS NULL OR OLD.launch_id != NEW.launch_id)
 AND EXISTS (
	SELECT 1 FROM launches l
	 WHERE l.id = NEW.launch_id
	   AND l.status IN ('planned','launching','running','paused','grace','completed')
 )
BEGIN
	UPDATE move_intents
	   SET state = 'confirmed',
	       resolved_at = strftime('%s','now'),
	       resolution = 'auto-confirmed by job_attempts.launch_id update to live launch ' || NEW.launch_id,
	       target_launch_id = COALESCE(target_launch_id, NEW.launch_id)
	 WHERE job_id = NEW.job_id
	   AND state = 'open'
	   AND (target_launch_id IS NULL OR target_launch_id = NEW.launch_id)
	   AND cutover_policy = 'manual';
END;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE TRIGGER move_intents_auto_confirm_on_target_attempt_end
AFTER UPDATE OF end_time ON job_attempts
WHEN NEW.end_time IS NOT NULL
 AND OLD.end_time IS NULL
 AND NEW.status IN ('completed','failed')
 AND NEW.move_intent_id IS NOT NULL
 AND NOT EXISTS (
	SELECT 1 FROM move_intents mi
	 WHERE mi.id = NEW.move_intent_id
	   AND mi.cutover_policy = 'automatic_drain'
 )
BEGIN
	UPDATE job_attempts
	   SET abandoned_at = COALESCE(abandoned_at, strftime('%s','now')),
	       abandoned_reason = COALESCE(NULLIF(abandoned_reason, ''), 'move_target_won'),
	       abandoned_by_intent_id = COALESCE(abandoned_by_intent_id, NEW.move_intent_id)
	 WHERE id IN (
	       SELECT source_attempt_id FROM move_intents
	        WHERE id = NEW.move_intent_id
	          AND state = 'open'
	          AND source_attempt_id IS NOT NULL
	 );
	UPDATE move_intents
	   SET state = 'confirmed',
	       resolved_at = strftime('%s','now'),
	       resolution = 'target attempt finished first (status=' || NEW.status || ')',
	       target_attempt_id = COALESCE(target_attempt_id, NEW.id),
	       target_launch_id = COALESCE(target_launch_id, NEW.launch_id)
	 WHERE id = NEW.move_intent_id
	   AND state = 'open';
END;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE TRIGGER jobs_host_placement_intent_immutable
BEFORE UPDATE OF cli_overrides, command ON jobs
FOR EACH ROW
WHEN json_type(CASE WHEN json_valid(OLD.cli_overrides) THEN OLD.cli_overrides ELSE '{}' END, '$.host_placement_intent') = 'object'
BEGIN
    SELECT RAISE(ABORT, 'weft: original host placement intent and its bound command are immutable')
     WHERE NEW.command IS NOT OLD.command
        OR json_type(CASE WHEN json_valid(NEW.cli_overrides) THEN NEW.cli_overrides ELSE '{}' END, '$.host_placement_intent') IS NOT 'object'
        OR json_extract(CASE WHEN json_valid(NEW.cli_overrides) THEN NEW.cli_overrides ELSE '{}' END, '$.host_placement_intent') IS NOT json_extract(OLD.cli_overrides, '$.host_placement_intent');
END;
-- +goose StatementEnd

-- +goose Down
DROP TRIGGER IF EXISTS jobs_host_placement_intent_immutable;
DROP TRIGGER IF EXISTS move_intents_automatic_handoff_follow_resolution;
DROP TRIGGER IF EXISTS move_intents_automatic_cutover_guard;
DROP TRIGGER IF EXISTS move_intents_cutover_policy_immutable;
DROP TRIGGER IF EXISTS move_automatic_handoffs_identity_immutable;
DROP TRIGGER IF EXISTS move_intents_auto_confirm_on_attempt_insert;
DROP TRIGGER IF EXISTS move_intents_auto_confirm_on_attempt_launch_update;
DROP TRIGGER IF EXISTS move_intents_auto_confirm_on_target_attempt_end;

-- +goose StatementBegin
CREATE TRIGGER move_intents_auto_confirm_on_attempt_insert
AFTER INSERT ON job_attempts
WHEN NEW.launch_id IS NOT NULL
 AND NEW.move_intent_id IS NULL
 AND EXISTS (
	SELECT 1 FROM launches l
	 WHERE l.id = NEW.launch_id
	   AND l.status IN ('planned','launching','running','paused','grace','completed')
 )
BEGIN
	UPDATE move_intents
	   SET state = 'confirmed',
	       resolved_at = strftime('%s','now'),
	       resolution = 'auto-confirmed by job_attempts insert on live launch ' || NEW.launch_id,
	       target_launch_id = COALESCE(target_launch_id, NEW.launch_id)
	 WHERE job_id = NEW.job_id
	   AND state = 'open'
	   AND (target_launch_id IS NULL OR target_launch_id = NEW.launch_id);
END;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE TRIGGER move_intents_auto_confirm_on_attempt_launch_update
AFTER UPDATE OF launch_id ON job_attempts
WHEN NEW.launch_id IS NOT NULL
 AND NEW.move_intent_id IS NULL
 AND (OLD.launch_id IS NULL OR OLD.launch_id != NEW.launch_id)
 AND EXISTS (
	SELECT 1 FROM launches l
	 WHERE l.id = NEW.launch_id
	   AND l.status IN ('planned','launching','running','paused','grace','completed')
 )
BEGIN
	UPDATE move_intents
	   SET state = 'confirmed',
	       resolved_at = strftime('%s','now'),
	       resolution = 'auto-confirmed by job_attempts.launch_id update to live launch ' || NEW.launch_id,
	       target_launch_id = COALESCE(target_launch_id, NEW.launch_id)
	 WHERE job_id = NEW.job_id
	   AND state = 'open'
	   AND (target_launch_id IS NULL OR target_launch_id = NEW.launch_id);
END;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE TRIGGER move_intents_auto_confirm_on_target_attempt_end
AFTER UPDATE OF end_time ON job_attempts
WHEN NEW.end_time IS NOT NULL
 AND OLD.end_time IS NULL
 AND NEW.status IN ('completed','failed')
 AND NEW.move_intent_id IS NOT NULL
BEGIN
	UPDATE job_attempts
	   SET abandoned_at = COALESCE(abandoned_at, strftime('%s','now')),
	       abandoned_reason = COALESCE(NULLIF(abandoned_reason, ''), 'move_target_won'),
	       abandoned_by_intent_id = COALESCE(abandoned_by_intent_id, NEW.move_intent_id)
	 WHERE id IN (
	       SELECT source_attempt_id FROM move_intents
	        WHERE id = NEW.move_intent_id
	          AND state = 'open'
	          AND source_attempt_id IS NOT NULL
	 );
	UPDATE move_intents
	   SET state = 'confirmed',
	       resolved_at = strftime('%s','now'),
	       resolution = 'target attempt finished first (status=' || NEW.status || ')',
	       target_attempt_id = COALESCE(target_attempt_id, NEW.id),
	       target_launch_id = COALESCE(target_launch_id, NEW.launch_id)
	 WHERE id = NEW.move_intent_id
	   AND state = 'open';
END;
-- +goose StatementEnd

DROP TABLE IF EXISTS move_automatic_handoffs;
ALTER TABLE move_intents DROP COLUMN cutover_policy;
