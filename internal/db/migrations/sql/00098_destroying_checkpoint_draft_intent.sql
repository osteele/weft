-- +goose Up
-- Preserve explicit terminal and draft intent when a destroying instance
-- orphans queued attempts. Existing databases need this migration because
-- the corrected definitions in the v1 baseline are not reapplied.
DROP TRIGGER IF EXISTS launch_live_state_orphan_open_queued_attempts_on_insert;
DROP TRIGGER IF EXISTS launch_live_state_orphan_open_queued_attempts_on_update;

-- +goose StatementBegin
CREATE TRIGGER launch_live_state_orphan_open_queued_attempts_on_insert
    AFTER INSERT ON launch_live_state
    FOR EACH ROW
    WHEN lower(
        CASE
            WHEN instr(COALESCE(NEW.instance_phase, ''), ':') > 0
                THEN substr(NEW.instance_phase, 1, instr(NEW.instance_phase, ':') - 1)
            ELSE COALESCE(NEW.instance_phase, '')
        END
    ) = 'destroying'
    BEGIN
        UPDATE jobs
           SET requested_status = CASE
               WHEN json_type(job_metadata, '$.checkpoint_requirement') = 'object' THEN 'draft'
               ELSE 'queued'
           END
         WHERE id IN (
            SELECT job_id FROM job_attempts
             WHERE launch_id = NEW.launch_id
               AND end_time IS NULL
               AND status IN ('queued', 'pending_placement')
         )
           AND COALESCE(requested_status, '') NOT IN ('canceled', 'killed', 'draft');
        UPDATE job_attempts
           SET status = 'canceled',
               end_time = strftime('%s','now'),
               cloud_outcome = 'orphaned',
               pending_status = NULL
         WHERE launch_id = NEW.launch_id
           AND end_time IS NULL
           AND status IN ('queued', 'pending_placement');
    END;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE TRIGGER launch_live_state_orphan_open_queued_attempts_on_update
    AFTER UPDATE OF instance_phase ON launch_live_state
    FOR EACH ROW
    WHEN lower(
        CASE
            WHEN instr(COALESCE(NEW.instance_phase, ''), ':') > 0
                THEN substr(NEW.instance_phase, 1, instr(NEW.instance_phase, ':') - 1)
            ELSE COALESCE(NEW.instance_phase, '')
        END
    ) = 'destroying'
    BEGIN
        UPDATE jobs
           SET requested_status = CASE
               WHEN json_type(job_metadata, '$.checkpoint_requirement') = 'object' THEN 'draft'
               ELSE 'queued'
           END
         WHERE id IN (
            SELECT job_id FROM job_attempts
             WHERE launch_id = NEW.launch_id
               AND end_time IS NULL
               AND status IN ('queued', 'pending_placement')
         )
           AND COALESCE(requested_status, '') NOT IN ('canceled', 'killed', 'draft');
        UPDATE job_attempts
           SET status = 'canceled',
               end_time = strftime('%s','now'),
               cloud_outcome = 'orphaned',
               pending_status = NULL
         WHERE launch_id = NEW.launch_id
           AND end_time IS NULL
           AND status IN ('queued', 'pending_placement');
    END;
-- +goose StatementEnd


-- +goose Down
-- Preserve explicit terminal and draft intent when a destroying instance
-- orphans queued attempts. Existing databases need this migration because
-- the corrected definitions in the v1 baseline are not reapplied.
DROP TRIGGER IF EXISTS launch_live_state_orphan_open_queued_attempts_on_insert;
DROP TRIGGER IF EXISTS launch_live_state_orphan_open_queued_attempts_on_update;

-- +goose StatementBegin
CREATE TRIGGER launch_live_state_orphan_open_queued_attempts_on_insert
    AFTER INSERT ON launch_live_state
    FOR EACH ROW
    WHEN lower(
        CASE
            WHEN instr(COALESCE(NEW.instance_phase, ''), ':') > 0
                THEN substr(NEW.instance_phase, 1, instr(NEW.instance_phase, ':') - 1)
            ELSE COALESCE(NEW.instance_phase, '')
        END
    ) = 'destroying'
    BEGIN
        UPDATE jobs
           SET requested_status = 'queued'
         WHERE id IN (
            SELECT job_id FROM job_attempts
             WHERE launch_id = NEW.launch_id
               AND end_time IS NULL
               AND status IN ('queued', 'pending_placement')
         )
           AND COALESCE(requested_status, '') NOT IN ('canceled', 'killed', 'draft');
        UPDATE job_attempts
           SET status = 'canceled',
               end_time = strftime('%s','now'),
               cloud_outcome = 'orphaned',
               pending_status = NULL
         WHERE launch_id = NEW.launch_id
           AND end_time IS NULL
           AND status IN ('queued', 'pending_placement');
    END;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE TRIGGER launch_live_state_orphan_open_queued_attempts_on_update
    AFTER UPDATE OF instance_phase ON launch_live_state
    FOR EACH ROW
    WHEN lower(
        CASE
            WHEN instr(COALESCE(NEW.instance_phase, ''), ':') > 0
                THEN substr(NEW.instance_phase, 1, instr(NEW.instance_phase, ':') - 1)
            ELSE COALESCE(NEW.instance_phase, '')
        END
    ) = 'destroying'
    BEGIN
        UPDATE jobs
           SET requested_status = 'queued'
         WHERE id IN (
            SELECT job_id FROM job_attempts
             WHERE launch_id = NEW.launch_id
               AND end_time IS NULL
               AND status IN ('queued', 'pending_placement')
         )
           AND COALESCE(requested_status, '') NOT IN ('canceled', 'killed', 'draft');
        UPDATE job_attempts
           SET status = 'canceled',
               end_time = strftime('%s','now'),
               cloud_outcome = 'orphaned',
               pending_status = NULL
         WHERE launch_id = NEW.launch_id
           AND end_time IS NULL
           AND status IN ('queued', 'pending_placement');
    END;
-- +goose StatementEnd

