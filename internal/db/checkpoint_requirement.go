package db

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"

	"github.com/osteele/weft/internal/dataplane"
)

// BindDraftCheckpointRequirement preserves the execution restriction across rejected
// claims and retries. It updates authoritative metadata without changing execution history,
// source pins or requested status.
func BindDraftCheckpointRequirement(ctx context.Context, database *sql.DB, jobID int64, requirement dataplane.CheckpointRequirement) error {
	if err := requirement.Validate(); err != nil {
		return err
	}
	body, err := json.Marshal(requirement)
	if err != nil {
		return err
	}
	return retryWriteTxOnDatabaseLocked(ctx, database, "bind draft checkpoint requirement", func(tx *sql.Tx) error {
		var status sql.NullString
		var previous sql.NullString
		if err := tx.QueryRowContext(ctx, `SELECT requested_status, json_extract(job_metadata, '$.checkpoint_requirement') FROM jobs WHERE id = ?`, jobID).Scan(&status, &previous); err != nil {
			return err
		}
		if status.String != StatusDraft {
			return fmt.Errorf("checkpoint main is not a draft")
		}
		if previous.Valid && previous.String != "null" {
			var bound dataplane.CheckpointRequirement
			if err := json.Unmarshal([]byte(previous.String), &bound); err != nil {
				return fmt.Errorf("read retained checkpoint requirement: %w", err)
			}
			if bound != requirement {
				return fmt.Errorf("main is already bound to a different allocation checkpoint")
			}
		}
		if _, err := tx.ExecContext(ctx, `UPDATE jobs SET job_metadata = json_set(COALESCE(job_metadata, '{}'), '$.checkpoint_requirement', json(?)) WHERE id = ?`, string(body), jobID); err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx, `UPDATE job_attempts SET job_metadata = json_set(COALESCE(job_metadata, '{}'), '$.checkpoint_requirement', json(?)) WHERE id = `+latestAuthoritativeAttemptSubquery, string(body), jobID)
		return err
	})
}
