package db

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/placementintent"
)

// AttachHostPlacementIntent accepts original producer authority once, while the
// logical job is queued. An identical retained attachment is an idempotent read;
// no later caller may replace its pool, SDK binding, command or consumer context.
func AttachHostPlacementIntent(ctx context.Context, database *sql.DB, jobID int64, intent *placementintent.Intent) error {
	if err := intent.Validate(); err != nil {
		return err
	}
	tx, err := database.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var command, host, status string
	var raw sql.NullString
	err = tx.QueryRowContext(ctx, `SELECT j.command, v.host, v.status, j.cli_overrides
 FROM jobs j JOIN job_status v ON v.id = j.id WHERE j.id = ?`, jobID).Scan(&command, &host, &status, &raw)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("job %s not found", ids.FormatJobID(jobID))
	}
	if err != nil {
		return err
	}
	if intent.CommandSHA256 != placementintent.CommandDigest(command) {
		return fmt.Errorf("host placement authority does not bind the retained job command")
	}
	var overrides CLIResourceOverrides
	if raw.Valid && raw.String != "" {
		if err := json.Unmarshal([]byte(raw.String), &overrides); err != nil {
			return fmt.Errorf("original job override custody is unreadable: %w", err)
		}
	}
	if overrides.HostPlacementIntent != nil {
		oldJSON, err := json.Marshal(overrides.HostPlacementIntent)
		if err != nil {
			return err
		}
		newJSON, err := json.Marshal(intent)
		if err != nil {
			return err
		}
		if !bytes.Equal(oldJSON, newJSON) {
			return fmt.Errorf("job %s already has different immutable host placement authority", ids.FormatJobID(jobID))
		}
		return nil
	}
	if status != StatusQueued {
		return fmt.Errorf("host placement authority can only be attached to a queued job, not %q", status)
	}
	if err := intent.ValidateAdmission(command, ids.FormatJobID(jobID), host); err != nil {
		return err
	}
	var moving bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM move_intents WHERE job_id = ? AND state = 'open')`, jobID).Scan(&moving); err != nil {
		return err
	}
	if moving {
		return fmt.Errorf("job %s has a move in progress; original placement authority cannot change during handoff", ids.FormatJobID(jobID))
	}
	overrides.HostPlacementIntent = intent
	overrides.Host = ""
	if err := SetJobCLIResourceOverrides(tx, jobID, &overrides); err != nil {
		return err
	}
	return tx.Commit()
}

// ErrHostPlacementIntentBindsCommand reports a command change refused because
// the job carries immutable original placement authority bound to its current
// command. Replacing the command would leave that authority describing a
// command the job no longer has, so no later qualification could succeed.
var ErrHostPlacementIntentBindsCommand = errors.New("job carries immutable host placement authority bound to its current command")

// commandKeepsPlacementIntent is the SQL condition, with the digest of the
// replacement command as its one parameter, under which a job's command may
// change: the job has no placement intent, or the intent binds that digest.
// Unreadable overrides carry no usable authority and do not block the change.
const commandKeepsPlacementIntent = `(cli_overrides IS NULL OR cli_overrides = '' OR json_valid(cli_overrides) = 0 OR
 json_extract(cli_overrides, '$.host_placement_intent') IS NULL OR
 json_extract(cli_overrides, '$.host_placement_intent.command_sha256') = ?)`

// refuseCommandChangeBoundByPlacementIntent turns a command update that
// changed no row into ErrHostPlacementIntentBindsCommand when placement
// authority was the reason. An update that changed no row because the job is
// unknown or in the wrong status keeps its existing silent behavior.
func refuseCommandChangeBoundByPlacementIntent(q dbExecer, result sql.Result, jobID int64, digest string) error {
	changed, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if changed > 0 {
		return nil
	}
	var blocked int
	err = q.QueryRow(`SELECT 1 FROM jobs WHERE id = ? AND NOT `+commandKeepsPlacementIntent, jobID, digest).Scan(&blocked)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	return fmt.Errorf("job %s: %w", ids.FormatJobID(jobID), ErrHostPlacementIntentBindsCommand)
}
